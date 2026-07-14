"""tasks for delphi_nickel"""

import polars as pl
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table
from dags.common.pipeline.utils.dp_noise import get_secret_key, noise_long_table


@task(pool="postgres_pool")
def nickel_geomapping_zip(
    from_table_name: str,
    long_table_name: str,
    **context,
):
    """Pivot nickel's wide per-encountertype columns into zip-level long rows.

    zip is already the source grain of `from_table_name`, so this is a plain
    pivot with no crosswalk lookup -- a zip->zip crosswalk lookup would always
    return zero rows, since `build_crosswalk_aggregates`
    (dags/delphi_geomap/crosswalk_loading.py) explicitly skips from_type ==
    to_type when building `{crosswalk}_pairs` (a geo has no population-weighted
    intersection with itself). `from_table_name` is unique on (state, zip,
    age_group, time_value), not (zip, age_group, time_value) -- the same zip
    can appear under more than one `state` value -- so this SUMs across
    collapsed state rows (also zero-filling NULLs, i.e. no report for that
    signal/zip/time) rather than assuming per-zip uniqueness; this mirrors the
    zero-fill crosswalk SUM aggregation `nickel_geomapping_other_geos` uses
    for the other geos. Loops over SIGNAL_ENCOUNTERTYPE_COLUMNS and inserts
    into the long table at zip granularity -- the source grain DP noise is
    applied to (`dp_noise_nickel_table`) before
    `nickel_geomapping_other_geos` aggregates it to every other geo
    resolution.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

    for signal, denom_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.items():
        # Denominator columns are already aggregated as part of their paired
        # primary column; skip self-mappings.
        if signal == denom_col:
            continue

        pg_hook.run_template(
            sql=f"""
                INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
                )
                SELECT
                    '{signal}', 'zip', zip, age_group, 'zero', time_value,
                    SUM(COALESCE(NULLIF(CAST({signal} AS float8), 'NaN'), 0)),
                    SUM(COALESCE(NULLIF(CAST({denom_col} AS float8), 'NaN'), 0))
                FROM {CONST.PIPELINE_ID}.{from_table_name}
                WHERE zip IS NOT NULL
                GROUP BY zip, age_group, time_value;
            """,
            params={},
            context=context,
        )


@task(pool="postgres_pool")
def nickel_geomapping_other_geos(
    long_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Crosswalk-sum the (noised) zip-level long rows into every other geo.

    Reads the zip rows that `nickel_geomapping_zip` wrote and
    `dp_noise_nickel_table` noised in place, and SUMs them (count-like) into
    state/msa/hrr/nation. Already long-format, so one run_geomap call per
    target geo covers every signal at once (grouped by signal, age_group,
    time_value) rather than looping per signal as the zip pivot does.
    Aggregating already-noised counts is post-processing -- it spends no extra
    privacy budget and averages the noise down.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    for geo_res in CONST.GEOS:
        if geo_res == "zip":
            continue

        to_table_name = f"nickel_geoagg_fz__{geo_res}__{source_date_str}"

        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=long_table_name,
            to_table_name=to_table_name,
            from_code="zip",
            to_code=geo_res,
            data_col=["value", "denom"],
            data_col_to=["value", "denom"],
            group_by_cols=["time_value", "age_group", "signal"],
            crosswalk_table_name=crosswalk_table_name,
            # long_table_name holds only noised zip rows at this point, but
            # scope explicitly in case this task is ever retried after a
            # partial run has already inserted other geos into it.
            filter_conditions="data_table.geo_type = 'zip'",
            from_geo_col="geo_value",
        )

        pg_hook.run_template(
            sql=f"""
                INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                    signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
                )
                SELECT signal, '{geo_res}', geo_value, age_group, 'zero', time_value, value, denom
                FROM {CONST.PIPELINE_ID}.{to_table_name};
            """,
            params={},
            context=context,
        )


@task
def dp_noise_nickel_table(long_table_name: str, **context):
    """Apply PRF-keyed Laplace noise to the zip-level signal counts in the long table.

    Runs between `nickel_geomapping_zip` and `nickel_geomapping_other_geos`,
    so the long table holds only zip rows at this point -- noise is drawn once
    per zip (the source grain), and aggregation to every other geo resolution
    afterward is noise-free post-processing that averages the noise down.
    Noises every signal in CONST.DP_NOISE_MEASURES (denominator signals and
    unrecognized signals pass through untouched), then writes the noised values
    back. The denom column is never modified -- only the `value` (numerator
    count) column is perturbed.

    The canonical key per row joins DP_KEY_COLS (ascending by column name --
    see `canonical_key`) plus signal: `age_group|geo_value|time_value|signal`
    (CANON_VERSION v1). geo_value is unique across geo_types for nickel's
    geo resolutions (state abbreviations, zip codes, MSA codes, HRR codes, "US"
    don't overlap), so geo_type is not included in the key.

    Uses a staging table to atomically replace the long table contents while
    preserving the primary key constraints created by `create_long_table`.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    full_table = f"{CONST.PIPELINE_ID}.{long_table_name}"
    staging_table = f"{CONST.PIPELINE_ID}.{long_table_name}_dp_staging"

    long_cols = list(CONST.LONG_TABLE_COLUMN_TYPES.keys())
    col_select = ", ".join(long_cols)

    # Use a context manager so the connection (and its AccessShareLock on
    # full_table) is released before the TRUNCATE below. Without this, the
    # open SQLAlchemy transaction holds AccessShareLock indefinitely, and the
    # subsequent TRUNCATE (which needs AccessExclusiveLock) blocks forever.
    with pg_hook.get_sqlalchemy_engine().connect() as conn:
        df = pl.read_database(f"SELECT {col_select} FROM {full_table}", connection=conn)

    out = noise_long_table(
        df,
        secret_key=get_secret_key(CONST.DP_SECRET_KEY_ENV),
        measure_epsilons=CONST.DP_NOISE_MEASURES,
        measure_col="signal",
        key_cols=CONST.DP_KEY_COLS,
    )

    # Strip DP metadata columns (u, scale, key_version, algo, canon_version)
    # added by noise_long_table -- the nickel long table schema doesn't
    # include them; only the noised `value` matters downstream.
    out = out.select(long_cols)

    pg_hook.write_polars_df_to_postgres(
        out,
        postgres_table_name=staging_table,
        mode="drop-create",
        schema_types=CONST.LONG_TABLE_COLUMN_TYPES,
    )

    # Atomically replace the long table contents, preserving its primary key
    # constraints (which write_polars_df_to_postgres would drop on drop-create).
    pg_hook.run(
        f"TRUNCATE {full_table};"
        f" INSERT INTO {full_table} SELECT * FROM {staging_table};"
        f" DROP TABLE {staging_table};"
    )
