"""tasks for delphi_nickel"""

import os

import polars as pl
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.crosswalk import CROSSWALK_SCHEMA, resolve_crosswalk_table
from dags.common.pipeline.utils.dp_noise import noise_long_table


def _get_secret_key() -> bytes:
    """Fetch the Nickel PRF secret key from the environment.

    The secret_key IS the entire privacy guarantee. Production must source this
    from a secret manager / KMS (Airflow connection or AWS Secrets Manager),
    never log it, never commit it. Rotating it re-randomizes every key ->
    treat as a new release epoch.
    """
    # TODO: Remove dev fallback before production release.
    return b"dev_test_key"
    key = os.environ.get(CONST.DP_SECRET_KEY_ENV)
    if not key:
        raise RuntimeError(f"{CONST.DP_SECRET_KEY_ENV} is not set")
    return key.encode("utf-8")


@task(pool="postgres_pool")
def nickel_geomapping(
    from_table_name: str,
    long_table_name: str,
    source_date_str: str,
    crosswalk_version_id: int,
    **context,
):
    """Perform all nickel geomapping operations in a single task.

    Loops over GEOS x SIGNAL_ENCOUNTERTYPE_COLUMNS, geomapping numerator and
    denominator together (count-like, zero-fill), then inserts results into the
    long table.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    crosswalk_table_name = resolve_crosswalk_table(pg_hook, CROSSWALK_SCHEMA, crosswalk_version_id)

    ## TODO: Due to poor coverage of this source, it seems misleading to use the fill_ave method.
    ## Only using `fill_zero` also lets us map over two columns (signal and denominator) at the same time.
    ## Incorporating `fill_ave` would require us to do a post-geomap self-join to connect numerators and denominators in a convenient way.
    fill_type = "zero"
    short_fill = f"_f{fill_type[0]}"

    for geo_res in CONST.GEOS:
        # The crosswalk is built from zip-level source data, so zip is the only
        # available from_code for all geo resolutions (including state, nation,
        # hhs). Using state as from_code fails because:
        #   1. There are no state→state pairs in the crosswalk.
        #   2. The crosswalk stores state abbreviations in lowercase ('ca'),
        #      while the nickel source data uses uppercase ('CA').
        from_code = "zip"
        from_geo_col = "zip"

        for signal, denom_col in CONST.SIGNAL_ENCOUNTERTYPE_COLUMNS.items():
            # Denominator columns are already aggregated as part of their paired
            # primary column; skip self-mappings.
            if signal == denom_col:
                continue

            to_table_name = f"{signal}{short_fill}__{geo_res}__{source_date_str}"

            run_geomap(
                pg_hook=pg_hook,
                context=context,
                source=CONST.PIPELINE_ID,
                rate_like=False,
                missing_fill_ave=False,
                from_table_name=from_table_name,
                to_table_name=to_table_name,
                from_code=from_code,
                to_code=geo_res,
                data_col=[signal, denom_col],
                data_col_to=["value", "denom"],
                group_by_cols=["time_value", "age_group"],
                crosswalk_table_name=crosswalk_table_name,
                # TODO workaround for geomapper bug where we're required to
                # provide a filter condition.
                filter_conditions="TRUE",
                from_geo_col=from_geo_col,
            )

            pg_hook.run_template(
                sql=f"""
                    INSERT INTO {CONST.PIPELINE_ID}.{long_table_name} (
                        signal, geo_type, geo_value, age_group, fill_method, time_value, value, denom
                    )
                    SELECT '{signal}', '{geo_res}', geo_value, age_group, '{fill_type}', time_value, value, denom
                    FROM {CONST.PIPELINE_ID}.{to_table_name};
                """,
                params={},
                context=context,
            )


@task
def dp_noise_nickel_table(long_table_name: str, **context):
    """Apply PRF-keyed Laplace noise to the signal counts in the long table.

    Reads the geomapped long table, noises every signal in CONST.DP_NOISE_MEASURES
    (denominator signals and unrecognized signals pass through untouched), then
    writes the noised values back. The denom column is never modified -- only
    the `value` (numerator count) column is perturbed.

    The canonical key per row is `geo_value|time_value|age_group|signal`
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
        secret_key=_get_secret_key(),
        measure_params=CONST.DP_NOISE_MEASURES,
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
