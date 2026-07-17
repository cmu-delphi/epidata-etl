"""tasks for delphi_sleepcycle.

This pipeline runs in *count* space and differs in shape from the other indicators
(load -> normalize -> DP noise -> geomap -> smooth -> post-process -> versioning):

    normalize    raw county CSV -> long table of additive COUNTS (numerator
                 counts + a user_count denominator measure)
    DP noise     PRF-keyed Laplace noise on the county numerator COUNTS
                 (denominator passes through); see dp_noise.py and docs/DIFFERENTIAL_PRIVACY.md
    geomap       county -> every geo in CONST.GEOS by SUMMING counts over the
                 crosswalk (count-like; SUM(num)/SUM(denom) is the
                 user_count-weighted rate at that geo)
    smooth       7-day windowed mean of the counts (in addition to the raw counts)
    post-process divide numerator/denominator back to a percent, clip [0,100],
                 and drop CONST.CENSORED_GEOS (small enough to be individually
                 identifying) before the long/versioning table

Counts are additive, so geo-agg and smoothing are exact linear sums that commute;
the DP noise lands on the numerator (the thing with L1 sensitivity); and the one
non-linear step (clip) happens last where it can't bias an aggregate. County->X
aggregation of already-noised counts is post-processing -- it spends no extra
privacy budget and averages the noise down. The DP math lives in `dp_noise.py`
(pure, unit tested); this module wires it to the database.
"""

from pathlib import Path

import polars as pl
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.dp_noise import count_noise_scale, get_secret_key, noise_long_table


@task
def normalize_sleepcycle_table(file_ts, load_table_prefix, table_name_normalized, **context):
    """Pivot the raw county CSV to a long count table.

    Always destroys the destination table. Emits, per (time, geo): one numerator
    COUNT row per ACTIVE_MEASURES measure (proportion * user_count) plus one
    user_count denominator measure row. Widen CONST.ACTIVE_MEASURES as the other
    measures are validated.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    pg_hook.run_template(
        sql=Path("include/sql/sleepcycle/normalize_sleepcycle_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{load_table_prefix}_{file_ts}",
            "to_table_name": table_name_normalized,
            "date_column": CONST.DATE_COLUMN_NAME,
            "geo_column": CONST.GEO_COLUMN_NAME,
            "sample_size_column": CONST.SAMPLE_SIZE_COLUMN,
            "measures": CONST.ACTIVE_MEASURES,
            "percentage_measures": list(CONST.PERCENTAGE_MEASURES),
            "denominator_measure": CONST.DENOMINATOR_MEASURE,
        },
        context=context,
    )


@task
def dp_noise_sleepcycle_table(file_ts, load_table_prefix, **context) -> str:
    """Apply PRF-keyed Laplace noise to the county-level numerator counts.

    Reads the normalized long count table, noises every measure configured in
    CONST.DP_NOISE_MEASURES (others -- including the user_count denominator --
    pass through untouched), and writes a `*_noised_*` count table that geomapping
    consumes. The noised value stays a count; the divide back to a percent is the
    final post-process.

    Stateless: output = f(normalized rows, secret_key). The `*_noised_*` table is
    a materialization, not a source of truth -- a lost table rebuilds
    bit-identically from the same inputs and key.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    normalized = f"{CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{file_ts}"
    noised_table = f"{load_table_prefix}_noised_{file_ts}"

    df = pl.read_database(
        f"SELECT time_value, geo_value, measure, value FROM {normalized}",
        connection=pg_hook.get_sqlalchemy_engine().connect(),
    )

    out = noise_long_table(
        df,
        secret_key=get_secret_key(CONST.DP_SECRET_KEY_ENV),
        measure_epsilons=CONST.DP_NOISE_MEASURES,
    )

    pg_hook.write_polars_df_to_postgres(
        out,
        postgres_table_name=f"{CONST.PIPELINE_ID}.{noised_table}",
        mode="drop-create",
        # TODO: Is this the right place to enforce this?
        schema_types={
            "time_value": "date",
            "geo_value": "varchar",
            "measure": "varchar",
            "value": "float",
            "u": "float",
            "scale": "float",
        },
    )
    return noised_table


@task(pool="postgres_pool")
def sleepcycle_geomapping(file_ts, load_table_prefix, crosswalk_table_name, **context) -> str:
    """Build the all-geo COUNT table: county (extract) + crosswalk-summed geos.

    Reads the long noised count table. county is present (geo_value is already
    FIPS), so it is a straight extract. Every other geo in CONST.GEOS is a
    count-like crosswalk SUM of the county counts, mapped directly from county
    (the crosswalk carries county as a from_type for all of them) -- both the
    numerator and the denominator measures are summed, and since the population
    weight is 1 for nested county->X, SUM(num) / SUM(denom) downstream is
    exactly the user_count-weighted X-level rate.

    Every geo in CONST.GEOS is computed here, including CENSORED_GEOS -- they're
    kept for internal QA but withheld from publication in
    postprocess_sleepcycle_to_long (see postprocess_to_percent.sql). Every
    statement runs in one transaction so the all-geo count table is atomic.

    Mirrors NHSN/NSSP: one staging table is reused across the geo loop (each
    iteration's run_geomap drop-creates it, the following statement merges it
    into the all-geo table and truncates it), rather than leaving one
    physical table per geo behind.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    noised = f"{CONST.PIPELINE_ID}.{load_table_prefix}_noised_{file_ts}"
    counts_table = f"{load_table_prefix}_counts_{file_ts}"
    counts = f"{CONST.PIPELINE_ID}.{counts_table}"
    staging_table_name = f"{load_table_prefix}_geomap_staging_{file_ts}"

    statements = [
        f"DROP TABLE IF EXISTS {counts};",
        # County is the source grain -- straight extract into the all-geo table.
        f"CREATE TABLE {counts} AS SELECT time_value, 'county' AS geo_type, geo_value, measure, value FROM {noised};",
    ]

    # Every other geo: count-like crosswalk SUM (rate_like=False -> map_count_like.sql).
    for geo in CONST.GEOS:
        if geo in CONST.EXTRACT_ONLY_GEOS:
            continue
        statements.append(
            run_geomap(
                pg_hook=pg_hook,
                context=context,
                source=CONST.PIPELINE_ID,
                rate_like=False,
                missing_fill_ave=False,
                from_table_name=f"{load_table_prefix}_noised_{file_ts}",
                to_table_name=staging_table_name,
                from_code="county",
                to_code=geo,
                data_col="value",
                group_by_cols=["time_value", "measure"],
                crosswalk_table_name=crosswalk_table_name,
                from_geo_col="geo_value",
                return_sql=True,
            )
        )
        statements.append(
            f"INSERT INTO {counts} (time_value, geo_type, geo_value, measure, value)\n"
            f"SELECT time_value, '{geo}', geo_value, measure, value\n"
            f"FROM {CONST.PIPELINE_ID}.{staging_table_name};\n"
            f"TRUNCATE TABLE {CONST.PIPELINE_ID}.{staging_table_name};"
        )

    pg_hook.run("\n".join(statements))
    return counts_table


@task
def smooth_sleepcycle_counts(file_ts, load_table_prefix, **context) -> str:
    """7-day windowed mean of the all-geo counts (post-processing, no budget).

    Smooths numerator AND denominator counts alike; the ratio of two smoothed
    counts in post-process is the denominator-weighted pooled rate.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    smoothed_table = f"{load_table_prefix}_counts_smoothed_{file_ts}"
    pg_hook.run_template(
        sql=Path("include/sql/common/smooth_long_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": f"{load_table_prefix}_counts_{file_ts}",
            "to_table_name": smoothed_table,
            "partition_cols": ["geo_type", "geo_value", "measure"],
            "value_col": "value",
            "agg": "avg",
            "window_days": CONST.SMOOTHING_WINDOW_DAYS,
            "min_required": CONST.SMOOTHING_MIN_REQUIRED,
            "index_cols": ["measure", "geo_type", "geo_value", "time_value"],
        },
        context=context,
    )
    return smoothed_table


@task
def postprocess_sleepcycle_to_long(file_ts, load_table_prefix, **context):
    """Divide counts back to a percent, clip [0,100], insert into the long table.

    Runs once over the raw all-geo counts and once over the smoothed counts,
    emitting the raw signal and the `<signal>_7dav` smoothed signal. This is the
    only place numerator and denominator are paired and the only non-linear step.
    Also emits the Wald stderr with the DP noise variance folded in; the noise
    scale per measure comes from the same `count_noise_scale` the DP step uses
    (0 for un-noised measures -> plain Wald).

    This is also the publication boundary: CONST.CENSORED_GEOS (county, msa,
    hrr -- small enough to be individually identifying) are computed upstream
    for internal QA but excluded here, so only CONST.UNCENSORED_GEOS reach the
    long/versioning table.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    measure_noise_scales = {
        num: (count_noise_scale(CONST.DP_NOISE_MEASURES[num]) if num in CONST.DP_NOISE_MEASURES else 0.0)
        for num in CONST.MEASURE_DENOMINATORS
    }
    long_table = f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    sources = [
        (f"{load_table_prefix}_counts_{file_ts}", ""),
        (f"{load_table_prefix}_counts_smoothed_{file_ts}", CONST.SMOOTHED_SUFFIX),
    ]
    for from_table, signal_suffix in sources:
        pg_hook.run_template(
            sql=Path("include/sql/sleepcycle/postprocess_to_percent.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "long_table_name": long_table,
                "from_table_name": from_table,
                "signal_suffix": signal_suffix,
                "measure_denominators": CONST.MEASURE_DENOMINATORS,
                "measure_noise_scales": measure_noise_scales,
                "censored_geos": tuple(CONST.CENSORED_GEOS),
            },
            context=context,
        )


@task
def make_acq_table(load_table_prefix, file_ts, **context) -> str:
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    from_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    acquisition_table = f"{CONST.PIPELINE_ID}.{load_table_prefix}_acq_table_{file_ts}"
    pg_hook.run_template(
        sql=f"""
            DROP TABLE IF EXISTS {acquisition_table};
            CREATE TABLE {acquisition_table} AS
            SELECT time_value, geo_type, geo_value, signal, value
            FROM {from_table};
            CREATE INDEX ON {acquisition_table} (geo_type, signal, time_value);
        """,
        params={},
        context=context,
    )
    return acquisition_table
