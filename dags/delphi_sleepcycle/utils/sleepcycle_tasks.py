"""tasks for delphi_sleepcycle.

This pipeline runs in *count* space and differs in shape from the other indicators
(load -> normalize -> DP noise -> geomap -> smooth -> post-process -> versioning):

    normalize    raw county CSV -> long table of additive COUNTS (numerator
                 counts + a user_count denominator measure)
    DP noise     PRF-keyed Laplace noise on the county numerator COUNTS
                 (denominator passes through); see dp_noise.py and the repo-wide
                 docs/DIFFERENTIAL_PRIVACY.md
    geomap       county -> every geo in CONST.GEOS by SUMMING counts over the
                 crosswalk (count-like; SUM(num)/SUM(denom) is the
                 user_count-weighted rate at that geo)
    smooth       7-day windowed sum of the counts (in addition to the raw counts);
                 the shared smoother drops each series' leading partial-window days
                 itself, so the smoothed signal starts CONST.SMOOTHING_WINDOW_DAYS - 1
                 days later than the raw one
    post-process divide numerator/denominator back to a percent, clip [0,100],
                 and withhold locations in CONST.CENSORED_GEOS that are too small
                 to survive DP noise, before the long/versioning table

Why count space: see docs/README.md "Count-space pipeline". The DP math lives in
`dp_noise.py` (pure, unit tested); this module wires it to the database.
"""

import logging
from pathlib import Path

import polars as pl
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.dp_noise import (
    derive_source_secret,
    noise_long_table,
    raise_on_invalid_measures,
    resolve_dp_config,
)
from dags.common.pipeline.utils.helper_functions import log_rows


def _source_time(file_ts: str) -> str:
    """ISO date from the asset file_ts (YYYYMMDDtHHMMSS) for DP config resolution.

    DP params are keyed by source_time (see CONST.DP_CONFIGS / resolve_dp_config):
    the snapshot's file_ts selects the config that was in effect when it was
    produced, so re-running old snapshots reproduces their original noise.
    """
    return f"{file_ts[:4]}-{file_ts[4:6]}-{file_ts[6:8]}"


@task
def normalize_sleepcycle_table(
    file_ts, load_table_prefix, table_name_normalized, report_ts_nominal, time_window_days, **context
):
    """Pivot the raw county CSV to a long count table, windowed to recent dates.

    Always destroys the destination table. Emits, per (time, geo): one numerator
    COUNT row per present ACTIVE_MEASURES measure (proportion * user_count) plus
    one user_count denominator measure row. Widen CONST.ACTIVE_MEASURES as the
    other measures are validated.

    Adapts to the snapshot's schema: measures whose source column is absent (old
    snapshots predate `pct_cough_10_plus`) are skipped rather than failing the
    ingest, and downstream stages (DP noise, geomap, smooth, postprocess) handle
    an absent measure as a no-op.

    The raw snapshot holds the full source history (the asset step doesn't
    window), so this is where `time_window_days` narrows it -- before the pivot
    triples the row count. Anchored on report_ts_nominal, so replays are
    deterministic; -1 keeps everything.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    raw_table_name = f"{load_table_prefix}_{file_ts}"
    columns = {
        row[0]
        for row in pg_hook.get_records(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s",
            parameters=(CONST.PIPELINE_ID, raw_table_name.lower()),
        )
    }
    for required in (CONST.SAMPLE_SIZE_COLUMN, CONST.DATE_COLUMN_NAME, CONST.GEO_COLUMN_NAME):
        if required not in columns:
            raise ValueError(f"raw table {CONST.PIPELINE_ID}.{raw_table_name} is missing required column {required!r}")
    present = [m for m in CONST.ACTIVE_MEASURES if m in columns]
    for skipped in CONST.ACTIVE_MEASURES:
        if skipped not in present:
            logging.getLogger("sleepcycle.normalize").warning(
                "snapshot %s has no %s column; skipping that measure", raw_table_name, skipped
            )
    if not present:
        raise ValueError(
            f"raw table {CONST.PIPELINE_ID}.{raw_table_name} has none of CONST.ACTIVE_MEASURES {CONST.ACTIVE_MEASURES}"
        )
    pg_hook.run_template(
        sql=Path("include/sql/sleepcycle/normalize_sleepcycle_table.sql"),
        params={
            "source": CONST.PIPELINE_ID,
            "from_table_name": raw_table_name,
            "to_table_name": table_name_normalized,
            "report_ts_nominal": report_ts_nominal,
            # None means unset (an unset param), not "no window" -- fall back to
            # this source's default rather than the global -1.
            "time_window_days": CONST.TIME_WINDOW_DAYS if time_window_days is None else time_window_days,
            "date_column": CONST.DATE_COLUMN_NAME,
            "geo_column": CONST.GEO_COLUMN_NAME,
            "sample_size_column": CONST.SAMPLE_SIZE_COLUMN,
            "measures": present,
            "percentage_measures": list(CONST.PERCENTAGE_MEASURES),
            "denominator_measure": CONST.DENOMINATOR_MEASURE,
        },
        context=context,
    )
    # SUM smoothing needs numerator and denominator present on the same days, or the
    # ratio is biased low. Every row carries every measure, so no missing values suffices.
    (missing,) = pg_hook.get_first(
        f"SELECT count(*) FROM {CONST.PIPELINE_ID}.{table_name_normalized}"
        " WHERE value IS NULL OR value = 'NaN'::double precision"
    )
    if missing:
        raise ValueError(
            f"{CONST.PIPELINE_ID}.{table_name_normalized} has {missing} NULL/NaN measure values;"
            " SUM smoothing requires numerator and denominator present on the same days"
        )
    log_rows(pg_hook, CONST.PIPELINE_ID, f"{load_table_prefix}_{file_ts}", step="raw_loaded")
    log_rows(pg_hook, CONST.PIPELINE_ID, table_name_normalized, step="normalized")


@task
def dp_noise_sleepcycle_table(file_ts, load_table_prefix, **context) -> str:
    """Apply PRF-keyed Laplace noise to the county-level numerator counts.

    Reads the normalized long count table, noises every measure in the DP config
    resolved for this snapshot's source_time (others -- including the user_count
    denominator -- pass through untouched), and writes a `*_noised_*` count table
    that geomapping consumes. The noised value stays a count; we divide back to a
    percent in the final post-processing step.

    Stateless: output = f(normalized rows, secret_key, DP config). The `*_noised_*`
    table is a materialization, not a source of truth -- a lost table rebuilds
    bit-identically from the same inputs, key, and config.

    The noise runs in-database via pgcrypto (dp_noise.py; the secret key
    travels only as a bind parameter). The float-identity contract and design
    are documented in docs/DIFFERENTIAL_PRIVACY.md appendix "The pgcrypto SQL
    implementation".
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    normalized = f"{CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{file_ts}"
    noised_table = f"{load_table_prefix}_noised_{file_ts}"

    config = resolve_dp_config(CONST.DP_CONFIGS, _source_time(file_ts))
    dp_kwargs = dict(
        measure_epsilons=config.measure_epsilons,
        # Only the denominator and any deliberately un-noised measures may ride
        # through un-noised; anything else present hard-fails in the pre-flight
        # raise_on_invalid_measures check below.
        passthrough_measures={CONST.DENOMINATOR_MEASURE} | CONST.UNNOISED_MEASURES,
    )
    noise_sql, params = noise_long_table(
        normalized,
        secret_key=derive_source_secret(f"{CONST.DP_SOURCE_KEY_BASE}-{config.key_epoch}"),
        key_version=config.key_version,
        algo=config.algo,
        **dp_kwargs,
    )

    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            raise_on_invalid_measures(cur, normalized, **dp_kwargs)
            cur.execute(f"DROP TABLE IF EXISTS {CONST.PIPELINE_ID}.{noised_table}")
            cur.execute(f"CREATE TABLE {CONST.PIPELINE_ID}.{noised_table} AS {noise_sql}", params)
        conn.commit()
    finally:
        conn.close()

    log_rows(pg_hook, CONST.PIPELINE_ID, noised_table, step="dp_noised")
    return noised_table


@task(pool="postgres_pool")
def sleepcycle_geomapping(file_ts, load_table_prefix, crosswalk_table_name, **context) -> str:
    """Build the all-geo COUNT table from the long noised county count table.

    Flow: county is the source grain (geo_value is already FIPS), so it goes
    into the all-geo table as a straight extract. Every other geo in CONST.GEOS
    is then a count-like crosswalk SUM of the county counts (rate_like=False ->
    map_count_like.sql), mapped directly from county (the crosswalk carries
    county as a from_type for all of them). Both the numerator and denominator
    measures are summed, and since the population weight is 1 for nested
    county->X, SUM(num) / SUM(denom) downstream is exactly the
    user_count-weighted X-level rate. The DP variance rides as its own
    `<measure>_noise_var` measure row, so this grouped-by-measure SUM adds the
    county variances with no special-casing (independent draws -> variances
    add; see postprocess_to_percent.sql). Each geo's staging output is merged into the all-geo
    table and the staging table truncated for the next iteration (mirrors
    NHSN/NSSP -- one reused staging table, not one physical table per geo), and
    every statement runs in one transaction so the all-geo table is atomic.

    Every geo in CONST.GEOS is computed here, including CENSORED_GEOS -- all
    locations at these geolevels are kept for internal QA but some specific
    locations that are either very small or very noisy post-DP are withheld
    from publication in postprocess_sleepcycle_to_long (see
    postprocess_to_percent.sql).
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    noised = f"{CONST.PIPELINE_ID}.{load_table_prefix}_noised_{file_ts}"
    counts_table = f"{load_table_prefix}_counts_{file_ts}"
    counts = f"{CONST.PIPELINE_ID}.{counts_table}"
    staging_table_name = f"{load_table_prefix}_geomap_staging_{file_ts}"

    statements = [
        f"DROP TABLE IF EXISTS {counts};",
        f"CREATE TABLE {counts} AS SELECT time_value, 'county' AS geo_type, geo_value, measure, value FROM {noised};",
    ]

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
                data_col_to="value",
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

    # The raw post-process self-joins this table three ways (numerator x
    # denominator x noise-var measure). Freshly built, it has no stats, and the
    # rows=1 misestimate turns that third join into a nested loop over seq
    # scans (~1h observed). Same index the smoother puts on the smoothed twin.
    statements.append(f"CREATE INDEX ON {counts} (measure, geo_type, geo_value, time_value);\nANALYZE {counts};")

    pg_hook.run("\n".join(statements))
    log_rows(pg_hook, CONST.PIPELINE_ID, counts_table, step="geomapped")
    return counts_table


@task
def smooth_sleepcycle_counts(file_ts, load_table_prefix, **context) -> str:
    """7-day windowed sum of the all-geo counts (post-processing, no budget).

    Smooths numerator AND denominator counts alike; the ratio of the two
    smoothed counts is computed in post-process and equivalent to the
    denominator-weighted pooled rate. The `<measure>_noise_var` variance rows
    are just more measures here -- SUM-smoothed like the rest and in count units.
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
            "agg": "sum",
            "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
            "min_required": CONST.SMOOTHING_MIN_REQUIRED,
            "index_cols": ["measure", "geo_type", "geo_value", "time_value"],
            "emit_present_count": True,
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, smoothed_table, step="smoothed")
    return smoothed_table


@task
def postprocess_sleepcycle_to_long(file_ts, load_table_prefix, **context):
    """Divide counts back to a percent, clip to [0,100], insert into the long table.

    Runs over the smoothed all-geo counts, emitting the `<signal>_7dav` signal.
    The template also supports a raw-signal pass (signal_suffix=''), currently
    unused since `sources` below lists only the smoothed table. This is the
    only place numerator and denominator are paired and the only non-linear step.
    Also emits the Wilson score confidence interval with the propagated DP noise
    variance folded in (the math and propagation chain are documented in
    postprocess_to_percent.sql).

    This is also the publication boundary for geo-censoring and full-indicator censoring.
    CONST.CENSORED_GEOS (state and sub-state geotypes) are computed upstream for
    internal QA, but only some of their locations are published: CONST.UNCENSORED_GEOS
    plus the locations on KEEP_GEOS_LIST reach the long/versioning table.

    We are currently only reporting 7dav smoothed indicators. Daily data
    is required for DP noising, so we carry it through to nearly the end of the pipeline.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    # Publication-boundary guard: every published numerator must be either
    # DP-configured for this snapshot or explicitly on the UNNOISED_MEASURES
    # allowlist. A numerator that is neither is an omission -> fail loud, mirroring
    # noise_long_table, so an un-noised release can't ship silently.
    config = resolve_dp_config(CONST.DP_CONFIGS, _source_time(file_ts))
    for num in CONST.MEASURE_DENOMINATORS:
        if num not in config.measure_epsilons and num not in CONST.UNNOISED_MEASURES:
            raise ValueError(
                f"numerator {num!r} has no DP config epsilon and is not in "
                f"CONST.UNNOISED_MEASURES; add an epsilon to DP_CONFIGS or list it "
                f"explicitly as un-noised"
            )
    long_table = f"{load_table_prefix}_{CONST.LONG_TABLE_NAME}_{file_ts}"
    sources = [
        (f"{load_table_prefix}_counts_smoothed_{file_ts}", CONST.SMOOTHED_SUFFIX),
    ]
    keep_geos_df = pl.read_csv(CONST.KEEP_GEOS_LIST_PATH, schema_overrides={"geo_value": pl.Utf8})[
        ["geo_type", "geo_value"]
    ]
    keep_geos_tuples = [tuple(x) for x in keep_geos_df.iter_rows()]
    for from_table, signal_suffix in sources:
        pg_hook.run_template(
            sql=Path("include/sql/sleepcycle/postprocess_to_percent.sql"),
            params={
                "source": CONST.PIPELINE_ID,
                "long_table_name": long_table,
                "from_table_name": from_table,
                "signal_suffix": signal_suffix,
                "measure_denominators": CONST.MEASURE_DENOMINATORS,
                "keep_geos": tuple(CONST.UNCENSORED_GEOS),
                "keep_specific_locations": keep_geos_tuples,
            },
            context=context,
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, long_table, step=f"long_after{signal_suffix or '_raw'}")
