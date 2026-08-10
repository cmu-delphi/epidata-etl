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
    smooth       7-day windowed mean of the counts (in addition to the raw counts);
                 the shared smoother drops each series' leading partial-window days
                 itself, so the smoothed signal starts CONST.SMOOTHING_WINDOW_DAYS - 1
                 days later than the raw one
    post-process divide numerator/denominator back to a percent, clip [0,100],
                 and drop some locations from CONST.CENSORED_GEOS (small enough to potentially
                 extremely noise after DP noising process) before the long/versioning table

Counts are additive, so geo-agg and smoothing are exact linear sums that commute;
the DP noise lands on the numerator (the thing with L1 sensitivity); and the one
non-linear step (clip) happens last where it can't bias an aggregate. County->X
aggregation of already-noised counts is post-processing -- it spends no extra
privacy budget and averages the noise down. The DP math lives in `dp_noise.py`
(pure, unit tested); this module wires it to the database.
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
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s",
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
        raise ValueError(f"raw table {CONST.PIPELINE_ID}.{raw_table_name} has none of CONST.ACTIVE_MEASURES {CONST.ACTIVE_MEASURES}")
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
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    normalized = f"{CONST.PIPELINE_ID}.{load_table_prefix}_normalized_{file_ts}"
    noised_table = f"{load_table_prefix}_noised_{file_ts}"

    # Context manager so the connection (and the AccessShareLock its open
    # transaction holds on `normalized`) is released rather than leaked --
    # that lock would otherwise linger until GC. A leak here once deadlocked
    # nickel's equivalent task, back when it swapped a table in place over
    # the one it had just read; nickel has since moved to a fresh table
    # per stage, but the context manager is worth keeping regardless.
    with pg_hook.get_sqlalchemy_engine().connect() as conn:
        df = pl.read_database(
            f"SELECT time_value, geo_value, measure, value FROM {normalized}",
            connection=conn,
        )

    config = resolve_dp_config(CONST.DP_CONFIGS, _source_time(file_ts))
    out = noise_long_table(
        df,
        secret_key=derive_source_secret(f"{CONST.DP_SOURCE_KEY_BASE}-{config.key_epoch}"),
        measure_epsilons=config.measure_epsilons,
        # Only the denominator and any deliberately un-noised measures may ride
        # through un-noised; anything else present hard-fails in noise_long_table.
        passthrough_measures={CONST.DENOMINATOR_MEASURE} | CONST.UNNOISED_MEASURES,
        key_version=config.key_version,
        algo=config.algo,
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
            # Count-space Laplace variance per row (2*b^2 for noised measures,
            # 0.0 for passthrough). Propagated through geomap (SUM) and smoothing
            # (mean) into the Wilson CI; see postprocess_to_percent.sql.
            "noise_var": "double precision",
        },
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, noised_table, step="dp_noised")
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

    Every geo in CONST.GEOS is computed here, including CENSORED_GEOS -- all locations
    at these geolevels are kept for internal QA but some specific locations that
    are either very small or very noisy post-DP are withheld from publication in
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
        # noise_var rides along (per-county count-space Laplace variance) so the
        # crosswalk SUM below can propagate it (independent draws -> variances add).
        f"CREATE TABLE {counts} AS SELECT time_value, 'county' AS geo_type, geo_value, measure, value, noise_var FROM {noised};",
    ]

    # Every other geo: count-like crosswalk SUM (rate_like=False -> map_count_like.sql).
    # value AND noise_var are both summed by the same count-like path: county->X is
    # nested (crosswalk weight 1), so SUM(noise_var) is exactly the sum of the county
    # variances -- the true noise variance of the summed numerator (variances add).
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
                data_col=["value", "noise_var"],
                data_col_to=["value", "noise_var"],
                group_by_cols=["time_value", "measure"],
                crosswalk_table_name=crosswalk_table_name,
                from_geo_col="geo_value",
                return_sql=True,
            )
        )
        statements.append(
            f"INSERT INTO {counts} (time_value, geo_type, geo_value, measure, value, noise_var)\n"
            f"SELECT time_value, '{geo}', geo_value, measure, value, noise_var\n"
            f"FROM {CONST.PIPELINE_ID}.{staging_table_name};\n"
            f"TRUNCATE TABLE {CONST.PIPELINE_ID}.{staging_table_name};"
        )

    pg_hook.run("\n".join(statements))
    log_rows(pg_hook, CONST.PIPELINE_ID, counts_table, step="geomapped")
    return counts_table


@task
def smooth_sleepcycle_counts(file_ts, load_table_prefix, **context) -> str:
    """7-day windowed mean of the all-geo counts (post-processing, no budget).

    Smooths numerator AND denominator counts alike; the ratio of the two
    smoothed counts is computed in post-process and equivalent to the
    denominator-weighted pooled rate.

    noise_var is smoothed alongside value, but as the variance of a MEAN over the
    m present days: sum(noise_var)/m^2 (not the plain window mean). m is the same
    present-days count that gates the value (min_required), so the propagated
    variance matches the smoothed numerator the CI is built on.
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
            "window_periods": CONST.SMOOTHING_WINDOW_DAYS,
            "min_required": CONST.SMOOTHING_MIN_REQUIRED,
            "index_cols": ["measure", "geo_type", "geo_value", "time_value"],
            # Propagate the noise variance as var-of-a-mean: sum(noise_var)/m^2.
            "noise_var_col": "noise_var",
        },
        context=context,
    )
    log_rows(pg_hook, CONST.PIPELINE_ID, smoothed_table, step="smoothed")
    return smoothed_table


@task
def postprocess_sleepcycle_to_long(file_ts, load_table_prefix, **context):
    """Divide counts back to a percent, clip to [0,100], insert into the long table.

    Runs once over the raw all-geo counts and once over the smoothed counts,
    emitting the raw signal and the `<signal>_7dav` smoothed signal. This is the
    only place numerator and denominator are paired and the only non-linear step.
    Also emits the Wilson score confidence interval (ci_lower, ci_upper) with the
    DP noise variance folded in. The variance is now PROPAGATED: it rides on the
    counts table as `noise_var` (per-row count-space variance, summed across
    geo-agg and averaged across smoothing) and the SQL folds `noise_var / n^2`
    into Wilson -- so un-noised measures (noise_var 0) get the plain Wilson
    interval automatically, with no scale plumbed in from here.

    This is also the publication boundary: CONST.CENSORED_GEOS (county and msa 
    -- small enough to be potentially very perturbed by DP noising) are computed upstream
    for internal QA but not all component locations are published. Only 
    CONST.UNCENSORED_GEOS + allowed locations from the KEEP_GEOS_LIST reach the 
    long/versioning table.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    # Publication-boundary guard (kept even though the CI now reads noise_var off
    # the table rather than a scale from here): every published numerator must be
    # either DP-configured for this snapshot or explicitly on the UNNOISED_MEASURES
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
        (f"{load_table_prefix}_counts_{file_ts}", ""),
        (f"{load_table_prefix}_counts_smoothed_{file_ts}", CONST.SMOOTHED_SUFFIX),
    ]
    # Get pairs of geo_type, geo_value to keep
    specific_geos_df = pl.read_csv(CONST.KEEP_GEOS_LIST_PATH, schema_overrides={"geo_value": pl.Utf8})[["geo_type", "geo_value"]]
    specific_geos_tuples = [tuple(x) for x in specific_geos_df.iter_rows()]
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
                "keep_specific_locations": specific_geos_tuples,
            },
            context=context,
        )
        # Cumulative: postprocess appends both the raw and _7dav signals into the
        # same long table, so the second line is the total handed to versioning.
        log_rows(pg_hook, CONST.PIPELINE_ID, long_table, step=f"long_after{signal_suffix or '_raw'}")
