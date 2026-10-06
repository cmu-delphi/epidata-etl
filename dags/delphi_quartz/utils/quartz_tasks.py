"""Geomapping and signal-computation sub-tasks for the shared quartz pipeline.

Split out of the DAG file because the geomap/signal loops (4 geo levels x 7
age groups) are easiest to read as plain Python control flow around a handful
of SQL templates, matching how `nhsn_geomapping`/pophive's geomapping tasks
are structured. Shared by both assays (covid/flu) -- `insert_all_signals`
takes `signal_prefix` so the same task produces `covid_ag_*` or `flu_ag_*`
signals depending on which one triggered this run.
"""

from pathlib import Path

import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_quartz.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.operators.geomap_operator import run_geomap
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("quartz_tasks")

_POOL_WINDOW_DAYS = CONST.POOL_DAYS - 1  # "N PRECEDING" for an inclusive POOL_DAYS-row window.


@task(pool="postgres_pool")
def geomap_all_levels(agg_table_name: str, geo_table_names: dict, crosswalk_table_name: str, **context):
    """Map the per-zip counts table to every geo level in one pass per level.

    Both count columns (num_tests, num_positive) are mapped in a single
    run_geomap call per geo level -- population-weighted sums, zero-filled for
    missing geos (rate_like=False, missing_fill_ave=False; see
    include/sql/common/geomap/map_count_like.sql). `age_group` rides along as
    an extra group_by column (like nickel) rather than a wide-column
    suffix, so a zip's counts only ever get summed within their own age group.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    for geo_res in CONST.GEO_LEVELS:
        run_geomap(
            pg_hook=pg_hook,
            context=context,
            source=CONST.PIPELINE_ID,
            rate_like=False,
            missing_fill_ave=False,
            from_table_name=agg_table_name,
            to_table_name=geo_table_names[geo_res],
            from_code="zip",
            to_code=geo_res,
            data_col=CONST.COUNT_COLUMNS,
            data_col_to=CONST.COUNT_COLUMNS,
            group_by_cols=["time_value", "age_group"],
            crosswalk_table_name=crosswalk_table_name,
        )
        log_rows(pg_hook, CONST.PIPELINE_ID, geo_table_names[geo_res], step=f"geomapped_{geo_res}")


@task(pool="postgres_pool")
def insert_all_signals(
    geo_table_names: dict,
    long_table_name: str,
    crosswalk_table_name: str,
    signal_prefix: str,
    today_date: str,
    **context,
):
    """Insert raw + smoothed signals for every geo_res.

    One call per geo_res now covers every age_group at once (age_group is a
    row-level column throughout, not a signal-name suffix, so the SQL itself
    handles all 7 age groups via GROUP BY/PARTITION BY) -- previously this
    looped per (geo_res, age_group), running each template 7x as often.

    The smoothed signal needs to read back trailing history from
    `quartz_versioned.main`'s own open rows (not the `main_latest` matview --
    see INDICATOR_ANALYSIS_SUMMARY.md's "why read from main, not main_latest"
    note); on a brand-new install that table doesn't exist yet (versioning
    creates it later in *this same* pipeline run), so smoothed signals are
    simply skipped for that first run -- there's no real 7-day window to
    compute yet regardless. `signal_prefix` ("covid_ag" / "flu_ag") picks
    which assay's signals this run inserts.

    `today_date`: `geo_table_names` can now span more than one time_value in
    one run (raw_records accumulation folds a whole drop's affected dates
    into aggregate_by_zip.sql -- see quartz_pipeline.py's get_affected_dates),
    but the smoothed signal is NOT yet safe to compute for more than one date
    per run: its history window is anchored to MIN(today_counts.time_value)
    (a pre-existing, separately-flagged issue -- see
    docs/raw_accumulation_proposal.md), which breaks if today_counts spans
    several disjoint dates at once. So insert_raw_signal.sql gets every
    affected date (that's the actual accumulation fix), while the smoothed
    templates get an explicit `today_date` filter restricting them to just
    this run's own most-recent date, same as before this change -- older
    affected dates get their raw counts corrected but not yet a re-smoothed
    value; re-triggering smoothing for those is deliberately deferred (see
    the proposal doc's open scope question).
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    # Each template below commits on its own; empty the table so a retry
    # does not collide with rows from a failed earlier attempt.
    pg_hook.run(f"TRUNCATE {CONST.PIPELINE_ID}.{long_table_name}")
    versioned_table_exists = (
        pg_hook.get_first(f"SELECT to_regclass('{CONST.PIPELINE_ID}_versioned.main')")[0] is not None
    )
    if not versioned_table_exists:
        logger.info(f"{CONST.PIPELINE_ID}_versioned.main does not exist yet; skipping smoothed signals this run.")

    tests_signal = CONST.signal_name(signal_prefix, "num_tests")
    positive_signal = CONST.signal_name(signal_prefix, "num_positive")

    for geo_res in CONST.GEO_LEVELS:
        pg_hook.run_template(
            sql=Path("include/sql/quartz/insert_raw_signal.sql"),
            params={
                "pipeline_id": CONST.PIPELINE_ID,
                "long_table_name": long_table_name,
                "from_table_name": geo_table_names[geo_res],
                "geo_res": geo_res,
                "tests_signal": tests_signal,
                "positive_signal": positive_signal,
                "pct_signal": CONST.signal_name(signal_prefix, "raw_pct_positive"),
                "min_obs": CONST.MIN_OBS,
            },
            context=context,
        )

        if not versioned_table_exists:
            continue

        smoothed_params = {
            "pipeline_id": CONST.PIPELINE_ID,
            "long_table_name": long_table_name,
            "tests_signal": tests_signal,
            "positive_signal": positive_signal,
            "smoothed_signal": CONST.signal_name(signal_prefix, "smoothed_pct_positive"),
            "min_obs": CONST.MIN_OBS,
            "pool_window_days": _POOL_WINDOW_DAYS,
            "today_date": today_date,
        }
        if geo_res in CONST.BORROWING_GEO_LEVELS:
            pg_hook.run_template(
                sql=Path("include/sql/quartz/insert_smoothed_signal_county.sql"),
                params={
                    **smoothed_params,
                    "from_table_name": geo_table_names["county"],
                    "state_staging_table": geo_table_names["state"],
                    "crosswalk_table_name": crosswalk_table_name,
                },
                context=context,
            )
        else:
            pg_hook.run_template(
                sql=Path("include/sql/quartz/insert_smoothed_signal.sql"),
                params={
                    **smoothed_params,
                    "from_table_name": geo_table_names[geo_res],
                    "geo_res": geo_res,
                },
                context=context,
            )

    log_rows(pg_hook, CONST.PIPELINE_ID, long_table_name, step="long_total")
