"""Wires the generic flash anomaly-detection util (dags.common.pipeline.utils.flash)
into pophive -- flash's reference integration (see docs/FLASH.md).

Mirrors the dp_noise wiring pattern (`dp_noise_sleepcycle_table`/
`dp_noise_nickel_table`): all the math lives in the shared, DB-free
`flash.py`; this module just resolves table names, does the Postgres I/O,
and knows pophive's own schema (its extra `age_group` key, its geo hierarchy,
its fill_method variants).
"""

from __future__ import annotations

import datetime as dt

import polars as pl
import structlog
from airflow.sdk import task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_pophive.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.utils.datadog_metrics import timed
from dags.common.pipeline.utils.flash import (
    FlashConfig,
    build_geo_avg,
    build_signal_counts,
    compute_stream_diffs,
    fold_extra_keys,
    population_sql,
    rank_and_filter,
    score_against_groups,
    sibling_groups_sql,
)
from dags.common.pipeline.utils.helper_functions import log_rows

logger = structlog.get_logger("flash_tasks")

# One stream = one (signal [age_group folded in], geo_type, geo_value)
# combination. geo_value alone (not geo_type/signal) is what "insurance"
# sampling and the geo<->population/sibling joins key on.
STREAM_KEY_COLS = ["signal", "geo_type", "geo_value"]
GEO_KEY_COLS = ["geo_type", "geo_value"]


def _fetch_sql(pg_hook: PostgresHookDelphi, sql: str, params: dict) -> pl.DataFrame:
    """Execute a flash.py (sql, params) builder via a raw cursor.

    `PostgresHookDelphi.get_df(..., parameters=...)` routes named `%()s`
    parameters through polars' generic DBAPI executor, which decides
    positional-vs-keyword unpacking by introspecting the cursor's `execute`
    signature -- psycopg2's `execute` is a C method that doesn't introspect
    cleanly, so a multi-key params dict doesn't reliably round-trip that
    path. A raw `cursor.execute(sql, params)` is the same pattern
    `dp_noise.py`'s callers already use and is unambiguous.
    """
    conn = pg_hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            columns = [d[0] for d in cur.description]
    finally:
        conn.close()
    return pl.DataFrame(rows, schema=columns, orient="row")


@task(pool="postgres_pool")
def flash_score_pophive_table(crosswalk_table_name: str, **context) -> None:  # noqa: ARG001
    """Score every pophive (signal, age_group, geo) stream for anomalies.

    Reads the last `CONST.FLASH_HISTORY_DAYS` of pophive's published data
    from `pophive_versioned.main_latest` -- the same "current state" table
    any other consumer reads, populated once versioning has run for this
    file -- scores it with the generic flash util, and writes three tables
    under the `pophive` schema:
    - `flash_scores`: one row per (stream, window, day) kept by
      `flash.rank_and_filter` (ranked/thresholded/backfilled/canary-spliced).
    - `flash_geo_avg`: average score per geo, for a map-coloring view.
    - `flash_signal_counts`: count of scored rows per signal.

    All three are fully rebuilt each run (DROP + CREATE) -- carry-forward of
    signals not recomputed this run still works because `rank_and_filter`
    reads the previous run's `flash_scores` before it's dropped.

    `age_group` is pophive's one extra key beyond what flash natively
    expects; it's folded into the signal identity via `flash.fold_extra_keys`
    before anything else, so the rest of the algorithm never needs to know
    it exists.
    """
    pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    config = FlashConfig(backfill_geo_types=CONST.FLASH_BACKFILL_GEO_TYPES)

    with timed("pophive.flash.duration_seconds", CONST.PIPELINE_ID):
        # make_versioning_tasks's "after" (versioning_ingest) does NOT wait
        # for its own matview refresh -- refresh_latest_task runs off of
        # versioning_ingest in parallel with dequeue/rebuild, and isn't
        # exposed in the {"before", "after"} dict callers wire against (see
        # dags/common/pipeline/task_groups/versioning.py:237-247,287). A
        # brand-new main_latest is created `WITH NO DATA` (initialize.sql),
        # so a task wired right after "after" can race ahead of the refresh
        # and hit "materialized view ... has not been populated". Rather than
        # depend on DAG-graph timing (or on `build_metadata_tables`, which
        # gates the *other* refresh task off entirely), flash refreshes the
        # matview itself before reading it.
        pg_hook.run(f"REFRESH MATERIALIZED VIEW {CONST.PIPELINE_ID}_versioned.main_latest")

        # Anchor every cutoff on the data's own latest date, not wall-clock
        # `today()` -- pophive's reporting lag (weekly source + processing)
        # regularly runs several weeks behind real-world today, so a
        # today()-relative "last 14 days" scoring window can end up entirely
        # after the newest row that exists, silently scoring nothing.
        latest_date = pg_hook.get_first(f"SELECT MAX(time_value) FROM {CONST.PIPELINE_ID}_versioned.main_latest")[0]
        if latest_date is None:
            logger.warning("flash: pophive_versioned.main_latest is empty, skipping")
            return
        history_cutoff = latest_date - dt.timedelta(days=CONST.FLASH_HISTORY_DAYS)
        excluded_fill_methods = ", ".join(f"'{m}'" for m in CONST.FLASH_EXCLUDED_FILL_METHODS)
        raw = pg_hook.get_df(
            f"""
            SELECT signal, geo_type, geo_value, age_group, time_value, value
            FROM {CONST.PIPELINE_ID}_versioned.main_latest
            WHERE time_value >= '{history_cutoff.isoformat()}'
              AND fill_method NOT IN ({excluded_fill_methods})
            """,
            df_type="polars",
        )
        if raw.is_empty():
            logger.warning("flash: no pophive data in the lookback window, skipping", cutoff=str(history_cutoff))
            return
        raw = raw.with_columns(pl.col("time_value").cast(pl.Date))
        raw = fold_extra_keys(raw, signal_col="signal", extra_key_cols=CONST.FLASH_EXTRA_KEY_COLS)

        geo_types = raw.get_column("geo_type").unique().to_list()
        sib_sql, sib_params = sibling_groups_sql(crosswalk_table_name, CONST.FLASH_SIBLING_PARENTS)
        siblings = _fetch_sql(pg_hook, sib_sql, sib_params)
        pop_sql, pop_params = population_sql(crosswalk_table_name, geo_types)
        population = _fetch_sql(pg_hook, pop_sql, pop_params)

        # fill_null(1.0): a geo missing from the crosswalk's population table
        # (shouldn't happen, but the crosswalk isn't flash's to guarantee)
        # degrades to an unweighted (log(1) == 0) confidence term rather than
        # nulling out every diff for that stream.
        diffs = compute_stream_diffs(
            raw.join(population, on=GEO_KEY_COLS, how="left").with_columns(pl.col("population").fill_null(1.0)),
            key_cols=STREAM_KEY_COLS,
            time_col="time_value",
            value_col="value",
            weight_col="population",
        )
        scoring_cutoff = latest_date - dt.timedelta(days=config.scoring_days)
        scored = score_against_groups(
            diffs,
            siblings,
            key_cols=STREAM_KEY_COLS,
            geo_key_cols=GEO_KEY_COLS,
            time_col="time_value",
            scoring_cutoff=scoring_cutoff,
        )
        # Attach the raw value and pophive's own age_group column back for
        # output -- score_against_groups only ever sees diffs, not the
        # original measurements or passthrough metadata.
        scored = scored.join(
            raw.select(*STREAM_KEY_COLS, "time_value", "age_group", "value").unique(
                subset=[*STREAM_KEY_COLS, "time_value"]
            ),
            on=[*STREAM_KEY_COLS, "time_value"],
            how="left",
        )

        previous_run_df = None
        if pg_hook.get_first(f"SELECT to_regclass('{CONST.PIPELINE_ID}.{CONST.FLASH_SCORES_TABLE}')")[0]:
            previous_run_df = pg_hook.get_df(
                f"SELECT * FROM {CONST.PIPELINE_ID}.{CONST.FLASH_SCORES_TABLE}", df_type="polars"
            )

        final = rank_and_filter(
            scored,
            previous_run_df,
            stream_key_cols=STREAM_KEY_COLS,
            signal_col="signal",
            geo_type_col="geo_type",
            time_col="time_value",
            config=config,
        )
        geo_avg = build_geo_avg(final, geo_type_col="geo_type", geo_value_col="geo_value")
        signal_counts = build_signal_counts(final, signal_col="signal")

        pg_hook.write_polars_df_to_postgres(
            final,
            f"{CONST.PIPELINE_ID}.{CONST.FLASH_SCORES_TABLE}",
            schema_types=CONST.FLASH_SCORES_COLUMN_TYPES,
            mode="drop-create",
        )
        pg_hook.write_polars_df_to_postgres(
            geo_avg,
            f"{CONST.PIPELINE_ID}.{CONST.FLASH_GEO_AVG_TABLE}",
            schema_types=CONST.FLASH_GEO_AVG_COLUMN_TYPES,
            mode="drop-create",
        )
        pg_hook.write_polars_df_to_postgres(
            signal_counts,
            f"{CONST.PIPELINE_ID}.{CONST.FLASH_SIGNAL_COUNTS_TABLE}",
            schema_types=CONST.FLASH_SIGNAL_COUNTS_COLUMN_TYPES,
            mode="drop-create",
        )

    for table_name in (CONST.FLASH_SCORES_TABLE, CONST.FLASH_GEO_AVG_TABLE, CONST.FLASH_SIGNAL_COUNTS_TABLE):
        log_rows(pg_hook, CONST.PIPELINE_ID, table_name, step="flash")
