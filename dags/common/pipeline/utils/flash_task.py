"""Airflow task that scores one pipeline's versioned table with flash.

`flash.py` holds the algorithm; this module does the Postgres I/O.
See docs/FLASH.md.
"""

from __future__ import annotations

import uuid
from pathlib import Path

import polars as pl
import structlog
from airflow.sdk import task
from airflow.sdk.exceptions import AirflowSkipException
from jinja2 import Template

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.pipeline.utils.datadog_metrics import timed
from dags.common.pipeline.utils.flash import (
    MISSING_POPULATION,
    FlashSource,
    build_geo_avg,
    build_signal_counts,
    compute_stream_diffs,
    fold_extra_keys,
    rank_and_filter,
    score_against_groups,
    trim_to_common_frontier,
)

logger = structlog.get_logger("flash_task")

_SQL_DIR = Path(GLOBAL_CONST.BASE_SQL_PATH) / "common" / "flash"

SCORES_TABLE = "flash_scores"
GEO_AVG_TABLE = "flash_geo_avg"
SIGNAL_COUNTS_TABLE = "flash_signal_counts"

STREAM_KEY_COLS = ["signal", "geo_type", "geo_value"]
GEO_AVG_COLUMN_TYPES = {"geo_type": "TEXT", "geo_value": "TEXT", "average_score": "DOUBLE PRECISION"}
SIGNAL_COUNTS_COLUMN_TYPES = {"signal": "TEXT", "count": "BIGINT"}


def scores_column_types(source: FlashSource) -> dict[str, str]:
    """Column types of `{pipeline_id}.flash_scores`. The dashboard reads this layout."""
    return {
        "signal": "TEXT",
        "geo_type": "TEXT",
        "geo_value": "TEXT",
        **dict.fromkeys(source.extra_key_cols, "TEXT"),
        "time_value": "DATE",
        "window_days": "INT",
        "value": "DOUBLE PRECISION",
        "score": "DOUBLE PRECISION",
        "reviewed": "INT",
        "rank": "INT",
    }


def make_flash_task(source: FlashSource):
    """Return the flash task for a pipeline. Wire it after versioning ingest."""

    @task(task_id="flash_scoring", pool="postgres_pool")
    def flash_scoring(crosswalk_table_name: str, versioning_config: dict) -> None:
        # A backfill turns this flag off so that downstream work does not run
        # once per historical file. The same reason applies here.
        if not versioning_config.get("emit_versioned_asset", True):
            raise AirflowSkipException("Backfill run; flash scores the newest data only")
        pg_hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        with timed(f"{source.pipeline_id}.flash.duration_seconds", source.pipeline_id):
            score_source(pg_hook, source, crosswalk_table_name)

    return flash_scoring


def _render(sql_file: str, params: dict) -> str:
    return Template((_SQL_DIR / sql_file).read_text()).render(params=params)


def _query(pg_hook: PostgresHookDelphi, sql_file: str, params: dict) -> pl.DataFrame:
    return pg_hook.get_df(_render(sql_file, params), df_type="polars")


def _sibling_groups(
    pg_hook: PostgresHookDelphi, source: FlashSource, crosswalk_table_name: str, raw: pl.DataFrame
) -> pl.DataFrame:
    """One row per scored geo: geo_type, geo_value, sibling_group."""
    frames = []
    parent_pairs = [(geo_type, parent) for geo_type, parent in source.sibling_parents.items() if parent is not None]
    if parent_pairs:
        frames.append(
            _query(
                pg_hook,
                "sibling_groups.sql",
                {"crosswalk_table_name": crosswalk_table_name, "sibling_parents": parent_pairs},
            )
        )
    own_group_types = [geo_type for geo_type, parent in source.sibling_parents.items() if parent is None]
    if own_group_types:
        frames.append(
            raw.filter(pl.col("geo_type").is_in(own_group_types))
            .select("geo_type", "geo_value")
            .unique()
            .with_columns(pl.concat_str(["geo_type", "geo_value"], separator=":").alias("sibling_group"))
        )
    return pl.concat(frames)


def score_source(pg_hook: PostgresHookDelphi, source: FlashSource, crosswalk_table_name: str) -> None:
    """Score a pipeline's current data and replace its three flash tables.

    Writes `{pipeline_id}.flash_scores`, `flash_geo_avg` and
    `flash_signal_counts`.
    """
    config = source.config
    schema = source.pipeline_id
    geo_types = list(source.sibling_parents)

    if not pg_hook.get_first(f"SELECT to_regclass('{schema}_versioned.main')")[0]:
        logger.warning("flash: no versioned table yet, skipping", pipeline=schema)
        return
    raw = _query(
        pg_hook,
        "current_values.sql",
        {
            "pipeline_id": schema,
            "extra_key_cols": list(source.extra_key_cols),
            "geo_types": geo_types,
            "excluded_fill_methods": list(source.excluded_fill_methods),
            "history_days": config.history_days,
        },
    )
    if raw.is_empty():
        logger.warning("flash: no data to score, skipping", pipeline=schema)
        return
    raw = raw.with_columns(pl.col("time_value").cast(pl.Date), pl.col("value").cast(pl.Float64))
    raw = fold_extra_keys(raw, extra_key_cols=source.extra_key_cols)
    raw = trim_to_common_frontier(
        raw, key_cols=STREAM_KEY_COLS, peer_cols=["signal", "geo_type"], time_col="time_value"
    )
    latest_date = raw.get_column("time_value").max()
    logger.info("flash: loaded current values", pipeline=schema, rows=raw.height, latest_date=str(latest_date))

    siblings = _sibling_groups(pg_hook, source, crosswalk_table_name, raw)
    population = _query(
        pg_hook, "population.sql", {"crosswalk_table_name": crosswalk_table_name, "geo_types": geo_types}
    ).with_columns(pl.col("population").cast(pl.Float64))

    diffs = compute_stream_diffs(
        raw.join(population, on=["geo_type", "geo_value"], how="left").with_columns(
            # log(population) scales a diff; a population below 2 would zero or invert it.
            pl.col("population").fill_null(MISSING_POPULATION).clip(lower_bound=MISSING_POPULATION)
        ),
        key_cols=STREAM_KEY_COLS,
        time_col="time_value",
        value_col="value",
        windows=config.windows,
        step_days=config.step_days,
        weight_col="population",
    )
    scored = score_against_groups(
        diffs,
        siblings,
        key_cols=STREAM_KEY_COLS,
        scoring_days=config.scoring_days,
    )
    del diffs
    # The scores only carry the stream key; put the value and extra keys back.
    scored = scored.join(
        raw.select(*STREAM_KEY_COLS, "time_value", *source.extra_key_cols, "value"),
        on=[*STREAM_KEY_COLS, "time_value"],
        how="left",
    )
    ranked = rank_and_filter(scored, stream_key_cols=STREAM_KEY_COLS, config=config)
    logger.info("flash: scored", pipeline=schema, scored_rows=scored.height, ranked_rows=ranked.height)

    column_types = scores_column_types(source)
    outputs = [
        (SCORES_TABLE, ranked.select(list(column_types)), column_types),
        (GEO_AVG_TABLE, build_geo_avg(ranked), GEO_AVG_COLUMN_TYPES),
        (SIGNAL_COUNTS_TABLE, build_signal_counts(ranked), SIGNAL_COUNTS_COLUMN_TYPES),
    ]
    # Concurrent runs of one pipeline must not share staging tables.
    run_token = uuid.uuid4().hex[:8]
    staging_names = [(f"{table}_{run_token}", table) for table, _, _ in outputs]
    try:
        for (staging_table, _), (_, frame, types) in zip(staging_names, outputs, strict=True):
            pg_hook.write_polars_df_to_postgres(
                frame, f"{schema}.{staging_table}", schema_types=types, mode="drop-create"
            )
        pg_hook.run(_render("swap_tables.sql", {"schema": schema, "tables": staging_names}))
    finally:
        pg_hook.run(_render("drop_staging_tables.sql", {"schema": schema, "tables": staging_names}))
