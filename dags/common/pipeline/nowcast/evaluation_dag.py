"""Factory for the nowcast model-evaluation DAG."""

import json
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Param, task

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.utils.nowcast_container import DOW_TO_INT


# Mirrors the --probs default in nowcast/run_nowcast.R, which merges them into
# the params that determine an artifact ID; needed to match registry rows.
DEFAULT_PROBS = [0.05, 0.10, 0.20, 0.50, 0.80, 0.90, 0.95]

# Airflow caps dynamic task mapping at max_map_length (default 1024). A wide
# backfill (many signals x report dates) can exceed that, so the run grid is
# batched into at most this many mapped tasks; each task runs its batch's
# containers serially. Grids at or under this size get one (config, date) pair
# per task, preserving full fan-out.
MAX_RUN_NOWCAST_TASKS = 1024


def _resolve_artifact_id(hook, config: dict, base_params: dict) -> str | None:
    """Return the registry artifact ID for *config*, or None if unregistered.

    Matched by exact jsonb equality on the model params merged with *base_params*
    — the probs/preferred_dow/temporal_resol that run_nowcast.R folds into
    model_args before hashing the artifact ID.
    """
    registry_params = json.dumps({**config["params"], **base_params})
    row = hook.get_first(
        "SELECT artifact_id FROM nowcast_registry.model_artifacts"
        " WHERE nowcaster = %s AND signal = %s AND params = %s::jsonb LIMIT 1",
        parameters=(config["model"], config["signal"], registry_params),
    )
    return row[0] if row else None


def _annotate_artifact_ids(hook, configs: list[dict], base_params: dict) -> list[dict]:
    """Return each config in *configs* with its registry ``artifact_id`` attached."""
    return [{**config, "artifact_id": _resolve_artifact_id(hook, config, base_params)} for config in configs]


def _expand_configs(configs: list[dict]) -> list[dict]:
    """Expand configs with list signals into one config per signal."""
    expanded = []
    for cfg in configs:
        if isinstance(cfg["signal"], list):
            for sig in cfg["signal"]:
                expanded.append({**cfg, "signal": sig})
        else:
            expanded.append(cfg)
    return expanded


def make_nowcast_evaluation_dag(
    pipeline_id: str,
    eval_configs: list[dict],
    date_query: str,
    notebook_path: str,
    versioned_table: str,
    preferred_dow: str,
    lookback_days: int,
    geo_types: list[str] | None = None,
    exclude_geos: list[tuple[str, str]] | None = None,
    extra_tags: list[str] | None = None,
    versioning_notes: str | None = None,
    cross_model_notes: str | None = None,
    per_model_notes: str | None = None,
    eval_dag_name: str | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast_evaluation`` DAG object.

    Manually triggered with ``start_date``/``end_date`` params.  Runs every
    config in *eval_configs* for every report date returned by *date_query*
    (same contract as the backfill DAG's query), skipping (config, date) pairs
    whose predictions already exist.  Once all runs finish it scores predictions
    against truth from ``{pipeline_id}_versioned.{versioned_table}``
    (latest-version values, target dates snapped to the *preferred_dow* anchor),
    then renders the
    marimo notebook at *notebook_path* to HTML and uploads it to S3.

    A null (as-of snapshot) nowcast is also scored; ``rel_wis`` in model
    score tables is the model WIS divided by the null WIS.

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    eval_configs = _expand_configs(eval_configs)
    _geo_types = geo_types if geo_types is not None else ["state"]
    tags = [GLOBAL_CONST.TAG_BACKFILL, pipeline_id] + (extra_tags or [])
    nowcasts_schema = f"{pipeline_id}_nowcasts"
    versioned_schema = f"{pipeline_id}_versioned"
    eval_signals = list({cfg["signal"] for cfg in eval_configs})
    # Weekly anchor day of week (0=Sun..6=Sat). Truth, the null nowcast, and the
    # as-of snapshot all snap target dates back to it, matching the anchor the
    # models stamp their predictions with (see run_delphirf's preferred_dow).
    dow_int = DOW_TO_INT[preferred_dow]

    # Non-model-param args run_nowcast.R folds into model_args before hashing the
    # artifact ID. temporal_resol lives in each config's params, so it is not here.
    # Registry lookups must merge these into the model params or they resolve the
    # wrong artifact.
    # TODO: not an ideal relationship, should fix
    registry_base_params = {
        "probs": DEFAULT_PROBS,
        "preferred_dow": dow_int,
    }

    _truth_query = (
        Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(versioned_schema=versioned_schema, versioned_table=versioned_table, dow=dow_int)
    )

    if eval_dag_name is None:
        eval_dag_name = f"{pipeline_id}_nowcast_evaluation"

    with DAG(
        dag_id=eval_dag_name,
        schedule=None,
        start_date=datetime(2020, 2, 1),
        catchup=False,
        tags=tags,
        params={
            "start_date": Param(type="string", format="date"),
            "end_date": Param(type="string", format="date"),
            "force_score": Param(type="boolean", default=False),
        },
    ) as dag_obj:

        @task
        def get_report_dates(**context) -> list[str]:
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            rows = hook.get_records(
                date_query,
                parameters=(context["params"]["start_date"], context["params"]["end_date"]),
            )
            return [str(row[0]) for row in rows]

        @task
        def build_run_grid(report_dates: list[str]) -> list[dict]:
            """Cross eval_configs with report_dates, dropping pairs already attempted.

            Dedup is against the registry (train_data_end), not the prediction
            table: register_artifact records every report date before the model
            runs, so dates that produce zero predictions (too early for enough
            training history, or too recent for finalized reference values) are
            recorded and skipped rather than re-attempted every run.
            """
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            grid = []
            for nowcast_config in eval_configs:
                artifact_id = _resolve_artifact_id(hook, nowcast_config, registry_base_params)
                existing_dates: set[str] = set()
                if artifact_id:
                    existing = hook.get_records(
                        "SELECT DISTINCT train_data_end::text"
                        " FROM nowcast_registry.model_artifacts WHERE artifact_id = %s",
                        parameters=(artifact_id,),
                    )
                    existing_dates = {row[0] for row in existing}
                missing = [report_date for report_date in report_dates if report_date[:10] not in existing_dates]
                print(
                    f"{nowcast_config['model']}__{nowcast_config['signal']}: "
                    f"{len(report_dates) - len(missing)} of {len(report_dates)} report dates already attempted"
                )
                grid.extend({"nowcast_config": nowcast_config, "report_ts_nominal": rd} for rd in missing)
            return grid

        @task
        def init_nowcast_registry():
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            hook.run_locked(
                Path("include/sql/nowcasting/init_registry_check.sql").read_text(),
                Path("include/sql/nowcasting/init_registry_ddl.sql").read_text(),
                name="init_nowcast_registry",
            )
            hook.run(f"CREATE SCHEMA IF NOT EXISTS {nowcasts_schema}")

        @task
        def batch_run_grid(grid: list[dict]) -> list[list[dict]]:
            """Chunk the flat run grid into at most ``MAX_RUN_NOWCAST_TASKS`` batches.

            Keeps the fan-out of ``run_nowcast`` under Airflow's map-length ceiling.
            When the grid fits, every batch holds a single (config, date) pair.
            """
            import math

            if not grid:
                return []
            n_batches = min(len(grid), MAX_RUN_NOWCAST_TASKS)
            batch_size = math.ceil(len(grid) / n_batches)
            return [grid[start : start + batch_size] for start in range(0, len(grid), batch_size)]

        @task(
            pool="nowcast_containers",
            map_index_template=(
                "{{ run_specs[0]['nowcast_config']['model'] }}"
                "__{{ run_specs[0]['nowcast_config']['signal'] }}"
                "__{{ run_specs[0]['report_ts_nominal'] }}"
                "{% if run_specs|length > 1 %}..{{ run_specs[-1]['report_ts_nominal'] }}"
                " ({{ run_specs|length }}){% endif %}"
            ),
        )
        def run_nowcast(run_specs: list[dict]):
            from dags.common.pipeline.utils.nowcast_container import run_nowcast_container

            for run_spec in run_specs:
                run_nowcast_container(
                    pipeline_id,
                    run_spec["nowcast_config"],
                    run_spec["report_ts_nominal"],
                    extra_args=["--skip-existing"],
                    versioned_schema=versioned_schema,
                    versioned_table=versioned_table,
                    preferred_dow=preferred_dow,
                    lookback_days=lookback_days,
                )

        @task(trigger_rule="none_failed_min_one_success")
        def score(**context):
            """Score model predictions and the null nowcast, then compute rel_wis."""
            from jinja2 import Template

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]
            date_params = {"start_date": start_date, "end_date": end_date}

            score_table_ddl = Path("include/sql/nowcasting/score_table_ddl.sql").read_text()
            compute_scores = Path("include/sql/nowcasting/compute_scores.sql").read_text()
            null_score_ddl = Path("include/sql/nowcasting/null_score_ddl.sql").read_text()
            null_nowcast_setup = Path("include/sql/nowcasting/null_nowcast_setup.sql").read_text()
            score_null_template = Path("include/sql/nowcasting/score_null_nowcast.sql").read_text()

            artifacts = [
                (cfg["model"], cfg["artifact_id"])
                for cfg in _annotate_artifact_ids(hook, eval_configs, registry_base_params)
                if cfg["artifact_id"]
            ]

            truth_tmp = f"{nowcasts_schema}.truth_tmp"
            hook.run([f"DROP TABLE IF EXISTS {truth_tmp}", f"CREATE TABLE {truth_tmp} AS {_truth_query}"])

            # Model scores, collecting the tables we write for the rel_wis pass.
            scored_tables = []
            for nowcaster, artifact_id in artifacts:
                table = f"{nowcaster}_{artifact_id}"
                if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0] is None:
                    continue
                score_table = f"{table}_scores"
                hook.logger.info("Scoring table", source=f"{nowcasts_schema}.{table}", dest=score_table)
                sql = score_table_ddl.format(schema=nowcasts_schema, score_table=score_table)
                hook.logger.info("Rendered SQL", sql=sql)
                hook.run(sql)
                sql = compute_scores.format(
                    schema=nowcasts_schema,
                    table=table,
                    score_table=score_table,
                    truth_table=truth_tmp,
                )
                hook.logger.info("Rendered SQL", sql=sql)
                hook.run(sql, parameters=date_params)
                scored_tables.append(score_table)

            # Null nowcast scores.
            sql = null_score_ddl.format(schema=nowcasts_schema)
            hook.logger.info("Rendered SQL", sql=sql)
            hook.run(sql)
            horizon_bounds = []
            for nowcaster, artifact_id in artifacts:
                table = f"{nowcaster}_{artifact_id}"
                if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0] is None:
                    continue
                row = hook.get_first(
                    f"SELECT MIN(horizon), MAX(horizon) FROM {nowcasts_schema}.{table}"
                    f" WHERE origin_date BETWEEN %(start_date)s AND %(end_date)s",
                    parameters=date_params,
                )
                if row and row[0] is not None:
                    horizon_bounds.extend([row[0], row[1]])
            min_horizon = min(horizon_bounds) if horizon_bounds else -12
            max_horizon = max(max(horizon_bounds), 0) if horizon_bounds else 0

            setup_sql = Template(null_nowcast_setup).render(
                schema=nowcasts_schema,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow=dow_int,
                start_date=start_date,
                end_date=end_date,
                lookback_days=lookback_days,
            )
            hook.logger.info("Rendered null nowcast setup SQL", sql=setup_sql)
            hook.run([s.strip() for s in setup_sql.split(";") if s.strip()])

            for null_table, missing_fill in [("null_scores", "0"), ("null_fill_forward_scores", "mr.value")]:
                sql = Template(score_null_template).render(
                    schema=nowcasts_schema,
                    null_table=null_table,
                    truth_table=truth_tmp,
                    dow=dow_int,
                    min_horizon=min_horizon,
                    max_horizon=max_horizon,
                    missing_fill=missing_fill,
                )
                hook.logger.info("Rendered SQL", sql=sql)
                hook.run(sql)

            # rel_wis / rel_log_wis = model WIS / null WIS, into the score tables just written.
            for score_table in scored_tables:
                sql = f"""
                    UPDATE {nowcasts_schema}.{score_table} ss
                    SET rel_wis     = ss.wis / ns.null_wis,
                        rel_log_wis = ss.log_wis / ns.null_log_wis,
                        scored_at   = now()
                    FROM {nowcasts_schema}.null_scores ns
                    WHERE ss.target          = ns.target
                      AND ss.origin_date     = ns.origin_date
                      AND ss.target_end_date = ns.target_end_date
                      AND ss.geo_type        = ns.geo_type
                      AND ss.geo_value       = ns.geo_value
                      AND ns.null_wis > 0
                      AND ns.null_log_wis > 0
                    """
                hook.logger.info("Rendered SQL", sql=sql)
                hook.run(sql)

        @task
        def render_evaluation_notebook(**context):
            import os
            import subprocess
            import tempfile
            from datetime import timedelta

            import polars as pl
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]

            score_schema = {
                "target": pl.String,
                "origin_date": pl.Date,
                "target_end_date": pl.Date,
                "horizon": pl.Int32,
                "geo_type": pl.String,
                "geo_value": pl.String,
                "wis": pl.Float64,
                "ae_median": pl.Float64,
                "l1_calibration": pl.Float64,
                "rel_wis": pl.Float64,
                "log_wis": pl.Float64,
                "rel_log_wis": pl.Float64,
            }
            versioning_schema = {
                "signal": pl.String,
                "geo_type": pl.String,
                "geo_value": pl.String,
                "reference_date": pl.Date,
                "n_revisions": pl.Int64,
                "rel_spread": pl.Float64,
                "weeks_to_final": pl.Int64,
            }

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)

            annotated_configs = _annotate_artifact_ids(hook, eval_configs, registry_base_params)
            artifacts = [
                (cfg["model"], cfg["artifact_id"]) for cfg in annotated_configs if cfg["artifact_id"] is not None
            ]
            frames = []
            for nowcaster, artifact_id in artifacts:
                score_table = f"{nowcaster}_{artifact_id}_scores"
                if (
                    hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{score_table}",))[0]
                    is None
                ):
                    continue
                rows = hook.get_records(
                    f"""
                    SELECT target, origin_date, target_end_date, horizon,
                           geo_type, geo_value, wis, ae_median, l1_calibration, rel_wis,
                           log_wis, rel_log_wis
                    FROM {nowcasts_schema}.{score_table}
                    WHERE origin_date BETWEEN %s AND %s
                    """,
                    parameters=(start_date, end_date),
                )
                frames.append(
                    pl.DataFrame(rows, schema=score_schema, orient="row").with_columns(
                        nowcaster=pl.lit(nowcaster), artifact_id=pl.lit(artifact_id)
                    )
                )
            scores = (
                pl.concat(frames)
                if frames
                else pl.DataFrame(schema={**score_schema, "nowcaster": pl.String, "artifact_id": pl.String})
            )
            _active_ids = set(scores["artifact_id"].unique().to_list())
            annotated_configs = [cfg for cfg in annotated_configs if cfg.get("artifact_id") in _active_ids]

            null_schema = {
                "target": pl.String,
                "origin_date": pl.Date,
                "target_end_date": pl.Date,
                "horizon": pl.Int32,
                "geo_type": pl.String,
                "geo_value": pl.String,
                "null_wis": pl.Float64,
                "null_log_wis": pl.Float64,
                "null_data_available": pl.Boolean,
            }

            def _read_null_scores(table: str, nowcaster_label: str) -> pl.DataFrame | None:
                if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0] is None:
                    return None
                null_horizon_bounds = (
                    hook.get_first(
                        "SELECT MIN(lo), MAX(hi) FROM ("
                        + " UNION ALL ".join(
                            f"SELECT MIN(horizon) AS lo, MAX(horizon) AS hi"
                            f" FROM {nowcasts_schema}.{nc}_{aid}_scores"
                            f" WHERE origin_date BETWEEN %s AND %s"
                            for nc, aid in artifacts
                        )
                        + ") _bounds",
                        parameters=[val for _ in artifacts for val in (start_date, end_date)],
                    )
                    if artifacts
                    else (None, None)
                )
                null_horizon_min = (
                    null_horizon_bounds[0] if null_horizon_bounds and null_horizon_bounds[0] is not None else -12
                )
                null_horizon_max = (
                    max(null_horizon_bounds[1], 0) if null_horizon_bounds and null_horizon_bounds[1] is not None else 0
                )
                has_col = (
                    hook.get_first(
                        "SELECT COUNT(*) FROM information_schema.columns"
                        f" WHERE table_schema = '{nowcasts_schema}' AND table_name = %s"
                        " AND column_name = 'null_data_available'",
                        parameters=(table,),
                    )[0]
                    > 0
                )
                select_col = "null_data_available" if has_col else "NULL::boolean AS null_data_available"
                rows = hook.get_records(
                    f"""
                    SELECT target, origin_date, target_end_date,
                           COALESCE(horizon, (target_end_date - origin_date) / 7) AS horizon,
                           geo_type, geo_value, null_wis, null_log_wis, {select_col}
                    FROM {nowcasts_schema}.{table}
                    WHERE origin_date BETWEEN %s AND %s
                      AND target = ANY(%s)
                      AND COALESCE(horizon, (target_end_date - origin_date) / 7) BETWEEN %s AND %s
                    """,
                    parameters=(start_date, end_date, eval_signals, null_horizon_min, null_horizon_max),
                )
                return (
                    pl.DataFrame(rows, schema=null_schema, orient="row")
                    .with_columns(
                        nowcaster=pl.lit(nowcaster_label),
                        artifact_id=pl.lit("null"),
                        wis=pl.col("null_wis"),
                        ae_median=pl.col("null_wis"),
                        l1_calibration=pl.lit(None, dtype=pl.Float64),
                        rel_wis=pl.lit(1.0) if nowcaster_label == "null" else pl.lit(None, dtype=pl.Float64),
                        log_wis=pl.col("null_log_wis"),
                        rel_log_wis=pl.lit(1.0) if nowcaster_label == "null" else pl.lit(None, dtype=pl.Float64),
                    )
                    .drop("null_wis", "null_log_wis")
                )

            _zero_null_df = _read_null_scores("null_scores", "null")
            _ff_null_df = _read_null_scores("null_fill_forward_scores", "null_fill_forward")

            if _zero_null_df is not None:
                scores = pl.concat([scores, _zero_null_df], how="diagonal_relaxed")

            if _ff_null_df is not None and _zero_null_df is not None:
                _join_cols = ["target", "origin_date", "target_end_date", "geo_type", "geo_value"]
                _zero_wis = _zero_null_df.select(
                    [*_join_cols, pl.col("wis").alias("_zero_wis"), pl.col("log_wis").alias("_zero_log_wis")]
                )
                _ff_null_df = (
                    _ff_null_df.join(_zero_wis, on=_join_cols, how="left")
                    .with_columns(
                        rel_wis=pl.when(pl.col("_zero_wis") > 0)
                        .then(pl.col("wis") / pl.col("_zero_wis"))
                        .otherwise(None),
                        rel_log_wis=pl.when(pl.col("_zero_log_wis") > 0)
                        .then(pl.col("log_wis") / pl.col("_zero_log_wis"))
                        .otherwise(None),
                    )
                    .drop("_zero_wis", "_zero_log_wis")
                )
                scores = pl.concat([scores, _ff_null_df], how="diagonal_relaxed")
            elif _ff_null_df is not None:
                scores = pl.concat([scores, _ff_null_df], how="diagonal_relaxed")

            versioning_sql = PostgresHookDelphi.render_sql(
                Path("include/sql/nowcasting/versioning_summary.sql"),
                {
                    "versioned_schema": versioned_schema,
                    "versioned_table": versioned_table,
                    "signals": eval_signals,
                    "start_date": start_date,
                    "end_date": end_date,
                },
                context,
            )
            hook.logger.info("Rendered SQL", sql=versioning_sql)
            versioning_rows = hook.get_records(versioning_sql)
            versioning = pl.DataFrame(versioning_rows, schema=versioning_schema, orient="row")
            if exclude_geos:
                _excl = [{"geo_type": gt, "geo_value": gv} for gt, gv in exclude_geos]
                versioning = versioning.filter(~pl.struct("geo_type", "geo_value").is_in(_excl))

            truth_fc = f"{nowcasts_schema}.truth_fc"
            hook.run(
                [
                    f"DROP TABLE IF EXISTS {truth_fc}",
                    f"CREATE TABLE {truth_fc} AS {_truth_query}",
                ]
            )

            # Pull raw quantile predictions per model — no joins, no temp tables.
            raw_pred_schema = {
                "target": pl.String,
                "origin_date": pl.Date,
                "target_end_date": pl.Date,
                "horizon": pl.Int32,
                "geo_type": pl.String,
                "geo_value": pl.String,
                "quantile_level": pl.Float64,
                "value": pl.Float64,
            }
            raw_pred_frames = []
            for nowcaster, artifact_id in artifacts:
                pred_table = f"{nowcaster}_{artifact_id}"
                if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{pred_table}",))[0] is None:
                    continue
                rows = hook.get_records(
                    f"""
                    SELECT target, origin_date, target_end_date, horizon,
                           geo_type, geo_value,
                           output_type_id::double precision AS quantile_level,
                           value
                    FROM {nowcasts_schema}.{pred_table}
                    WHERE output_type = 'quantile'
                      AND origin_date BETWEEN %s AND %s
                    """,
                    parameters=(start_date, end_date),
                )
                if rows:
                    raw_pred_frames.append(
                        pl.DataFrame(rows, schema=raw_pred_schema, orient="row").with_columns(
                            nowcaster=pl.lit(nowcaster),
                            artifact_id=pl.lit(artifact_id),
                            model=pl.lit(f"{nowcaster}/{artifact_id[:8]}"),
                        )
                    )

            all_preds = (
                pl.concat(raw_pred_frames)
                if raw_pred_frames
                else pl.DataFrame(
                    schema={**raw_pred_schema, "nowcaster": pl.String, "artifact_id": pl.String, "model": pl.String}
                )
            )

            if exclude_geos:
                _excl = [{"geo_type": gt, "geo_value": gv} for gt, gv in exclude_geos]
                scores = scores.filter(~pl.struct("geo_type", "geo_value").is_in(_excl))
                all_preds = all_preds.filter(~pl.struct("geo_type", "geo_value").is_in(_excl))

            # Select best/worst 6 (origin_date, geo_value) pairs per model in Python.
            # Only pairs where q50 > 1 and at least 2 distinct horizons were scored qualify.
            model_nowcasters = {nc for nc, _ in artifacts}
            nonzero_medians = (
                all_preds.filter(pl.col("quantile_level") == 0.5, pl.col("value") > 1)
                .select(["nowcaster", "artifact_id", "origin_date", "geo_value"])
                .unique()
            )
            _null_wis_by_key = (
                scores.filter(
                    pl.col("nowcaster") == "null",
                    pl.col("wis") > 0,
                    pl.col("null_data_available").is_null() | pl.col("null_data_available"),
                )
                .select(
                    ["target", "origin_date", "target_end_date", "geo_type", "geo_value"]
                    + [pl.col("wis").alias("null_wis")]
                )
                .unique(subset=["target", "origin_date", "target_end_date", "geo_type", "geo_value"])
            )
            pair_scores = (
                scores.filter(pl.col("nowcaster").is_in(list(model_nowcasters)))
                .join(nonzero_medians, on=["nowcaster", "artifact_id", "origin_date", "geo_value"])
                .join(
                    _null_wis_by_key,
                    on=["target", "origin_date", "target_end_date", "geo_type", "geo_value"],
                    how="left",
                )
                .filter(pl.col("null_wis").is_not_null(), pl.col("null_wis") > 0, pl.col("wis") > 0)
                .group_by(["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"])
                .agg(
                    pl.col("wis").mean().alias("mean_wis"),
                    pl.col("null_wis").mean().alias("_mean_null_wis"),
                    pl.col("ae_median").mean().alias("mean_ae"),
                    pl.col("horizon").n_unique().alias("n_horizons"),
                )
                .with_columns(mean_rwis=(pl.col("mean_wis") / pl.col("_mean_null_wis")))
                .drop("_mean_null_wis")
                .filter(pl.col("n_horizons") >= 2)
            )
            _partition_cols = ["nowcaster", "artifact_id", "target", "geo_type"]

            # Bulk versioned pull for all qualifying pair geo_values. Done before
            # fan_pairs selection so revision % can be used as a selection criterion.
            _by_cols = ["target", "geo_type", "geo_value", "target_end_date"]

            def _asof_join_versioned(query_dates: pl.DataFrame, versioned: pl.DataFrame) -> pl.DataFrame:
                return (
                    query_dates.sort(_by_cols + ["origin_date"])
                    .join_asof(
                        versioned.sort(_by_cols + ["rts"]),
                        left_on="origin_date",
                        right_on="rts",
                        by=_by_cols,
                        strategy="backward",
                    )
                    .rename({"value": "as_of_value"})
                )

            versioned_df = pl.DataFrame(
                schema={
                    "target": pl.String,
                    "target_end_date": pl.Date,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "value": pl.Float64,
                    "rts": pl.Date,
                }
            )
            if not pair_scores.is_empty():
                all_geo_values = pair_scores["geo_value"].unique().to_list()
                origin_max = pair_scores["origin_date"].max()
                origin_min = pair_scores["origin_date"].min()
                versioned_date_min = origin_min - timedelta(weeks=28)
                versioned_date_max = origin_max + timedelta(weeks=10)
                versioned_rows = hook.get_records(
                    f"""
                    SELECT signal AS target,
                           (time_value::date
                            - mod(EXTRACT(DOW FROM time_value::date)::int - %s + 7, 7)
                           )::date                          AS target_end_date,
                           geo_type, geo_value, value,
                           report_ts_nominal_start::date    AS rts
                    FROM {versioned_schema}.{versioned_table}
                    WHERE geo_value  = ANY(%s)
                      AND is_deleted = FALSE
                      AND report_ts_nominal_start <= %s
                      AND (time_value::date
                           - mod(EXTRACT(DOW FROM time_value::date)::int - %s + 7, 7)
                          ) BETWEEN %s AND %s
                    """,
                    parameters=(
                        dow_int,
                        all_geo_values,
                        str(origin_max),
                        dow_int,
                        str(versioned_date_min),
                        str(versioned_date_max),
                    ),
                )
                if versioned_rows:
                    versioned_df = pl.DataFrame(
                        versioned_rows,
                        schema={
                            "target": pl.String,
                            "target_end_date": pl.Date,
                            "geo_type": pl.String,
                            "geo_value": pl.String,
                            "value": pl.Float64,
                            "rts": pl.Date,
                        },
                        orient="row",
                    )

            # Pull finalized truth once and join in Python.
            truth_rows = hook.get_records(
                f"SELECT target, target_end_date, geo_type, geo_value, true_value FROM {truth_fc}"
            )
            truth_df = pl.DataFrame(
                truth_rows,
                schema={
                    "target": pl.String,
                    "target_end_date": pl.Date,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "true_value": pl.Float64,
                },
                orient="row",
            )

            # Compute revision for each (origin_date, geo_value) pair: compare the
            # as-of signal value (at origin_date) with finalized truth across all
            # actual prediction target_end_dates. Negative-horizon dates (past weeks)
            # have versioned data available; positive-horizon dates don't and are
            # dropped by the is_not_null filter below. Used as a fan_pair criterion.
            revision_ranks = pl.DataFrame(
                schema={
                    "nowcaster": pl.String,
                    "artifact_id": pl.String,
                    "origin_date": pl.Date,
                    "geo_value": pl.String,
                    "max_abs_revision": pl.Float64,
                    "rn_revision": pl.UInt32,
                }
            )
            if not versioned_df.is_empty():
                _qualifying_pairs = pair_scores.select(
                    ["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"]
                ).unique()
                revision_query = (
                    scores.filter(pl.col("nowcaster").is_in(list(model_nowcasters)))
                    .join(
                        _qualifying_pairs,
                        on=["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"],
                    )
                    .select(["origin_date", "geo_value", "target", "geo_type", "target_end_date"])
                    .unique()
                )
                revision_aoi = _asof_join_versioned(revision_query, versioned_df)
                revision_max_per_pair = (
                    revision_aoi.join(truth_df, on=["target", "target_end_date", "geo_type", "geo_value"], how="left")
                    .filter(
                        pl.col("as_of_value").is_not_null(),
                        pl.col("true_value").is_not_null(),
                        pl.col("geo_value") != "us",
                    )
                    .with_columns(abs_revision=(pl.col("true_value") - pl.col("as_of_value")).abs())
                    .join(
                        pair_scores.select(
                            ["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"]
                        ).unique(),
                        on=["origin_date", "geo_value", "target", "geo_type"],
                        how="inner",
                    )
                    .group_by(["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"])
                    .agg(pl.col("abs_revision").max().alias("max_abs_revision"))
                )
                revision_with_rank = (
                    revision_max_per_pair.with_columns(
                        rn_revision=pl.col("max_abs_revision").rank("ordinal", descending=True).over(_partition_cols)
                    )
                    .select(["nowcaster", "artifact_id", "origin_date", "geo_value", "max_abs_revision", "rn_revision"])
                    .unique(subset=["nowcaster", "artifact_id", "origin_date", "geo_value"])
                )
                if not revision_with_rank.is_empty():
                    revision_ranks = revision_with_rank

            ae_ranks = (
                pair_scores.filter(pl.col("mean_ae").is_not_null())
                .with_columns(rn_ae_best=pl.col("mean_ae").rank("ordinal").over(_partition_cols))
                .select(["nowcaster", "artifact_id", "origin_date", "geo_value", "rn_ae_best"])
            )
            # Origin-level median rel_WIS — all geos for top/worst origins get included so
            # the notebook's origin-level pair selection has the full geo set to pick from.
            origin_rwis_ranks = (
                pair_scores.group_by([*_partition_cols, "origin_date"])
                .agg(pl.col("mean_rwis").median().alias("origin_median_rwis"))
                .with_columns(
                    rn_origin_best=pl.col("origin_median_rwis").rank("ordinal").over(_partition_cols),
                    rn_origin_worst=pl.col("origin_median_rwis").rank("ordinal", descending=True).over(_partition_cols),
                )
                .select([*_partition_cols, "origin_date", "rn_origin_best", "rn_origin_worst"])
            )
            fan_pairs = (
                pair_scores.with_columns(
                    rn_rwis_best=pl.col("mean_rwis").rank("ordinal").over(_partition_cols),
                    rn_rwis_worst=pl.col("mean_rwis").rank("ordinal", descending=True).over(_partition_cols),
                    rn_wis_best=pl.col("mean_wis").rank("ordinal").over(_partition_cols),
                )
                .join(ae_ranks, on=["nowcaster", "artifact_id", "origin_date", "geo_value"], how="left")
                .join(revision_ranks, on=["nowcaster", "artifact_id", "origin_date", "geo_value"], how="left")
                .join(origin_rwis_ranks, on=[*_partition_cols, "origin_date"], how="left")
                .filter(
                    (pl.col("rn_rwis_best") <= 2)
                    | (pl.col("rn_rwis_worst") <= 2)
                    | (pl.col("rn_wis_best") <= 2)
                    | (pl.col("rn_ae_best") <= 2)
                    | (pl.col("rn_revision") <= 2)
                    | (pl.col("rn_origin_best") <= 2)
                    | (pl.col("rn_origin_worst") <= 2)
                )
                .select(["nowcaster", "artifact_id", "origin_date", "geo_value", "target", "geo_type"])
            )

            # Build final predictions: filter to fan pairs, join truth + as-of + rel_wis.
            fan_preds = all_preds.join(
                fan_pairs.select(["nowcaster", "artifact_id", "origin_date", "geo_value"]),
                on=["nowcaster", "artifact_id", "origin_date", "geo_value"],
            )
            pred_dates = fan_preds.select(["nowcaster", "artifact_id", "model", *_by_cols, "origin_date"]).unique()
            pred_aoi = _asof_join_versioned(pred_dates, versioned_df).select(
                ["nowcaster", "artifact_id", "origin_date", "target_end_date", "geo_type", "geo_value", "as_of_value"]
            )
            score_rel_wis = (
                scores.filter(pl.col("nowcaster").is_in(list(model_nowcasters)))
                .select(
                    [
                        "nowcaster",
                        "artifact_id",
                        "target",
                        "origin_date",
                        "target_end_date",
                        "geo_type",
                        "geo_value",
                        "rel_wis",
                    ]
                )
                .unique(
                    subset=[
                        "nowcaster",
                        "artifact_id",
                        "target",
                        "origin_date",
                        "target_end_date",
                        "geo_type",
                        "geo_value",
                    ]
                )
            )
            pred_row_schema = {
                "target": pl.String,
                "origin_date": pl.Date,
                "target_end_date": pl.Date,
                "horizon": pl.Int32,
                "geo_type": pl.String,
                "geo_value": pl.String,
                "quantile_level": pl.Float64,
                "value": pl.Float64,
                "true_value": pl.Float64,
                "as_of_value": pl.Float64,
                "rel_wis": pl.Float64,
            }
            _revision_for_preds = revision_ranks.select(
                ["nowcaster", "artifact_id", "origin_date", "geo_value", "max_abs_revision"]
            )
            predictions = (
                fan_preds.join(truth_df, on=["target", "target_end_date", "geo_type", "geo_value"], how="left")
                .join(
                    pred_aoi,
                    on=["nowcaster", "artifact_id", "origin_date", "target_end_date", "geo_type", "geo_value"],
                    how="left",
                )
                .join(
                    score_rel_wis,
                    on=[
                        "nowcaster",
                        "artifact_id",
                        "target",
                        "origin_date",
                        "target_end_date",
                        "geo_type",
                        "geo_value",
                    ],
                    how="left",
                )
                .join(_revision_for_preds, on=["nowcaster", "artifact_id", "origin_date", "geo_value"], how="left")
                if not fan_preds.is_empty()
                else pl.DataFrame(
                    schema={
                        **pred_row_schema,
                        "nowcaster": pl.String,
                        "artifact_id": pl.String,
                        "model": pl.String,
                        "max_abs_revision": pl.Float64,
                    }
                )
            )

            # Build context: expand fan pairs across a [-16w, +8w] window, join as-of + truth.
            _offset_weeks = pl.Series("offset_weeks", list(range(-16, 9)))
            context_dates = (
                fan_pairs.join(_offset_weeks.to_frame(), how="cross")
                .with_columns(
                    # Snap each generated date to the DOW anchor used by the versioned
                    # table (same mod expression as the SQL).  1970-01-01 is a Thursday
                    # (PostgreSQL DOW = 4), so (days_since_epoch + 4) % 7 gives the
                    # PostgreSQL DOW for any date.
                    target_end_date=(pl.col("origin_date").cast(pl.Int32) + pl.col("offset_weeks") * 7)
                    .pipe(lambda raw: raw - ((raw + 4) % 7 - pl.lit(dow_int) + 7) % 7)
                    .cast(pl.Date)
                )
                .drop("offset_weeks")
                .with_columns(model=pl.col("nowcaster") + "/" + pl.col("artifact_id").str.slice(0, 8))
            )
            context_data = pl.DataFrame(
                schema={
                    "model": pl.String,
                    "origin_date": pl.Date,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "target": pl.String,
                    "target_end_date": pl.Date,
                    "true_value": pl.Float64,
                    "as_of_value": pl.Float64,
                }
            )
            if not context_dates.is_empty():
                context_aoi = _asof_join_versioned(context_dates, versioned_df)
                context_data = (
                    context_aoi.join(truth_df, on=["target", "target_end_date", "geo_type", "geo_value"], how="left")
                    .filter(pl.col("as_of_value").is_not_null() | pl.col("true_value").is_not_null())
                    .select(
                        [
                            "model",
                            "origin_date",
                            "geo_type",
                            "geo_value",
                            "target",
                            "target_end_date",
                            "true_value",
                            "as_of_value",
                        ]
                    )
                )

            # Empirical coverage per (model, target, geo_type, geo_value, quantile_level),
            # aggregated over all forecast occasions, for ACE and reliability diagrams.
            coverage_df = pl.DataFrame(
                schema={
                    "model": pl.String,
                    "target": pl.String,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "quantile_level": pl.Float64,
                    "empirical_coverage": pl.Float64,
                    "n_obs": pl.Int64,
                }
            )
            if not all_preds.is_empty():
                coverage_df = (
                    all_preds.join(truth_df, on=["target", "target_end_date", "geo_type", "geo_value"], how="inner")
                    .with_columns(covered=(pl.col("true_value") <= pl.col("value")).cast(pl.Float64))
                    .group_by(["model", "target", "geo_type", "geo_value", "quantile_level"])
                    .agg(
                        pl.col("covered").mean().alias("empirical_coverage"),
                        pl.col("covered").count().alias("n_obs"),
                    )
                )

            with tempfile.TemporaryDirectory() as tmp_dir:
                from datetime import timezone

                _generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)

                for signal in sorted(eval_signals):
                    sig_scores = scores.filter(pl.col("target") == signal)
                    sig_predictions = predictions.filter(pl.col("target") == signal)
                    sig_context = context_data.filter(pl.col("target") == signal)
                    sig_coverage = coverage_df.filter(pl.col("target") == signal)
                    sig_versioning = versioning.filter(pl.col("signal") == signal).drop("signal")

                    scores_path = Path(tmp_dir) / f"scores_{signal}.parquet"
                    predictions_path = Path(tmp_dir) / f"predictions_{signal}.parquet"
                    context_path = Path(tmp_dir) / f"context_{signal}.parquet"
                    coverage_path = Path(tmp_dir) / f"coverage_{signal}.parquet"
                    versioning_path = Path(tmp_dir) / f"versioning_{signal}.parquet"
                    sig_scores.write_parquet(scores_path)
                    sig_predictions.write_parquet(predictions_path)
                    sig_context.write_parquet(context_path)
                    sig_coverage.write_parquet(coverage_path)
                    sig_versioning.write_parquet(versioning_path)

                    _base_env = {
                        **os.environ,
                        "NOWCAST_SCORES_PARQUET": str(scores_path),
                        "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                        "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                        "NOWCAST_CONTEXT_PARQUET": str(context_path),
                        "NOWCAST_COVERAGE_PARQUET": str(coverage_path),
                        "NOWCAST_PIPELINE_ID": pipeline_id,
                        "NOWCAST_EVAL_CONFIGS": json.dumps(annotated_configs),
                        "NOWCAST_GENERATED_AT": _generated_at,
                        "NOWCAST_EXCLUDE_GEOS": json.dumps(list(exclude_geos or [])),
                        **({"NOWCAST_VERSIONING_NOTES": versioning_notes} if versioning_notes else {}),
                        **({"NOWCAST_CROSS_MODEL_NOTES": cross_model_notes} if cross_model_notes else {}),
                        **({"NOWCAST_PER_MODEL_NOTES": per_model_notes} if per_model_notes else {}),
                    }

                    for geo_type in _geo_types:
                        html_path = Path(tmp_dir) / f"nowcast_evaluation_{signal}_{geo_type}.html"
                        notebook_env = {**_base_env, "NOWCAST_GEO_TYPE": geo_type}
                        result = subprocess.run(
                            [
                                "python",
                                "-m",
                                "marimo",
                                "export",
                                "html",
                                "--no-sandbox",
                                notebook_path,
                                "-o",
                                str(html_path),
                            ],
                            capture_output=True,
                            text=True,
                            env=notebook_env,
                        )
                        if result.returncode != 0:
                            print(result.stdout)
                            print(result.stderr)
                            script_path = Path(tmp_dir) / "notebook_debug.py"
                            subprocess.run(
                                ["python", "-m", "marimo", "export", "script", notebook_path, "-o", str(script_path)],
                                env=os.environ,
                                check=False,
                            )
                            if script_path.exists():
                                subprocess.run(["python", str(script_path)], env=notebook_env, check=False)
                            raise RuntimeError(
                                f"marimo export failed for signal={signal} geo_type={geo_type} (exit {result.returncode})"
                            )

                        s3_key = f"nowcast_evaluation/{pipeline_id}/{signal}_{start_date}_{end_date}_{preferred_dow}_{geo_type}.html"
                        s3_hook.load_file(
                            str(html_path),
                            key=s3_key,
                            bucket_name=GLOBAL_CONST.AWS_S3_BUCKET,
                            replace=True,
                        )
                        print(f"Uploaded evaluation notebook to s3://{GLOBAL_CONST.AWS_S3_BUCKET}/{s3_key}")

                        if os.getenv("RUNTIME_ENVIRONMENT") == "local":
                            import shutil

                            airflow_home = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))
                            local_out = airflow_home / "notebooks" / pipeline_id
                            local_out.mkdir(parents=True, exist_ok=True)
                            local_file = local_out / f"{signal}_{start_date}_{end_date}_{preferred_dow}_{geo_type}.html"
                            shutil.copy(html_path, local_file)
                            print(f"Saved local copy to {local_file}")

        @task
        def score_gate(grid: list[dict], **context) -> None:
            # ensures the score section always runs
            return

        grid = build_run_grid(get_report_dates())
        init_nowcast_registry() >> grid
        gate = score_gate(grid)
        runs = run_nowcast.expand(run_specs=batch_run_grid(grid))
        scored = score()
        [gate, runs] >> scored >> render_evaluation_notebook()

    return dag_obj
