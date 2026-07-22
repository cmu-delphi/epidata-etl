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


def make_nowcast_evaluation_dag(
    pipeline_id: str,
    eval_configs: list[dict],
    date_query: str,
    notebook_path: str,
    versioned_table: str,
    preferred_dow: str,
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
                )

        @task(trigger_rule="none_failed_min_one_success")
        def score(**context):
            """Score model predictions and the null nowcast, then compute rel_wis."""
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]
            date_params = {"start_date": start_date, "end_date": end_date}

            score_table_ddl = Path("include/sql/nowcasting/score_table_ddl.sql").read_text()
            compute_scores = Path("include/sql/nowcasting/compute_scores.sql").read_text()
            null_score_ddl = Path("include/sql/nowcasting/null_score_ddl.sql").read_text()
            score_null_template = Path("include/sql/nowcasting/score_null_nowcast.sql").read_text()
            null_nowcast_query = Path("include/sql/nowcasting/null_nowcast_query.sql").read_text()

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
            date_source = (
                f"SELECT DISTINCT report_ts_nominal_start"
                f" FROM {versioned_schema}.metadata_{versioned_table}_all_versions"
                f" WHERE report_ts_nominal_start BETWEEN %(start_date)s AND %(end_date)s"
            )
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

            sql = score_null_template.format(
                schema=nowcasts_schema,
                truth_table=truth_tmp,
                null_nowcast_query=null_nowcast_query.format(
                    versioned_schema=versioned_schema,
                    versioned_table=versioned_table,
                    dow=dow_int,
                    date_source=date_source,
                    min_horizon=min_horizon,
                    max_horizon=max_horizon,
                ),
            )
            hook.logger.info("Rendered SQL", sql=sql)
            hook.run(sql, parameters=date_params)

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

            if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.null_scores",))[0] is not None:
                null_horizon_bounds = (
                    hook.get_first(
                        "SELECT MIN(lo), MAX(hi) FROM ("
                        + " UNION ALL ".join(
                            f"SELECT MIN(horizon) AS lo, MAX(horizon) AS hi"
                            f" FROM {nowcasts_schema}.{nowcaster}_{artifact_id}_scores"
                            f" WHERE origin_date BETWEEN %s AND %s"
                            for nowcaster, artifact_id in artifacts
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
                null_rows = hook.get_records(
                    f"""
                    SELECT target, origin_date, target_end_date,
                           COALESCE(horizon, (target_end_date - origin_date) / 7) AS horizon,
                           geo_type, geo_value, null_wis, null_log_wis
                    FROM {nowcasts_schema}.null_scores
                    WHERE origin_date BETWEEN %s AND %s
                      AND target = ANY(%s)
                      AND COALESCE(horizon, (target_end_date - origin_date) / 7) BETWEEN %s AND %s
                    """,
                    parameters=(start_date, end_date, eval_signals, null_horizon_min, null_horizon_max),
                )
                null_schema = {
                    "target": pl.String,
                    "origin_date": pl.Date,
                    "target_end_date": pl.Date,
                    "horizon": pl.Int32,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "null_wis": pl.Float64,
                    "null_log_wis": pl.Float64,
                }
                null_df = (
                    pl.DataFrame(null_rows, schema=null_schema, orient="row")
                    .with_columns(
                        nowcaster=pl.lit("null"),
                        artifact_id=pl.lit("null"),
                        wis=pl.col("null_wis"),
                        ae_median=pl.col("null_wis"),
                        l1_calibration=pl.lit(None, dtype=pl.Float64),
                        rel_wis=pl.lit(1.0),
                        log_wis=pl.col("null_log_wis"),
                        rel_log_wis=pl.lit(1.0),
                    )
                    .drop("null_wis", "null_log_wis")
                    .select(scores.columns)
                )
                scores = pl.concat([scores, null_df])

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
            truth_fc = f"{nowcasts_schema}.truth_fc"
            fan_pairs_tmp = f"{nowcasts_schema}.fan_pairs_tmp"
            hook.run(
                [
                    f"DROP TABLE IF EXISTS {truth_fc}",
                    f"CREATE TABLE {truth_fc} AS {_truth_query}",
                    f"DROP TABLE IF EXISTS {fan_pairs_tmp}",
                    f"CREATE TABLE {fan_pairs_tmp} (nowcaster TEXT, artifact_id TEXT, origin_date DATE, geo_value TEXT)",
                ]
            )

            for nowcaster, artifact_id in artifacts:
                score_table = f"{nowcaster}_{artifact_id}_scores"
                if (
                    hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{score_table}",))[0]
                    is None
                ):
                    continue
                sql = f"""
                    INSERT INTO {fan_pairs_tmp}
                    WITH ranked AS (
                        SELECT origin_date, geo_value,
                               ROW_NUMBER() OVER (ORDER BY AVG(rel_wis) ASC)  AS rn_best,
                               ROW_NUMBER() OVER (ORDER BY AVG(rel_wis) DESC) AS rn_worst
                        FROM {nowcasts_schema}.{score_table}
                        WHERE origin_date BETWEEN %s AND %s
                          AND rel_wis IS NOT NULL
                          AND wis > 0
                        GROUP BY origin_date, geo_value
                    )
                    SELECT %s, %s, origin_date, geo_value
                    FROM ranked
                    WHERE rn_best <= 5 OR rn_worst <= 5
                    """
                hook.logger.info("Rendered SQL", sql=sql)
                hook.run(sql, parameters=(start_date, end_date, nowcaster, artifact_id))

            pred_frames = []
            for nowcaster, artifact_id in artifacts:
                pred_table = f"{nowcaster}_{artifact_id}"
                score_table = f"{nowcaster}_{artifact_id}_scores"
                if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{pred_table}",))[0] is None:
                    continue
                sql = f"""
                    SELECT p.target, p.origin_date, p.target_end_date, p.horizon,
                           p.geo_type, p.geo_value,
                           p.output_type_id::double precision AS quantile_level,
                           p.value,
                           t.true_value,
                           aov.as_of_value,
                           s.rel_wis
                    FROM {nowcasts_schema}.{pred_table} p
                    JOIN {fan_pairs_tmp} fp
                        ON fp.nowcaster    = %s
                        AND fp.artifact_id = %s
                        AND fp.origin_date = p.origin_date
                        AND fp.geo_value   = p.geo_value
                    LEFT JOIN {truth_fc} t
                        ON t.target           = p.target
                        AND t.target_end_date = p.target_end_date
                        AND t.geo_type        = p.geo_type
                        AND t.geo_value       = p.geo_value
                    LEFT JOIN LATERAL (
                        SELECT MAX(v.value) AS as_of_value
                        FROM {versioned_schema}.{versioned_table} v
                        WHERE v.signal     = p.target
                          AND (v.time_value::date
                               - mod(EXTRACT(DOW FROM v.time_value::date)::int - {dow_int} + 7, 7)
                              ) = p.target_end_date
                          AND v.geo_type   = p.geo_type
                          AND v.geo_value  = p.geo_value
                          AND v.is_deleted = FALSE
                          AND v.report_ts_nominal_start <= p.origin_date
                          AND (v.report_ts_nominal_end IS NULL
                               OR v.report_ts_nominal_end > p.origin_date)
                    ) aov ON TRUE
                    LEFT JOIN {nowcasts_schema}.{score_table} s
                        ON s.target           = p.target
                        AND s.origin_date     = p.origin_date
                        AND s.target_end_date = p.target_end_date
                        AND s.geo_type        = p.geo_type
                        AND s.geo_value       = p.geo_value
                    WHERE p.output_type = 'quantile'
                      AND p.origin_date BETWEEN %s AND %s
                    """
                hook.logger.info("Rendered SQL", sql=sql)
                rows = hook.get_records(sql, parameters=(nowcaster, artifact_id, start_date, end_date))
                if rows:
                    pred_frames.append(
                        pl.DataFrame(rows, schema=pred_row_schema, orient="row").with_columns(
                            nowcaster=pl.lit(nowcaster),
                            artifact_id=pl.lit(artifact_id),
                            model=pl.lit(f"{nowcaster}/{artifact_id[:8]}"),
                        )
                    )

            predictions = (
                pl.concat(pred_frames)
                if pred_frames
                else pl.DataFrame(
                    schema={
                        **pred_row_schema,
                        "nowcaster": pl.String,
                        "artifact_id": pl.String,
                        "model": pl.String,
                    }
                )
            )

            with tempfile.TemporaryDirectory() as tmp_dir:
                scores_path = Path(tmp_dir) / "scores.parquet"
                scores.write_parquet(scores_path)
                versioning_path = Path(tmp_dir) / "versioning.parquet"
                versioning.write_parquet(versioning_path)
                predictions_path = Path(tmp_dir) / "predictions.parquet"
                predictions.write_parquet(predictions_path)
                html_path = Path(tmp_dir) / "nowcast_evaluation.html"
                from datetime import timezone

                notebook_env = {
                    **os.environ,
                    "NOWCAST_SCORES_PARQUET": str(scores_path),
                    "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                    "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                    "NOWCAST_PIPELINE_ID": pipeline_id,
                    "NOWCAST_EVAL_CONFIGS": json.dumps(annotated_configs),
                    "NOWCAST_GENERATED_AT": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                    **({"NOWCAST_VERSIONING_NOTES": versioning_notes} if versioning_notes else {}),
                    **({"NOWCAST_CROSS_MODEL_NOTES": cross_model_notes} if cross_model_notes else {}),
                    **({"NOWCAST_PER_MODEL_NOTES": per_model_notes} if per_model_notes else {}),
                }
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
                    raise RuntimeError(f"marimo export failed (exit {result.returncode})")

                _signal_prefix = "_".join(sorted(eval_signals))
                s3_key = (
                    f"nowcast_evaluation/{pipeline_id}/{_signal_prefix}_{start_date}_{end_date}_{preferred_dow}.html"
                )
                s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)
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
                    local_file = local_out / f"{_signal_prefix}_{start_date}_{end_date}_{preferred_dow}.html"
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
