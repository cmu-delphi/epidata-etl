"""Factory for the nowcast model-evaluation DAG."""

import json
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Param, task

import dags.common.core.constants as GLOBAL_CONST

# Mirrors the --probs default in nowcast/run_nowcast.R, which merges them into
# the params that determine an artifact ID; needed to match registry rows.
DEFAULT_PROBS = [0.05, 0.10, 0.20, 0.50, 0.80, 0.90, 0.95]


def make_nowcast_evaluation_dag(
    pipeline_id: str,
    eval_configs: list[dict],
    date_query: str,
    notebook_path: str,
    versioned_schema: str,
    versioned_table: str,
    preferred_dow: str,
    temporal_resolution: str,
    extra_tags: list[str] | None = None,
    versioning_notes: str | None = None,
    cross_model_notes: str | None = None,
    per_model_notes: str | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast_evaluation`` DAG object.

    Manually triggered with ``start_date``/``end_date`` params.  Runs every
    config in *eval_configs* for every report date returned by *date_query*
    (same contract as the backfill DAG's query), skipping (config, date) pairs
    whose predictions already exist.  Once all runs finish it scores predictions
    against truth from ``{pipeline_id}_versioned.main`` (latest-version values,
    Wednesday-snapped target dates), then renders the marimo notebook at
    *notebook_path* to HTML and uploads it to S3.

    A null (as-of snapshot) nowcast is also scored; ``rel_wis`` in model
    score tables is the model WIS divided by the null WIS.

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    tags = [GLOBAL_CONST.TAG_BACKFILL, pipeline_id] + (extra_tags or [])
    nowcasts_schema = f"{pipeline_id}_nowcasts"
    versioned_schema = f"{pipeline_id}_versioned"
    eval_signals = list({cfg["signal"] for cfg in eval_configs})

    _truth_query = Path("include/sql/nowcasting/truth_query.sql").read_text().format(versioned_schema=versioned_schema)

    with DAG(
        dag_id=f"{pipeline_id}_nowcast_evaluation",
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
            from datetime import date as _date

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            dow_int = {"Sun": 0, "Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6}[preferred_dow]
            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            rows = hook.get_records(
                date_query,
                parameters=(context["params"]["start_date"], context["params"]["end_date"]),
            )
            return [str(row[0]) for row in rows if int(_date.fromisoformat(str(row[0])[:10]).strftime("%w")) == dow_int]

        @task
        def build_run_grid(report_dates: list[str]) -> list[dict]:
            """Cross eval_configs with report_dates, dropping pairs already nowcast.

            A config's artifact ID is resolved by structural jsonb match against
            the registry rather than by recomputing the R-side hash; jsonb
            equality ignores key order and numeric formatting.
            """
            import json

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            grid = []
            for nowcast_config in eval_configs:
                registry_params = json.dumps({**nowcast_config["params"], "probs": DEFAULT_PROBS})
                artifact_ids = hook.get_records(
                    """
                    SELECT DISTINCT artifact_id FROM nowcast_registry.model_artifacts
                    WHERE nowcaster = %s AND signal = %s AND params = %s::jsonb
                    """,
                    parameters=(nowcast_config["model"], nowcast_config["signal"], registry_params),
                )
                existing_dates: set[str] = set()
                if artifact_ids:
                    table = f"{nowcast_config['model']}_{artifact_ids[0][0]}"
                    if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{table}",))[0]:
                        existing = hook.get_records(
                            f"SELECT DISTINCT origin_date::text FROM {nowcasts_schema}.{table} WHERE target = %s",
                            parameters=(nowcast_config["signal"],),
                        )
                        existing_dates = {row[0] for row in existing}
                missing = [report_date for report_date in report_dates if report_date[:10] not in existing_dates]
                print(
                    f"{nowcast_config['model']}__{nowcast_config['signal']}: "
                    f"{len(report_dates) - len(missing)} of {len(report_dates)} report dates already nowcast"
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

        @task(
            max_active_tis_per_dag=4,
            map_index_template=(
                "{{ run_spec['nowcast_config']['model'] }}"
                "__{{ run_spec['nowcast_config']['signal'] }}"
                "__{{ run_spec['report_ts_nominal'] }}"
            ),
        )
        def run_nowcast(run_spec: dict):
            from dags.common.pipeline.utils.nowcast_container import run_nowcast_container

            run_nowcast_container(
                pipeline_id,
                run_spec["nowcast_config"],
                run_spec["report_ts_nominal"],
                extra_args=["--skip-existing"],
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                preferred_dow=preferred_dow,
                temporal_resolution=temporal_resolution,
            )

        @task(trigger_rule="none_failed_min_one_success")
        def score_nowcasts(**context):
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]

            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute(f"CREATE TEMP TABLE truth_tmp AS {_truth_query}")

                    artifacts = []
                    for cfg in eval_configs:
                        registry_params = json.dumps({**cfg["params"], "probs": DEFAULT_PROBS})
                        cur.execute(
                            "SELECT artifact_id FROM nowcast_registry.model_artifacts"
                            " WHERE nowcaster = %s AND signal = %s AND params = %s::jsonb LIMIT 1",
                            (cfg["model"], cfg["signal"], registry_params),
                        )
                        row = cur.fetchone()
                        if row:
                            artifacts.append((cfg["model"], row[0]))

                    for nowcaster, artifact_id in artifacts:
                        table = f"{nowcaster}_{artifact_id}"
                        cur.execute("SELECT to_regclass(%s)", (f"{nowcasts_schema}.{table}",))
                        if cur.fetchone()[0] is None:
                            continue
                        score_table = f"{table}_scores"
                        print(f"Scoring {nowcasts_schema}.{table} into {score_table}")
                        cur.execute(
                            Path("include/sql/nowcasting/score_table_ddl.sql")
                            .read_text()
                            .format(schema=nowcasts_schema, score_table=score_table)
                        )
                        cur.execute(
                            Path("include/sql/nowcasting/compute_scores.sql")
                            .read_text()
                            .format(
                                schema=nowcasts_schema,
                                table=table,
                                score_table=score_table,
                                truth_table="truth_tmp",
                            ),
                            {"start_date": start_date, "end_date": end_date},
                        )
                conn.commit()
            finally:
                conn.close()

        @task(trigger_rule="none_failed_min_one_success")
        def score_null_nowcast(**context):
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            ddl = Path("include/sql/nowcasting/null_score_ddl.sql").read_text()
            score_template = Path("include/sql/nowcasting/score_null_nowcast.sql").read_text()
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]

            conn = hook.get_conn()
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT to_regclass(%s)", (f"{nowcasts_schema}.null_scores",))
                    already_scored_filter = (
                        f" AND report_ts_nominal_start NOT IN ("
                        f"SELECT DISTINCT origin_date FROM {nowcasts_schema}.null_scores"
                        f" WHERE origin_date BETWEEN %(start_date)s AND %(end_date)s)"
                        if cur.fetchone()[0] is not None
                        else ""
                    )
                    date_source = (
                        f"SELECT DISTINCT report_ts_nominal_start"
                        f" FROM {versioned_schema}.metadata_main_all_versions"
                        f" WHERE report_ts_nominal_start BETWEEN %(start_date)s AND %(end_date)s"
                        f"{already_scored_filter}"
                    )

                    cur.execute(f"CREATE TEMP TABLE truth_tmp AS {_truth_query}")
                    cur.execute(ddl.format(schema=nowcasts_schema))
                    cur.execute(
                        score_template.format(
                            schema=nowcasts_schema,
                            truth_table="truth_tmp",
                            null_nowcast_query=Path("include/sql/nowcasting/null_nowcast_query.sql")
                            .read_text()
                            .format(versioned_schema=versioned_schema, date_source=date_source),
                        ),
                        {"start_date": start_date, "end_date": end_date},
                    )
                conn.commit()
            finally:
                conn.close()

        @task(trigger_rule="none_failed_min_one_success")
        def compute_rel_wis(**context):
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            if hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.null_scores",))[0] is None:
                print(f"{nowcasts_schema}.null_scores does not exist; skipping rel_wis update")
                return

            artifacts = []
            for cfg in eval_configs:
                registry_params = json.dumps({**cfg["params"], "probs": DEFAULT_PROBS})
                row = hook.get_first(
                    "SELECT artifact_id FROM nowcast_registry.model_artifacts"
                    " WHERE nowcaster = %s AND signal = %s AND params = %s::jsonb LIMIT 1",
                    parameters=(cfg["model"], cfg["signal"], registry_params),
                )
                if row and row[0]:
                    artifacts.append((cfg["model"], row[0]))
            for nowcaster, artifact_id in artifacts:
                score_table = f"{nowcaster}_{artifact_id}_scores"
                if (
                    hook.get_first("SELECT to_regclass(%s)", parameters=(f"{nowcasts_schema}.{score_table}",))[0]
                    is None
                ):
                    continue
                hook.run(
                    f"""
                    UPDATE {nowcasts_schema}.{score_table} ss
                    SET rel_wis   = ss.wis / ns.null_wis,
                        scored_at = now()
                    FROM {nowcasts_schema}.null_scores ns
                    WHERE ss.target          = ns.target
                      AND ss.origin_date     = ns.origin_date
                      AND ss.target_end_date = ns.target_end_date
                      AND ss.geo_type        = ns.geo_type
                      AND ss.geo_value       = ns.geo_value
                      AND ns.null_wis > 0
                    """
                )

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

            annotated_configs = []
            for cfg in eval_configs:
                registry_params = json.dumps({**cfg["params"], "probs": DEFAULT_PROBS})
                row = hook.get_first(
                    """
                    SELECT artifact_id FROM nowcast_registry.model_artifacts
                    WHERE nowcaster = %s AND signal = %s AND params = %s::jsonb
                    LIMIT 1
                    """,
                    parameters=(cfg["model"], cfg["signal"], registry_params),
                )
                annotated_configs.append({**cfg, "artifact_id": row[0] if row else None})

            artifacts = [
                (cfg["model"], cfg["artifact_id"]) for cfg in annotated_configs if cfg.get("artifact_id") is not None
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
                           geo_type, geo_value, wis, ae_median, l1_calibration, rel_wis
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
                null_rows = hook.get_records(
                    f"""
                    SELECT target, origin_date, target_end_date, geo_type, geo_value, null_wis
                    FROM {nowcasts_schema}.null_scores
                    WHERE origin_date BETWEEN %s AND %s
                      AND target = ANY(%s)
                    """,
                    parameters=(start_date, end_date, eval_signals),
                )
                null_schema = {
                    "target": pl.String,
                    "origin_date": pl.Date,
                    "target_end_date": pl.Date,
                    "geo_type": pl.String,
                    "geo_value": pl.String,
                    "null_wis": pl.Float64,
                }
                null_df = (
                    pl.DataFrame(null_rows, schema=null_schema, orient="row")
                    .with_columns(
                        nowcaster=pl.lit("null"),
                        artifact_id=pl.lit("null"),
                        horizon=pl.lit(None, dtype=pl.Int32),
                        wis=pl.col("null_wis"),
                        ae_median=pl.col("null_wis"),
                        l1_calibration=pl.lit(None, dtype=pl.Float64),
                        rel_wis=pl.lit(1.0),
                    )
                    .drop("null_wis")
                    .select(scores.columns)
                )
                scores = pl.concat([scores, null_df])

            versioning_rows = hook.get_records(
                f"""
                SELECT
                    geo_type,
                    geo_value,
                    time_value::date AS reference_date,
                    COUNT(DISTINCT report_ts_nominal_start) AS n_revisions,
                    CASE WHEN MAX(value) > 0
                         THEN (MAX(value) - MIN(value)) / MAX(value)
                         ELSE 0.0 END AS rel_spread,
                    (MAX(report_ts_nominal_start)::date - time_value::date) / 7 AS weeks_to_final
                FROM {versioned_schema}.main -- TODO this should be a param too
                WHERE is_deleted = FALSE
                  AND signal = ANY(%(signals)s)
                  AND time_value BETWEEN %(start_date)s AND %(end_date)s
                GROUP BY geo_type, geo_value, time_value::date
                """,
                parameters={"start_date": start_date, "end_date": end_date, "signals": eval_signals},
            )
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
            pred_frames = []
            pred_conn = hook.get_conn()
            try:
                with pred_conn.cursor() as cur:
                    cur.execute(f"CREATE TEMP TABLE truth_fc AS {_truth_query}")
                    cur.execute(
                        "CREATE TEMP TABLE fan_pairs_tmp"
                        " (nowcaster TEXT, artifact_id TEXT, origin_date DATE, geo_value TEXT)"
                    )
                    for nowcaster, artifact_id in artifacts:
                        score_table = f"{nowcaster}_{artifact_id}_scores"
                        cur.execute("SELECT to_regclass(%s)", (f"{nowcasts_schema}.{score_table}",))
                        if cur.fetchone()[0] is None:
                            continue
                        cur.execute(
                            f"""
                            INSERT INTO fan_pairs_tmp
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
                            """,
                            (start_date, end_date, nowcaster, artifact_id),
                        )
                    for nowcaster, artifact_id in artifacts:
                        pred_table = f"{nowcaster}_{artifact_id}"
                        score_table = f"{nowcaster}_{artifact_id}_scores"
                        cur.execute("SELECT to_regclass(%s)", (f"{nowcasts_schema}.{pred_table}",))
                        if cur.fetchone()[0] is None:
                            continue
                        cur.execute(
                            f"""
                            SELECT p.target, p.origin_date, p.target_end_date, p.horizon,
                                   p.geo_type, p.geo_value,
                                   p.output_type_id::double precision AS quantile_level,
                                   p.value,
                                   t.true_value,
                                   aov.as_of_value,
                                   s.rel_wis
                            FROM {nowcasts_schema}.{pred_table} p
                            JOIN fan_pairs_tmp fp
                                ON fp.nowcaster    = %s
                                AND fp.artifact_id = %s
                                AND fp.origin_date = p.origin_date
                                AND fp.geo_value   = p.geo_value
                            LEFT JOIN truth_fc t
                                ON t.target           = p.target
                                AND t.target_end_date = p.target_end_date
                                AND t.geo_type        = p.geo_type
                                AND t.geo_value       = p.geo_value
                            LEFT JOIN LATERAL (
                                SELECT MAX(v.value) AS as_of_value
                                FROM {versioned_schema}.main v
                                WHERE v.signal     = p.target
                                  AND (v.time_value::date
                                       - mod(EXTRACT(DOW FROM v.time_value::date)::int + 4, 7)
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
                            """,
                            (nowcaster, artifact_id, start_date, end_date),
                        )
                        rows = cur.fetchall()
                        if rows:
                            pred_frames.append(
                                pl.DataFrame(rows, schema=pred_row_schema, orient="row").with_columns(
                                    nowcaster=pl.lit(nowcaster),
                                    artifact_id=pl.lit(artifact_id),
                                    model=pl.lit(f"{nowcaster}/{artifact_id[:8]}"),
                                )
                            )
                pred_conn.commit()
            finally:
                pred_conn.close()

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
                    env={
                        **os.environ,
                        "NOWCAST_SCORES_PARQUET": str(scores_path),
                        "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                        "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                        "NOWCAST_PIPELINE_ID": pipeline_id,
                        "NOWCAST_EVAL_CONFIGS": json.dumps(annotated_configs),
                        **({"NOWCAST_VERSIONING_NOTES": versioning_notes} if versioning_notes else {}),
                        **({"NOWCAST_CROSS_MODEL_NOTES": cross_model_notes} if cross_model_notes else {}),
                        **({"NOWCAST_PER_MODEL_NOTES": per_model_notes} if per_model_notes else {}),
                    },
                )
                if result.returncode != 0:
                    print(result.stdout)
                    print(result.stderr)
                    notebook_env = {
                        **os.environ,
                        "NOWCAST_SCORES_PARQUET": str(scores_path),
                        "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                        "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                        "NOWCAST_PIPELINE_ID": pipeline_id,
                        **({"NOWCAST_VERSIONING_NOTES": versioning_notes} if versioning_notes else {}),
                        **({"NOWCAST_CROSS_MODEL_NOTES": cross_model_notes} if cross_model_notes else {}),
                        **({"NOWCAST_PER_MODEL_NOTES": per_model_notes} if per_model_notes else {}),
                    }
                    script_path = Path(tmp_dir) / "notebook_debug.py"
                    subprocess.run(
                        ["python", "-m", "marimo", "export", "script", notebook_path, "-o", str(script_path)],
                        env=os.environ,
                        check=False,
                    )
                    if script_path.exists():
                        subprocess.run(["python", str(script_path)], env=notebook_env, check=False)
                    raise RuntimeError(f"marimo export failed (exit {result.returncode})")

                s3_key = f"nowcast_evaluation/{pipeline_id}/{start_date}_{end_date}.html"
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
                    local_file = local_out / f"{start_date}_{end_date}.html"
                    shutil.copy(html_path, local_file)
                    print(f"Saved local copy to {local_file}")

        @task
        def score_gate(grid: list[dict], **context) -> None:
            from airflow.exceptions import AirflowSkipException

            if not grid and not context["params"]["force_score"]:
                raise AirflowSkipException("Empty run grid and force_score=False")

        grid = build_run_grid(get_report_dates())
        init_nowcast_registry() >> grid
        gate = score_gate(grid)
        runs = run_nowcast.expand(run_spec=grid)
        null_scored = score_null_nowcast()
        model_scored = score_nowcasts()
        gate >> [model_scored, null_scored]
        runs >> [model_scored, null_scored]
        [model_scored, null_scored] >> compute_rel_wis() >> render_evaluation_notebook()

    return dag_obj
