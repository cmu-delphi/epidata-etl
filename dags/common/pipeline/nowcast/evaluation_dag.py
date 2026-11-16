"""Factory for the nowcast model-evaluation DAG."""

import json
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Param, task

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.nowcast.registry import annotate_artifact_ids
from dags.common.pipeline.utils.nowcast_container import DOW_TO_INT

# Airflow caps dynamic task mapping at max_map_length (default 1024). A wide
# backfill (many signals x report dates) can exceed that, so the run grid is
# batched into at most this many mapped tasks; each task runs its batch's
# containers serially. Grids at or under this size get one (config, date) pair
# per task, preserving full fan-out.
MAX_RUN_NOWCAST_TASKS = 1024


def fill_method_filter(fill_methods: list[str] | None) -> str:
    """Return an ``AND fill_method IN (...)`` clause for *fill_methods*, or an empty string if there are none."""
    if not fill_methods:
        return ""
    quoted = ", ".join(f"'{fill_method}'" for fill_method in fill_methods)
    return f"AND fill_method IN ({quoted})"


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
    max_prediction_value: float | None = None,
    coverage_horizons: list[int] | None = None,
    source: str | None = None,
    fill_methods: list[str] | None = None,
    training_exclusions: list[dict] | None = None,
    max_data_latency_weeks: int | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast_evaluation`` DAG object.

    Manually triggered with ``start_date``/``end_date`` params.  Runs every
    config in *eval_configs* for every report date returned by *date_query*
    (same contract as the backfill DAG's query), skipping (config, date) pairs
    that the backfill DAG also skips (see ``missing_report_dates``).  Once all runs finish it scores predictions
    against truth from ``{pipeline_id}_versioned.{versioned_table}``
    (latest-version values, reference dates snapped to the *preferred_dow* anchor),
    then renders the
    marimo notebook at *notebook_path* to HTML and uploads it to S3.

    A null (as-of snapshot) nowcast is also scored; ``rel_wis`` in model
    score tables is the model WIS divided by the null WIS.

    *fill_methods* limits every versioned read (model input, truth, null
    nowcast, versioning summary) to these ``fill_method`` values.  Set it when
    a geo has more than one fill method, so each cell has one row.

    *training_exclusions* must be the exclusions of the pipeline's nowcast and
    backfill DAGs: they are part of the artifact ID, so other exclusions give
    other artifacts. The notebook also leaves out all scores whose report time
    or reference time is in an exclusion window.

    *max_data_latency_weeks*: the notebook leaves out the keys whose as-of data
    has no value within this many weeks of the report week (see
    ``scoring_exclusions``). None compares all keys.

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    eval_configs = _expand_configs(eval_configs)
    _source = source or pipeline_id
    _geo_types = geo_types if geo_types is not None else ["state"]
    tags = [GLOBAL_CONST.TAG_BACKFILL, pipeline_id] + (extra_tags or [])
    nowcasts_schema = f"{pipeline_id}_nowcasts"
    versioned_schema = f"{pipeline_id}_versioned"
    eval_signals = list({cfg["signal"] for cfg in eval_configs})
    # Weekly anchor day of week (0=Sun..6=Sat). Truth, the null nowcast, and the
    # as-of snapshot all snap reference dates back to it, matching the anchor the
    # models stamp their predictions with (see run_delphirf's preferred_dow).
    dow_int = DOW_TO_INT[preferred_dow]
    _fill_method_filter = fill_method_filter(fill_methods)

    _truth_query = (
        Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(
            versioned_schema=versioned_schema,
            versioned_table=versioned_table,
            dow=dow_int,
            fill_method_filter=_fill_method_filter,
        )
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
            "force_score": Param(
                type="boolean",
                default=False,
                description="Score the models even if this run made no new nowcasts, e.g. after truth revisions.",
            ),
            "force_null_score": Param(
                type="boolean",
                default=False,
                description="Score the null nowcast even if this run made no new nowcasts.",
            ),
            "signals": Param(
                type="array",
                default=[],
                description="Signals to score/render. Empty list = all signals.",
                items={"type": "string"},
            ),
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
            """Cross eval_configs with report_dates, dropping pairs that ``missing_report_dates`` reports as finished.

            The grid is ordered by config, then by report date, so that a batch of
            ``batch_run_grid`` holds consecutive dates of one config.
            """
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.nowcast.dag import config_key
            from dags.common.pipeline.nowcast.registry import missing_report_dates

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            missing = missing_report_dates(
                hook,
                report_dates,
                {_source: [{**cfg, "geo_groups": [cfg["geo_type"]]} for cfg in eval_configs]},
                preferred_dow=preferred_dow,
                training_exclusions=training_exclusions,
            )[_source]
            return [
                {"nowcast_config": nowcast_config, "report_ts_nominal": report_date}
                for nowcast_config in eval_configs
                for report_date, keys in missing.items()
                if config_key(nowcast_config) in keys
            ]

        @task
        def init_nowcast_registry():
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            hook.run_locked(
                Path("include/sql/nowcasting/init_registry_check.sql").read_text(),
                Path("include/sql/nowcasting/init_registry_ddl.sql").read_text(),
                name="init_nowcast_registry",
            )
            hook.run(
                "ALTER TABLE nowcast_registry.model_artifacts ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT ''"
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
        def run_nowcast(run_specs: list[dict], **context):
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
                    context=context,
                    source=_source,
                    fill_methods=fill_methods,
                    training_exclusions=training_exclusions,
                )

        @task(trigger_rule="none_failed_min_one_success")
        def score(grid: list[dict], **context):
            """Score model predictions and the null nowcast, then compute rel_wis.

            Each kind is scored only if this run made new nowcasts or its force param is set.
            Models are also scored if an artifact has no score table, for example when the
            backfill DAG made all the nowcasts. The score tables keep earlier scores, so the
            render task can always run.
            """
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.nowcast.score_evaluation import score_nowcast_evaluation

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]
            signal_filter = set(context["params"].get("signals") or [])

            active_configs = [cfg for cfg in eval_configs if not signal_filter or cfg["signal"] in signal_filter]
            artifacts = [
                (cfg["model"], cfg["artifact_id"])
                for cfg in annotate_artifact_ids(hook, active_configs, preferred_dow, _source, training_exclusions)
                if cfg["artifact_id"]
            ]
            unscored = [
                f"{model}_{artifact_id}"
                for model, artifact_id in artifacts
                if hook.get_first(
                    "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NULL",
                    parameters=(
                        f"{nowcasts_schema}.{model}_{artifact_id}",
                        f"{nowcasts_schema}.{model}_{artifact_id}_scores",
                    ),
                )[0]
            ]
            if unscored:
                print(f"Artifacts with predictions but without a score table: {unscored}")

            score_models = bool(grid) or bool(unscored) or context["params"]["force_score"]
            score_null = bool(grid) or context["params"]["force_null_score"]
            if not (score_models or score_null):
                print("No new nowcasts and no force param set; keeping the existing scores")
                return

            score_nowcast_evaluation(
                hook,
                nowcasts_schema=nowcasts_schema,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow=dow_int,
                start_date=start_date,
                end_date=end_date,
                lookback_days=lookback_days,
                artifacts=artifacts,
                truth_query=_truth_query,
                fill_method_filter=_fill_method_filter,
                score_models=score_models,
                score_null=score_null,
            )

        # The notebook-generation worker queue has more memory than the default queue.
        @task(queue="notebook-generation")
        def render_evaluation_notebook(**context):
            import os
            import subprocess
            import tempfile

            import polars as pl
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.nowcast.assemble_evaluation import assemble_evaluation_data

            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]
            signal_filter = set(context["params"].get("signals") or [])

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            active_configs = [cfg for cfg in eval_configs if not signal_filter or cfg["signal"] in signal_filter]
            annotated_configs = annotate_artifact_ids(hook, active_configs, preferred_dow, _source, training_exclusions)
            artifacts = [
                (cfg["model"], cfg["artifact_id"]) for cfg in annotated_configs if cfg["artifact_id"] is not None
            ]
            active_signals = [s for s in eval_signals if not signal_filter or s in signal_filter]

            versioning_sql = PostgresHookDelphi.render_sql(
                Path("include/sql/nowcasting/versioning_summary.sql"),
                {
                    "versioned_schema": versioned_schema,
                    "versioned_table": versioned_table,
                    "signals": active_signals,
                    "start_date": start_date,
                    "end_date": end_date,
                    "fill_method_filter": _fill_method_filter,
                },
                context,
            )

            eval_data = assemble_evaluation_data(
                hook,
                nowcasts_schema=nowcasts_schema,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow_int=dow_int,
                start_date=start_date,
                end_date=end_date,
                artifacts=artifacts,
                annotated_configs=annotated_configs,
                eval_signals=active_signals,
                exclude_geos=exclude_geos,
                versioning_sql=versioning_sql,
                truth_query=_truth_query,
                max_prediction_value=max_prediction_value,
                fill_method_filter=_fill_method_filter,
                max_latency_weeks=max_data_latency_weeks,
                exclusions=training_exclusions,
            )
            scores = eval_data.scores
            versioning = eval_data.versioning
            predictions = eval_data.predictions
            context_data = eval_data.context_data
            coverage_df = eval_data.coverage
            annotated_configs = eval_data.annotated_configs

            with tempfile.TemporaryDirectory() as tmp_dir:
                from datetime import timezone

                _generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                s3_hook = S3Hook(aws_conn_id=GLOBAL_CONST.AWS_CONN_ID)

                # Astro DAG bundle paths contain ":" (a timestamp), which splits a PYTHONPATH entry.
                # A link in the temp dir gives the notebook a path without ":".
                dags_root_link = str(Path(tmp_dir) / "dags_root")
                os.symlink(Path(__file__).parent.parent.parent.parent, dags_root_link)

                for signal in sorted(active_signals):
                    sig_scores = scores.filter(pl.col("signal") == signal)
                    sig_predictions = predictions.filter(pl.col("signal") == signal)
                    sig_context = context_data.filter(pl.col("signal") == signal)
                    sig_coverage = coverage_df.filter(pl.col("signal") == signal)
                    sig_versioning = versioning.filter(pl.col("signal") == signal).drop("signal")
                    sig_stale_keys = eval_data.stale_keys.filter(pl.col("signal") == signal)

                    scores_path = Path(tmp_dir) / f"scores_{signal}.parquet"
                    predictions_path = Path(tmp_dir) / f"predictions_{signal}.parquet"
                    context_path = Path(tmp_dir) / f"context_{signal}.parquet"
                    coverage_path = Path(tmp_dir) / f"coverage_{signal}.parquet"
                    versioning_path = Path(tmp_dir) / f"versioning_{signal}.parquet"
                    stale_keys_path = Path(tmp_dir) / f"stale_keys_{signal}.parquet"
                    sig_scores.write_parquet(scores_path)
                    sig_predictions.write_parquet(predictions_path)
                    sig_context.write_parquet(context_path)
                    sig_coverage.write_parquet(coverage_path)
                    sig_versioning.write_parquet(versioning_path)
                    sig_stale_keys.write_parquet(stale_keys_path)

                    _existing_pp = os.environ.get("PYTHONPATH", "")
                    _base_env = {
                        **os.environ,
                        "PYTHONPATH": f"{dags_root_link}:{_existing_pp}" if _existing_pp else dags_root_link,
                        "NOWCAST_SCORES_PARQUET": str(scores_path),
                        "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                        "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                        "NOWCAST_CONTEXT_PARQUET": str(context_path),
                        "NOWCAST_COVERAGE_PARQUET": str(coverage_path),
                        "NOWCAST_STALE_KEYS_PARQUET": str(stale_keys_path),
                        "NOWCAST_SCORING_EXCLUSIONS": json.dumps(training_exclusions or []),
                        "NOWCAST_PIPELINE_ID": pipeline_id,
                        "NOWCAST_EVAL_CONFIGS": json.dumps(annotated_configs),
                        "NOWCAST_GENERATED_AT": _generated_at,
                        "NOWCAST_EXCLUDE_GEOS": json.dumps(list(exclude_geos or [])),
                        **({"NOWCAST_VERSIONING_NOTES": versioning_notes} if versioning_notes else {}),
                        **({"NOWCAST_CROSS_MODEL_NOTES": cross_model_notes} if cross_model_notes else {}),
                        **({"NOWCAST_PER_MODEL_NOTES": per_model_notes} if per_model_notes else {}),
                        **(
                            {"NOWCAST_MAX_PREDICTION_VALUE": str(max_prediction_value)}
                            if max_prediction_value is not None
                            else {}
                        ),
                        **(
                            {"NOWCAST_COVERAGE_HORIZONS": json.dumps(coverage_horizons)}
                            if coverage_horizons is not None
                            else {}
                        ),
                        **(
                            {"NOWCAST_MAX_LATENCY_WEEKS": str(max_data_latency_weeks)}
                            if max_data_latency_weeks is not None
                            else {}
                        ),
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

                # Generate and upload a sortable HTML index of all eval files in this prefix.
                from datetime import timezone

                from dags.common.pipeline.nowcast.eval_index import (
                    generate_eval_index_html,
                    parse_eval_filename,
                )

                s3_prefix = f"nowcast_evaluation/{pipeline_id}/"
                s3_objects = (
                    s3_hook.get_conn()
                    .list_objects_v2(Bucket=GLOBAL_CONST.AWS_S3_BUCKET, Prefix=s3_prefix)
                    .get("Contents", [])
                )
                index_entries = []
                for obj in s3_objects:
                    basename = obj["Key"].removeprefix(s3_prefix)
                    if basename == "index.html" or "/" in basename:
                        continue
                    meta = parse_eval_filename(basename)
                    if meta is None:
                        continue
                    index_entries.append(
                        {
                            **meta,
                            "updated": obj["LastModified"].astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                            "filename": basename,
                        }
                    )
                index_html = generate_eval_index_html(
                    index_entries,
                    pipeline=pipeline_id,
                    generated_at=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                )
                index_key = f"{s3_prefix}index.html"
                index_path = Path(tmp_dir) / "index.html"
                index_path.write_text(index_html)
                s3_hook.load_file(str(index_path), key=index_key, bucket_name=GLOBAL_CONST.AWS_S3_BUCKET, replace=True)
                print(
                    f"Uploaded eval index to s3://{GLOBAL_CONST.AWS_S3_BUCKET}/{index_key} ({len(index_entries)} entries)"
                )

                if os.getenv("RUNTIME_ENVIRONMENT") == "local":
                    airflow_home = Path(os.environ.get("AIRFLOW_HOME", "/usr/local/airflow"))
                    local_index = airflow_home / "notebooks" / pipeline_id / "index.html"
                    local_index.write_text(index_html)
                    print(f"Saved local index to {local_index}")

        grid = build_run_grid(get_report_dates())
        init_nowcast_registry() >> grid
        runs = run_nowcast.expand(run_specs=batch_run_grid(grid))
        # An empty grid skips runs; the grid upstream still lets score run.
        scored = score(grid)
        runs >> scored >> render_evaluation_notebook()

    return dag_obj
