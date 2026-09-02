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


def _simplify_vectors(value):
    """Mirror jsonlite::fromJSON(simplifyVector=TRUE): collapse length-1 scalar arrays to scalars."""
    if isinstance(value, dict):
        return {k: _simplify_vectors(v) for k, v in value.items()}
    if isinstance(value, list) and len(value) == 1 and isinstance(value[0], (str, int, float, bool)):
        return value[0]
    return value


def _get_completed_dates(hook, config: dict, base_params: dict, source: str) -> set[str]:
    """Return all report dates that have a registry entry for *config*.

    Checks train_data_end rather than prediction-table origin_date so that runs
    that exited cleanly with 0 predictions (report date predates training history)
    are not rescheduled on the next DAG run.  register_artifact writes the
    registry row before the empty-result bail-out in run_nowcast.R, so the
    registry is the authoritative record that a run occurred.
    """
    merged = _simplify_vectors({**config["params"], **base_params})
    registry_params = json.dumps(merged)
    rows = hook.get_records(
        "SELECT DISTINCT train_data_end::text FROM nowcast_registry.model_artifacts"
        " WHERE nowcaster = %s AND signal = %s AND source = %s AND params = %s::jsonb",
        parameters=(config["model"], config["signal"], source, registry_params),
    )
    return {row[0] for row in rows}


def _resolve_artifact_id(hook, config: dict, base_params: dict, source: str) -> str | None:
    """Return the registry artifact ID for *config*, or None if unregistered.

    Matched by exact jsonb equality on the model params merged with *base_params*
    — the probs/preferred_dow/temporal_resol that run_nowcast.R folds into
    model_args before hashing the artifact ID.

    Params are normalised with _simplify_vectors to match jsonlite's
    simplifyVector=TRUE behaviour (e.g. ["Mon"] -> "Mon") before comparison.
    """
    merged = _simplify_vectors({**config["params"], **base_params})
    registry_params = json.dumps(merged)
    row = hook.get_first(
        "SELECT artifact_id FROM nowcast_registry.model_artifacts"
        " WHERE nowcaster = %s AND signal = %s AND source = %s AND params = %s::jsonb LIMIT 1",
        parameters=(config["model"], config["signal"], source, registry_params),
    )
    return row[0] if row else None


def _annotate_artifact_ids(hook, configs: list[dict], base_params: dict, source: str) -> list[dict]:
    """Return each config in *configs* with its registry ``artifact_id`` attached."""
    return [{**config, "artifact_id": _resolve_artifact_id(hook, config, base_params, source)} for config in configs]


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
    snap_to_dow: bool = True,
    score_fill_forward: bool = True,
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
    _source = source or pipeline_id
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
        "exclusions": [],
    }

    _target_end_date_expr = (
        f"time_value::date - mod(EXTRACT(DOW FROM time_value::date)::int - {dow_int} + 7, 7)"
        if snap_to_dow
        else "time_value::date"
    )
    _truth_query = (
        Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(
            versioned_schema=versioned_schema,
            versioned_table=versioned_table,
            dow=dow_int,
            target_end_date_expr=_target_end_date_expr,
        )
    )

    if eval_dag_name is None:
        eval_dag_name = f"{pipeline_id}_nowcast_evaluation"

    with DAG(
        dag_id=eval_dag_name,
        schedule=None,
        start_date=datetime(2020, 2, 1),
        catchup=False,
        max_active_runs=1,
        tags=tags,
        params={
            "start_date": Param(type="string", format="date"),
            "end_date": Param(type="string", format="date"),
            "force_score": Param(type="boolean", default=False),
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

        @task(multiple_outputs=True)
        def build_run_grid(report_dates: list[str]) -> dict:
            """Cross eval_configs with report_dates, splitting into fitting vs cache-using runs.

            Dedup is against the registry (train_data_end), not the prediction table.
            Runs are classified per artifact: the first date of each refit window is a
            fitter; all subsequent dates within that window are cache users. The two sets
            are scheduled in separate mapped-task phases (fitting >> caching) so fitters
            always complete before their cache users start.
            """
            import os
            from datetime import date

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            refit_interval_days = int(os.environ.get("NOWCAST_REFIT_INTERVAL_DAYS", "28"))
            fitting_grid: list[dict] = []
            caching_grid: list[dict] = []

            for nowcast_config in eval_configs:
                existing_dates = _get_completed_dates(hook, nowcast_config, registry_base_params, _source)
                # Build the full intended schedule from report_dates, then filter
                # out already-completed dates. Computing the schedule from the full
                # date list (not just missing dates) keeps the fitting cadence
                # deterministic across partial runs: a failed fitting date stays in
                # the fitting list and gets refit, never silently demoted to caching.
                full_fitting: list[str] = []
                full_caching: list[str] = []
                last_fit_date: date | None = None
                for rd in report_dates:
                    dd = date.fromisoformat(rd[:10])
                    if last_fit_date is None or (dd - last_fit_date).days > refit_interval_days:
                        full_fitting.append(rd)
                        last_fit_date = dd
                    else:
                        full_caching.append(rd)
                n_new_fits = 0
                n_cached = 0
                for rd in full_fitting:
                    if rd[:10] not in existing_dates:
                        fitting_grid.append({"nowcast_config": nowcast_config, "report_ts_nominal": rd})
                        n_new_fits += 1
                for rd in full_caching:
                    if rd[:10] not in existing_dates:
                        caching_grid.append({"nowcast_config": nowcast_config, "report_ts_nominal": rd})
                        n_cached += 1
                n_done = sum(1 for rd in report_dates if rd[:10] in existing_dates)
                print(
                    f"{nowcast_config['model']}__{nowcast_config['signal']}: "
                    f"{len(report_dates)} total dates | "
                    f"{n_done} already done | "
                    f"{n_new_fits} new fit runs | "
                    f"{n_cached} new cached runs"
                )

            return {"fitting": fitting_grid, "caching": caching_grid}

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

        def _batch_run_grid(grid: list[dict]) -> list[list[dict]]:
            """Chunk a run list into at most ``MAX_RUN_NOWCAST_TASKS`` batches.

            Keeps the fan-out of the run_nowcast tasks under Airflow's map-length
            ceiling. When the grid fits, every batch holds a single (config, date) pair.
            """
            import math

            if not grid:
                return []
            n_batches = min(len(grid), MAX_RUN_NOWCAST_TASKS)
            batch_size = math.ceil(len(grid) / n_batches)
            return [grid[start : start + batch_size] for start in range(0, len(grid), batch_size)]

        batch_fitting_grid = task(task_id="batch_fitting_grid")(_batch_run_grid)
        batch_caching_grid = task(task_id="batch_caching_grid")(_batch_run_grid)

        _map_index_template = (
            "{{ run_specs[0]['nowcast_config']['model'] }}"
            "__{{ run_specs[0]['nowcast_config']['signal'] }}"
            "__{{ run_specs[0]['report_ts_nominal'] }}"
            "{% if run_specs|length > 1 %}..{{ run_specs[-1]['report_ts_nominal'] }}"
            " ({{ run_specs|length }}){% endif %}"
        )

        def _on_run_failure(context):
            import os
            import logging

            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            log = logging.getLogger("airflow.task")
            ti = context["task_instance"]
            run_specs = ti.xcom_pull(task_ids=ti.task_id, map_indexes=ti.map_index, key="run_specs") or []

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            for spec in run_specs:
                rd = spec["report_ts_nominal"][:10]
                cfg = spec["nowcast_config"]
                try:
                    hook.run(
                        "DELETE FROM nowcast_registry.model_artifacts"
                        " WHERE nowcaster = %s AND signal = %s AND source = %s"
                        " AND train_data_end = %s"
                        " AND (s3_model_uri IS NULL OR s3_model_uri ~ '^[0-9]+$')",
                        parameters=(cfg["model"], cfg["signal"], _source, rd),
                    )
                    log.info("Deleted orphaned registry row: %s %s %s", cfg["model"], cfg["signal"], rd)
                except Exception as exc:
                    if "ForeignKeyViolation" in type(exc).__name__ or "ForeignKeyViolation" in str(exc):
                        log.warning(
                            "Skipping registry cleanup for %s %s %s: predictions already exist (FK constraint)",
                            cfg["model"],
                            cfg["signal"],
                            rd,
                        )
                    else:
                        raise

            if os.environ.get("RUNTIME_ENVIRONMENT") == "local":
                try:
                    import docker

                    client = docker.from_env()
                    for spec in run_specs:
                        rd = spec["report_ts_nominal"][:10]
                        cfg = spec["nowcast_config"]
                        for container in client.containers.list(
                            filters={
                                "label": [
                                    f"nowcast.pipeline={pipeline_id}",
                                    f"nowcast.signal={cfg['signal']}",
                                    f"nowcast.report_date={rd}",
                                ]
                            }
                        ):
                            log.info("Stopping container %s", container.short_id)
                            container.stop(timeout=10)
                except Exception as exc:
                    log.warning("Container cleanup failed: %s", exc)
            else:
                try:
                    from kubernetes import client as k8s_client, config as k8s_config
                    from dags.common.pipeline.utils.nowcast_container import NOWCAST_K8S_NAMESPACE

                    k8s_config.load_incluster_config()
                    core = k8s_client.CoreV1Api()
                    for spec in run_specs:
                        rd = spec["report_ts_nominal"][:10]
                        cfg = spec["nowcast_config"]
                        label_selector = (
                            f"nowcast.pipeline={pipeline_id},nowcast.signal={cfg['signal']},nowcast.report-date={rd}"
                        )
                        pods = core.list_namespaced_pod(namespace=NOWCAST_K8S_NAMESPACE, label_selector=label_selector)
                        for pod in pods.items:
                            log.info("Deleting pod %s", pod.metadata.name)
                            core.delete_namespaced_pod(pod.metadata.name, NOWCAST_K8S_NAMESPACE)
                except Exception as exc:
                    log.warning("Pod cleanup failed: %s", exc)

        def _run_batch(run_specs: list[dict], **context):
            from dags.common.pipeline.utils.nowcast_container import run_nowcast_container

            context["task_instance"].xcom_push(key="run_specs", value=run_specs)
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
                )

        run_nowcast_fitting = task(
            pool="nowcast_containers",
            task_id="run_nowcast_fitting",
            map_index_template=_map_index_template,
            on_failure_callback=_on_run_failure,
        )(_run_batch)
        run_nowcast_caching = task(
            pool="nowcast_containers",
            task_id="run_nowcast_caching",
            map_index_template=_map_index_template,
            on_failure_callback=_on_run_failure,
            trigger_rule="all_done",
        )(_run_batch)

        @task(trigger_rule="all_done")
        def score(**context):
            """Score model predictions and the null nowcast, then compute rel_wis."""
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
            from dags.common.pipeline.nowcast.score_evaluation import score_nowcast_evaluation

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            start_date = context["params"]["start_date"]
            end_date = context["params"]["end_date"]
            signal_filter = set(context["params"].get("signals") or [])

            active_configs = [cfg for cfg in eval_configs if not signal_filter or cfg["signal"] in signal_filter]
            artifacts = [
                (cfg["model"], cfg["artifact_id"])
                for cfg in _annotate_artifact_ids(hook, active_configs, registry_base_params, _source)
                if cfg["artifact_id"]
            ]

            score_nowcast_evaluation(
                hook,
                nowcasts_schema=nowcasts_schema,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow=dow_int,
                snap_to_dow=snap_to_dow,
                score_fill_forward=score_fill_forward,
                start_date=start_date,
                end_date=end_date,
                lookback_days=lookback_days,
                geo_types=_geo_types,
                artifacts=artifacts,
                truth_query=_truth_query,
            )

        @task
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
            annotated_configs = _annotate_artifact_ids(hook, active_configs, registry_base_params, _source)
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
                },
                context,
            )

            eval_data = assemble_evaluation_data(
                hook,
                nowcasts_schema=nowcasts_schema,
                versioned_schema=versioned_schema,
                versioned_table=versioned_table,
                dow_int=dow_int,
                snap_to_dow=snap_to_dow,
                start_date=start_date,
                end_date=end_date,
                artifacts=artifacts,
                annotated_configs=annotated_configs,
                eval_signals=active_signals,
                exclude_geos=exclude_geos,
                versioning_sql=versioning_sql,
                truth_query=_truth_query,
                max_prediction_value=max_prediction_value,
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

                for signal in sorted(active_signals):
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

                    _dags_root = str(Path(__file__).parent.parent.parent.parent)
                    _existing_pp = os.environ.get("PYTHONPATH", "")
                    _base_env = {
                        **os.environ,
                        "PYTHONPATH": f"{_dags_root}:{_existing_pp}" if _existing_pp else _dags_root,
                        "NOWCAST_SCORES_PARQUET": str(scores_path),
                        "NOWCAST_VERSIONING_PARQUET": str(versioning_path),
                        "NOWCAST_PREDICTIONS_PARQUET": str(predictions_path),
                        "NOWCAST_CONTEXT_PARQUET": str(context_path),
                        "NOWCAST_COVERAGE_PARQUET": str(coverage_path),
                        "NOWCAST_PIPELINE_ID": pipeline_id,
                        "NOWCAST_SNAP_TO_DOW": "true" if snap_to_dow else "false",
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

        @task
        def score_gate(grid: dict, **context) -> None:
            # ensures the score section always runs even when both run grids are empty
            return

        grid = build_run_grid(get_report_dates())
        init_nowcast_registry() >> grid
        gate = score_gate(grid)
        fitting_runs = run_nowcast_fitting.expand(run_specs=batch_fitting_grid(grid["fitting"]))
        caching_runs = run_nowcast_caching.expand(run_specs=batch_caching_grid(grid["caching"]))
        fitting_runs >> caching_runs
        scored = score()
        [gate, caching_runs] >> scored >> render_evaluation_notebook()

    return dag_obj
