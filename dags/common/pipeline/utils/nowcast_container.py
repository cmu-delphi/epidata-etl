"""Runs the nowcast R image as a container, on Docker locally or in Astro via KubernetesPodOperator otherwise."""

import hashlib
import json
import os
import importlib
import logging

import dags.common.core.constants as GLOBAL_CONST

from airflow.configuration import conf
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator


logger = logging.getLogger("airflow.task")


NOWCAST_R_IMAGE = os.getenv("NOWCAST_R_IMAGE", "registry:5000/nowcast_r:latest")
NOWCAST_K8S_NAMESPACE = conf.get("kubernetes", "NAMESPACE", fallback="default")
NOWCAST_K8S_IMAGE_PULL_SECRET_NAME = os.getenv("DELPHI_GHCR_IMAGE_PULL_SECRET_NAME", "")
_NOWCAST_PARALLEL_CORES = int(os.getenv("NOWCAST_PARALLEL_CORES", "1") or "1")
_LOCAL_MODEL_CACHE_BASE = "/nowcast-model-cache"

DOW_TO_INT = {"Sun": 0, "Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6}


def _local_model_cache_dir(nowcast_config: dict) -> str:
    """Stable filesystem path for the local model cache for a given config.

    Used only in local dev (DinD can't reach MinIO).  The key hashes
    (model, signal, params) — same inputs as R's artifact_id but without
    needing to replicate jsonlite's exact serialisation.
    """
    key = hashlib.sha256(
        json.dumps(
            {
                "model": nowcast_config["model"],
                "signal": nowcast_config["signal"],
                "params": nowcast_config["params"],
            },
            sort_keys=True,
        ).encode()
    ).hexdigest()[:16]
    return os.path.join(_LOCAL_MODEL_CACHE_BASE, key)


def _parse_image_pull_secrets() -> list:
    """Build image pull secret refs from a single GHCR secret env value."""
    secret_name = NOWCAST_K8S_IMAGE_PULL_SECRET_NAME.strip()
    if not secret_name:
        return []

    k8s_models = importlib.import_module("kubernetes.client.models")

    return [k8s_models.V1LocalObjectReference(name=secret_name)]


def run_nowcast_container(
    pipeline_id: str,
    nowcast_config: dict,
    report_ts_nominal: str,
    versioned_schema: str,
    versioned_table: str,
    preferred_dow: str,
    lookback_days: int,
    training_exclusions: list[dict] | None = None,
    extra_args: list[str] | None = None,
    context: dict | None = None,
    source: str | None = None,
) -> None:
    """Run one nowcast config for one report date via the nowcast R image.

    *nowcast_config* must have ``model``, ``signal``, and ``params`` keys, as in
    ``NOWCAST_CONFIGS``.  Temporal resolution (``"weekly"``/``"daily"``) is a
    member of ``params`` and travels with the rest of the bundle via
    ``--params``.  *versioned_schema* and *versioned_table* are passed to
    ``run_nowcast.R`` as the schema and table for versioned signal data.
    *preferred_dow* (``"Sun"``…``"Sat"``) sets the preferred day of week for
    resolving duplicate reporting-triangle cells.  *extra_args* are appended to
    the ``run_nowcast.R`` invocation (e.g. ``["--skip-existing"]``).
    """
    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
    conn = hook.get_connection(GLOBAL_CONST.PG_CONN_ID)
    command = (
        [
            "Rscript",
            "/app/run_nowcast.R",
            "--model",
            nowcast_config["model"],
            "--signal",
            nowcast_config["signal"],
            "--geo-type",
            ",".join(nowcast_config["geo_type"]),
            "--report-date",
            report_ts_nominal,
            "--pipeline",
            pipeline_id,
            "--params",
            json.dumps(nowcast_config["params"]),
        ]
        + ["--source", source or pipeline_id]
        + ["--versioned-schema", versioned_schema]
        + ["--versioned-table", versioned_table]
        + ["--preferred-dow", str(DOW_TO_INT[preferred_dow])]
        + ["--lookback-weeks", str(lookback_days // 7)]
        + ["--exclude-dates", json.dumps(training_exclusions or [])]
        + (extra_args or [])
    )
    pg_env = {
        "PGHOST": conn.host,
        "PGPORT": str(conn.port or 5432),
        "PGDATABASE": conn.schema,
        "PGUSER": conn.login,
        "PGPASSWORD": conn.password or "",
    }
    # S3 model caching runs in prod (K8s pods can reach S3 directly).
    # Skipped locally: nowcast containers run inside a DinD daemon that can't
    # reliably reach MinIO on the outer compose network.
    _s3_enabled = GLOBAL_CONST.RUNTIME_ENVIRONMENT != "local"
    s3_env = {
        key: val
        for key, val in {
            "AWS_S3_BUCKET": os.getenv("AWS_S3_BUCKET", "") if _s3_enabled else "",
            "AWS_ENDPOINT_URL": os.getenv("AWS_ENDPOINT_URL", ""),
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
            "AWS_DEFAULT_REGION": os.getenv("AWS_DEFAULT_REGION", ""),
            "NOWCAST_REFIT_INTERVAL_DAYS": os.getenv("NOWCAST_REFIT_INTERVAL_DAYS", ""),
            "NOWCAST_PARALLEL_CORES": os.getenv("NOWCAST_PARALLEL_CORES", ""),
        }.items()
        if val
    }
    gurobi_env = {
        key: val
        for key, val in {
            "GUROBI_TOKEN_SERVER": os.getenv("GUROBI_TOKEN_SERVER", ""),
            "GUROBI_TOKEN_SERVER_PASSWORD": os.getenv("GUROBI_TOKEN_SERVER_PASSWORD", ""),
        }.items()
        if val
    }
    container_env = {**pg_env, **s3_env, **gurobi_env}

    if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local":
        import docker

        logger.info(
            "Launching nowcast local Docker container",
            extra={
                "pipeline_id": pipeline_id,
                "model": nowcast_config["model"],
                "signal": nowcast_config["signal"],
                "image": NOWCAST_R_IMAGE,
                "report_ts_nominal": report_ts_nominal,
            },
        )
        logger.info("Nowcast command: %s", " ".join(command))

        client = docker.from_env()
        client.images.pull(NOWCAST_R_IMAGE)

        # Local model cache: the scheduler mounts /nowcast-model-cache from the
        # shared volume and can check for existing fits.  The same path is
        # mounted in DinD (where the container runs), so bind-mounting it into
        # the nowcast container works without going through MinIO.
        import pathlib

        local_model_dir = _local_model_cache_dir(nowcast_config)
        pathlib.Path(local_model_dir).mkdir(parents=True, exist_ok=True)
        has_cache = any(pathlib.Path(local_model_dir).rglob("*.rds"))
        container_env = {
            **container_env,
            "NOWCAST_MODEL_DIR": local_model_dir,
        }
        if has_cache:
            logger.info("Local model cache hit: %s", local_model_dir)

        container = client.containers.run(
            image=NOWCAST_R_IMAGE,
            command=command,
            environment=container_env,
            network_mode="host",
            labels={
                "nowcast.pipeline": pipeline_id,
                "nowcast.model": nowcast_config["model"],
                "nowcast.signal": nowcast_config["signal"],
                "nowcast.report_date": report_ts_nominal[:10],
            },
            volumes={
                "/nowcast-src/delphi-api-nowcasters": {
                    "bind": "/app/delphi-api-nowcasters",
                    "mode": "ro",
                },
                "/nowcast-src/run_nowcast.R": {
                    "bind": "/app/run_nowcast.R",
                    "mode": "ro",
                },
                "/nowcast-src/options.R": {
                    "bind": "/app/options.R",
                    "mode": "ro",
                },
                local_model_dir: {
                    "bind": local_model_dir,
                    "mode": "rw",
                },
            },
            detach=True,
        )
        try:
            exit_status = container.wait()["StatusCode"]
            print(container.logs().decode("utf-8"))
        finally:
            container.remove()
        if exit_status != 0:
            raise RuntimeError(f"Nowcast container exited with status {exit_status}; see logs above")
    else:
        task_id = f"nowcast_{pipeline_id}_{nowcast_config['model']}_{nowcast_config['signal']}"
        safe_task_id = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in task_id).lower()[:250]
        pull_secrets = _parse_image_pull_secrets() or None

        logger.info(
            "Launching nowcast KubernetesPodOperator task",
            extra={
                "task_id": safe_task_id,
                "pipeline_id": pipeline_id,
                "model": nowcast_config["model"],
                "signal": nowcast_config["signal"],
                "namespace": NOWCAST_K8S_NAMESPACE,
                "image": NOWCAST_R_IMAGE,
                "report_ts_nominal": report_ts_nominal,
                "command": command,
                "image_pull_secret_name": NOWCAST_K8S_IMAGE_PULL_SECRET_NAME,
                "has_image_pull_secrets": bool(pull_secrets),
            },
        )

        k8s_models = importlib.import_module("kubernetes.client.models")
        pod_op = KubernetesPodOperator(
            task_id=safe_task_id,
            name=safe_task_id,
            namespace=NOWCAST_K8S_NAMESPACE,
            image=NOWCAST_R_IMAGE,
            cmds=command[:2],
            arguments=command[2:],
            env_vars=container_env,
            in_cluster=True,
            get_logs=True,
            log_events_on_failure=True,
            image_pull_secrets=pull_secrets,
            container_resources=k8s_models.V1ResourceRequirements(
                requests={"cpu": str(_NOWCAST_PARALLEL_CORES)},
                limits={"cpu": str(_NOWCAST_PARALLEL_CORES)},
            ),
            labels={
                "app.kubernetes.io/name": "epidata-etl",
                "app.kubernetes.io/component": "nowcast",
                "epidata.delphi.cmu.edu/pipeline": pipeline_id,
                "nowcast.pipeline": pipeline_id,
                "nowcast.model": nowcast_config["model"],
                "nowcast.signal": nowcast_config["signal"],
                "nowcast.report-date": report_ts_nominal[:10],
            },
        )
        pod_op.execute(context=context or {})
