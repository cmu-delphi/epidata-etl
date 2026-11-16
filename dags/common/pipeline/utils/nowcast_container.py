"""Runs the nowcast R image as a container, on Docker locally or in Astro via KubernetesPodOperator otherwise."""

import importlib
import json
import logging
import os
import shlex

import pendulum
from airflow.configuration import conf
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk.exceptions import AirflowFailException
from kubernetes.client.exceptions import ApiException

import dags.common.core.constants as GLOBAL_CONST
from dags.common.pipeline.nowcast.resources import PARALLEL_CORES_KEY, load_rules, resolve_pod_resources

logger = logging.getLogger("airflow.task")


NOWCAST_R_IMAGE = os.getenv("NOWCAST_R_IMAGE", "registry:5000/nowcast_r:latest")
NOWCAST_K8S_NAMESPACE = conf.get("kubernetes", "NAMESPACE", fallback="default")
NOWCAST_K8S_IMAGE_PULL_SECRET_NAME = os.getenv("DELPHI_GHCR_IMAGE_PULL_SECRET_NAME", "")

DOW_TO_INT = {"Sun": 0, "Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6}


def _parse_image_pull_secrets() -> list:
    """Build image pull secret refs from a single GHCR secret env value."""
    secret_name = NOWCAST_K8S_IMAGE_PULL_SECRET_NAME.strip()
    if not secret_name:
        return []

    k8s_models = importlib.import_module("kubernetes.client.models")

    return [k8s_models.V1LocalObjectReference(name=secret_name)]


def is_quota_rejection(error: Exception) -> bool:
    """Return True if Kubernetes refused to create the pod because the namespace ResourceQuota is full."""
    return isinstance(error, ApiException) and error.status == 403 and "exceeded quota" in str(error.body)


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
    fill_methods: list[str] | None = None,
) -> None:
    """Run one nowcast config for one report date via the nowcast R image.

    *nowcast_config* must have ``model``, ``signal``, and ``params`` keys, as in
    ``NOWCAST_CONFIGS``.  Temporal resolution (``"weekly"``/``"daily"``) is a
    member of ``params`` and travels with the rest of the bundle via
    ``--params``.  *versioned_schema* and *versioned_table* are passed to
    ``run_nowcast.R`` as the schema and table for versioned signal data.
    *preferred_dow* (``"Sun"``…``"Sat"``) sets the preferred day of week for
    resolving duplicate reporting-triangle cells.  *extra_args* are appended to
    the ``run_nowcast.R`` invocation (e.g. ``["--skip-existing"]``).  *source*
    is the registry source label; it defaults to *pipeline_id*.  *fill_methods*
    limits the imported rows to these ``fill_method`` values; None imports all rows.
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
            pendulum.parse(report_ts_nominal).to_date_string(),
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
        + (["--fill-methods", ",".join(fill_methods)] if fill_methods else [])
        + (extra_args or [])
    )
    pg_env = {
        "PGHOST": conn.host,
        "PGPORT": str(conn.port or 5432),
        "PGDATABASE": conn.schema,
        "PGUSER": conn.login,
        "PGPASSWORD": conn.password or "",
    }
    pod_attributes = {
        "pipeline": pipeline_id,
        "source": source or pipeline_id,
        "model": nowcast_config["model"],
        "signal": nowcast_config["signal"],
    }
    resources = resolve_pod_resources(load_rules(), pod_attributes, nowcast_config["geo_type"])
    parallel_cores = resources.pop(PARALLEL_CORES_KEY, None)
    env_vars = pg_env | ({"NOWCAST_PARALLEL_CORES": str(parallel_cores)} if parallel_cores else {})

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
                "parallel_cores": parallel_cores or 1,
            },
        )
        logger.info("Nowcast command: %s", " ".join(command))

        client = docker.from_env()
        client.images.pull(NOWCAST_R_IMAGE)
        container = client.containers.run(
            image=NOWCAST_R_IMAGE,
            command=command,
            environment=env_vars,
            network_mode="host",
            volumes={
                "/nowcast-src/delphi-api-nowcasters": {
                    "bind": "/app/delphi-api-nowcasters",
                    "mode": "ro",
                },
                "/nowcast-src/run_nowcast.R": {
                    "bind": "/app/run_nowcast.R",
                    "mode": "ro",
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
            raise AirflowFailException(f"Nowcast container exited with status {exit_status}; see logs above")
    else:
        task_id = f"nowcast_{pipeline_id}_{nowcast_config['model']}_{nowcast_config['signal']}"
        safe_task_id = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in task_id).lower()[:250]
        pull_secrets = _parse_image_pull_secrets() or None
        # Requests equal limits, like the deployment default, so pods keep the Guaranteed QoS class.
        container_resources = (
            importlib.import_module("kubernetes.client.models").V1ResourceRequirements(
                requests=resources, limits=resources
            )
            if resources
            else None
        )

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
                "resources": resources or "deployment default",
                "parallel_cores": parallel_cores or 1,
            },
        )
        # The Astro log view does not show the extra fields, so log the command as text.
        logger.info("Nowcast command: %s", shlex.join(command))

        pod_op = KubernetesPodOperator(
            task_id=safe_task_id,
            name=safe_task_id,
            namespace=NOWCAST_K8S_NAMESPACE,
            image=NOWCAST_R_IMAGE,
            # NOWCAST_R_IMAGE is a mutable branch tag, so nodes must check the registry each run.
            image_pull_policy="Always",
            cmds=command[:2],
            arguments=command[2:],
            env_vars=env_vars,
            in_cluster=True,
            get_logs=True,
            log_events_on_failure=True,
            # The full V1Pod dump goes into the exception message and hides the R error.
            log_pod_spec_on_failure=False,
            image_pull_secrets=pull_secrets,
            container_resources=container_resources,
            labels={
                "app.kubernetes.io/name": "epidata-etl",
                "app.kubernetes.io/component": "nowcast",
                "epidata.delphi.cmu.edu/pipeline": pipeline_id,
            },
        )
        # The task that runs this code is not pod_op, so a kill signal calls the on_kill of that task.
        # Use the on_kill of pod_op, which deletes the pod, so that the pod does not keep the CPU quota.
        if context:
            context["task"].on_kill = pod_op.on_kill
        try:
            pod_op.execute(context=context or {})
        except Exception as error:
            if is_quota_rejection(error):
                raise
            raise AirflowFailException(f"Nowcast pod failed and does not retry: {error}") from error
