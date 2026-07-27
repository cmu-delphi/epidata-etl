"""Runs the nowcast R image as a container, on Docker locally or Kubernetes otherwise."""

import json
import os

import dags.common.core.constants as GLOBAL_CONST

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "registry:5000/nowcast_r:latest")
NOWCAST_K8S_NAMESPACE = os.getenv("NOWCAST_K8S_NAMESPACE") or None

DOW_TO_INT = {"Sun": 0, "Mon": 1, "Tue": 2, "Wed": 3, "Thu": 4, "Fri": 5, "Sat": 6}


def run_nowcast_container(
    pipeline_id: str,
    nowcast_config: dict,
    report_ts_nominal: str,
    versioned_schema: str,
    versioned_table: str,
    preferred_dow: str,
    lookback_days: int,
    extra_args: list[str] | None = None,
) -> None:
    """Run one nowcast config for one report date via the nowcast R image.

    *nowcast_config* must have ``model``, ``signal``, and ``params`` keys, as in
    ``NOWCAST_CONFIGS``.  Temporal resolution (``"weekly"``/``"daily"``) is a
    member of ``params`` and travels with the rest of the bundle via
    ``--params``.  *versioned_schema* and *versioned_table* are passed to
    ``run_nowcast.R`` as the schema and table for versioned signal data.
    *preferred_dow* (``"Sun"``…``"Sat"``) sets the preferred day of week for
    resolving duplicate reporting-triangle cells.  *extra_args* are appended to
    the ``run_nowcast.R`` invocation (e.g. ``["--skip-existing"]``).  Raises
    ``RuntimeError`` when the container exits non-zero.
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
        + ["--versioned-schema", versioned_schema]
        + ["--versioned-table", versioned_table]
        + ["--preferred-dow", str(DOW_TO_INT[preferred_dow])]
        + ["--lookback-weeks", str(lookback_days // 7)]
        + (
            ["--exogenous-signals", ",".join(nowcast_config["exogenous_signals"])]
            if nowcast_config.get("exogenous_signals")
            else []
        )
        + (extra_args or [])
    )
    pg_env = {
        "PGHOST": conn.host,
        "PGPORT": str(conn.port or 5432),
        "PGDATABASE": conn.schema,
        "PGUSER": conn.login,
        "PGPASSWORD": conn.password or "",
    }

    if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local":
        import docker

        client = docker.from_env()
        client.images.pull(NOWCAST_IMAGE)
        container = client.containers.run(
            image=NOWCAST_IMAGE,
            command=command,
            environment=pg_env,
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
            raise RuntimeError(f"Nowcast container exited with status {exit_status}; see logs above")
    else:
        from kubernetes import client as k8s_client
        from kubernetes import config as k8s_config
        from kubernetes import watch

        k8s_config.load_incluster_config()
        core_v1 = k8s_client.CoreV1Api()
        namespace = NOWCAST_K8S_NAMESPACE or open("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read()

        pod = k8s_client.V1Pod(
            metadata=k8s_client.V1ObjectMeta(generate_name="nowcast-"),
            spec=k8s_client.V1PodSpec(
                restart_policy="Never",
                containers=[
                    k8s_client.V1Container(
                        name="nowcast",
                        image=NOWCAST_IMAGE,
                        command=command,
                        env=[k8s_client.V1EnvVar(name=kk, value=vv) for kk, vv in pg_env.items()],
                    )
                ],
            ),
        )
        created = core_v1.create_namespaced_pod(namespace=namespace, body=pod)
        pod_name = created.metadata.name

        watcher = watch.Watch()
        for event in watcher.stream(
            core_v1.list_namespaced_pod,
            namespace=namespace,
            field_selector=f"metadata.name={pod_name}",
            timeout_seconds=3600,
        ):
            phase = event["object"].status.phase
            if phase in ("Succeeded", "Failed"):
                watcher.stop()

        logs = core_v1.read_namespaced_pod_log(name=pod_name, namespace=namespace)
        print(logs)
        core_v1.delete_namespaced_pod(name=pod_name, namespace=namespace)

        if phase == "Failed":
            raise RuntimeError(f"Nowcast pod {pod_name} failed")
