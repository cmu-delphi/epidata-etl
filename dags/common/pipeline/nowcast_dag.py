"""Factory for the nowcast DAG."""

import os
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG, Asset, task

import dags.common.core.constants as GLOBAL_CONST

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "registry:5000/nowcast_r:latest")
NOWCAST_K8S_NAMESPACE = os.getenv("NOWCAST_K8S_NAMESPACE") or None


def make_nowcast_dag(
    pipeline_id: str,
    versioned_asset: Asset,
    nowcast_configs: list[dict],
    extra_tags: list[str] | None = None,
) -> DAG:
    """Return a ``{pipeline_id}_nowcast`` DAG object.

    Triggered by *versioned_asset* events; runs each config in *nowcast_configs*
    via the nowcast R image on Docker (local) or Kubernetes (non-local).

    Assign the return value to a module-level variable so Airflow's file
    scanner can discover it.
    """
    import json

    tags = [GLOBAL_CONST.TAG_ASSET_CONSUMER, pipeline_id] + (extra_tags or [])

    with DAG(
        dag_id=f"{pipeline_id}_nowcast",
        schedule=[versioned_asset],
        start_date=datetime(2020, 2, 1),
        catchup=False,
        tags=tags,
    ) as dag_obj:

        @task(inlets=[versioned_asset], multiple_outputs=True)
        def resolve_config(**context):
            from dags.common.pipeline.utils.helper_functions import (
                get_asset_metadata,
                print_asset_metadata,
            )

            triggering_asset_events = context["triggering_asset_events"]
            print_asset_metadata(triggering_asset_events, versioned_asset)
            asset_metadata = get_asset_metadata(triggering_asset_events, versioned_asset)
            return {"report_ts_nominal": asset_metadata["report_ts_nominal"]}

        @task
        def init_nowcast_registry():
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            hook.run_locked(
                Path("include/sql/nowcasting/init_registry_check.sql").read_text(),
                Path("include/sql/nowcasting/init_registry_ddl.sql").read_text(),
                name="init_nowcast_registry",
            )

        @task(map_index_template="{{ nowcast_config['model'] }}__{{ nowcast_config['signal'] }}")
        def run_nowcast(nowcast_config: dict, report_ts_nominal: str):
            from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            conn = hook.get_connection(GLOBAL_CONST.PG_CONN_ID)
            command = [
                "Rscript",
                "/app/run_nowcast.R",
                "--model",
                nowcast_config["model"],
                "--signal",
                nowcast_config["signal"],
                "--report-date",
                report_ts_nominal,
                "--pipeline",
                pipeline_id,
                "--params",
                json.dumps(nowcast_config["params"]),
            ]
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
                namespace = (
                    NOWCAST_K8S_NAMESPACE or open("/var/run/secrets/kubernetes.io/serviceaccount/namespace").read()
                )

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

        config = resolve_config()
        registry_ready = init_nowcast_registry()
        expanded = run_nowcast.partial(report_ts_nominal=config["report_ts_nominal"]).expand(
            nowcast_config=nowcast_configs
        )
        registry_ready >> expanded

    return dag_obj
