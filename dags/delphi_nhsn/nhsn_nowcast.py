"""Nowcasting pipeline for NHSN signals."""

import json
import os
from datetime import datetime

import docker
from airflow.sdk import dag, task
from kubernetes import client as k8s_client
from kubernetes import config as k8s_config
from kubernetes import watch

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "registry:5000/nowcast_r:latest")
NOWCAST_K8S_NAMESPACE = os.getenv("NOWCAST_K8S_NAMESPACE") or None


def _build_nowcast_command(model: str, signal: str, report_date: str, params: dict) -> list[str]:
    return [
        "Rscript",
        "/app/run_nowcast.R",
        "--model",
        model,
        "--signal",
        signal,
        "--report-date",
        report_date,
        "--pipeline",
        CONST.PIPELINE_ID,
        "--params",
        json.dumps(params),
    ]


@dag(
    dag_id="nhsn_nowcast",
    schedule=[CONST.VERSIONED_ASSET],
    start_date=datetime(2020, 2, 1),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID],
)
def nhsn_nowcast():
    @task(inlets=[CONST.VERSIONED_ASSET], multiple_outputs=True)
    def resolve_config(**context):
        from dags.common.pipeline.utils.helper_functions import get_asset_metadata, print_asset_metadata

        triggering_asset_events = context["triggering_asset_events"]
        print_asset_metadata(triggering_asset_events, CONST.VERSIONED_ASSET)
        asset_metadata = get_asset_metadata(triggering_asset_events, CONST.VERSIONED_ASSET)
        return {"report_ts_nominal": asset_metadata["report_ts_nominal"]}

    @task
    def init_nowcast_registry():
        from pathlib import Path

        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        hook.run_locked(
            Path("include/sql/nowcasting/init_registry_check.sql").read_text(),
            Path("include/sql/nowcasting/init_registry_ddl.sql").read_text(),
            name="init_nowcast_registry",
        )

    @task(map_index_template="{{ nowcast_config['model'] }}__{{ nowcast_config['signal'] }}")
    def run_nowcast(nowcast_config: dict, report_ts_nominal: str):
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        conn = hook.get_connection(GLOBAL_CONST.PG_CONN_ID)
        command = _build_nowcast_command(
            nowcast_config["model"],
            nowcast_config["signal"],
            report_ts_nominal,
            nowcast_config["params"],
        )
        pg_env = {
            "PGHOST": conn.host,
            "PGPORT": str(conn.port or 5432),
            "PGDATABASE": conn.schema,
            "PGUSER": conn.login,
            "PGPASSWORD": conn.password or "",
        }

        if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local":
            # this is to avoid setting up a whole complicated kubernetes
            # architecture locally. it's a real pain
            client = docker.from_env()
            # The sidecar's image store is isolated from the host's, and
            # won't notice that "latest" moved unless we pull explicitly.
            client.images.pull(NOWCAST_IMAGE)
            container = client.containers.run(
                image=NOWCAST_IMAGE,
                command=command,
                environment=pg_env,
                # DOCKER_HOST points at the DinD sidecar, which lives on the
                # compose "airflow" network. Containers it spawns don't see
                # compose service DNS by default, but host-mode containers
                # inherit DinD's own network namespace (and its DNS), so
                # "data-postgres" etc. resolve correctly.
                network_mode="host",
                # Overlays the bind-mounted nowcast/ source (see
                # nowcast-docker's volumes in common-services.yaml) over the
                # image's baked-in copy, so R changes take effect without
                # rebuilding the image.
                volumes={
                    "/nowcast-src/delphi-api-nowcasters": {"bind": "/app/delphi-api-nowcasters", "mode": "ro"},
                    "/nowcast-src/run_nowcast.R": {"bind": "/app/run_nowcast.R", "mode": "ro"},
                },
                detach=True,
            )
            try:
                # detach=True so a nonzero exit doesn't raise ContainerError,
                # which buries the R traceback inside a single-line exception
                # message. Printing the logs here puts them in the task's
                # normal log output instead, readable as separate lines.
                exit_status = container.wait()["StatusCode"]
                print(container.logs().decode("utf-8"))
            finally:
                container.remove()
            if exit_status != 0:
                raise RuntimeError(f"Nowcast container exited with status {exit_status}; see logs above")
        else:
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

    config = resolve_config()
    registry_ready = init_nowcast_registry()
    expanded = run_nowcast.partial(report_ts_nominal=config["report_ts_nominal"]).expand(
        nowcast_config=CONST.NOWCAST_CONFIGS
    )
    registry_ready >> expanded


nhsn_nowcast()
