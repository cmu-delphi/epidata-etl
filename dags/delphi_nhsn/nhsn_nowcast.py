"""Nowcasting pipeline for NHSN signals."""

import os
from datetime import datetime

from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "nowcast_r:latest")
DOCKER_NETWORK = os.getenv("NOWCAST_DOCKER_NETWORK", "airflow")
NOWCAST_K8S_NAMESPACE = os.getenv("NOWCAST_K8S_NAMESPACE") or None

NOWCAST_CONFIGS = [
    {
        "model": "epinowcast",
        "signal": "confirmed_admissions_covid_ew",
        "args": ["--chains", "2", "--iter-warmup", "500", "--iter-sampling", "500"],
    },
    {
        "model": "delphirf",
        "signal": "confirmed_admissions_covid_ew",
        "args": ["--ref-lag", "182", "--lp-solver", "glpk", "--training-days", "365"],
    },
]


def _build_nowcast_command(model: str, signal: str, report_date: str, extra_args: list[str]) -> list[str]:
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
    ] + extra_args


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

    config = resolve_config()
    registry_ready = init_nowcast_registry()

    if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local":

        @task
        def run_nowcast(nowcast_config: dict, report_ts_nominal: str):
            import docker

            hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
            conn = hook.get_connection(GLOBAL_CONST.PG_CONN_ID)
            command = _build_nowcast_command(
                nowcast_config["model"],
                nowcast_config["signal"],
                report_ts_nominal,
                nowcast_config["args"],
            )
            client = docker.from_env()
            logs = client.containers.run(
                image=NOWCAST_IMAGE,
                command=command,
                environment={
                    "PGHOST": conn.host,
                    "PGPORT": str(conn.port or 5432),
                    "PGDATABASE": conn.schema,
                    "PGUSER": conn.login,
                    "PGPASSWORD": conn.password or "",
                },
                network=DOCKER_NETWORK,
                remove=True,
                detach=False,
                stdout=True,
                stderr=True,
            )
            print(logs.decode("utf-8"))

        expanded = run_nowcast.partial(report_ts_nominal=config["report_ts_nominal"]).expand(
            nowcast_config=NOWCAST_CONFIGS
        )
    else:
        from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

        @task
        def build_nowcast_commands(report_ts_nominal: str) -> list[list[str]]:
            return [
                _build_nowcast_command(cfg["model"], cfg["signal"], report_ts_nominal, cfg["args"])
                for cfg in NOWCAST_CONFIGS
            ]

        commands = build_nowcast_commands(config["report_ts_nominal"])
        expanded = KubernetesPodOperator.partial(
            task_id="run_nowcast",
            image=NOWCAST_IMAGE,
            namespace=NOWCAST_K8S_NAMESPACE,
            get_logs=True,
            env_vars={
                "PGHOST": "{{ conn.postgres_default.host }}",
                "PGPORT": "{{ conn.postgres_default.port or 5432 }}",
                "PGDATABASE": "{{ conn.postgres_default.schema }}",
                "PGUSER": "{{ conn.postgres_default.login }}",
                "PGPASSWORD": "{{ conn.postgres_default.password }}",
            },
        ).expand(arguments=commands)

    registry_ready >> expanded


nhsn_nowcast()
