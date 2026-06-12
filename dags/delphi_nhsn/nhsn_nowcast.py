"""Nowcasting pipeline for NHSN signals."""

import os
from datetime import datetime

from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "nowcast_r:latest")
DOCKER_NETWORK = os.getenv("NOWCAST_DOCKER_NETWORK", "airflow")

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

    @task
    def run_nowcast(nowcast_config: dict, report_ts_nominal: str):
        import docker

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
            CONST.PIPELINE_ID,
        ] + nowcast_config["args"]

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

    config = resolve_config()
    registry_ready = init_nowcast_registry()
    expanded = run_nowcast.partial(report_ts_nominal=config["report_ts_nominal"]).expand(nowcast_config=NOWCAST_CONFIGS)
    registry_ready >> expanded


nhsn_nowcast()
