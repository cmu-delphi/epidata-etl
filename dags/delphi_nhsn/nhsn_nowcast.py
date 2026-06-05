"""Nowcasting pipeline for NHSN using epinowcast."""

import os
from datetime import datetime

from airflow.sdk import dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

NOWCAST_IMAGE = os.getenv("NOWCAST_R_IMAGE", "nowcast_r:latest")
DOCKER_NETWORK = os.getenv("NOWCAST_DOCKER_NETWORK", "airflow")
NOWCAST_SCHEMA = "nhsn_nowcast"
NOWCAST_TABLE = "epinowcast"
SIGNAL = "confirmed_admissions_covid_ew"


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
    def run_epinowcast(report_ts_nominal: str):
        import docker

        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        conn = hook.get_connection(GLOBAL_CONST.PG_CONN_ID)

        client = docker.from_env()
        logs = client.containers.run(
            image=NOWCAST_IMAGE,
            command="Rscript /app/run_nowcast.R",
            environment={
                "PGHOST": conn.host,
                "PGPORT": str(conn.port or 5432),
                "PGDATABASE": conn.schema,
                "PGUSER": conn.login,
                "PGPASSWORD": conn.password or "",
                "REPORT_DATE": report_ts_nominal,
                "SIGNAL": SIGNAL,
                "NOWCAST_SCHEMA": NOWCAST_SCHEMA,
                "NOWCAST_TABLE": NOWCAST_TABLE,
            },
            network=DOCKER_NETWORK,
            remove=True,
            detach=False,
            stdout=True,
            stderr=True,
        )
        print(logs.decode("utf-8"))

    config = resolve_config()
    run_epinowcast(config["report_ts_nominal"])


nhsn_nowcast()
