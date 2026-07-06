"""A DAG to emit VERSIONED_ASSET events for a date range, triggering nowcast backfills."""

from datetime import datetime

from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

DAG_PARAMS = {
    "start_date": Param(type="string", format="date"),
    "end_date": Param(type="string", format="date"),
}


@dag(
    dag_id="nhsn_nowcast_backfill",
    schedule=None,
    start_date=datetime(2020, 2, 1),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_CONSUMER,
    ],
    params=DAG_PARAMS,
)
def nhsn_nowcast_backfill():
    @task
    def get_report_dates(**context) -> list[str]:
        hook = PostgresHookDelphi(postgres_conn_id=GLOBAL_CONST.PG_CONN_ID)
        rows = hook.get_records(
            """
            SELECT DISTINCT report_ts_nominal_start
            FROM nhsn_versioned.metadata_main_all_versions
            WHERE report_ts_nominal_start BETWEEN %s AND %s
            ORDER BY report_ts_nominal_start
            """,
            parameters=(context["params"]["start_date"], context["params"]["end_date"]),
        )
        return [str(row[0]) for row in rows]

    @task(
        outlets=[CONST.VERSIONED_ASSET],
        max_active_tis_per_dag=1,
        map_index_template="{{ report_date }}",
    )
    def emit_versioned_asset(report_date: str):
        yield Metadata(
            CONST.VERSIONED_ASSET,
            extra={"report_ts_nominal": report_date},
        )

    emit_versioned_asset.expand(report_date=get_report_dates())


nhsn_nowcast_backfill()
