"""Manage the datalake asset for rvdss (RVDSS dashboard, Public Health Agency of Canada).

Unlike flusurv's GRASP API, RVDSS's live dashboard needs no bespoke fetch
logic at all: `RVD_CurrentWeekTable.csv` (despite its name, the whole current
season's data, one row per week x location) is a plain CSV served over a
simple GET, so this asset reuses the generic `HttpToS3Operator` directly.
All transformation (column renames, derived signals, geo classification)
happens in SQL during the pipeline stage -- see
include/sql/rvdss/normalize_table.sql.
"""

import re
from datetime import datetime

import pendulum
from airflow.sdk import Label, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_rvdss.utils.constants as CONST
from dags.common.asset.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)
from dags.delphi_rvdss.utils.rvdss_client import check_if_rvdss_updated

DAG_PARAMS = GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS


def _resolve_filename(context) -> str:
    return context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename") or context["ti"].xcom_pull(
        task_ids="check_for_updates", key="filename"
    )


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        f"{CONST.PIPELINE_ID}_asset",
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params=DAG_PARAMS,
)
def rvdss_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.RVDSS_PREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result(CONST.PIPELINE_ID, CONST.RVDSS_PREFIX)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                return "pull_from_dashboard"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with rvdss_backfill_asset")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        if check_if_rvdss_updated(
            GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, CONST.RVDSS_PREFIX
        ):
            result = make_asset_result(CONST.PIPELINE_ID, CONST.RVDSS_PREFIX)
            context["ti"].xcom_push(key="filename", value=result["filename"])
            return PokeReturnValue(is_done=True)
        return PokeReturnValue(is_done=False)

    pull_from_dashboard = HttpToS3Operator(
        task_id="pull_from_dashboard",
        http_conn_id=CONST.HTTP_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        endpoint=CONST.CURRENT_WEEK_TABLE_ENDPOINT,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='filename') or ti.xcom_pull(task_ids='check_for_updates', key='filename') }}",
        gzip_content=True,
        trigger_rule="none_failed_min_one_success",
    )

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = _resolve_filename(context)
        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    branch = branch_on_run_type()
    sensor = check_for_updates()
    asset_metadata = add_asset_metadata()

    branch >> Label("scheduled") >> sensor >> pull_from_dashboard >> asset_metadata
    branch >> Label("download") >> pull_from_dashboard >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


rvdss_asset()

if __name__ == "__main__":
    rvdss_asset().test()
