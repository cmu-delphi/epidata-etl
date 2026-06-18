"Manage the datalake assets for nickel."

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk import Label, Metadata, Param, dag, task

import dags.delphi_nickel.utils.constants as CONST
from dags.common.asset.operators.sftp_to_s3_operator import SFTPToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    throttle_asset_event,
)
from dags.common.core import constants as GLOBAL_CONST

DAG_PARAMS = GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    params=DAG_PARAMS
    | {
        "source_date": Param(default=None, type=["string", "null"], format="date"),
    },
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
)
def nickel_asset():
    @task(trigger_rule="none_failed_min_one_success")
    def generate_source_full_path(source_type="encountertype_pathogens", **context):
        source_date_param = context["params"].get("source_date")
        date_str = (
            pendulum.now().format("YYYYMMDD")
            if not source_date_param
            else pendulum.parse(source_date_param).format("YYYYMMDD")
        )
        file_name = f"{date_str}_{source_type}_000.parquet"  # "data.parquet" is a small sample I made
        return f"{CONST.SRC_PATH_PREFIX}/{source_type}/{date_str}/{file_name}"

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID
            )
            if context["params"].get("force_download_new") or not latest_file:
                return "generate_new_raw_filename"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nickel_backfill_assets")

    source_path = generate_source_full_path()

    check_for_updates = SFTPSensor(
        task_id="check_for_updates",
        path=source_path,
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
        sftp_conn_id=CONST.SSH_CONN_ID,
        trigger_rule="all_done_min_one_success",
    )

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename(**context):
        source_date_param = context["params"]["source_date"]
        file_date = pendulum.now() if not source_date_param else pendulum.parse(source_date_param)
        date_str = file_date.format("YYYYMMDD")
        timestamp_str = file_date.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        return f"{CONST.PIPELINE_ID}/{date_str}/{CONST.S3_FILEPREFIX}_{timestamp_str}.parquet"

    new_raw_filename = generate_new_raw_filename()

    pull_nickel_from_api = SFTPToS3Operator(
        task_id="pull_from_api",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        ssh_conn_id=CONST.SSH_CONN_ID,
        src_path=source_path,
        trigger_rule="all_done_min_one_success",
    )

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(generated_filename, **context):
        filename = (
            context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename")
            or context["ti"].xcom_pull(task_ids="check_for_updates", key="filename")
            or generated_filename
        )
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

    run_type = branch_on_run_type()
    asset_metadata = add_asset_metadata(new_raw_filename)
    source_path >> run_type

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> check_for_updates >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nickel_asset()

if __name__ == "__main__":
    nickel_asset().test()
