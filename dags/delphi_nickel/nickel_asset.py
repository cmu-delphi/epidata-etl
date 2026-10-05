"Manage the datalake assets for nickel."

import re
from datetime import datetime

import pendulum
import structlog
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import Label, Metadata, Param, PokeReturnValue, dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.delphi_nickel.utils.constants as CONST
from dags.common.asset.operators.sftp_to_s3_operator import SFTPToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    throttle_asset_event,
)
from dags.common.core import constants as GLOBAL_CONST

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        # Overrides the global -1: each pull carries all of history, so the pipeline narrows it.
        "time_window_days": Param(
            default=CONST.TIME_WINDOW_DAYS,
            type="integer",
            description=(
                "Days of history, back from the source date, that normalize keeps and "
                "that versioning scans for previous versions. -1 processes the pull in full."
            ),
        )
    }
)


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
    @task(trigger_rule="none_failed_min_one_success", multiple_outputs=True)
    def generate_source_full_path(source_type=CONST.SOURCE_TYPE, **context):
        source_date_param = context["params"].get("source_date")
        date_str = (
            pendulum.now().format("YYYYMMDD")
            if not source_date_param
            else pendulum.parse(source_date_param).format("YYYYMMDD")
        )
        file_name = f"{date_str}_{source_type}_000.parquet"
        return {
            "source_path": f"{CONST.SRC_PATH_PREFIX}/{source_type}/{date_str}/{file_name}",
            "date_str": date_str,
        }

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

    source_info = generate_source_full_path()

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=7 * 24 * 60 * 60,
        mode="reschedule",
        trigger_rule="all_done_min_one_success",
    )
    def check_for_updates(source_type=CONST.SOURCE_TYPE, **context):
        logger = structlog.get_logger("airflow.task")

        # Re-derive "today" each poke: a reschedule-mode sensor lives up to its
        # 7-day timeout, so a date fixed at run start would pin it to a stale
        # dated path.
        latest_s3_file = get_s3_latest_file_metadata(
            GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID
        )
        today = pendulum.now()
        earliest_allowed = today.subtract(days=CONST.MAX_LOOKBACK_DAYS)
        # Resume after the last ingested day, capped at MAX_LOOKBACK_DAYS.
        start_date = (
            max(pendulum.from_format(latest_s3_file.source_date, "YYYYMMDD").add(days=1), earliest_allowed)
            if latest_s3_file
            else today
        )

        hook = SFTPHook(CONST.SSH_CONN_ID)
        candidate = start_date
        while candidate <= today:
            date_str = candidate.format("YYYYMMDD")
            file_name = f"{date_str}_{source_type}_000.parquet"
            source_path = f"{CONST.SRC_PATH_PREFIX}/{source_type}/{date_str}/{file_name}"
            if hook.isfile(source_path):
                logger.info("Found new source file.", source_path=source_path, source_date=date_str)
                return PokeReturnValue(is_done=True, xcom_value=source_path)
            candidate = candidate.add(days=1)

        logger.info(
            "No new source file found yet.",
            checked_from=start_date.format("YYYYMMDD"),
            checked_through=today.format("YYYYMMDD"),
        )
        return PokeReturnValue(is_done=False)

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
        # check_for_updates discovers the actual dated path fresh each poke
        # (see its docstring comment); fall back to the path generated at DAG-run
        # start for the manual branches, where check_for_updates never runs.
        src_path="{{ ti.xcom_pull(task_ids='check_for_updates') or"
        " ti.xcom_pull(task_ids='generate_source_full_path', key='source_path') }}",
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
    is_source_updated = check_for_updates()
    asset_metadata = add_asset_metadata(new_raw_filename)
    source_info >> run_type

    run_type >> Label("scheduled") >> is_source_updated >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    run_type >> Label("manual, data in s3") >> asset_metadata


nickel_asset()

if __name__ == "__main__":
    nickel_asset().test()
