"""Manage the datalake assets for nssp (github source)."""

import re
from datetime import datetime

import pendulum
import structlog
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.providers.slack.notifications.slack import SlackNotifier
from airflow.sdk import Label, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.asset.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    check_if_github_updated,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)

FILE_EXT = ".parquet"

DAG_PARAMS = GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_github_asset_ingestion",
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        f"{CONST.PIPELINE_ID}_github",
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params=DAG_PARAMS,
)
def nssp_github_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.GITHUB_PREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result(CONST.PIPELINE_ID, CONST.GITHUB_PREFIX, file_ext=FILE_EXT)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                return "pull_from_github"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nssp_backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
        mode="reschedule",
        # Handle transient GitHub API failures with retries
        retries=4,
        retry_delay=pendulum.duration(seconds=5),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=CONST.POKE_INTERVAL_IN_MIN) / 2,
    )
    def check_for_updates(**context):
        if check_if_github_updated(
            GLOBAL_CONST.GITHUB_API_CONN_ID,
            GLOBAL_CONST.AWS_CONN_ID,
            f"repos/{CONST.OWNER}/{CONST.REPO}/commits?path={CONST.PATH}&per_page=1",
            GLOBAL_CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.GITHUB_PREFIX,
            "*",
        ):
            result = make_asset_result(CONST.PIPELINE_ID, file_prefix=CONST.GITHUB_PREFIX, file_ext=FILE_EXT)
            context["ti"].xcom_push(key="filename", value=result["filename"])
            return PokeReturnValue(is_done=True)

        return PokeReturnValue(is_done=False)

    pull_nssp_from_github = HttpToS3Operator(
        task_id="pull_from_github",
        http_conn_id=GLOBAL_CONST.GITHUB_DATA_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        endpoint=f"/{CONST.OWNER}/{CONST.REPO}/refs/heads/main/{CONST.PATH}/latest{FILE_EXT}",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='filename') or ti.xcom_pull(task_ids='check_for_updates', key='filename') }}",
        trigger_rule="none_failed_min_one_success",
    )

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename") or context["ti"].xcom_pull(
            task_ids="check_for_updates", key="filename"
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

    branch = branch_on_run_type()
    sensor = check_for_updates()

    @task
    def notify_slack_task(text: str = "github pull successful", **context) -> None:  # noqa: ARG001
        logger = structlog.get_logger("airflow.task")
        if CONST.RUNTIME_ENVIRONMENT == "production" and CONST.SEND_SLACK:
            channel = "#nssp-external"
        elif CONST.RUNTIME_ENVIRONMENT in ("staging", "development") and CONST.TEST_SLACK:
            channel = "#test-airflow-noti"
            slack_notifier = SlackNotifier(slack_conn_id=CONST.NSSP_SLACK_CONN_ID, channel=channel, text=text)
            logger.info("Sending slack notification for nssp github pull", channel=channel)
            slack_notifier.notify({})
        else:
            logger.info("Skipping slack notification")
            raise AirflowSkipException("Skipping slack notification")

    asset_metadata = add_asset_metadata()
    notify_slack = notify_slack_task()

    branch >> Label("scheduled") >> sensor >> pull_nssp_from_github >> asset_metadata
    branch >> Label("download") >> pull_nssp_from_github >> asset_metadata
    branch >> Label("use cached") >> asset_metadata
    asset_metadata >> notify_slack


nssp_github_asset()

if __name__ == "__main__":
    nssp_github_asset().test()
