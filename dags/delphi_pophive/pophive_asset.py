"""Manage the datalake assets for pophive."""

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_pophive.utils.constants as CONST
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, check_if_github_updated, get_s3_latest_file_metadata


def make_asset_result():
    now = pendulum.now()
    filename = f"{CONST.PIPELINE_ID}/{now.format('YYYYMMDD')}/{CONST.GITHUB_PREFIX}_{now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)}.csv.gz"
    return {"filename": filename}


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="pophive_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params={
        "force_download_new": Param(
            default=False,
            type="boolean",
            description="If true, forces re-download of source data, even if that data is already in the S3 bucket. Useful for manual dev runs.",
        ),
    },
)
def pophive_asset():
    pophive_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID,
                CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.GITHUB_PREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result()
                context["ti"].xcom_push(key="filename", value=result["filename"])
                return "pull_from_api"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with pophive_backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        if check_if_github_updated(
            CONST.GITHUB_CONN_ID,
            CONST.AWS_CONN_ID,
            f"repos/{CONST.OWNER}/{CONST.REPO}/commits?path={CONST.PATH}&per_page=1",
            CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.GITHUB_PREFIX,
            "csv.gz",
        ):
            result = make_asset_result()
            context["ti"].xcom_push(key="filename", value=result["filename"])
            return PokeReturnValue(is_done=True)

        return PokeReturnValue(is_done=False)

    @task(
        outlets=[pophive_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename") or context["ti"].xcom_pull(
            task_ids="check_for_updates", key="filename"
        )
        s3file = S3FileMetadata.from_s3_filename(filename)
        yield Metadata(pophive_asset, s3file.__dict__)

    branch = branch_on_run_type()
    sensor = check_for_updates()

    pull_pophive_from_api = HttpToS3Operator(
        task_id="pull_from_api",
        http_conn_id="github_raw_content_default",
        aws_conn_id=CONST.AWS_CONN_ID,
        endpoint=f"/{CONST.OWNER}/{CONST.REPO}/refs/heads/main/{CONST.PATH}",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='filename') or ti.xcom_pull(task_ids='check_for_updates', key='filename') }}",
        trigger_rule="none_failed_min_one_success",
    )

    asset_metadata = add_asset_metadata()

    branch >> Label("scheduled") >> sensor >> pull_pophive_from_api >> asset_metadata
    branch >> Label("download") >> pull_pophive_from_api >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


pophive_asset()

if __name__ == "__main__":
    pophive_asset().test()
