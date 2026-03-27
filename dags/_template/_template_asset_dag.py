'''
Starter code for future dags for generic (non socrata) asset ingestion

This file also serves as high level documentation of how our pipeline works.

Any changes that would impact the pipeline (eg: pipeline design, changes in common)
should reflect the changes in this file.
'''

from airflow.providers.standard.operators.empty import EmptyOperator

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.utils.constants as GLOBAL_CONST
import dags._template.utils.constants as CONST
from dags.common.utils.helper_functions import S3FileMetadata, get_s3_latest_file_metadata, make_asset_result


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params={
        "force_download_new": GLOBAL_CONST.FORCE_DOWNLOAD_PARAM
    },
)
def asset():
    asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.S3_FILEPREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result(CONST.PIPELINE_ID, CONST.S3_FILEPREFIX)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                return "pull_from_api"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        is_updated = lambda: True # impliment function here
        if is_updated:
            result = make_asset_result(CONST.PIPELINE_ID, CONST.S3_FILEPREFIX)
            context["ti"].xcom_push(key="filename", value=result["filename"])
            return PokeReturnValue(is_done=True)
        else:
            return PokeReturnValue(is_done=False)

    @task(
        outlets=[asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename") or context["ti"].xcom_pull(
            task_ids="check_for_updates", key="filename"
        )
        s3file = S3FileMetadata.from_s3_filename(filename)
        yield Metadata(asset, s3file.__dict__)

    branch = branch_on_run_type()
    sensor = check_for_updates()
    pull_from_api = EmptyOperator(
        task_id="pull_from_api",
        source_conn_id=CONST.SOURCE_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='filename') or ti.xcom_pull(task_ids='check_for_updates', key='filename') }}",
        trigger_rule="none_failed_min_one_success",
        retries=10,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )
    asset_metadata = add_asset_metadata()

    branch >> Label("scheduled") >> sensor >> pull_from_api >> asset_metadata
    branch >> Label("download") >> pull_from_api >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


asset()

if __name__ == "__main__":
    asset().test()
