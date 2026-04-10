"""
Starter code for socrata asset ingestion with multiple dataset associated per source;
eg) nwss has multiple datasets (flu, covid, rsv, etc...)


This file also serves as high level documentation of how our pipeline works.

Any changes that would impact the pipeline (eg: pipeline design, changes in common)
should reflect the changes in this file.
"""

import re
from datetime import datetime

import dags.common.utils.constants as GLOBAL_CONST
import docs.templates.utils.constants as CONST
import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.helper_functions import (
    S3FileMetadata,
    check_if_socrata_updated,
    get_s3_latest_file_metadata,
    make_socrata_asset_result,
)


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params={
        # only necessary if there's more than one dataset associated with the source
        "manual_dataset_id": Param(
            "dataset_name1",
            type="string",
            enum=list(CONST.DATASET_MAPPING.keys()),
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
        "force_download_new": GLOBAL_CONST.FORCE_DOWNLOAD_PARAM,
    },
)
def asset():
    asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            manual_dataset = context["params"]["manual_dataset_id"]
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=manual_dataset,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_socrata_asset_result(CONST.PIPELINE_ID, CONST.S3_FILEPREFIX, CONST.DATASET_MAPPING)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                context["ti"].xcom_push(key="dataset_id", value=result["dataset_id"])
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
        for socrata_prefix, socrata_dataset_id in CONST.DATASET_MAPPING.items():
            if check_if_socrata_updated(
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                pipeline_id=CONST.PIPELINE_ID,
                socrata_prefix=socrata_prefix,
                dataset_id=socrata_dataset_id,
            ):
                result = make_socrata_asset_result(CONST.PIPELINE_ID, socrata_prefix, CONST.DATASET_MAPPING)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                context["ti"].xcom_push(key="dataset_id", value=result["dataset_id"])
                return PokeReturnValue(is_done=True)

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
    pull_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        socrata_conn_id=GLOBAL_CONST.SOCRATA_CONN_ID,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        dataset_id="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='dataset_id') or ti.xcom_pull(task_ids='check_for_updates', key='dataset_id') }}",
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
