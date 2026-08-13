"""Manage the datalake assets for nssp."""

import re
from datetime import datetime

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from airflow.sdk import Label, Metadata, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.asset.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    check_if_socrata_updated,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)

DAG_PARAMS = GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_socrata_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, "nssp_socrata", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params=DAG_PARAMS,
)
def nssp_socrata_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.SOCRATA_PREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result(CONST.PIPELINE_ID, CONST.SOCRATA_PREFIX)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                context["ti"].xcom_push(key="dataset_id", value=CONST.DATASET_MAPPING[CONST.SOCRATA_PREFIX])
                return "pull_from_api"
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
    )
    def check_for_updates(**context):
        dataset_id = CONST.DATASET_MAPPING[CONST.SOCRATA_PREFIX]
        if check_if_socrata_updated(
            GLOBAL_CONST.AWS_CONN_ID,
            GLOBAL_CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.SOCRATA_PREFIX,
            dataset_id,
            "*.csv.gz",
        ):
            result = make_asset_result(CONST.PIPELINE_ID, CONST.SOCRATA_PREFIX)
            context["ti"].xcom_push(key="filename", value=result["filename"])
            context["ti"].xcom_push(key="dataset_id", value=dataset_id)

            return PokeReturnValue(is_done=True)

        return PokeReturnValue(is_done=False)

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
        yield Metadata(asset=CONST.ASSET, extra=merged_file, alias=CONST.ASSET)

    branch = branch_on_run_type()
    sensor = check_for_updates()

    pull_nssp_from_api = SocrataToS3Operator(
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

    branch >> Label("scheduled") >> sensor >> pull_nssp_from_api >> asset_metadata
    branch >> Label("download") >> pull_nssp_from_api >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


nssp_socrata_asset()

if __name__ == "__main__":
    nssp_socrata_asset().test()
