"Manage the datalake assets for va respiratory."

import re
from typing import Optional

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.asset.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.asset.utils.helper_functions import S3FileMetadata, ensure_dag_params, get_s3_latest_file_metadata
from dags.delphi_va_respiratory.utils.helper_functions import scrape_csv_filename


def make_asset_result(data_type, source_date: Optional[str] = None):
    now = pendulum.now()
    source_file_date_format = "YYYY-MM-DD"
    s3_prefix_date_format = "YYYYMMDD"
    if not source_date:
        source_file_date_str = now.format(source_file_date_format)
        s3_prefix_date_str = now.format(s3_prefix_date_format)
    else:
        source_file_date_str = pendulum.parse(source_date).format(source_file_date_format)
        s3_prefix_date_str = pendulum.parse(source_date).format(s3_prefix_date_format)

    timestamp_str = now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
    s3_filename = f"{CONST.PIPELINE_ID}/{s3_prefix_date_str}/{data_type}_{timestamp_str}.csv"
    source_filename = f"{source_file_date_str}_{CONST.RAW_FILE_TYPE_MAPPING[data_type]}.csv"
    return {"s3_filename": s3_filename, "source_filename": source_filename}


DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        "manual_dataset_id": Param(
            "cases",
            type="string",
            enum=list(CONST.RAW_FILE_TYPE_MAPPING.keys()),
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        )
    }
)


@dag(
    start_date=pendulum.datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params=DAG_PARAMS,
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
)
def va_respiratory_asset():
    logger = structlog.get_logger("airflow.task")

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            data_type = context["params"].get("manual_dataset_id")
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, data_type
            )
            if context["params"].get("force_download_new") or not latest_file:
                log = logger.bind(task="branch_on_run_type")
                raw_file_suffix = CONST.RAW_FILE_TYPE_MAPPING.get(data_type)
                matches = scrape_csv_filename(raw_file_suffix, log)
                result = make_asset_result(data_type)
                context["ti"].xcom_push(key="s3_filename", value=result["s3_filename"])
                context["ti"].xcom_push(key="source_filename", value=matches[0])
                return f"pull_{CONST.PIPELINE_ID}_from_website"
            else:
                context["ti"].xcom_push(key="s3_filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_if_updated"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with va_respiratory_backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_updated(**context):
        log = logger.bind(task="check_if_updated")
        log.info("Starting update check across all dataset types")

        for metadata, raw_file_suffix in CONST.RAW_FILE_TYPE_MAPPING.items():
            log.info("Checking dataset", metadata=metadata, raw_file_suffix=raw_file_suffix)

            latest_s3_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, metadata_prefix=metadata
            )

            if not latest_s3_file:
                log.info(
                    "No S3 files found in archive — assuming API has new data",
                    metadata=metadata,
                )
                result = make_asset_result(metadata)
                context["ti"].xcom_push(key="s3_filename", value=result["s3_filename"])
                context["ti"].xcom_push(key="source_filename", value=result["source_filename"])
                return PokeReturnValue(is_done=True)

            matches = scrape_csv_filename(raw_file_suffix, log)

            for filename in matches:
                file_date_str, file_suffix = filename.split("_")
                file_date = pendulum.parse(file_date_str)
                log.info(
                    "Comparing file dates",
                    website_file_date=str(file_date),
                    latest_s3_ts=str(latest_s3_file.delphi_ts),
                    metadata=metadata,
                )
                if file_date > latest_s3_file.delphi_ts:
                    log.info(
                        "Website file is newer than S3 — update available",
                        metadata=metadata,
                        website_file_date=str(file_date),
                    )
                    result = make_asset_result(metadata)
                    context["ti"].xcom_push(key="s3_filename", value=result["s3_filename"])
                    context["ti"].xcom_push(key="source_filename", value=result["source_filename"])
                    return PokeReturnValue(is_done=True)

            log.info("No update found for dataset — will retry later", metadata=metadata)

        log.info("No updates found across all datasets — sensor will reschedule")
        return PokeReturnValue(is_done=False)

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = context["ti"].xcom_pull(task_ids="branch_on_run_type", key="s3_filename") or context["ti"].xcom_pull(
            task_ids="check_if_updated", key="s3_filename"
        )
        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    branch = branch_on_run_type()
    sensor = check_if_updated()

    pull_va_respiratory_from_website = HttpToS3Operator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_website",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        http_conn_id=CONST.HTTP_CONN_ID,
        endpoint="/DataFileDownloads?container=seasonal-review&filePath={{ ti.xcom_pull(task_ids='branch_on_run_type', key='source_filename') or ti.xcom_pull(task_ids='check_if_updated', key='source_filename') }}",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='s3_filename') or ti.xcom_pull(task_ids='check_if_updated', key='s3_filename') }}",
        trigger_rule="none_failed_min_one_success",
    )

    asset_metadata = add_asset_metadata()

    branch >> Label("scheduled") >> sensor >> pull_va_respiratory_from_website >> asset_metadata
    branch >> Label("download") >> pull_va_respiratory_from_website >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


va_respiratory_asset()

if __name__ == "__main__":
    va_respiratory_asset().test()
