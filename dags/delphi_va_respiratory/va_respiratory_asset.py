"Manage the datalake assets for va respiratory."

import os
import re
from datetime import datetime

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import Asset, Label, Metadata, Param, PokeReturnValue, dag, task
from airflow.timetables.events import EventsTimetable

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_va_respiratory.utils.constants as CONST
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, get_s3_latest_file_metadata

# If True, will pull from API.
FORCE_DOWNLOAD_NEW = False
POKE_INTERVAL_IN_MIN = 10

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("VA_RESPIRATORY_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development":
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )
    case "local" | _:
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = "@continuous"


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="va_respiratory_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    params={
        "manual_dataset_id": Param(
            "cases",
            type="string",
            enum=list(CONST.RAW_FILE_TYPE_MAPPING.keys()),
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
    },
    schedule=SCHEDULE,
    max_active_runs=1,
)
def va_respiratory_asset():
    logger = structlog.get_logger("airflow.task")

    va_respiratory_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
            if FORCE_DOWNLOAD_NEW or not latest_file:
                # If manual and there's no data file in S3, pull from API.
                return "generate_new_raw_filename"
            else:
                # If manual and there's a data file in S3, add metadata to asset.
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_if_updated"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with va_respiratory_backfill_assets")

    @task.sensor(
        poke_interval=POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_updated():
        """
        hits github api for checking latest file update from cdc github repo
        """
        log = logger.bind(task="check_if_updated")
        log.info("Starting update check across all dataset types")

        aws_conn_id = CONST.AWS_CONN_ID
        s3_bucket = CONST.AWS_S3_BUCKET
        pipeline_id = CONST.PIPELINE_ID

        for metadata, raw_file_suffix in CONST.RAW_FILE_TYPE_MAPPING.items():
            log.info("Checking dataset", metadata=metadata, raw_file_suffix=raw_file_suffix)

            latest_s3_file = get_s3_latest_file_metadata(aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=metadata)

            if not latest_s3_file:
                log.info(
                    "No S3 files found in archive — assuming API has new data",
                    metadata=metadata,
                )
                return PokeReturnValue(is_done=True, xcom_value=metadata)

            log.info("Fetching VA website to check for updates", metadata=metadata)
            http_hook = HttpHook(http_conn_id="va_respiratory_default")
            response = http_hook.run(
                "/Healthcare/SeasonalDiseaseReview", headers={"User-Agent": GLOBAL_CONST.USER_AGENT}
            )
            response.raise_for_status()

            pattern = r'filePath=([^"\'&\s]+' + raw_file_suffix + "\.csv)"
            matches = re.findall(pattern, response.text)
            if not matches:
                raise AirflowFailException(
                    "Could not find expected filename pattern on VA website — filename may have changed"
                )

            log.info("Found filename matches on VA website", matches=matches, metadata=metadata)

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
                    return PokeReturnValue(is_done=True, xcom_value=metadata)

            log.info("No update found for dataset — will retry later", metadata=metadata)

        log.info("No updates found across all datasets — sensor will reschedule")
        return False

    @task(trigger_rule="none_failed_min_one_success")
    def generate_s3_filename(data_type, **context):
        log = logger.bind(task="generate_s3_filename", data_type=data_type)
        now = pendulum.now()
        file_prefix = data_type if data_type else context["params"].get("manual_dataset_id")
        timestamp_str = now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        s3_filename = f"{CONST.PIPELINE_ID}/{date_str}/{file_prefix}_{timestamp_str}.csv"
        log.info("Generated S3 destination filename", s3_filename=s3_filename, file_prefix=file_prefix)
        return s3_filename

    @task(trigger_rule="none_failed_min_one_success")
    def generate_raw_filename(data_type):
        log = logger.bind(task="generate_raw_filename", data_type=data_type)
        now = pendulum.now()
        date_str = now.format("YYYY-MM-DD")
        file_suffix = CONST.RAW_FILE_TYPE_MAPPING.get(data_type)
        raw_filename = f"{date_str}_{file_suffix}.csv"
        log.info("Generated source filename for VA website", raw_filename=raw_filename, data_type=data_type)
        return raw_filename

    updated_dataset = check_if_updated()
    new_raw_filename = generate_s3_filename(updated_dataset)
    source_filename = generate_raw_filename(updated_dataset)

    pull_va_respiratory_from_website = HttpToS3Operator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_website",
        aws_conn_id="aws_default",
        http_conn_id="va_respiratory_default",
        endpoint=f"/DataFileDownloads?container=seasonal-review&filePath={source_filename}",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        trigger_rule="none_failed_min_one_success",
    )

    @task(
        outlets=[va_respiratory_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str | None, **context):
        log = logger.bind(task="add_asset_metadata", run_id=context["run_id"], filename=filename)
        log.info("Adding asset metadata to Airflow asset")

        if filename:
            log.info("Constructing metadata from provided S3 filename", filename=filename)
            s3file = S3FileMetadata.from_s3_filename(filename)
            log.info("Yielding asset metadata", metadata=s3file.__dict__)
            yield Metadata(
                va_respiratory_asset,
                s3file.__dict__,
            )
        else:
            log.info("No filename provided — looking up latest S3 file")
            latest_file = get_s3_latest_file_metadata(CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
            if not latest_file:
                log.error(
                    "No S3 file found and no filename provided — cannot add metadata",
                    run_id=context["run_id"],
                )
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

            log.info("Yielding asset metadata from latest S3 file", metadata=latest_file.__dict__)
            yield Metadata(
                va_respiratory_asset,
                latest_file.__dict__,
            )

    run_type = branch_on_run_type()

    asset_metadata = add_asset_metadata(new_raw_filename)

    # Scheduled run, try to pull from API and load to S3.
    (
        run_type
        >> Label("scheduled")
        >> updated_dataset
        >> new_raw_filename
        >> pull_va_respiratory_from_website
        >> asset_metadata
    )
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_va_respiratory_from_website >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


va_respiratory_asset()

if __name__ == "__main__":
    va_respiratory_asset().test()
