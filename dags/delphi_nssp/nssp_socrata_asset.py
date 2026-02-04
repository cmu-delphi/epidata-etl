"Manage the datalake assets for nssp."

import os
import re
from datetime import datetime

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, dag, task
from dotenv import load_dotenv

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, get_s3_latest_file_metadata, get_updates_socrata

load_dotenv()

# connection ids
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")
# Schedule override based on environment
SCHEDULE = os.getenv("NSSP_SOCRATA_ASSET_SCHEDULE", None)

# If True, will pull from API.
FORCE_DOWNLOAD_NEW = False

POKE_INTERVAL_IN_MIN = 60  # todo refactor acquisition to just take the long table
# TODO:
# - handle chunking (possibly just implement it)

if not SCHEDULE:
    match RUNTIME_ENVIRONMENT:
        case "production" | "staging":
            SCHEDULE = "@continuous"
        case "development":
            SCHEDULE = GLOBAL_CONST.DEVELOPMENT_SCHEDULE_DICT[CONST.PIPELINE_ID]
        case "local" | _:
            SCHEDULE = GLOBAL_CONST.DEFAULT_LOCAL_SCHEDULE


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nssp_socrata_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nssp", "nssp_socrata", "S3_ingestion", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=SCHEDULE,
    max_active_runs=1,
)
def nssp_socrata_asset():
    nssp_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID,
                CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                None,
                CONST.SOCRATA_PREFIX,
                file_suffix=".csv.gz",
            )
            if FORCE_DOWNLOAD_NEW or not latest_file:
                # If manual and there's no data file in S3, pull from API.
                return "generate_new_raw_filename"
            else:
                # If manual and there's a data file in S3, add metadata to asset.
                return "add_asset_metadata"

        # If scheduled, generate possible filename and use the sensor to wait for updates.
        elif re.search("scheduled", context["run_id"]):
            return "check_if_socrata_updated"
        # when
        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nssp_backfill_assets")

    @task.sensor(
        poke_interval=POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    # TODO keep an eye on how much compute cost and consider deferrable operator (http sensor out of box)
    def check_if_socrata_updated(dataset_id):
        logger = structlog.get_logger("airflow.task")
        # Get the latest file from S3.
        latest_s3_file = get_s3_latest_file_metadata(
            CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, None, CONST.SOCRATA_PREFIX, file_suffix=".csv.gz"
        )
        if not latest_s3_file:
            logger.info("No S3 files found in archive. Assuming API is updated.")
            return True
        logger.info("Latest S3 file timestamp: ", ts=latest_s3_file.delphi_ts)
        # Get the metadata update time from Socrata.
        latest_api_timestamp = get_updates_socrata(dataset_id)
        logger.info("Latest API update timestamp: ", ts=latest_api_timestamp, dataset_id=dataset_id)
        # Compare timestamps
        return latest_api_timestamp > latest_s3_file.delphi_ts

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename():
        now = pendulum.now()
        timestamp_str = now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{CONST.PIPELINE_ID}/{date_str}/{CONST.SOCRATA_PREFIX}_{timestamp_str}.csv.gz"

    new_raw_filename = generate_new_raw_filename()

    pull_nssp_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        dataset_id=CONST.SOCRATA_ID,
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id="aws_default",
        trigger_rule="none_failed_min_one_success",
        retries=10,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )

    @task(
        outlets=[nssp_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str | None, **context):
        # note that this will also create the asset event even if SocrataToS3 isn't run
        if filename:
            s3file = S3FileMetadata.from_s3_filename(filename)
            yield Metadata(
                nssp_asset,
                s3file.__dict__,
            )
        else:
            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID,
                CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                None,
                CONST.SOCRATA_PREFIX,
                file_suffix=".csv.gz",
            )
            if not latest_file:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

            yield Metadata(
                nssp_asset,
                latest_file.__dict__,
            )

    run_type = branch_on_run_type()
    is_source_updated = check_if_socrata_updated(CONST.SOCRATA_ID)
    asset_metadata = add_asset_metadata(new_raw_filename)

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> is_source_updated >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nssp_socrata_asset()

if __name__ == "__main__":
    nssp_socrata_asset().test()
