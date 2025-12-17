"""A DAG to queue Asset Events for NSSP files in the S3 bucket."""

import logging
import os
from datetime import datetime

import pendulum
from airflow.sdk import Asset, Metadata, Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.utils.helper_functions import get_s3_all_files_metadata

PIPELINE_ID = "nssp"
ASSET = "nssp_raw_asset"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
AWS_CONN_ID = "aws_default"


@dag(
    dag_id="nssp_asset_backfill",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nssp", GLOBAL_CONST.TAG_BACKFILL, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    params={
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date"),
        "load_all_files": Param(
            False,
            type="boolean",
            description="True if we should add every file associated with each logical date. If False then only load the latest file.",
        ),
        "patching": Param(
            False,
            type="boolean",
            description="Whether this backfill is for patching or not. Currently just a metadata flag with no other consequences.",
        ),
    },
)
def nssp_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nssp_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        # First we get a list of dates to backfill using a daily cron schedule
        start_date = pendulum.parse(context["params"]["start_date"])
        end_date = pendulum.parse(context["params"]["end_date"])

        # Get all files metadata from S3 for this pipeline
        s3_files = get_s3_all_files_metadata(AWS_CONN_ID, AWS_S3_BUCKET, PIPELINE_ID, None)

        # Filter down to just the files within the date range
        s3_files = [s3_file for s3_file in s3_files if start_date <= pendulum.parse(s3_file.source_date) <= end_date]

        # If all files are requested, just return
        if context["params"]["load_all_files"]:
            return [s3_file.__dict__ for s3_file in s3_files]

        # Else, group by source date and pick out the latest file for each date
        latest_file_by_date = {}
        for s3_file in s3_files:
            source_date = s3_file.source_date
            if source_date not in latest_file_by_date:
                latest_file_by_date[source_date] = s3_file
            else:
                existing_file = latest_file_by_date[source_date]
                if pendulum.parse(s3_file.timestamp) > pendulum.parse(existing_file.timestamp):
                    latest_file_by_date[source_date] = s3_file

        # Convert back to a list of dicts, so they can be serialized by Airflow
        return [s3_file.__dict__ for s3_file in latest_file_by_date.values()]

    # Throttle concurrency to avoid creating too many Asset Events at once and
    # running into https://github.com/apache/airflow/issues/54659
    @task(
        outlets=[Asset(ASSET)],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict):
        import time

        # Wait to mitigate downstream DAG overwhelm
        time.sleep(1)

        yield Metadata(Asset(ASSET), file_dict)

    create_asset_events.expand(file_dict=get_files_list())


nssp_backfill_dag()
