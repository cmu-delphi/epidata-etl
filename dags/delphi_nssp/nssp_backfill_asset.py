"""A DAG to queue Asset Events for NSSP files in the S3 bucket."""

import logging
import os
from datetime import datetime

import pendulum
from airflow.sdk import Asset, Metadata, Param, dag, task
from croniter import croniter

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.utils.helper_functions import get_s3_all_files_metadata, get_s3_latest_file_metadata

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
        dates = []
        schedule = croniter("0 0 * * *", start_date)
        current_date = start_date
        while current_date <= end_date:
            current_date = schedule.get_next(datetime)
            dates.append(str(current_date).split(" ")[0].replace("-", ""))

        # Next we iterate through each date and get a list of relevant files from S3
        files_dicts = []
        for date in dates:
            # If load_all_files is true, get all files per date, otherwise
            # just get the latest file per date
            if context["params"]["load_all_files"]:
                s3_files_dicts = get_s3_all_files_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, date)

                for file_dict in s3_files_dicts:
                    # Add metadata: date and patching mode.
                    file_dict["patching"] = context["params"]["patching"]
                    file_dict["ds_nodash"] = date
                    files_dicts.append(file_dict)
            else:
                s3_files_dicts = get_s3_latest_file_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, date)

                if not s3_files_dicts:
                    logger.info(f"No files found for date {date}, skipping.")
                    continue

                file_dict = s3_files_dicts
                file_dict["patching"] = context["params"]["patching"]
                file_dict["ds_nodash"] = date
                files_dicts.append(file_dict)

        logger.info(f"Total files to backfill: {len(files_dicts)}")
        logger.info(f"Files: {[file['filename'] for file in files_dicts]}")

        # Finally we join together all the lists of files for each date into a single list
        return files_dicts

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
