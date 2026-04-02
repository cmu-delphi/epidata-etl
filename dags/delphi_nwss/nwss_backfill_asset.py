"""A DAG to queue Asset Events for pophive files in the S3 bucket."""

import logging
import time
from datetime import datetime

import pendulum
import structlog
from airflow.sdk import Asset, Metadata, Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nwss.utils.constants as CONST
from dags.common.utils.helper_functions import get_s3_all_files_metadata


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    params={
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date"),
        "dataset_id": Param(
            "flu",
            type="string",
            enum=list(CONST.DATASET_MAPPING.keys()) + ["all"],
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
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
        "delay_assets": Param(
            10 * 60,
            type="integer",
            description="Seconds to sleep between asset events to avoid downstream DAG overwhelm. Default tuned to average ~10 min per legacy Acquisition run.",
        ),
    },
)
def nwss_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nwss_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        # First we get a list of dates to backfill using a daily cron schedule
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")

        metadata_prefix = context["params"].get("dataset_id")
        s3_files = list()
        if metadata_prefix == "all":
            for disease in CONST.DATASET_MAPPING.keys():
                # Get all files metadata from S3 for this pipeline
                sublist = get_s3_all_files_metadata(
                    GLOBAL_CONST.AWS_CONN_ID,
                    GLOBAL_CONST.AWS_S3_BUCKET,
                    CONST.PIPELINE_ID,
                    metadata_prefix=disease,
                    file_suffix=".csv.gz",
                )
                s3_files.extend(sublist)
        else:
            # need to distinguish between flu and flu_h5 for key filtering
            if metadata_prefix == "flu":
                metadata_prefix = "flu_2"
            # Get all files metadata from S3 for this pipeline
            s3_files = get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=metadata_prefix,
                file_suffix=".csv.gz",
            )
        # Filter down to just the files within the date range
        s3_files = [
            s3_file
            for s3_file in s3_files
            if start_date <= pendulum.from_format(s3_file.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]

        # If all files are requested, just return
        if context["params"]["load_all_files"]:
            return [s3_file.__dict__ for s3_file in s3_files]

        # Else, group by source date and pick out the latest file for each date
        latest_file_by_date = {}
        for s3_file in s3_files:
            source_date = s3_file.source_date
            pathogen = s3_file.metadata
            if (source_date, pathogen) not in latest_file_by_date:
                latest_file_by_date[(source_date, pathogen)] = s3_file
            else:
                existing_file = latest_file_by_date[(source_date, pathogen)]
                if s3_file.delphi_ts > existing_file.delphi_ts:
                    latest_file_by_date[(source_date, pathogen)] = s3_file

        # Convert back to a list of dicts, so they can be serialized by Airflow
        return [s3_file.__dict__ for s3_file in latest_file_by_date.values()]

    @task(
        outlets=[Asset(CONST.ASSET_NAME)],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["backfill"] = True
        # The first asset doesn't need to sleep.
        if context["ti"].map_index != 0:
            # Throttle to avoid overwhelming legacy Acquisition.
            # Also, Airflow will group asset events if they happen too quickly,
            # so this helps avoid that:
            # https://github.com/apache/airflow/issues/56750
            delay_time = context["params"].get("delay_assets", 1)
            logger = structlog.get_logger("airflow.task")
            logger.debug(f"Wait for {delay_time} seconds")
            time.sleep(delay_time)

        yield Metadata(Asset(CONST.ASSET_NAME), file_dict)

    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=get_files_list())


nwss_backfill_dag()
