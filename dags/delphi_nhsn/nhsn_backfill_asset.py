"""A DAG to queue Asset Events for NHSN files in the S3 bucket."""

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Asset, Metadata, Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    throttle_backfill_asset_events,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date"),
        "delay_assets": Param(
            30 * 60,
            type="integer",
            description=(
                "Seconds to sleep between asset events. Only active when queue_throttle_assets=False."
                "Default tuned to ~30 min per legacy Acquisition run. "
                "Set queue_throttle_assets=False and keep this at 1800 when running against a deployment "
                "that includes legacy Acquisition; leave queue_throttle_assets=True otherwise."
            ),
        ),
    }
)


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
    params=DAG_PARAMS,
)
def nhsn_backfill_dag():
    @task
    def get_files_list(**context):
        logger = logging.getLogger("nhsn_backfill_dag.get_files_list")
        logger.info("Starting to get files list for backfill.")

        # First we get a list of dates to backfill using a daily cron schedule
        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")

        # Get all files metadata from S3 for this pipeline
        s3_files = get_s3_all_files_metadata(GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)

        # Filter down to just the files within the date range
        s3_files = [
            s3_file
            for s3_file in s3_files
            if start_date <= pendulum.from_format(s3_file.source_date, "YYYYMMDD", tz="UTC") <= end_date
        ]

        # Filter out problematic files before any further processing
        s3_files = [f for f in s3_files if f.filename not in CONST.IGNORED_FILES]

        # If all files are requested, just return
        if context["params"]["load_all_files"]:
            result = [s3_file.__dict__ for s3_file in s3_files]
        else:
            # Else, group by source date and pick out the latest file for each date.
            # Note that "main" and "prelim" are both considered and the latest is selected.
            latest_file_by_date = {}
            for s3_file in s3_files:
                source_date = s3_file.source_date
                if source_date not in latest_file_by_date:
                    latest_file_by_date[source_date] = s3_file
                else:
                    existing_file = latest_file_by_date[source_date]
                    if s3_file.delphi_ts > existing_file.delphi_ts:
                        latest_file_by_date[source_date] = s3_file
            result = [s3_file.__dict__ for s3_file in latest_file_by_date.values()]

        result.sort(key=lambda f: f["source_date"])
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[Asset(CONST.ASSET_NAME)],
        map_index_template="{{ file_dict['filename'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["is_backfill"] = True
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_backfill_asset_events(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],  # Only one queue for NHSN, since main and prelim go to the same versioning table.
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(file_dict["source_date"], "YYYYMMDD"),
        )
        yield Metadata(Asset(CONST.ASSET_NAME), merged_file)

    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=get_files_list())


nhsn_backfill_dag()
