"Manage the datalake assets for nssp."

import os
import re
from datetime import datetime

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, task
from dotenv import load_dotenv

from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.constants import TIMESTAMP_FORMAT
from dags.common.utils.helper_functions import get_s3_latest_file_metadata
from dags.delphi_nssp.utils.constants import (
    ASSET_NAME,
    AWS_CONN_ID,
    AWS_S3_BUCKET,
    PIPELINE_ID,
    SOCRATA_DATASET,
)

load_dotenv()

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# If True, will pull from API.
FORCE_DOWNLOAD_NEW = False

POKE_INTERVAL_IN_MIN = 60  # todo refactor acquisition to just take the long table
# TODO:
# - handle chunking (possibly just implement it)

SCHEDULE = "@continuous" if RUNTIME_ENVIRONMENT in ("production", "staging") else None


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nssp_asset_ingestion",
    tags=["nssp", "S3_ingestion"],
    schedule=SCHEDULE,
    max_active_runs=1,
)
def nssp_asset():
    nssp_asset = Asset(ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, None)
            if FORCE_DOWNLOAD_NEW or latest_file is None:
                # If manual and there's no data file in S3, pull from API.
                return "generate_new_raw_filename"
            else:
                # If manual and there's a data file in S3, add metadata to asset.
                return "add_asset_metadata"

        # If scheduled, generate possible filename and use the sensor to wait for updates.
        elif re.search("scheduled", context["run_id"]):
            return "check_if_api_updated"
        # when
        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nssp_backfill_assets")

    @task.sensor(
        poke_interval=POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    # TODO keep an eye on how much compute cost and consider deferrable operator (http sensor out of box)
    def check_if_api_updated(dataset_id, diff_in_min=POKE_INTERVAL_IN_MIN):
        # Get the latest file from S3.
        latest_s3_file = get_s3_latest_file_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, None)
        if latest_s3_file is None:
            print("no archived data")
            return True
        latest_s3_file_timestamp = latest_s3_file["file_date"]
        print(f"Latest S3 file timestamp: {latest_s3_file_timestamp}")
        # Get the metadata update time from Socrata.
        socrata_hook = SocrataHook(dataset_id=dataset_id)
        resp = socrata_hook.get_metadata()
        # TODO confirm that viewLastModified is update time for the data
        latest_api_timestamp = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
        print(f"Latest API timestamp: {latest_api_timestamp}")
        # Compare timestamps
        return latest_api_timestamp.diff(latest_s3_file_timestamp).in_minutes() > diff_in_min

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename():
        now = pendulum.now()
        timestamp_str = now.format(TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{PIPELINE_ID}/{date_str}/pull_data_{timestamp_str}.csv.gz"

    new_raw_filename = generate_new_raw_filename()

    pull_nssp_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        dataset_id=SOCRATA_DATASET,
        s3_bucket=AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id="aws_default",
        outlets=[nssp_asset],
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
            matched_ds_nodash = re.search(r"\d{8}", filename)
            file_timestamp = matched_ds_nodash.group(0)
            matched_ts_nodash = re.search(r"\d{8}T\d{6}", filename)
            yield Metadata(
                nssp_asset,
                {"filename": filename, "ds_nodash": file_timestamp, "ts": pendulum.parse(matched_ts_nodash.group(0))},
            )
        else:
            try:
                latest_file = get_s3_latest_file_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, None)
                latest_filename = latest_file["filename"]
                matched_ds_nodash = re.search(r"\d{8}", latest_filename)
                matched_ts_nodash = re.search(r"\d{8}T\d{6}", latest_filename)
                spoof_ds_nodash = matched_ds_nodash.group(0)

                yield Metadata(
                    nssp_asset,
                    {
                        "filename": latest_filename,
                        "ds_nodash": spoof_ds_nodash,
                        "ts": pendulum.parse(matched_ts_nodash.group(0)),
                    },
                )
            except KeyError:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

    run_type = branch_on_run_type()
    api_updated = check_if_api_updated(SOCRATA_DATASET)
    asset_metadata = add_asset_metadata(new_raw_filename)

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> api_updated >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nssp_asset()

if __name__ == "__main__":
    nssp_asset().test()
