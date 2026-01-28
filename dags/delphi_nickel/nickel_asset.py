"Manage the datalake assets for nickel."

import os
import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, dag, task
from dotenv import load_dotenv

import dags.delphi_nickel.utils.constants as CONST
from dags.common.operators.sftp_s3_operator import SFTPToS3Operator
from dags.common.utils.constants import TIMESTAMP_FORMAT
from dags.common.utils.helper_functions import get_s3_latest_file_metadata

load_dotenv()

# connection ids
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
PG_CONN_ID = "postgres_default"
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")

# If True, will pull from API.
FORCE_DOWNLOAD_NEW = False

POKE_INTERVAL_IN_MIN = 60  # todo refactor acquisition to just take the long table
SRC_PATH_PREFIX = "/to_cmu"
SCHEDULE = "@continuous" if RUNTIME_ENVIRONMENT in ("production", "staging") else None


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nickel_asset_ingestion",
    tags=["nickel", "S3_ingestion"],
    schedule=SCHEDULE,
    max_active_runs=1,
)
def nickel_asset():
    nickel_asset = Asset(CONST.ASSET_NAME)

    @task(trigger_rule="none_failed_min_one_success")
    def generate_source_full_path(source_type="encountertype_pathogens"):
        now = pendulum.now()
        date_str = "20251107"  # now.format("YYYYMMDD")
        file_name = f"{date_str}_{source_type}_000.parquet"  # "data.parquet" is a small sample I made
        return f"{SRC_PATH_PREFIX}/{source_type}/{date_str}/{file_name}"

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            now = pendulum.now().format("YYYYMMDD")

            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, now, None, None
            )
            if FORCE_DOWNLOAD_NEW or not latest_file:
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
            raise AirflowFailException("Backfill should be run with nickel_backfill_assets")

    source_path = generate_source_full_path()

    @task.sftp_sensor(
        poke_interval=POKE_INTERVAL_IN_MIN * 60,
        path=source_path,
        timeout=24 * 60 * 60,
        mode="reschedule",
        trigger_rule="all_done_min_one_success",
    )
    def check_if_file_dropped():
        print(source_path)
        return True

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename():
        now = pendulum.now()
        timestamp_str = now.format(TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{CONST.PIPELINE_ID}/{date_str}/pull_data_{timestamp_str}.parquet"

    new_raw_filename = generate_new_raw_filename()

    pull_nickel_from_api = SFTPToS3Operator(
        task_id="pull_from_api",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id="aws_default",
        ssh_conn_id="nickel_default",
        src_path=source_path,
        temp_path=f"{AIRFLOW_HOME}/{new_raw_filename}",
        outlets=[nickel_asset],
        trigger_rule="all_done_min_one_success",
        create_intermediate_dirs=True,
    )

    @task(
        outlets=[nickel_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str | None, **context):
        # note that this will also create the asset event even if SocrataToS3 isn't run
        if filename:
            matched_ds_nodash = re.search(r"\d{8}", filename)
            file_timestamp = matched_ds_nodash.group(0)
            matched_ts_nodash = re.search(r"\d{8}T\d{6}", filename)
            yield Metadata(
                nickel_asset,
                {"filename": filename, "ds_nodash": file_timestamp, "ts": pendulum.parse(matched_ts_nodash.group(0))},
            )
        else:
            try:
                now = pendulum.now().format("YYYYMMDD")
                latest_file = get_s3_latest_file_metadata(
                    CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, now, None, None
                )
                latest_filename = latest_file.filename
                matched_ds_nodash = re.search(r"\d{8}", latest_filename)
                matched_ts_nodash = re.search(r"\d{8}T\d{6}", latest_filename)
                spoof_ds_nodash = matched_ds_nodash.group(0)

                yield Metadata(
                    nickel_asset,
                    {
                        "filename": latest_filename,
                        "ds_nodash": spoof_ds_nodash,
                        "ts": pendulum.parse(matched_ts_nodash.group(0)),
                    },
                )
            except KeyError:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

    run_type = branch_on_run_type()
    file_dropped = check_if_file_dropped()
    asset_metadata = add_asset_metadata(new_raw_filename)

    source_path >> run_type

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> file_dropped >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nickel_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nickel_asset()

if __name__ == "__main__":
    nickel_asset().test()
