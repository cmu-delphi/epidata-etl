"Manage the datalake assets for nssp."

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nssp.utils.constants as CONST
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, check_if_github_updated, get_s3_latest_file_metadata


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nssp_github_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nssp", "nssp_github", "S3_ingestion", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
)
def nssp_github_asset():
    nssp_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID,
                CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.GITHUB_PREFIX,
                file_suffix=".csv.gz",
            )
            if context["params"].get("force_download_new") or not latest_file:
                # If manual and there's no data file in S3, pull from API.
                # If manual and forced by GUI param, pull from API.
                return "generate_new_raw_filename"
            else:
                # If manual and there's a data file in S3, add metadata to asset.
                return "add_asset_metadata"

        # If scheduled, generate possible filename and use the sensor to wait for updates.
        elif re.search("scheduled", context["run_id"]):
            return "check_if_updated"
        # when
        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nssp_backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_updated():
        """
        hits github api for checking latest file update from cdc github repo
        """
        return check_if_github_updated(
            CONST.GITHUB_CONN_ID,
            CONST.AWS_CONN_ID,
            f"repos/{CONST.OWNER}/{CONST.REPO}/commits?path={CONST.PATH}&per_page=1",
            CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.GITHUB_PREFIX,
        )

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename():
        now = pendulum.now()
        timestamp_str = now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{CONST.PIPELINE_ID}/{date_str}/{CONST.GITHUB_PREFIX}_{timestamp_str}.csv.gz"

    new_raw_filename = generate_new_raw_filename()

    pull_nssp_from_api = HttpToS3Operator(
        task_id=f"pull_{CONST.PIPELINE_ID}_from_github_api",
        http_conn_id="github_raw_content_default",
        endpoint=f"/{CONST.OWNER}/{CONST.REPO}/refs/heads/main/{CONST.PATH}/latest.parquet",
        response_type="parquet",
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id="aws_default",
        trigger_rule="none_failed_min_one_success",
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
                aws_conn_id=CONST.AWS_CONN_ID,
                bucket_name=CONST.AWS_S3_BUCKET,
                pipeline_id=CONST.PIPELINE_ID,
                metadata_prefix=CONST.GITHUB_PREFIX,
                file_suffix=".csv.gz",
            )
            if not latest_file:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

            yield Metadata(
                nssp_asset,
                latest_file.__dict__,
            )

    run_type = branch_on_run_type()
    is_source_updated = check_if_updated()
    asset_metadata = add_asset_metadata(new_raw_filename)

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> is_source_updated >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nssp_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nssp_github_asset()

if __name__ == "__main__":
    nssp_github_asset().test()
