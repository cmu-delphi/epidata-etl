"""Manage the datalake assets for nhsn. This watches two endpoints, and forwards whichever one it actually finds"""

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nhsn.utils.constants as CONST
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.constants import TIMESTAMP_FORMAT
from dags.common.utils.helper_functions import S3FileMetadata, check_if_socrata_updated, get_s3_latest_file_metadata


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nhsn_asset_ingestion",
    tags=["nhsn", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params={
        "manual_dataset_id": Param(
            "prelim",
            type="string",
            enum=["main", "prelim"],
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
    },
)
def nhsn_asset():
    nhsn_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        # Only error if someone tries to backfill.
        if re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nhsn_backfill_assets")
        return "check_if_either_api_updated"

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_if_either_api_updated(**context):
        finished = True
        if re.search("manual", context["run_id"]):
            finished = True
            checked_dataset = context["params"].get("manual_dataset_id")
        elif check_if_socrata_updated(
            aws_conn_id=CONST.AWS_CONN_ID,
            s3_bucket=CONST.AWS_S3_BUCKET,
            pipeline_id=CONST.PIPELINE_ID,
            socrata_prefix="main",
            dataset_id=CONST.MAIN_DATASET_ID,
        ):
            finished = True
            checked_dataset = "main"
        elif check_if_socrata_updated(
            aws_conn_id=CONST.AWS_CONN_ID,
            s3_bucket=CONST.AWS_S3_BUCKET,
            pipeline_id=CONST.PIPELINE_ID,
            socrata_prefix="prelim",
            dataset_id=CONST.PRELIM_DATASET_ID,
        ):
            finished = True
            checked_dataset = "prelim"
        else:
            finished = False
            checked_dataset = None

        return PokeReturnValue(
            # we should download if the api is newer than the latest file in S3
            is_done=finished,
            # return which dataset is actually updated
            xcom_value=checked_dataset,
        )

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename(checked_dataset, **context):  # noqa: ARG001
        now = pendulum.now()
        timestamp_str = now.format(TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{CONST.PIPELINE_ID}/{date_str}/{checked_dataset}_{timestamp_str}.csv.gz"

    @task
    def get_dataset_id(raw_filename):
        return CONST.REVERSE_DATASET_ID_LOOKUP[S3FileMetadata.from_s3_filename(raw_filename).metadata]

    run_type = branch_on_run_type()
    dataset_updated = check_if_either_api_updated()
    new_raw_filename = generate_new_raw_filename(dataset_updated)
    dataset_id = get_dataset_id(new_raw_filename)
    pull_nhsn_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        socrata_conn_id="socrata_conn_id",
        aws_conn_id="aws_default",
        dataset_id=dataset_id,
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        trigger_rule="none_failed_min_one_success",
        retries=10,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )

    @task(
        outlets=[nhsn_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str | None, **context):
        # note that this will also create the asset event even if SocrataToS3 isn't run
        if filename:
            s3file = S3FileMetadata.from_s3_filename(filename)
            yield Metadata(
                nhsn_asset,
                s3file.__dict__,
            )
        else:
            latest_file = get_s3_latest_file_metadata(CONST.AWS_CONN_ID, CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID)
            if not latest_file:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

            yield Metadata(
                nhsn_asset,
                s3file.__dict__,
            )

    asset_metadata = add_asset_metadata(new_raw_filename)

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> dataset_updated >> new_raw_filename >> pull_nhsn_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> pull_nhsn_from_api >> asset_metadata


nhsn_asset()

if __name__ == "__main__":
    nhsn_asset().test()
