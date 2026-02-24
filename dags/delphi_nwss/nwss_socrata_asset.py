"""Manage the datalake assets for nwss."""

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, Param, PokeReturnValue, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nwss.utils.constants as CONST
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, check_if_socrata_updated, get_s3_latest_file_metadata


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id="nwss_socrata_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nwss", "nwss_socrata", "S3_ingestion", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    params={
        "manual_dataset_id": Param(
            "flu",
            type="string",
            enum=list(CONST.DATASET_MAPPING.keys()),
            description="Which dataset to download from? Only one will be triggered. For manual runs only.",
        ),
    },
    schedule="@continuous",
    max_active_runs=1,
)
def nwss_socrata_asset():
    nwss_asset = Asset(CONST.ASSET_NAME)

    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            metadata_prefix = context["params"].get("manual_dataset_id")
            # need to distinguish between flu and flu_h5
            if metadata_prefix == "flu":
                metadata_prefix = "flu_2"
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=metadata_prefix,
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
            raise AirflowFailException("Backfill should be run with nwss_backfill_assets")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    # TODO keep an eye on how much compute cost and consider deferrable operator (http sensor out of box)
    def check_if_updated():
        for diease, dataset_id in CONST.DATASET_MAPPING.items():
            if check_if_socrata_updated(
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                pipeline_id=CONST.PIPELINE_ID,
                socrata_prefix=diease,
                dataset_id=dataset_id,
            ):
                return PokeReturnValue(is_done=True, xcom_value=diease)
        return PokeReturnValue(is_done=False, xcom_value=None)

    @task(trigger_rule="none_failed_min_one_success")
    def generate_new_raw_filename(dataset, **context):
        print(dataset)
        file_prefix = dataset if dataset else context["params"].get("manual_dataset_id")
        now = pendulum.now()
        timestamp_str = now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)
        date_str = now.format("YYYYMMDD")
        return f"{CONST.PIPELINE_ID}/{date_str}/{file_prefix}_{timestamp_str}.csv.gz"

    @task
    def get_dataset_id(filename):
        return CONST.DATASET_MAPPING[S3FileMetadata.from_s3_filename(filename).metadata]

    updated_dataset = check_if_updated()

    new_raw_filename = generate_new_raw_filename(updated_dataset)

    dataset_id = get_dataset_id(new_raw_filename)

    pull_nwss_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        dataset_id=dataset_id,
        socrata_conn_id="socrata_conn_id",
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key=new_raw_filename,
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        trigger_rule="none_failed_min_one_success",
        retries=0,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )

    @task(
        outlets=[nwss_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str | None, **context):
        # note that this will also create the asset event even if SocrataToS3 isn't run
        if filename:
            s3file = S3FileMetadata.from_s3_filename(filename)
            yield Metadata(
                nwss_asset,
                s3file.__dict__,
            )
        else:
            latest_file = get_s3_latest_file_metadata(
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                bucket_name=GLOBAL_CONST.AWS_S3_BUCKET,
                pipeline_id=CONST.PIPELINE_ID,
                metadata_prefix=context["params"].get("manual_dataset_id"),
                file_suffix=".csv.gz",
            )
            if not latest_file:
                raise ValueError(f"Unexpected run_id: {context['run_id']}")

            yield Metadata(
                nwss_asset,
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
        >> dataset_id
        >> pull_nwss_from_api
        >> asset_metadata
    )
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> new_raw_filename >> dataset_id >> pull_nwss_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


nwss_socrata_asset()

if __name__ == "__main__":
    nwss_socrata_asset().test()
