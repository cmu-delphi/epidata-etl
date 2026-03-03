"""Manage the datalake assets for nndss."""

import re
from datetime import datetime

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import Asset, Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_nndss.utils.constants as CONST
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.helper_functions import S3FileMetadata, check_if_socrata_updated, get_s3_latest_file_metadata


def _make_download_result():
    now = pendulum.now()
    filename = f"{CONST.PIPELINE_ID}/{now.format('YYYYMMDD')}/{CONST.SOCRATA_PREFIX}_{now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)}.csv.gz"
    return {"action": "download", "filename": filename}


@dag(
    start_date=datetime(2025, 2, 13),
    dag_id="nndss_socrata_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "nndss", "nndss_socrata", "S3_ingestion", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params={
        "force_download_new": Param(
            default=False,
            type="boolean",
            description="If true, forces re-download of source data, even if that data is already in the S3 bucket. Useful for manual dev runs.",
        ),
    },
)
def nndss_socrata_asset():
    nndss_asset = Asset(CONST.ASSET_NAME)

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=24 * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        if re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nndss_backfill_assets")

        if re.search("manual", context["run_id"]):
            if context["params"].get("force_download_new"):
                return PokeReturnValue(is_done=True, xcom_value=_make_download_result())

            latest_file = get_s3_latest_file_metadata(
                CONST.AWS_CONN_ID,
                CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.SOCRATA_PREFIX,
            )
            if latest_file:
                return PokeReturnValue(
                    is_done=True,
                    xcom_value={"action": "use_cached", "filename": latest_file.filename},
                )
            return PokeReturnValue(is_done=True, xcom_value=_make_download_result())

        if check_if_socrata_updated(
            CONST.AWS_CONN_ID,
            CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.SOCRATA_PREFIX,
            CONST.SOCRATA_ID,
        ):
            return PokeReturnValue(is_done=True, xcom_value=_make_download_result())

        return PokeReturnValue(is_done=False, xcom_value=None)

    @task.branch
    def decide_action(sensor_result):
        if sensor_result["action"] == "download":
            return "pull_from_api"
        return "add_asset_metadata"

    # This trivial task is just here to unpack the sensor's xcom, since the
    # sensor can't have multiple outputs directly (I know, weird).
    @task(multiple_outputs=True)
    def get_dag_data(sensor_result):
        return sensor_result

    sensor_result = check_for_updates()
    dag_data = get_dag_data(sensor_result)
    action = decide_action(dag_data)

    pull_nndss_from_api = SocrataToS3Operator(
        task_id="pull_from_api",
        socrata_conn_id=CONST.SOCRATA_CONN_ID,
        aws_conn_id=CONST.AWS_CONN_ID,
        dataset_id=CONST.SOCRATA_ID,
        s3_bucket=CONST.AWS_S3_BUCKET,
        s3_key=dag_data["filename"],
        trigger_rule="none_failed_min_one_success",
        retries=10,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )

    @task(
        outlets=[nndss_asset],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(filename: str):
        s3file = S3FileMetadata.from_s3_filename(filename)
        yield Metadata(nndss_asset, s3file.__dict__)

    asset_metadata = add_asset_metadata(dag_data["filename"])

    action >> Label("download") >> pull_nndss_from_api >> asset_metadata
    action >> Label("use cached") >> asset_metadata


nndss_socrata_asset()

if __name__ == "__main__":
    nndss_socrata_asset().test()
