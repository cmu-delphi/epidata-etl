"""Manage the datalake asset for flusurv (FluSurv-NET, via CDC's GRASP API).

Unlike the Socrata-backed sources (nrevss, nhsn, ...), GRASP has no ready-made
dataset download, so `pull_from_api` below is a plain `@task` that drives
`dags/delphi_flusurv/utils/grasp_client.py` directly rather than a generic
`*ToS3Operator`.
"""

import re
from datetime import datetime

import pendulum
import requests
import structlog
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)
from dags.common.core import http_retry
from dags.delphi_flusurv.utils.grasp_client import fetch_grasp_metadata, load_grasp_to_s3, parse_loaddatetime

logger = structlog.get_logger("flusurv_asset")

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        "max_age_weeks": Param(
            default=CONST.DEFAULT_MAX_AGE_WEEKS,
            type="integer",
            description="How many weeks of history (relative to GRASP's current issue) to fetch per catchment. "
            "Set to a large value (e.g. 10000) for a manual full-history run.",
        ),
    }
)


def _resolve_filename(context) -> str:
    """The S3 key decided by whichever upstream branch ran: `pull_from_api`
    (a fresh fetch, which derives the filename from GRASP's loaddatetime) wins
    when present; otherwise falls back to `branch_on_run_type`'s cached-file
    branch (manual runs reusing the latest S3 file)."""
    return context["ti"].xcom_pull(task_ids="pull_from_api", key="filename") or context["ti"].xcom_pull(
        task_ids="branch_on_run_type", key="filename"
    )


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        f"{CONST.PIPELINE_ID}_asset",
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params=DAG_PARAMS,
)
def flusurv_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                CONST.PIPELINE_ID,
                metadata_prefix=CONST.GRASP_PREFIX,
            )
            if context["params"].get("force_download_new") or not latest_file:
                return "pull_from_api"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with flusurv_backfill_asset")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_DAYS * 24 * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        """Done when GRASP's loaddatetime is newer than the source_date of our latest S3 file."""
        latest_file = get_s3_latest_file_metadata(
            GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, metadata_prefix=CONST.GRASP_PREFIX
        )
        if latest_file is None:
            return PokeReturnValue(is_done=True)
        try:
            load_date = parse_loaddatetime(fetch_grasp_metadata()["loaddatetime"])
        except requests.exceptions.RequestException as e:
            if http_retry.is_transient_http_error(e):
                logger.warning("Transient GRASP API error; treating as no update", error=str(e))
                return PokeReturnValue(is_done=False)
            raise
        return PokeReturnValue(is_done=load_date.strftime("%Y%m%d") > latest_file.source_date)

    @task(trigger_rule="none_failed_min_one_success", **http_retry.TASK_RETRY_ARGS)
    def pull_from_api(**context):
        """Fetch every catchment from GRASP and land one flat CSV in S3."""
        with http_retry.fail_fast_unless_transient("GRASP download failed"):
            metadata = fetch_grasp_metadata()
            source_date = parse_loaddatetime(metadata["loaddatetime"]).strftime("%Y%m%d")
            filename = make_asset_result(CONST.PIPELINE_ID, CONST.GRASP_PREFIX, source_date=source_date)["filename"]
            context["ti"].xcom_push(key="filename", value=filename)

            load_grasp_to_s3(
                GLOBAL_CONST.AWS_CONN_ID,
                GLOBAL_CONST.AWS_S3_BUCKET,
                filename,
                metadata,
                context["params"]["max_age_weeks"],
            )

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = _resolve_filename(context)
        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    branch = branch_on_run_type()
    sensor = check_for_updates()
    pulled = pull_from_api()
    asset_metadata = add_asset_metadata()

    branch >> Label("scheduled") >> sensor >> pulled >> asset_metadata
    branch >> Label("download") >> pulled >> asset_metadata
    branch >> Label("use cached") >> asset_metadata


flusurv_asset()

if __name__ == "__main__":
    flusurv_asset().test()
