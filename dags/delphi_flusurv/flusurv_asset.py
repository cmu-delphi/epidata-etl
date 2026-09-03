"""Manage the datalake asset for flusurv (FluSurv-NET, via CDC's GRASP API).

Unlike the Socrata-backed sources (nrevss, nhsn, ...), GRASP has no ready-made
dataset download: `pull_from_api` below drives two rounds of POST requests
(one metadata call, then one per-catchment data call -- see
`dags/delphi_flusurv/utils/grasp_client.py`) and flattens the result into a
single CSV before uploading, so it's a plain `@task` rather than a generic
`*ToS3Operator`, mirroring how `delphi_va_respiratory` handles its own
source-specific fetch logic.
"""

import re
from datetime import datetime

import pendulum
from airflow.sdk import Label, Metadata, Param, dag, task
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_flusurv.utils.constants as CONST
from dags.common.asset.hooks.grasp_hook import GraspHook
from dags.common.asset.utils.data_loading import load_dict_iterator_to_s3_csv_gz
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    check_if_grasp_updated,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)
from dags.delphi_flusurv.utils.grasp_client import fetch_flat_rows, parse_loaddatetime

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
        if check_if_grasp_updated(
            GLOBAL_CONST.AWS_CONN_ID,
            GLOBAL_CONST.AWS_S3_BUCKET,
            CONST.PIPELINE_ID,
            CONST.GRASP_PREFIX,
        ):
            return PokeReturnValue(is_done=True)
        return PokeReturnValue(is_done=False)

    @task(trigger_rule="none_failed_min_one_success")
    def pull_from_api(**context):
        """Fetch every catchment from GRASP and land one flat CSV in S3.

        The filename is only decided here, after the metadata call: GRASP's
        `loaddatetime` becomes the S3 key's source_date, so the sensor/branch
        upstream no longer picks a filename for a fresh fetch. `max_age_weeks`
        defaults to `DEFAULT_MAX_AGE_WEEKS` (current-plus-recent season, to keep
        routine polls cheap) but a manual run can override it via the DAG param
        (e.g. a large value for a one-off full-history pull).
        """
        hook = GraspHook()
        metadata = hook.get_metadata()
        source_date = parse_loaddatetime(metadata["loaddatetime"]).strftime("%Y%m%d")
        filename = make_asset_result(CONST.PIPELINE_ID, CONST.GRASP_PREFIX, source_date=source_date)["filename"]
        context["ti"].xcom_push(key="filename", value=filename)

        rows = fetch_flat_rows(hook, max_age_weeks=context["params"]["max_age_weeks"], metadata=metadata)
        load_dict_iterator_to_s3_csv_gz(GLOBAL_CONST.AWS_CONN_ID, rows, key=filename, bucket=GLOBAL_CONST.AWS_S3_BUCKET)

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
