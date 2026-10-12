"Manage the datalake assets for nickel."

import re
from datetime import datetime
from pathlib import Path

import pendulum
import structlog
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.sdk import Label, Metadata, Param, PokeReturnValue, dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.delphi_nickel.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_from_sftp_to_s3
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_all_files_metadata,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)
from dags.common.core import constants as GLOBAL_CONST

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        # Overrides the global -1: each pull carries all of history, so the pipeline narrows it.
        "time_window_days": Param(
            default=CONST.TIME_WINDOW_DAYS,
            type="integer",
            description=(
                "Days of history, back from the source date, that normalize keeps and "
                "that versioning scans for previous versions. -1 processes the pull in full."
            ),
        ),
        GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(
            True,
            type="boolean",
            description=(
                "Regular-run override. A scheduled run can pull several releases at once; queueing their "
                "events makes the pipeline version them one at a time, in date order."
            ),
        ),
    }
)

SOURCE_DIR = f"{CONST.SRC_PATH_PREFIX}/{CONST.SOURCE_TYPE}"


def _source_file(date_str: str) -> dict:
    """SFTP path of the release for DATE_STR (YYYYMMDD)."""
    return {
        "source_date": date_str,
        "source_path": f"{SOURCE_DIR}/{date_str}/{date_str}_{CONST.SOURCE_TYPE}_000.parquet",
    }


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    params=DAG_PARAMS
    | {
        "source_date": Param(default=None, type=["string", "null"], format="date"),
    },
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
)
def nickel_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.S3_KEY_PREFIX
            )
            if context["params"].get("force_download_new") or not latest_file:
                return "manual_source_file"
            else:
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "files_to_emit"

        elif re.search("scheduled", context["run_id"]):
            return "find_new_source_files"

        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException("Backfill should be run with nickel_asset_backfill")

    @task
    def manual_source_file(**context) -> list[dict]:
        source_date_param = context["params"].get("source_date")
        date = pendulum.parse(source_date_param) if source_date_param else pendulum.now(tz="UTC")
        return [_source_file(date.format("YYYYMMDD"))]

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=7 * 24 * 60 * 60,
        mode="reschedule",
    )
    def find_new_source_files(**context):
        """Every SFTP release in the lookback window that S3 doesn't hold yet, oldest first.

        S3 is the ledger here: a date counts as loaded once its folder exists. A
        release that shows up late, after a newer date is loaded, is versioned after
        it (the slower out-of-order path). A date deleted from S3 is pulled again.
        """
        logger = structlog.get_logger("airflow.task")

        # Re-derive "today" each poke: a reschedule-mode sensor lives up to its
        # 7-day timeout, so a date fixed at run start would go stale.
        today = pendulum.now(tz="UTC").format("YYYYMMDD")
        earliest = pendulum.now(tz="UTC").subtract(days=CONST.MAX_LOOKBACK_DAYS).format("YYYYMMDD")
        # TODO: list only the S3 date folders in the lookback window, not the whole prefix.
        in_s3 = {
            f.source_date
            for f in get_s3_all_files_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.S3_KEY_PREFIX
            )
        }

        hook = SFTPHook(CONST.SSH_CONN_ID)
        candidates = sorted(
            d
            for d in hook.list_directory(SOURCE_DIR)
            if re.fullmatch(r"\d{8}", d) and earliest <= d <= today and d not in in_s3
        )
        new_files = [f for f in map(_source_file, candidates) if hook.isfile(f["source_path"])]
        if new_files:
            logger.info("Found new source files.", source_dates=[f["source_date"] for f in new_files])
            return PokeReturnValue(is_done=True, xcom_value=new_files)

        logger.info("No new source files yet.", checked_from=earliest, checked_through=today)
        return PokeReturnValue(is_done=False)

    @task(trigger_rule="none_failed_min_one_success")
    def pull_to_s3(**context) -> list[str]:
        """Copy each source file to S3 under its own release date, in date order."""
        ti = context["ti"]
        source_files = ti.xcom_pull(task_ids="find_new_source_files") or ti.xcom_pull(task_ids="manual_source_file")
        # Sequential, so pull stamps (which order run_queue) follow source_date order.
        keys = []
        for f in source_files:
            key = make_asset_result(CONST.S3_KEY_PREFIX, CONST.S3_FILEPREFIX, ".parquet", source_date=f["source_date"])[
                "filename"
            ]
            source_path = Path(f["source_path"])
            load_from_sftp_to_s3(
                sftp_conn_id=CONST.SSH_CONN_ID,
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                remote_rootdir=str(source_path.parent),
                remote_filename=source_path.name,
                s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
                s3_key=key,
            )
            keys.append(key)
        return keys

    @task(trigger_rule="none_failed_min_one_success")
    def files_to_emit(**context) -> list[str]:
        ti = context["ti"]
        existing = ti.xcom_pull(task_ids="branch_on_run_type", key="filename")
        return [existing] if existing else ti.xcom_pull(task_ids="pull_to_s3")

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ filename }}",
        max_active_tis_per_dag=1,
    )
    def add_asset_metadata(filename: str, **context):
        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],
            queue_key=merged_file["filename"],
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    run_type = branch_on_run_type()
    new_files = find_new_source_files()
    manual_file = manual_source_file()
    pulled = pull_to_s3()
    to_emit = files_to_emit()

    run_type >> Label("scheduled") >> new_files >> pulled
    run_type >> Label("manual, pull from sftp") >> manual_file >> pulled
    run_type >> Label("manual, data in s3") >> to_emit
    pulled >> to_emit
    add_asset_metadata.expand(filename=to_emit)


nickel_asset()

if __name__ == "__main__":
    nickel_asset().test()
