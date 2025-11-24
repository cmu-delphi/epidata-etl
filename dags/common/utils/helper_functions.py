"""module for commonly used functions"""

import re
import time

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.sdk import task

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX


def get_s3_all_files_metadata(
    pipeline_id: str, aws_conn_id: str, bucket_name: str | None, date_to_check: str | None = None
) -> list[dict]:
    """Get all the files metadata for a given date the given pipeline.
    `date_to_check=None` means check across all dates.

    Note: using the run_id as a part of the prefix was explored,
    but due to the difficulties of matching manual runs for backfill, is not being considered at the time
    """
    if bucket_name is None:
        raise ValueError("the environment doesn't have a bucket defined")

    s3_hook = S3HookDelphi(aws_conn_id=aws_conn_id)
    logger = structlog.get_logger("get_s3_latest_file")

    file_prefix = f"{pipeline_id}/{date_to_check}" if date_to_check is not None else f"{pipeline_id}/"
    logger.info("Looking for S3 files with prefix: ", file_prefix=file_prefix)
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=file_prefix)
    file_dicts = []
    for filename in list_of_files:
        logger.info("Iterating through file: ", file=filename)
        matched = re.search(TIMESTAMP_REGEX, filename)
        if matched is not None:
            file_date = pendulum.from_format(matched.group(0), TIMESTAMP_FORMAT, tz="UTC")
            file_metadata = filename.split("/")[2].split("__")[0]
            file_dicts.append(
                {
                    "filename": filename,
                    "ts": file_date,
                    "metadata": file_metadata,
                }
            )
    if len(file_dicts) > 0:
        file_dicts.sort(key=lambda x: x["ts"])
    return file_dicts


def get_s3_latest_file_metadata(
    pipeline_id: str, aws_conn_id: str, bucket_name: str | None, date_to_check: str | None = None
) -> dict:
    """Identify the most recently uploaded data for a given date the given pipeline.
    `date_to_check=None` means check across all dates.
    """
    list_of_file_dicts = get_s3_all_files_metadata(pipeline_id, aws_conn_id, bucket_name, date_to_check)
    return list_of_file_dicts[-1] if list_of_file_dicts else dict()


def get_updates_socrata(dataset_id: str) -> pendulum.DateTime:
    logger = structlog.get_logger("check_updates_socrata")
    socrata_hook = SocrataHook(dataset_id=dataset_id)
    resp = socrata_hook.get_metadata()
    # TODO confirm that viewLastModified is update time for the data
    updated_ts = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
    logger.info("Socrata dataset last updated timestamp: ", dataset_id=dataset_id, updated_ts=updated_ts, tz="UTC")
    return updated_ts


def check_updates_socrata(dataset_id, diff_in_minutes=15):
    """Determine if socrata data source was updated within 24 hours. Used for http sensors."""
    updated_ts = get_updates_socrata(dataset_id)
    # Add small delay to mitigate race conditions (metadata can change before data is updated).
    time.sleep(3)
    return updated_ts.diff(pendulum.now()).in_minutes() < diff_in_minutes


@task
def generate_s3_key(dag_id, aws_conn_id, bucket, file_prefix="pull_data", **context):
    """Generate S3 key for different workflows.
    - If pulling from new, creates a new file name with date_interval_start.
    - If pulling from old, gets the filename with the latest timestamp given the date.
    """
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    ds_nodash = context["ds_nodash"]
    data_interval_start = context["data_interval_start"]
    data_int_start_str = data_interval_start.format(TIMESTAMP_FORMAT)
    new_s3_key = f"{dag_id}/{ds_nodash}/{file_prefix}_{data_int_start_str}.csv.gz"
    if run_type == "scheduled":
        return new_s3_key
    else:
        prev_file = get_s3_latest_file_metadata(dag_id, aws_conn_id, bucket, ds_nodash).get("filename")
        return prev_file if prev_file else new_s3_key


@task
def get_report_ts_nominal(resolution: str, **context):
    """Get the nominal timestamp for the report.

    Should be approximately the logical date, but rounded to the DAG-appropriate
    resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
    DAGs, round it to the start of the hour, for weekly DAGs, round it to the
    start of the week, etc.
    """
    # TODO: Being extra safe with the timezone here, but we might want to always
    # use UTC.
    from airflow.settings import TIMEZONE

    return pendulum.parse(context["ts"], tz=TIMEZONE).start_of(resolution).to_datetime_string()


@task
def get_report_ts_actual():
    """Get the actual timestamp for the report.

    Should generally be the timestamp of the pipeline run.
    """
    # TODO: Double check the timezone here.
    return pendulum.now().to_datetime_string()


def determine_pull_source(
    aws_conn_id: str,
    source: str,
    bucket: str,
    pull_old_task_id: str | None = None,
    pull_fresh_task_id: str | None = None,
    file_not_found_task_id: str | None = None,
    **context,
) -> str | None:
    """Determine pulling source data from api or file stash.

    Parameters
    ----------
    aws_conn_id: AWS connection ID.
    source: name of data being pulled (may be the source name or dataset type). Only needed if `pull_*_task_id` is `None`.
    bucket: bucket name.
    pull_old_task_id:   A unique identifier for subsequent tasks that would pull from archive (files)
    pull_fresh_task_id: A unique identifier for subsequent tasks that would pull fresh source data (api)
    file_not_found_task_id: A unique identifier for subsequent tasks that would be run if the file is not found (cleanup work)
    """
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    logger = structlog.get_logger("determine_pull_source")

    # use default task_id naming paradigm
    if pull_old_task_id is None:
        pull_old_task_id = f"pull_{source}_from_file"

    if pull_fresh_task_id is None:
        pull_fresh_task_id = f"pull_{source}_from_api"

    # NOTE this function is run for the second time, because many of our components use operators
    # which makes passing return values from taskflow api difficult.
    # this is temporary as we convert the dags to use assets
    key = get_s3_latest_file_metadata(source, aws_conn_id, bucket, context["ds_nodash"])
    logger.info("Latest S3 file data: ", key=key)
    key = key.get("filename")
    if run_type == "backfill":
        # Pull from file if possible, else stop backfill
        if key:
            return pull_old_task_id
        else:
            # If there is cleanup work to do, do it. Otherwise, fail the backfill.
            if file_not_found_task_id is not None:
                return file_not_found_task_id
            raise AirflowFailException("No files to backfill")
    elif run_type == "manual":
        return pull_old_task_id if key else pull_fresh_task_id
    else:
        # Pull from file if possible, else pull from API
        return pull_old_task_id if key else f"check_{source}_updates"


def get_asset(triggering_asset_events, asset_obj, metadata_name):
    """Adding default warnings and potentially other processing to getting asset info."""
    asset_event = triggering_asset_events[asset_obj]
    if len(asset_event) == 0:
        raise ValueError(
            f"There are no events for this asset, {asset_obj}. Run the dag that generates this asset or manually add one."
        )
    return asset_event[-1].extra[metadata_name]


def print_asset_metadata(triggering_asset_events, asset_obj, logger, asset_index: int = -1):
    """print the metadata of the asset.

    Parameters
    ----------
    triggering_asset_events: the context argument from a task of the same name
    asset_obj: the asset as constructed by `Asset(asset_name)`
    logger: the logger
    asset_index: for each asset, triggering_asset_events records all of the
        events that happen leading up to this trigger. E.g. If a DAG depends on
        assets A AND B, and A triggers 3 times before B does, for asset A,
        `asset_index` indexes the 3 different events.
    """
    logger.info("asset metadata:")
    asset_event = triggering_asset_events[asset_obj][asset_index]
    print(asset_event)
    logger.info(f"    source_dag_id: {asset_event.source_dag_id}")
    logger.info(f"    source_id: {asset_event.source_task_id}")
    logger.info(f"    runtime: {pendulum.instance(asset_event.timestamp).format(GLOBAL_CONST.TIMESTAMP_FORMAT)}")
    for name, item in asset_event.extra.items():
        logger.info(f"    {name}: {item}")
    print("")
