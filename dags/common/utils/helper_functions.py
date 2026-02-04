"""module for commonly used functions"""

import re
import time
from dataclasses import dataclass

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.sdk import task

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX


@dataclass
class S3FileMetadata:
    """Class for S3 file metadata."""

    filename: str
    pipeline_id: str
    source_date: str
    metadata: str
    delphi_ts: pendulum.DateTime

    @staticmethod
    def from_s3_filename(filename: str) -> "S3FileMetadata":
        """Create S3File object from S3 filename.

        We expect a filename like: `{pipeline_id}/{source_date}/{metadata}{delphi_ts}.csv.gz`
        """
        matched = re.match(rf"([\w\d]+)\/(\d+)\/([\w\d]+)({TIMESTAMP_REGEX})", filename)
        if matched is None:
            raise ValueError(f"Filename {filename} does not match expected format.")
        print(matched.groups())
        return S3FileMetadata(
            filename=filename,
            pipeline_id=matched.group(1),
            source_date=matched.group(2),
            # Remove trailing underscore(s) if present
            metadata=matched.group(3).strip("_"),
            delphi_ts=pendulum.from_format(matched.group(4), TIMESTAMP_FORMAT, tz="UTC"),
        )


def get_s3_all_files_metadata(
    aws_conn_id: str,
    bucket_name: str | None,
    pipeline_id: str,
    date_to_check: str | None,
    metadata_prefix: str | None,
    file_suffix: str | None = None,
) -> list[S3FileMetadata]:
    """Get S3 file metadata for all files for a given pipeline.

    Note: we tried using run_id as part of the prefix, but abandoned due to the
    difficulties of matching manual runs for backfill.

    The metadata_prefix is an optional string that can be further used to filter
    files within the pipeline folder structure. For example, if your files are
    organized as `pipeline_id/source_date/metadata_prefix_*.csv.gz`, you can
    provide the metadata_prefix to only retrieve files that match that prefix.
    file_suffix can be used to filter files by extension.
    """
    from dags.common.hooks.s3_hook_delphi import S3HookDelphi

    logger = structlog.get_logger("get_s3_all_files_metadata")

    if bucket_name is None:
        raise ValueError("the environment doesn't have a bucket defined")

    # Get keys for the given pipeline, possibly date, possibly metadata prefix
    s3_hook = S3HookDelphi(aws_conn_id=aws_conn_id)
    # Note that the wildcard at the end is required when using apply_wildcard=True
    # because internally they use fnmatch.fnmatch, which requires full match.
    if date_to_check and metadata_prefix:
        prefix = f"{pipeline_id}/{date_to_check}/{metadata_prefix}*"
    elif date_to_check:
        prefix = f"{pipeline_id}/{date_to_check}/*"
    elif metadata_prefix:
        prefix = f"{pipeline_id}/*/{metadata_prefix}*"
    else:
        prefix = f"{pipeline_id}/*"
    if file_suffix:
        prefix += f"{file_suffix}"
    logger.info(f"Listing S3 files with prefix: {prefix} in bucket: {bucket_name}")
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=prefix, apply_wildcard=True)
    logger.info(f"Found {len(list_of_files)} files in S3 for prefix: {prefix}")

    # Parse metadata from filenames
    s3files: list[S3FileMetadata] = []
    for filename in list_of_files:
        logger.info(f"Found S3 file: {filename}")
        try:
            s3file = S3FileMetadata.from_s3_filename(filename)
            s3files.append(s3file)
        except ValueError:
            logger.warning(f"Skipping file with unexpected format: {filename}")
            continue

    # Sort
    if len(s3files) > 0:
        s3files.sort(key=lambda x: x.delphi_ts)

    return s3files


def get_s3_latest_file_metadata(
    aws_conn_id: str,
    bucket_name: str | None,
    pipeline_id: str,
    date_to_check: str | None,
    metadata_prefix: str | None,
    file_suffix: str | None = None,
) -> S3FileMetadata | None:
    """Identify the most recently uploaded data for a given date the given pipeline."""
    s3files = get_s3_all_files_metadata(
        aws_conn_id, bucket_name, pipeline_id, date_to_check, metadata_prefix, file_suffix
    )
    return s3files[-1] if s3files else None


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
        prev_file = get_s3_latest_file_metadata(aws_conn_id, bucket, dag_id, ds_nodash, file_prefix)
        return prev_file.filename if prev_file else new_s3_key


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

    parsed = pendulum.parse(context["ts"], tz=TIMEZONE)
    if isinstance(parsed, pendulum.DateTime):
        return parsed.start_of(resolution).to_datetime_string()
    else:
        raise ValueError(f"Unable to parse ts {context['ts']} as datetime.")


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
    key = get_s3_latest_file_metadata(aws_conn_id, bucket, source, context["ds_nodash"], None)
    logger.info("Latest S3 file data: ", key=key)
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
