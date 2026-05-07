"""module for commonly used functions"""

import re
import time
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Dict

import pendulum
import structlog
from airflow.exceptions import AirflowFailException
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk import task
from pendulum.tz import Timezone

import dags.common.utils.constants as GLOBAL_CONST
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX

STALE_QUEUE_ENTRY_HOURS = 24

logger = structlog.get_logger("airflow.task")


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

        We expect a filename like: `{pipeline_id}/{source_date}/{metadata}{delphi_ts}{file_suffix}`.
        The source_date is formatted as `YYYYMMDD` and delphi_ts as `YYYYMMDDTHHMMSS`.
        That can change, but let's see if we can make this work for now.
        """
        matched = re.match(rf"([\w\d]+)\/(\d+)\/([\w\d]+)({TIMESTAMP_REGEX})", filename)
        if matched is None:
            raise ValueError(f"Filename {filename} does not match expected format.")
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
    bucket_name: str,
    pipeline_id: str,
    date_to_check: str = "*",
    metadata_prefix: str = "*",
    file_suffix: str = "*",
) -> list[S3FileMetadata]:
    """Get S3 file metadata for all files for a given pipeline.

    Note: we tried using run_id as part of the prefix, but abandoned due to the
    difficulties of matching manual runs for backfill.

    Looks for files in the bucket of the form:

      {pipeline_id}/{date_to_check}/{metadata_prefix}*{file_suffix}`

    If any of those are None, they are replaced with wildcards.
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    if bucket_name is None:
        raise ValueError("the environment doesn't have a bucket defined")

    # Get keys for the given pipeline, possibly date, possibly metadata prefix
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    # E.g. nssp/20250101/socrata_*.csv.gz or nssp/*/*** or nssp/*/socrata_*,
    # these all work. Note that apply_wildcard=True lets us use * in the middle
    # of the prefix, but it also requires a full match.
    prefix = f"{pipeline_id}/{date_to_check}/{metadata_prefix}*{file_suffix}"
    logger.debug(f"Listing S3 files with prefix: {prefix} in bucket: {bucket_name}")
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=prefix, apply_wildcard=True)
    logger.debug(f"Found {len(list_of_files)} files in S3 for prefix: {prefix}")

    # Parse metadata from filenames
    s3files: list[S3FileMetadata] = []
    for filename in list_of_files:
        logger.debug(f"Found S3 file", s3_filename=filename)
        try:
            s3file = S3FileMetadata.from_s3_filename(filename)
            s3files.append(s3file)
        except ValueError:
            logger.warning(f"Skipping file with unexpected format", s3_filename=filename)
            continue

    # Sort
    if len(s3files) > 0:
        s3files.sort(key=lambda x: x.delphi_ts)

    return s3files


def get_s3_latest_file_metadata(
    aws_conn_id: str,
    bucket_name: str,
    pipeline_id: str,
    date_to_check: str = "*",
    metadata_prefix: str = "*",
    file_suffix: str = "*",
) -> S3FileMetadata | None:
    """Identify the most recently uploaded data for a given date the given pipeline."""
    s3files = get_s3_all_files_metadata(
        aws_conn_id, bucket_name, pipeline_id, date_to_check, metadata_prefix, file_suffix
    )
    return s3files[-1] if s3files else None


def get_updates_socrata(dataset_id: str) -> pendulum.DateTime:
    logger = structlog.get_logger("get_updates_socrata")
    socrata_hook = SocrataHook()
    resp = socrata_hook.get_metadata(dataset_id=dataset_id)
    # TODO confirm that viewLastModified is update time for the data
    updated_ts = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
    logger.debug("Socrata dataset last updated timestamp", dataset_id=dataset_id, updated_ts=updated_ts, tz="UTC")
    return updated_ts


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
def get_report_ts_nominal(resolution: str, format: str, tz: Timezone = Timezone("UTC"), **context):  # pragma: no cover
    """Get the nominal timestamp for the report.

    Should be approximately the logical date, but rounded to the DAG-appropriate
    resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
    DAGs, round it to the start of the hour, for weekly DAGs, round it to the
    start of the week, etc.
    """

    parsed = pendulum.from_format(context["ts"], format, tz=tz)
    return parsed.start_of(resolution).to_datetime_string()


@task
def get_report_ts_actual(tz: Timezone = Timezone("UTC"), **context):  # noqa: ARG001  # pragma: no cover
    """Get the actual timestamp for the report.

    Should generally be the timestamp of the pipeline run.
    """
    return pendulum.now(tz=tz).to_datetime_string()


@task
def run_sql(
    sql: str | Path, params: dict, postgres_conn_id: str = GLOBAL_CONST.PG_CONN_ID, **context
):  # pragma: no cover
    from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi

    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)
    pg_hook.run_template(sql=sql, params=params, context=context)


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
    key = get_s3_latest_file_metadata(aws_conn_id, bucket, source, context["ds_nodash"])
    logger.debug("Latest S3 file data", key=key)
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


_NO_DEFAULT = object()


def get_asset_metadata_value(
    triggering_asset_events, asset_obj, metadata_key, default=_NO_DEFAULT
) -> dict:  # pragma: no cover
    """Adding default warnings and potentially other processing to getting asset info."""
    asset_event = triggering_asset_events[asset_obj]
    if len(asset_event) == 0:
        raise ValueError(
            f"There are no events for this asset, {asset_obj}. Run the dag that generates this asset or manually add one."
        )
    if len(asset_event) > 1:
        print(f"Asset events dump: {[e.extra for e in asset_event]}")
        raise ValueError(
            f"""The number of Asset events in the object is {len(asset_event)}.
            We really shouldn't have more than one.
            If you're seeing this, you're likely generating Asset Events too fast for the downstream pipeline
            and Airflow is grouping them together.
            See: https://github.com/apache/airflow/issues/56750.
            We generally avoid this by adding a small throttle (one second is usually enough), but also by
            increasing max_active_tasks to 1000 (to make sure there is always at least one slot open for the
            next event).
            """
        )

    value = asset_event[-1].extra.get(metadata_key, default)
    # The user didn't supply a default, but the key is missing, so error.
    if value is _NO_DEFAULT:
        raise KeyError(f"Metadata key '{metadata_key}' not found in asset event.")
    return value


def get_asset_metadata(triggering_asset_events, asset_obj) -> dict:  # pragma: no cover
    """Adding default warnings and potentially other processing to getting asset info."""
    asset_event = triggering_asset_events[asset_obj]
    if len(asset_event) == 0:
        raise ValueError(
            f"There are no events for this asset, {asset_obj}. Run the dag that generates this asset or manually add one."
        )
    if len(asset_event) > 1:
        print(f"Asset events dump: {[e.extra for e in asset_event]}")
        raise ValueError(
            f"""The number of Asset events in the object is {len(asset_event)}.
            We really shouldn't have more than one.
            If you're seeing this, you're likely generating Asset Events too fast for the downstream pipeline
            and Airflow is grouping them together.
            See: https://github.com/apache/airflow/issues/56750.
            We generally avoid this by adding a small throttle (one second is usually enough), but also by
            increasing max_active_tasks to 1000 (to make sure there is always at least one slot open for the
            next event).
            """
        )

    return asset_event[-1].extra


def resolve_config_bundle(bundle, triggering_asset_events, asset_obj, context):  # pragma: no cover
    """Resolve a `{name: default}` bundle against asset metadata, DAG context params, and defaults.

    Precedence: asset event extra → context["params"] → bundle default.
    """
    resolved = {}
    for name, default in bundle.items():
        value = get_asset_metadata_value(triggering_asset_events, asset_obj, name, default=default)
        if value is _NO_DEFAULT:
            value = context["params"].get(name, default)
        resolved[name] = value
    return resolved


def print_asset_metadata(triggering_asset_events, asset_obj, asset_index: int = -1):  # pragma: no cover
    """print the metadata of the asset.

    Parameters
    ----------
    triggering_asset_events: the context argument from a task of the same name
    asset_obj: the asset as constructed by `Asset(asset_name)`
    asset_index: for each asset, triggering_asset_events records all of the
        events that happen leading up to this trigger. E.g. If a DAG depends on
        assets A AND B, and A triggers 3 times before B does, for asset A,
        `asset_index` indexes the 3 different events.
    """
    logger.debug("asset metadata")
    asset_event = triggering_asset_events[asset_obj][asset_index]
    logger.debug(f"    source_dag_id: {asset_event.source_dag_id}")
    logger.debug(f"    source_id: {asset_event.source_task_id}")
    logger.debug(f"    runtime: {pendulum.instance(asset_event.timestamp).format(GLOBAL_CONST.TIMESTAMP_FORMAT)}")
    for name, item in asset_event.extra.items():
        logger.debug(f"    {name}: {item}")


def check_if_github_updated(
    github_conn_id: str,
    aws_conn_id: str,
    resource_url: str,
    s3_bucket: str,
    pipeline_id: str,
    github_prefix: str,
    file_suffix: str = "*",
) -> bool:  # pragma: no cover
    # Get the metadata update time from Github.
    http_hook = HttpHook(http_conn_id=github_conn_id, method="GET")
    logger.info("Checking GitHub API for updates", github_endpoint=resource_url)
    response = http_hook.run(resource_url)
    if response.status_code != 200:
        return False

    # Get the latest file from S3.
    latest_s3_file = get_s3_latest_file_metadata(
        aws_conn_id,
        s3_bucket,
        pipeline_id,
        metadata_prefix=github_prefix,
        file_suffix=file_suffix,
    )
    if not latest_s3_file:
        logger.info("No S3 files found in archive. Assuming API is updated.")
        return True
    logger.info("Latest S3 file timestamp: ", ts=latest_s3_file.delphi_ts)

    # Compare timestamps
    data = response.json()[0]
    commiter_update_str = data["commit"]["author"]["date"]
    github_update_ts = pendulum.parse(commiter_update_str)
    if not isinstance(github_update_ts, pendulum.DateTime):
        raise ValueError("Could not parse GitHub update timestamp.")

    logger.info("Latest GitHub update timestamp: ", ts=github_update_ts)
    return github_update_ts > latest_s3_file.delphi_ts


def check_if_socrata_updated(
    aws_conn_id: str,
    s3_bucket: str,
    pipeline_id: str,
    socrata_prefix: str,
    dataset_id: str,
    file_suffix: str = "*",
):  # pragma: no cover
    # Get the latest file from S3.
    latest_s3_file = get_s3_latest_file_metadata(
        aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=socrata_prefix, file_suffix=file_suffix
    )
    if not latest_s3_file:
        logger.info("No S3 files found in archive. Assuming API is updated.")
        return True
    logger.info("Latest S3 file timestamp: ", ts=latest_s3_file.delphi_ts)
    # Get the metadata update time from Socrata.
    latest_api_timestamp = get_updates_socrata(dataset_id)
    logger.info("Latest API update timestamp: ", ts=latest_api_timestamp, dataset_id=dataset_id)
    # Compare timestamps
    return latest_api_timestamp > latest_s3_file.delphi_ts


def make_asset_result(pipeline_id, file_prefix, file_ext=".csv.gz") -> Dict[str, str]:
    now = pendulum.now()
    filename = (
        f"{pipeline_id}/{now.format('YYYYMMDD')}/{file_prefix}_{now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)}{file_ext}"
    )
    result_dict = {"filename": filename}
    return result_dict


def apply_backfill_order_flags(
    result: list[dict],
    context: dict,
    source_key: str | None = None,
    date_key: str | None = None,
) -> None:
    """Set position-dependent control flags for a backfill asset sequence.

    Per source group (or globally if source_key is None):
    - Sets build_metadata_tables=True and finalize_versioning_with_indices=True on the
      last entry (False for all others).
    - Sets time_window_days per entry: -1 for the first entry of each calendar
      month when monthly_snapshots=True (or always -1 for the group's first entry),
      otherwise the time_window_days DAG param value. Requires date_key to be set.

    Args:
        result: Ordered list of file dicts, as they will be emitted as asset events.
        context: Airflow task context.
        source_key: Dict key to group entries by sub-source (e.g. "source" for
            claims, "metadata" for NWSS). None treats all entries as one group.
    """
    if not result:
        return

    if source_key is not None:
        groups: dict = {}
        for entry in result:
            groups.setdefault(entry.get(source_key), []).append(entry)
    else:
        groups = {None: result}

    # Pre-seed every entry so ensure_dag_params can't propagate global DAG param
    # values to non-final entries.
    for entry in result:
        entry["build_metadata_tables"] = False
        entry["finalize_versioning_with_indices"] = False

    for group in groups.values():
        if date_key is not None:
            _apply_time_window(group, date_key, context)
        group[-1]["build_metadata_tables"] = True
        group[-1]["finalize_versioning_with_indices"] = True


def ensure_dag_params(metadata: dict, dag_params, context) -> dict:
    """Merge DAG run params into metadata without overwriting existing keys."""
    new_metadata = deepcopy(metadata)
    for k in dag_params:
        if k not in metadata:
            new_metadata[k] = context["params"].get(k)
    return new_metadata


@task(trigger_rule="none_failed_min_one_success")
def drop_temp_tables_by_pattern(pipeline_id: str, pg_conn_id: str, cleanup: bool, pattern: str):
    """Drop temp tables in `pipeline_id` schema whose names contain `pattern`."""
    if not cleanup:
        return
    pg_hook = PostgresHookDelphi(postgres_conn_id=pg_conn_id)
    rows = pg_hook.get_records(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{pipeline_id}' AND tablename LIKE '%{pattern}%'"
    )
    tables = [row[0] for row in rows]
    print(f"Found {len(tables)} temp tables matching '{pattern}'.")
    print(f"Cleaning up {len(tables)} temp tables.")
    for table_name in tables:
        pg_hook.run(f"DROP TABLE IF EXISTS {pipeline_id}.{table_name} CASCADE")


def enqueue_and_wait_for_capacity(
    pg_conn_id: str,
    dag_id: str,
    sources: list[str],
    queue_key: str,
    report_ts_nominal,
    max_concurrent: int = 1,
    poll_interval: int = 10,
    pipeline_run_schema: str = "versioning",
):
    """Wait until fewer than max_concurrent pipeline runs are in-flight for ALL sources, then enqueue.

    Used by backfill asset DAGs to throttle how fast they emit asset events.
    The corresponding dequeue happens in the pipeline's versioning task group
    (dequeue_run, which fires on ALL_DONE).

    Polls until every source in `sources` has capacity simultaneously before
    inserting, so we never hold a slot in one queue while blocked on another.
    """
    from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi

    pg_hook = PostgresHookDelphi(postgres_conn_id=pg_conn_id)

    pg_hook.run(
        f"""CREATE SCHEMA IF NOT EXISTS {pipeline_run_schema};
        CREATE TABLE IF NOT EXISTS {pipeline_run_schema}.run_queue (
          dag_id TEXT NOT NULL,
          source TEXT NOT NULL,
          queue_key TEXT NOT NULL,
          report_ts_nominal TIMESTAMP NOT NULL,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          PRIMARY KEY (dag_id, source, queue_key)
        );"""
    )

    while True:
        counts = {
            source: (
                pg_hook.get_first(
                    f"""SELECT COUNT(*) FROM {pipeline_run_schema}.run_queue
                    WHERE dag_id = %s AND source = %s AND created_at > NOW() - INTERVAL '{STALE_QUEUE_ENTRY_HOURS} hours'""",
                    parameters=(dag_id, source),
                )
                or (0,)
            )[0]
            for source in sources
        }
        blocked = {s: c for s, c in counts.items() if c >= max_concurrent}
        if not blocked:
            break
        logger.info(
            "Waiting for pipeline capacity",
            dag_id=dag_id,
            in_flight=blocked,
            max_concurrent=max_concurrent,
        )
        time.sleep(poll_interval)

    for source in sources:
        pg_hook.run(
            f"INSERT INTO {pipeline_run_schema}.run_queue (dag_id, source, queue_key, report_ts_nominal) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
            parameters=(dag_id, source, queue_key, report_ts_nominal),
        )
    logger.info(
        "Enqueued run", dag_id=dag_id, sources=sources, queue_key=queue_key, report_ts_nominal=report_ts_nominal
    )


def throttle_asset_event(
    context,
    dag_id: str,
    sources: list[str],
    queue_key: str,
    report_ts_nominal,
) -> None:
    """Three-tier throttle applied before each asset event is emitted.

    Tier 1 — base delay (always): sleep 5 s to prevent Airflow from coalescing
    consecutive events into a single DAG run (upstream bug: apache/airflow#54659).

    Tier 2 — queue throttle (backfill default, queue_throttle_assets=True):
    enqueue into run_queue and block until in-flight pipeline runs for this source
    drop below max_concurrent_pipeline_runs. The pipeline dequeues on versioning
    completion, giving FIFO ordering across runs. Skipped for map_index=0 so the
    first event fires without waiting.

    Tier 3 — fixed delay (backfill fallback, queue_throttle_assets=False):
    sleep delay_assets seconds between events. Used when the downstream pipeline
    includes legacy Acquisition (runs outside Airflow, so the queue cannot
    observe its completion). Regular DAGs do not declare delay_assets and never
    enter this branch.

    `sources` is a list of versioning queue names (version_table_name values).
    Capacity is checked across all of them before any reservation is made.
    """
    # Small delay to make sure Airflow doesn't clump Asset events into a
    # single DAG run. See https://github.com/apache/airflow/issues/54659.
    time.sleep(5)
    if context["params"].get("queue_throttle_assets", False):
        enqueue_and_wait_for_capacity(
            pg_conn_id=GLOBAL_CONST.PG_CONN_ID,
            dag_id=dag_id,
            sources=sources,
            queue_key=queue_key,
            report_ts_nominal=report_ts_nominal,
            max_concurrent=context["params"].get("max_concurrent_pipeline_runs", 1),
        )
    elif "delay_assets" in context["params"] and context["ti"].map_index != 0:
        time.sleep(context["params"]["delay_assets"])


def _apply_time_window(group: list[dict], date_key: str, context: dict) -> None:
    """Assign time_window_days to each entry in a single source group."""
    time_window_days = context["params"].get("time_window_days", -1)
    monthly_snapshots = context["params"].get("monthly_snapshots", False)

    if monthly_snapshots:
        seen_months: set[tuple[int, int]] = set()
        for entry in group:
            val = entry[date_key]
            if isinstance(val, str):
                val = pendulum.from_format(val, "YYYYMMDD", tz="UTC")
            month_key = (val.year, val.month)
            if month_key not in seen_months:
                entry["time_window_days"] = -1
                seen_months.add(month_key)
            else:
                entry["time_window_days"] = time_window_days
    else:
        for entry in group:
            entry["time_window_days"] = time_window_days

    # First entry always scans the full history regardless of monthly_snapshots.
    group[0]["time_window_days"] = -1
