"""module for commonly used functions"""

import datetime
import gzip
import hashlib
import re
import tempfile
import time
from collections.abc import Collection
from copy import deepcopy
from dataclasses import dataclass
from typing import Dict

import pendulum
import requests
import structlog

import dags.common.core.constants as GLOBAL_CONST
from dags.common.asset.hooks.socrata_hook import SocrataHook
from dags.common.asset.utils.content_hash import (
    get_s3_csv_gz_md5_without_columns,
    get_s3_parquet_md5_without_columns,
    get_socrata_md5_without_columns,
)
from dags.common.core import http_retry
from dags.common.core.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX
from dags.common.core.queue_ts import queue_ts_from_key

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
        """
        matched = re.match(rf"([\w\d]+)\/(\d+)\/([\w\d]+)({TIMESTAMP_REGEX})", filename)
        if matched is None:
            raise ValueError(f"Filename {filename} does not match expected format.")
        return S3FileMetadata(
            filename=filename,
            pipeline_id=matched.group(1),
            source_date=matched.group(2),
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

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    # E.g. nssp/20250101/socrata_*.csv.gz or nssp/*/*** or nssp/*/socrata_*,
    # these all work. Note that apply_wildcard=True lets us use * in the middle
    # of the prefix, but it also requires a full match.
    prefix = f"{pipeline_id}/{date_to_check}/{metadata_prefix}*{file_suffix}"
    logger.debug(f"Listing S3 files with prefix: {prefix} in bucket: {bucket_name}")
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=prefix, apply_wildcard=True)
    logger.debug(f"Found {len(list_of_files)} files in S3 for prefix: {prefix}")

    s3files: list[S3FileMetadata] = []
    for filename in list_of_files:
        logger.debug("Found S3 file", s3_filename=filename)
        try:
            s3file = S3FileMetadata.from_s3_filename(filename)
            s3files.append(s3file)
        except ValueError:
            logger.warning("Skipping file with unexpected format", s3_filename=filename)
            continue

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


def check_if_github_updated(
    aws_conn_id: str,
    resource_url: str,
    s3_bucket: str,
    pipeline_id: str,
    github_prefix: str,
    file_suffix: str = "*",
) -> bool:  # pragma: no cover
    logger.info("Checking GitHub API for updates", github_endpoint=resource_url)

    try:
        response = http_retry.request("GET", f"{GLOBAL_CONST.GITHUB_API_BASE_URL}/{resource_url}", timeout=30)
    except requests.exceptions.RequestException as e:
        if http_retry.is_transient_http_error(e):
            logger.warning("Transient GitHub API error; treating as no update", error=str(e))
            return False
        raise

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

    data = response.json()[0]
    commiter_update_str = data["commit"]["author"]["date"]
    github_update_ts = pendulum.parse(commiter_update_str)
    if not isinstance(github_update_ts, pendulum.DateTime):
        raise ValueError("Could not parse GitHub update timestamp.")

    logger.info("Latest GitHub update timestamp: ", ts=github_update_ts)
    return github_update_ts > latest_s3_file.delphi_ts


def get_socrata_content_hash(dataset_id: str, gzip_content: bool = True) -> str:  # pragma: no cover
    """Download a Socrata dataset and return the MD5 of its content.

    With `gzip_content` the content is gzipped first, using mtime=0 and an empty
    gzip filename for deterministic output, matching how load_from_socrata_to_s3
    stores files (see _deterministic_gzip_writer). Without it the hash covers the
    raw CSV stream, which is what parquet-stored objects carry as `raw-csv-md5`
    metadata (see load_from_socrata_to_s3_parquet), since parquet bytes are not
    reproducible across writer versions.
    """
    hook = SocrataHook()
    response = hook.get_data(dataset_id)
    md5 = hashlib.md5()
    if not gzip_content:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            md5.update(chunk)
        return md5.hexdigest()
    with tempfile.NamedTemporaryFile(delete=True) as tmp:
        with gzip.GzipFile(filename="", fileobj=tmp, mode="wb", mtime=0) as gzfile:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                gzfile.write(chunk)
        tmp.seek(0)
        for chunk in iter(lambda: tmp.read(8192), b""):
            md5.update(chunk)
    return md5.hexdigest()


def get_s3_etag(aws_conn_id: str, s3_bucket: str, s3_key: str) -> str:  # pragma: no cover
    """Return the ETag (MD5 hex) of an S3 object, with surrounding quotes stripped."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    head = s3_hook.get_conn().head_object(Bucket=s3_bucket, Key=s3_key)
    return head["ETag"].strip('"')


def get_s3_raw_csv_md5(aws_conn_id: str, s3_bucket: str, s3_key: str) -> str | None:
    """Read the `raw-csv-md5` user metadata from an S3 object (None if absent or unreadable)."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    try:
        s3_object = S3Hook(aws_conn_id=aws_conn_id).get_key(s3_key, s3_bucket)
        return s3_object.metadata.get("raw-csv-md5")
    except Exception as e:
        logger.warning("Failed to read S3 object metadata", s3_key=s3_key, error=str(e))
        return None


def check_if_s3_file_matches_hash(
    aws_conn_id: str,
    s3_bucket: str,
    s3_key: str,
    current_hash: str,
) -> bool:
    """Check if the S3 file content hash matches the current hash.

    First checks the S3 ETag. If it matches, returns True.
    If it doesn't match, downloads the file and computes its MD5 hash (issue #846).
    """
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    try:
        if get_s3_etag(aws_conn_id, s3_bucket, s3_key) == current_hash:
            return True
    except Exception as e:
        logger.warning("Failed to get S3 ETag", s3_key=s3_key, error=str(e))

    try:
        s3_object = S3Hook(aws_conn_id=aws_conn_id).get_key(s3_key, s3_bucket)
        if not s3_object:
            logger.warning("S3 object not found for hash comparison", s3_key=s3_key)
            return False
        actual_hash = hashlib.md5(s3_object.get()["Body"].read()).hexdigest()
        if actual_hash != current_hash:
            logger.warning("S3 content hash mismatch", s3_key=s3_key, actual=actual_hash, expected=current_hash)
        return actual_hash == current_hash
    except Exception as e:
        logger.error("Failed to download and check S3 file hash", s3_key=s3_key, error=str(e))
        return False


def check_if_socrata_updated(
    aws_conn_id: str,
    s3_bucket: str,
    pipeline_id: str,
    socrata_prefix: str,
    dataset_id: str,
    file_suffix: str = "*",
    exclude_columns: Collection[str] = (),
):  # pragma: no cover
    """Return True if the Socrata dataset has content that is not in the latest S3 file.

    EXCLUDE_COLUMNS are not part of the content comparison. Use it for build stamp
    columns that change when the source publishes the same data again. It parses
    both copies instead of using the S3 ETag or the `raw-csv-md5` parquet metadata.
    """
    latest_s3_file = get_s3_latest_file_metadata(
        aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=socrata_prefix, file_suffix=file_suffix
    )
    if not latest_s3_file:
        logger.info("No S3 files found in archive. Assuming API is updated.")
        return True
    logger.info("Latest S3 file timestamp: ", ts=latest_s3_file.delphi_ts)
    try:
        latest_api_timestamp = get_updates_socrata(dataset_id)
    except requests.exceptions.RequestException as e:
        if http_retry.is_transient_http_error(e):
            logger.warning("Transient Socrata API error; treating as no update", dataset_id=dataset_id, error=str(e))
            return False
        raise
    logger.info("Latest API update timestamp: ", ts=latest_api_timestamp, dataset_id=dataset_id)
    if latest_api_timestamp <= latest_s3_file.delphi_ts:
        return False

    logger.info("Metadata indicates update; verifying content hash", dataset_id=dataset_id)
    # NOTE: if this is overly slow or expensive, we can instead do this check in SocrataToS3Operator
    is_parquet = latest_s3_file.filename.endswith(".parquet")
    try:
        if exclude_columns:
            current_hash = get_socrata_md5_without_columns(dataset_id, exclude_columns)
        else:
            current_hash = get_socrata_content_hash(dataset_id, gzip_content=not is_parquet)
    except requests.exceptions.RequestException as e:
        if http_retry.is_transient_http_error(e):
            logger.warning("Transient Socrata API error; treating as no update", dataset_id=dataset_id, error=str(e))
            return False
        raise
    if exclude_columns:
        get_s3_md5 = get_s3_parquet_md5_without_columns if is_parquet else get_s3_csv_gz_md5_without_columns
        content_matches = get_s3_md5(aws_conn_id, s3_bucket, latest_s3_file.filename, exclude_columns) == current_hash
    elif is_parquet:
        # Parquet objects carry the raw CSV MD5 as metadata; a missing value
        # (e.g. seeded historical files) just means "assume updated".
        content_matches = get_s3_raw_csv_md5(aws_conn_id, s3_bucket, latest_s3_file.filename) == current_hash
    else:
        content_matches = check_if_s3_file_matches_hash(aws_conn_id, s3_bucket, latest_s3_file.filename, current_hash)
    if content_matches:
        logger.info(
            "Content unchanged despite metadata update; Socrata propagation lag detected", dataset_id=dataset_id
        )
        return False
    return True


def make_asset_result(pipeline_id, file_prefix, file_ext=".csv.gz", source_date: str | None = None) -> Dict[str, str]:
    """Build the S3 key for a freshly fetched file.

    `source_date` (YYYYMMDD) becomes the directory segment when the source
    exposes its own report date (e.g. GRASP's loaddatetime); otherwise it
    defaults to today, same as delphi_ts's date.
    """
    now = pendulum.now(tz="UTC")
    date_segment = source_date or now.format("YYYYMMDD")
    filename = f"{pipeline_id}/{date_segment}/{file_prefix}_{now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)}{file_ext}"
    result_dict = {"filename": filename}
    return result_dict


def select_backfill_files(
    s3_files: list[S3FileMetadata],
    start_date: str,
    end_date: str,
    ignored_files=(),
    per_metadata: bool = False,
    latest_per_date: bool = False,
) -> list[dict]:
    """Backfill candidates as dicts, sorted by (source_date, delphi_ts, metadata).

    Keeps files whose source_date is in [start_date, end_date] (YYYY-MM-DD) and not
    in ignored_files. By default every file is kept, in the order the live
    pipeline would have ingested them. With latest_per_date only the latest
    delphi_ts per source_date survives, or per (source_date, metadata) with
    per_metadata. See docs/BACKFILL_ORDERING.md.
    """
    start, end = start_date.replace("-", ""), end_date.replace("-", "")
    ignored = set(ignored_files)
    in_window = [f for f in s3_files if start <= f.source_date <= end and f.filename not in ignored]
    if latest_per_date:
        latest: dict = {}
        for f in in_window:
            key = (f.source_date, f.metadata) if per_metadata else f.source_date
            if key not in latest or f.delphi_ts > latest[key].delphi_ts:
                latest[key] = f
        selected = list(latest.values())
    else:
        selected = in_window
    logger.info(
        "Selected backfill files",
        listed=len(s3_files),
        in_window=len(in_window),
        superseded=len(in_window) - len(selected),
        selected=len(selected),
    )
    return sorted((dict(f.__dict__) for f in selected), key=lambda f: (f["source_date"], f["delphi_ts"], f["metadata"]))


def apply_backfill_order_flags(
    result: list[dict],
    context: dict,
    source_key: str | None = None,
    date_key: str | None = None,
    finalize_indices: bool = True,
    first_entry_full_scan: bool = True,
    seen_months: dict | None = None,
) -> None:
    """Set position-dependent control flags for a backfill asset sequence.

    Per source group (or globally if source_key is None):
    - Sets finalize_versioning_with_indices=True on the last entry (False for all
      others), unless finalize_indices is False, in which case it's False on every
      entry. Set finalize_indices=False when running a backfill in multiple parts,
      so indices aren't rebuilt after every part; pass True on the final part to
      rebuild them once, or rebuild manually afterward.
    - Sets time_window_days per entry: -1 for the first entry of each calendar
      month when monthly_snapshots=True (or always -1 for the group's first entry),
      otherwise the time_window_days DAG param value. Requires date_key to be set.

    Args:
        result: Ordered list of file dicts, as they will be emitted as asset events.
        context: Airflow task context.
        source_key: Dict key to group entries by sub-source (e.g. "source" for
            claims, "metadata" for NWSS). None treats all entries as one group.
        finalize_indices: Whether the last entry of each group should rebuild
            PK/FK/indexes. Set False when this run is one part of a larger,
            segmented backfill.
        first_entry_full_scan: Whether each group's first entry always gets a
            full-history scan (time_window_days=-1). The backfill default; set
            False for regular runs seeded with ledger history.
        seen_months: Optional {group key: {(year, month), ...}} of months already
            ingested, pre-seeding the monthly_snapshots dedup (see
            _apply_time_window).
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
        entry["finalize_versioning_with_indices"] = False

    for group_key, group in groups.items():
        if date_key is not None:
            _apply_time_window(
                group,
                date_key,
                context,
                seen_months=(seen_months or {}).get(group_key),
                first_entry_full_scan=first_entry_full_scan,
            )
        group[-1]["finalize_versioning_with_indices"] = finalize_indices


def _json_safe(value):
    """VALUE with datetimes as ISO strings: aware ones in UTC with a Z suffix, naive ones as-is."""
    if isinstance(value, datetime.datetime):
        if value.tzinfo is None:
            return value.isoformat()
        return value.astimezone(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


def ensure_dag_params(metadata: dict, dag_params, context) -> dict:
    """Merge DAG run params into metadata without overwriting existing keys.

    Datetimes become UTC ISO strings, since asset event extras must be JSON (docs/REPORT_TIME.md).
    """
    new_metadata = deepcopy(metadata)
    for k in dag_params:
        if k not in metadata:
            new_metadata[k] = context["params"].get(k)
    return _json_safe(new_metadata)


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
    from dags.common.core.constants import STALE_QUEUE_ENTRY_HOURS
    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    pg_hook = PostgresHookDelphi(postgres_conn_id=pg_conn_id)

    # Uses the same advisory lock as create_schemas.sql
    # (hashtext('delphi_create_schemas')) to prevent races.
    pg_hook.run(
        f"""SELECT pg_advisory_xact_lock(hashtext('delphi_create_schemas'));
        CREATE SCHEMA IF NOT EXISTS {pipeline_run_schema};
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
) -> None:
    """Three-tier throttle applied before each asset event is emitted.

    The queue orders by the pull timestamp embedded in `queue_key` (see
    dags/common/core/queue_ts.py).

    Tier 1 — base delay (always): sleep ASSET_EVENT_BASE_DELAY_SECONDS to prevent
    Airflow from coalescing consecutive events into a single DAG run (upstream
    bug: apache/airflow#54659).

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
    time.sleep(GLOBAL_CONST.ASSET_EVENT_BASE_DELAY_SECONDS)
    if context["params"].get("queue_throttle_assets", False):
        enqueue_and_wait_for_capacity(
            pg_conn_id=GLOBAL_CONST.PG_CONN_ID,
            dag_id=dag_id,
            sources=sources,
            queue_key=queue_key,
            report_ts_nominal=queue_ts_from_key(queue_key),
            max_concurrent=context["params"].get("max_concurrent_pipeline_runs", 1),
        )
    elif "delay_assets" in context["params"] and context["ti"].map_index != 0:
        time.sleep(context["params"]["delay_assets"])


def _apply_time_window(
    group: list[dict],
    date_key: str,
    context: dict,
    seen_months: set[tuple[int, int]] | None = None,
    first_entry_full_scan: bool = True,
) -> None:
    """Assign time_window_days to each entry in a single source group.

    seen_months pre-seeds the monthly-snapshot dedup with (year, month) pairs
    already ingested (e.g. from the versioning ledger), so a run's first file
    isn't mistaken for the month's first drop. first_entry_full_scan=False
    drops the unconditional full scan of the group's first entry (backfill
    semantics) -- callers with ledger history don't need it.
    """
    time_window_days = context["params"].get("time_window_days", -1)
    monthly_snapshots = context["params"].get("monthly_snapshots", False)

    if monthly_snapshots:
        seen_months = set(seen_months) if seen_months else set()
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
    if first_entry_full_scan:
        group[0]["time_window_days"] = -1
