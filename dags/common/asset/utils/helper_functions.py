"""module for commonly used functions"""

import gzip
import hashlib
import re
import tempfile
import time
from copy import deepcopy
from dataclasses import dataclass
from typing import Dict

import pendulum
import requests
import structlog
import tenacity
from airflow.providers.http.hooks.http import HttpHook

import dags.common.core.constants as GLOBAL_CONST
from dags.common.asset.hooks.grasp_hook import GraspHook
from dags.common.asset.hooks.socrata_hook import SocrataHook
from dags.common.core.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX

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
        logger.debug("Found S3 file", s3_filename=filename)
        try:
            s3file = S3FileMetadata.from_s3_filename(filename)
            s3files.append(s3file)
        except ValueError:
            logger.warning("Skipping file with unexpected format", s3_filename=filename)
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


def is_transient_http_error(e: requests.exceptions.RequestException) -> bool:
    """True for network errors and 5xx/429 responses; sensors should reschedule rather than fail."""
    if isinstance(e, (requests.exceptions.ConnectionError, requests.exceptions.Timeout)):
        return True
    if isinstance(e, requests.exceptions.HTTPError) and e.response is not None:
        if e.response.status_code >= 500 or e.response.status_code == 429:
            return True
        # GitHub signals rate limiting as 403 with an exhausted quota header.
        return e.response.status_code == 403 and e.response.headers.get("x-ratelimit-remaining") == "0"
    return False


# Quick in-process retries for flaky metadata endpoints; callers then fall back to the poke interval.
retry_transient_http = tenacity.retry(
    retry=tenacity.retry_if_exception(is_transient_http_error),
    wait=tenacity.wait_exponential(multiplier=1, max=30),
    stop=tenacity.stop_after_attempt(4),
    reraise=True,
)


def get_updates_socrata(dataset_id: str) -> pendulum.DateTime:
    logger = structlog.get_logger("get_updates_socrata")
    socrata_hook = SocrataHook()
    resp = retry_transient_http(socrata_hook.get_metadata)(dataset_id=dataset_id)
    # TODO confirm that viewLastModified is update time for the data
    updated_ts = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
    logger.debug("Socrata dataset last updated timestamp", dataset_id=dataset_id, updated_ts=updated_ts, tz="UTC")
    return updated_ts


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

    @retry_transient_http
    def _fetch_commits() -> requests.Response:
        # check_response=False: HttpHook would raise AirflowException, losing the status code.
        resp = http_hook.run(resource_url, extra_options={"timeout": 30, "check_response": False})
        resp.raise_for_status()
        return resp

    try:
        response = _fetch_commits()
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            logger.warning("Transient GitHub API error; treating as no update", error=str(e))
            return False
        raise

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


def get_http_content_hash(
    http_conn_id: str,
    endpoint: str,
    headers: dict | None = None,
    gzip_content: bool = True,
) -> str:
    """Download content from HTTP endpoint and return the MD5 hash (optionally gzipped).

    Uses mtime=0 and normalizes the OS byte (index 9) to 255 in the gzip header
    """
    request_headers = {"User-Agent": GLOBAL_CONST.USER_AGENT}
    if headers:
        request_headers.update(headers)
    response = HttpHook(http_conn_id=http_conn_id, method="GET").run(endpoint, headers=request_headers)
    if gzip_content:
        content = bytearray(gzip.compress(response.content, mtime=0))
        content[9] = 255  # Normalize OS byte to 255 for platform-independent hashes
    else:
        content = response.content
    return hashlib.md5(content).hexdigest()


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
    try:
        latest_api_timestamp = get_updates_socrata(dataset_id)
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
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
        current_hash = get_socrata_content_hash(dataset_id, gzip_content=not is_parquet)
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            logger.warning("Transient Socrata API error; treating as no update", dataset_id=dataset_id, error=str(e))
            return False
        raise
    if is_parquet:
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


def get_updates_grasp() -> pendulum.DateTime:
    """Fetch GRASP's own last-update date (a single metadata POST, no per-location calls)."""
    logger = structlog.get_logger("get_updates_grasp")
    grasp_hook = GraspHook()
    resp = retry_transient_http(grasp_hook.get_metadata)()
    # loaddatetime is a bare date (e.g. "Aug 26, 2023"), not a timestamp.
    updated_ts = pendulum.from_format(resp["loaddatetime"], "MMM D, YYYY", tz="UTC")
    logger.debug("GRASP last updated date", updated_ts=updated_ts)
    return updated_ts


def check_if_grasp_updated(
    aws_conn_id: str,
    s3_bucket: str,
    pipeline_id: str,
    grasp_prefix: str,
    file_suffix: str = "*",
):  # pragma: no cover
    """Compare GRASP's own last-update date against the source_date of our last ingest.

    Both sides are CDC's own report clock (`loaddatetime` vs. the S3 key's
    source_date), not our fetch time -- delphi_ts records when *we* pulled the
    data, which lags loaddatetime by however long the sensor took to notice.
    Unlike Socrata, GRASP has no documented metadata/content propagation lag,
    and there's no cheap way to hash-verify "new" content without doing the
    same multi-location pull this check exists to avoid -- so, unlike
    check_if_socrata_updated, we trust the loaddatetime signal directly rather
    than re-verifying with a content hash.
    """
    latest_s3_file = get_s3_latest_file_metadata(
        aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=grasp_prefix, file_suffix=file_suffix
    )
    if not latest_s3_file:
        logger.info("No S3 files found in archive. Assuming API is updated.")
        return True
    latest_source_date = pendulum.from_format(latest_s3_file.source_date, "YYYYMMDD", tz="UTC")
    logger.info("Latest S3 file source_date: ", source_date=latest_source_date)
    try:
        latest_api_timestamp = get_updates_grasp()
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            logger.warning("Transient GRASP API error; treating as no update", error=str(e))
            return False
        raise
    logger.info("Latest API update timestamp: ", ts=latest_api_timestamp)
    return latest_api_timestamp > latest_source_date


def make_asset_result(pipeline_id, file_prefix, file_ext=".csv.gz", source_date: str | None = None) -> Dict[str, str]:
    """Build the S3 key for a freshly fetched file.

    `source_date` (YYYYMMDD) becomes the directory segment when the source
    exposes its own report date (e.g. GRASP's loaddatetime); otherwise it
    defaults to today, same as delphi_ts's date.
    """
    now = pendulum.now()
    date_segment = source_date or now.format("YYYYMMDD")
    filename = f"{pipeline_id}/{date_segment}/{file_prefix}_{now.format(GLOBAL_CONST.TIMESTAMP_FORMAT)}{file_ext}"
    result_dict = {"filename": filename}
    return result_dict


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
    - Sets build_metadata_tables=True on the last entry (False for all others).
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
        entry["build_metadata_tables"] = False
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
        group[-1]["build_metadata_tables"] = True
        group[-1]["finalize_versioning_with_indices"] = finalize_indices


def ensure_dag_params(metadata: dict, dag_params, context) -> dict:
    """Merge DAG run params into metadata without overwriting existing keys."""
    new_metadata = deepcopy(metadata)
    for k in dag_params:
        if k not in metadata:
            new_metadata[k] = context["params"].get(k)
    return new_metadata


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
    report_ts_nominal,
) -> None:
    """Three-tier throttle applied before each asset event is emitted.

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
            report_ts_nominal=report_ts_nominal,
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
