"""helper function for va_respiratory dags"""

import gzip
import hashlib
import re
from typing import List

import pendulum
import requests
from airflow.sdk.exceptions import AirflowFailException

from dags.common.core import http_retry
from dags.common.core.queue_ts import queue_ts_from_key
from dags.delphi_va_respiratory.utils import constants as CONST


def is_csv_response(resp: requests.Response) -> bool:
    """True if the response's Content-Type looks like a CSV/binary file rather than an HTML page."""
    content_type = resp.headers.get("Content-Type", "")
    return "csv" in content_type or "octet-stream" in content_type


def gzip_normalized(content: bytes) -> bytes:
    """Gzip with mtime=0 and OS byte 255 so the md5 matches files already in S3 across Python/zlib versions."""
    gzipped = bytearray(gzip.compress(content, mtime=0))
    gzipped[9] = 255
    return bytes(gzipped)


# Keys are va_respiratory_{source}/{upload date}/{reference date}_{stamp}.csv.gz, so a parsed file's
# `metadata` field holds the reference date and queue_ts_from_key gives its upload stamp.


def bundle_files_by_time(files: List[dict], window_seconds: int) -> List[dict]:
    """Bundle files uploaded within window_seconds of each other into a single issue, so a batch
    of adjacent reference dates published in the same few minutes becomes one run staging their
    union window. A repeated reference date starts a new bundle: it is a revision, its own issue.
    """
    bundled: list[dict] = []
    current: list[dict] = []
    start_ts = None
    for f in sorted(files, key=lambda f: queue_ts_from_key(f["filename"])):
        ts = pendulum.parse(queue_ts_from_key(f["filename"]))
        past_window = start_ts is not None and (ts - start_ts).total_seconds() > window_seconds
        if current and (past_window or f["metadata"] in {c["metadata"] for c in current}):
            bundled.append(bundle_event(current))
            current, start_ts = [], None
        if not current:
            start_ts = ts
        current.append(f)
    if current:
        bundled.append(bundle_event(current))
    return bundled


def bundle_event(group: List[dict]) -> dict:
    """Turn a group of files into one event: the latest upload, anchored on the newest reference
    date, with window_start_source_date reaching back to the oldest."""
    event = dict(max(group, key=lambda f: queue_ts_from_key(f["filename"])))
    event["metadata"] = max(f["metadata"] for f in group)
    event["window_start_source_date"] = min(f["metadata"] for f in group)
    return event


def recap_event(files: List[dict], recap_ts: str, s3_prefix: str) -> dict:
    """One healing recap event covering every reference date, stamped at recap_ts.

    The recap stages the whole range (window_start = earliest date, anchor = latest) and publishes
    every time_value. Because it carries the highest report_ts_nominal, the versioning queue runs it
    last, and it takes the is_latest fast path, which joins only open rows.

    Built from the raw file list, so a re-run whose historical files are all
    already versioned still emits the recap and heals.
    """
    anchor = max(f["metadata"] for f in files)
    return {
        "filename": f"{s3_prefix}/{recap_ts[:8]}/{anchor}_{recap_ts}.csv.gz",
        "source_date": recap_ts[:8],
        "metadata": anchor,
        "window_start_source_date": min(f["metadata"] for f in files),
    }


def scrape_csv_filename(raw_file_suffix, log) -> List[str]:
    """
    Scrape CSV file paths from the VA Seasonal Disease Review webpage.

    Args:
        raw_file_suffix (str): Filename suffix (excluding `.csv`) to match against page content.
        log: Structured logger with an `info()` method.

    Returns:
        List[str]: Matched CSV file paths found on the page.

    Raises:
        requests.HTTPError: If the HTTP request fails after retries are exhausted.
        AirflowFailException: If no matching filenames are found.
    """
    log.info("Fetching VA website to check for updates")
    response = http_retry.request("GET", CONST.REVIEW_PAGE_URL)

    pattern = r'filePath=([^"\'&\s]+' + raw_file_suffix + r"\.csv)"
    matches = re.findall(pattern, response.text)
    if not matches:
        raise AirflowFailException("Could not find expected filename pattern on VA website — filename may have changed")

    log.info("Found filename matches on VA website", matches=matches)
    return matches


def already_versioned_report_timestamps(
    pg_conn_id: str,
    dag_id: str,
    version_table_name: str,
    report_ts_nominals: list,
    pipeline_run_schema: str = "versioning",
) -> set:
    """Which of these report_ts_nominal values are already committed for this dag + version table.

    Backfills that re-select a file already fully versioned re-derive rows for the same
    report_ts_nominal from a possibly-different staged window, which can race the versioning
    engine's single-flag is_latest fast path and raise a duplicate-key error. Callers use this to
    drop already-versioned files before emitting their asset events.
    """
    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    if not report_ts_nominals:
        return set()
    pg_hook = PostgresHookDelphi(postgres_conn_id=pg_conn_id)

    audit_table_exists = pg_hook.get_first(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = %s AND table_name = %s",
        parameters=(f"{dag_id}_versioned", f"{version_table_name}_audit"),
    )
    if not audit_table_exists:
        return set()
    rows = pg_hook.get_records(
        f"""SELECT DISTINCT pr.report_ts_nominal FROM {pipeline_run_schema}.pipeline_runs pr
        WHERE pr.dag_name = %s AND pr.version_table_name = %s AND pr.report_ts_nominal = ANY(%s::timestamp[])
          AND EXISTS (
              SELECT 1 FROM {dag_id}_versioned.{version_table_name}_audit a
              WHERE a.pipeline_run_id = pr.pipeline_run_id
          )""",
        parameters=(dag_id, version_table_name, list(report_ts_nominals)),
    )

    return {str(r[0]) for r in rows}


def get_va_content_hash(filename: str, log) -> str | None:
    """Return MD5 of the normalized-gzip VA CSV, or None if the file is missing or the request failed.

    A 404 is expected and silent; other failures are logged, since the sensor polls again anyway.
    """
    url = CONST.DOWNLOAD_URL.format(filename=filename)
    try:
        head = http_retry.request("HEAD", url)
        if not is_csv_response(head):
            log.info("VA file not found or not a CSV — skipping", filename=filename)
            return None
        response = http_retry.request("GET", url)
        return hashlib.md5(gzip_normalized(response.content)).hexdigest()
    except requests.RequestException as exc:
        if getattr(exc.response, "status_code", None) != 404:
            log.warning("Failed to hash VA file", filename=filename, error=str(exc))
        return None
