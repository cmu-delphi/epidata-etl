"""helper function for vha_respiratory dags"""

import gzip
import hashlib
import re
from pathlib import Path
from typing import List

import pendulum
import requests
from airflow.sdk.exceptions import AirflowFailException

from dags.common.core import http_retry
from dags.common.core.queue_ts import queue_ts_from_key
from dags.delphi_vha_respiratory.utils import constants as CONST

_SQL_DIR = Path("include/sql/vha_respiratory")


def is_csv_response(resp: requests.Response) -> bool:
    """True if the response's Content-Type looks like a CSV/binary file rather than an HTML page."""
    content_type = resp.headers.get("Content-Type", "")
    return "csv" in content_type or "octet-stream" in content_type


def gzip_normalized(content: bytes) -> bytes:
    """Gzip with mtime=0 and OS byte 255 so the md5 matches files already in S3 across Python/zlib versions."""
    gzipped = bytearray(gzip.compress(content, mtime=0))
    gzipped[9] = 255
    return bytes(gzipped)


# Keys are vha_respiratory_{source}/{upload date}/{reference date}_{stamp}.csv.gz, so a parsed file's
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
    Scrape CSV file paths from the VHA Seasonal Disease Review webpage.

    Args:
        raw_file_suffix (str): Filename suffix (excluding `.csv`) to match against page content.
        log: Structured logger with an `info()` method.

    Returns:
        List[str]: Matched CSV file paths found on the page.

    Raises:
        requests.HTTPError: If the HTTP request fails after retries are exhausted.
        AirflowFailException: If no matching filenames are found.
    """
    log.info("Fetching VHA website to check for updates")
    response = http_retry.request("GET", CONST.REVIEW_PAGE_URL)

    pattern = r'filePath=([^"\'&\s]+' + raw_file_suffix + r"\.csv)"
    matches = re.findall(pattern, response.text)
    if not matches:
        raise AirflowFailException(
            "Could not find expected filename pattern on VHA website — filename may have changed"
        )

    log.info("Found filename matches on VHA website", matches=matches)
    return matches


def already_versioned_report_timestamps(
    pg_conn_id: str,
    dag_id: str,
    version_table_name: str,
    report_ts_nominals: list,
    context: dict,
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
    params = {
        "dag_id": dag_id,
        "version_table_name": version_table_name,
        "report_ts_nominals": list(report_ts_nominals),
        "audit_table": f"{dag_id}_versioned.{version_table_name}_audit",
    }
    if (
        pg_hook.get_first(pg_hook.render_sql("SELECT to_regclass('{{ params.audit_table }}')", params, context))[0]
        is None
    ):
        return set()
    rows = pg_hook.get_records(pg_hook.render_sql(_SQL_DIR / "already_versioned_report_ts.sql", params, context))
    return {str(r[0]) for r in rows}


def get_va_content_hash(filename: str, log) -> str | None:
    """Return MD5 of the normalized-gzip VHA CSV, or None if the file is missing or the request failed.

    A 404 is expected and silent; other failures are logged, since the sensor polls again anyway.
    """
    try:
        response = http_retry.request("GET", CONST.DOWNLOAD_URL.format(filename=filename))
    except requests.RequestException as exc:
        if getattr(exc.response, "status_code", None) != 404:
            log.warning("Failed to hash VHA file", filename=filename, error=str(exc))
        return None
    if not is_csv_response(response):
        log.info("VHA file not found or not a CSV — skipping", filename=filename)
        return None
    return hashlib.md5(gzip_normalized(response.content)).hexdigest()
