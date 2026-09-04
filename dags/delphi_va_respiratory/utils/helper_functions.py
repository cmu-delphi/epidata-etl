"""helper function for va_respiratory dags"""

import re
from typing import List

import pendulum
import requests
from airflow.providers.http.hooks.http import HttpHook
from airflow.sdk.exceptions import AirflowFailException

from dags.common.asset.utils.helper_functions import get_http_content_hash, http_hook_run_with_retry
from dags.common.core.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX, USER_AGENT
from dags.delphi_va_respiratory.utils.constants import HTTP_CONN_ID


def upload_ts_from_s3_key(s3_key: str) -> str:
    """The upload timestamp encoded in an S3 key, as a naive UTC string.

    This is VA's issue date. The key's folder is the reference date instead (mirroring VA's own
    per-reference-date file naming (see the S3 key construction in va_respiratory_asset.py).
    """
    return pendulum.from_format(
        re.search(TIMESTAMP_REGEX, s3_key).group(0), TIMESTAMP_FORMAT, tz="UTC"
    ).to_datetime_string()


def merge_files_by_type(files: List[dict]) -> List[dict]:
    """Every file an asset run ingests merges into a single event spanning
    its min..max reference date. The asset downloads a whole batch in one pass, so all its files are
    the same issue
    """
    by_meta: dict[str, list[dict]] = {}
    for f in files:
        by_meta.setdefault(f["metadata"], []).append(f)
    return [_bundle_event(group) for group in by_meta.values()]


def _bundle_event(group: List[dict]) -> dict:
    """Turn a group of files into one event."""
    event = dict(max(group, key=lambda f: upload_ts_from_s3_key(f["filename"])))
    event["source_date"] = max(f["source_date"] for f in group)
    event["window_start_source_date"] = min(f["source_date"] for f in group)
    return event


def scrape_csv_filename(raw_file_suffix, log) -> List[str]:
    """Scrape CSV file paths from the VA Seasonal Disease Review webpage.

    Args:
        raw_file_suffix (str): Filename suffix (excluding `.csv`) to match against page content.
        log: Structured logger with an `info()` method.

    Returns:
        List[str]: Matched CSV file paths found on the page.

    Raises:
        requests.RequestException: If the HTTP request fails after retries.
        AirflowFailException: If no matching filenames are found.
    """
    log.info("Fetching VA website to check for updates")
    response = http_hook_run_with_retry(
        HttpHook(http_conn_id=HTTP_CONN_ID),
        "/Healthcare/SeasonalDiseaseReview",
        headers={"User-Agent": USER_AGENT},
    )

    pattern = r'filePath=([^"\'&\s]+' + raw_file_suffix + r"\.csv)"
    matches = re.findall(pattern, response.text)
    if not matches:
        raise AirflowFailException("Could not find expected filename pattern on VA website — filename may have changed")

    log.info("Found filename matches on VA website", matches=matches)
    return matches


def get_va_content_hash(filename: str, log) -> str | None:
    """Return MD5 of the gzipped VA CSV (with mtime=0), or None if the file no longer exists on the website."""
    endpoint = f"/DataFileDownloads?container=seasonal-review&filePath={filename}"
    try:
        head = http_hook_run_with_retry(
            HttpHook(method="HEAD", http_conn_id=HTTP_CONN_ID),
            endpoint,
            headers={"User-Agent": USER_AGENT},
        )
        content_type = head.headers.get("Content-Type", "")
        if "csv" not in content_type and "octet-stream" not in content_type:
            log.info("VA file not found or not a CSV — skipping", filename=filename)
            return None
        return get_http_content_hash(HTTP_CONN_ID, endpoint)
    except requests.exceptions.RequestException as exc:
        log.warning("Failed to hash VA file", filename=filename, error=str(exc))
        return None
