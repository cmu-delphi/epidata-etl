"""helper function for va_respiratory dags"""

import gzip
import hashlib
import re
from typing import List

import pendulum
import requests
from airflow.sdk.exceptions import AirflowFailException

from dags.common.core import http_retry
from dags.common.core.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX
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
