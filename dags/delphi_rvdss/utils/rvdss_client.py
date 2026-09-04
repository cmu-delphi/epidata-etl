"""RVDSS-specific helpers: dashboard update-date parsing and production-API backfill fetch.

The live dashboard fetch itself (RVD_CurrentWeekTable.csv) needs no bespoke
parsing -- it's a plain CSV loaded via the generic HttpToS3Operator and
transformed entirely in SQL (see include/sql/rvdss/normalize_table.sql). What
lives here is the two things that genuinely need Python:
  1. Parsing the dashboard's oddly-formatted "last updated" file, to decide
     whether a fresh pull is needed (mirrors delphi-epidata's
     `utils.get_dashboard_update_date`).
  2. Fetching and reshaping delphi-epidata's own production API output, used
     only by the backfill DAG to bootstrap pre-June-2024 history (see
     INDICATOR_ANALYSIS_SUMMARY.md for why).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from datetime import datetime
from typing import Any

import pendulum
import requests
import structlog
from airflow.providers.http.hooks.http import HttpHook

import dags.delphi_rvdss.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    get_s3_latest_file_metadata,
    http_hook_run_with_retry,
    is_transient_http_error,
    retry_transient_http,
)
from dags.common.core.constants import USER_AGENT

logger = structlog.get_logger("rvdss_client")

# Both formats have been observed in RVD_UpdateDate.csv's single line of text.
_UPDATE_DATE_FORMATS = ("YYYY-MM-DD HH:mm:ss", "M/D/YYYY H:mm:ss")


def get_dashboard_update_date(http_conn_id: str = CONST.HTTP_CONN_ID) -> pendulum.DateTime:
    """Fetch and parse the dashboard's "last updated" timestamp."""
    response = http_hook_run_with_retry(
        HttpHook(http_conn_id=http_conn_id, method="GET"),
        CONST.UPDATE_DATE_ENDPOINT,
        headers={"User-Agent": USER_AGENT},
    )
    text = response.text.strip()
    for fmt in _UPDATE_DATE_FORMATS:
        try:
            return pendulum.from_format(text, fmt, tz="UTC")
        except ValueError:
            continue
    raise ValueError(f"Unrecognized RVDSS update-date format: {text!r}")


def check_if_rvdss_updated(
    aws_conn_id: str,
    s3_bucket: str,
    pipeline_id: str,
    rvdss_prefix: str,
    http_conn_id: str = CONST.HTTP_CONN_ID,
) -> bool:  # pragma: no cover
    """Compare the dashboard's own last-update date against our last successful ingest.

    Same shape as the flusurv sensor's update check: no content-hash
    re-verification, since there's no documented metadata/content propagation
    lag for this source, and no cheap way to hash just the "new" content anyway.
    """
    latest_s3_file = get_s3_latest_file_metadata(aws_conn_id, s3_bucket, pipeline_id, metadata_prefix=rvdss_prefix)
    if not latest_s3_file:
        logger.info("No S3 files found in archive. Assuming dashboard is updated.")
        return True
    try:
        latest_update_date = get_dashboard_update_date(http_conn_id)
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            logger.warning("Transient RVDSS dashboard error; treating as no update", error=str(e))
            return False
        raise
    logger.info("RVDSS dashboard update date", update_date=latest_update_date, latest_s3_ts=latest_s3_file.delphi_ts)
    return latest_update_date > latest_s3_file.delphi_ts


# ============================================================================
# Production-API backfill fetch (see rvdss_backfill_asset.py)
# ============================================================================

GEO_TYPES = ("nation", "region", "province", "lab")


@retry_transient_http
def fetch_prod_history(
    start_epiweek: int,
    end_epiweek: int,
    prod_api_url: str = CONST.PROD_API_URL,
) -> list[dict[str, Any]]:
    """Fetch every (geo_type, geo_value, epiweek) row from delphi-epidata's production API.

    One request per geo_type (using geo_values=* to get every location at
    once), for the given epiweek range. Only the latest issue per key is
    returned by the API when `issues`/`as_of` aren't specified -- see
    INDICATOR_ANALYSIS_SUMMARY.md for what that means for backfill fidelity.
    """
    rows: list[dict[str, Any]] = []
    for geo_type in GEO_TYPES:
        response = requests.get(
            prod_api_url,
            params={
                "time_type": "week",
                "geo_type": geo_type,
                "geo_values": "*",
                "time_values": f"{start_epiweek}-{end_epiweek}",
            },
            timeout=120,
        )
        response.raise_for_status()
        payload = response.json()
        if payload.get("result") not in (1, -2):
            raise RuntimeError(f"Unexpected response from production API ({geo_type}): {payload.get('message')}")
        fetched = payload.get("epidata") or []
        logger.info("Fetched production RVDSS history", geo_type=geo_type, rows=len(fetched))
        rows.extend(fetched)
    return rows


def group_rows_by_issue(rows: list[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
    """Group production-API rows by their `issue` field (YYYYMMDD int).

    Each group becomes one asset event in the backfill DAG, so historical
    rows land in our own versioning system tagged with the same issue date
    production last confirmed them under -- not "today" for everything. This
    only captures each key's *final* known value, not its full revision
    history (production's API only returns the current best-known issue per
    key unless every intermediate issue is requested individually, which
    isn't practical at this scale -- see INDICATOR_ANALYSIS_SUMMARY.md).
    """
    groups: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[row["issue"]].append(row)
    return dict(sorted(groups.items()))


# Inverse of RAW_TO_SIGNAL, built once: {signal_name: raw_column_name}.
_SIGNAL_TO_RAW = {signal: raw for raw, signal in CONST.RAW_TO_SIGNAL.items()}


def _reporting_laboratory_for(geo_type: str, geo_value: str) -> str:
    """Reconstruct a RVD_CurrentWeekTable.csv-style `ReportingLaboratory` string.

    Round-trips through the exact same geo classification normalize_table.sql
    applies to live-scraped rows: nation -> "Canada"; a true aggregate region
    (atlantic/prairies/territories) or a lab name passes through as-is
    (already lowercase, and lowercase region/lab names classify correctly);
    a province uses its one canonical full name so it reclassifies to the
    right 2-letter abbreviation.
    """
    if geo_type == "nation":
        return CONST.NATION_ABBR_TO_NAME.get(geo_value, geo_value)
    if geo_type == "province":
        return CONST.ABBR_TO_PROVINCE_NAME.get(geo_value, geo_value)
    return geo_value  # region (aggregate) or lab: already a lowercase name


def reconstruct_raw_row(prod_row: dict[str, Any]) -> dict[str, Any]:
    """Reshape one production-API row back into RVD_CurrentWeekTable.csv's raw column shape.

    This lets backfilled rows flow through the exact same normalize_table.sql
    as live-scraped rows, rather than needing a second code path -- see
    INDICATOR_ANALYSIS_SUMMARY.md. `week`/`weekorder` are left blank; nothing
    downstream reads them (time_value is derived from `date`).
    """
    time_value = datetime.strptime(str(prod_row["time_value"]), "%Y%m%d").date()
    raw: dict[str, Any] = {
        "week": "",
        "weekorder": "",
        "date": time_value.isoformat(),
        "ReportingLaboratory": _reporting_laboratory_for(prod_row["geo_type"], prod_row["geo_value"]),
    }
    raw.update({raw_col: prod_row.get(signal) for signal, raw_col in _SIGNAL_TO_RAW.items()})
    return raw


def iter_backfill_rows(rows: list[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """Reshape a list of production-API rows for upload via load_dict_iterator_to_s3_csv_gz.

    Skips production's `(region, bc|on|qc)` rows: normalize_table.sql already
    regenerates those by duplicating the corresponding `(province, bc|on|qc)`
    row, so re-uploading production's own copy would double them up.
    """
    for row in rows:
        if row["geo_type"] == "region" and row["geo_value"] in CONST.DUAL_PROVINCE_REGION_ABBRS:
            continue
        yield reconstruct_raw_row(row)
