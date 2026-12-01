"""Thin client for the Delphi Epidata `covidcast` endpoint.

Federal reference signals (NSSP, NHSN, fluview, ...) are fetched by ordinary
pipelines through this endpoint, the same way any other pipeline fetches
upstream bytes — see `fiftystate.common.http.fetch_bytes` and
`projects/us/epidata_nssp/pipeline.py` for the calling convention.

Column naming: the API's `time_value` means different things per cadence
(a YYYYWW MMWR epiweek for weekly signals, a YYYYMMDD date for daily ones), so
`parse_covidcast` names the decoded date column accordingly: `week_end` for
weekly cadence (converted via `fiftystate.semval.align.epiweek_to_week_end`,
consistent with the rest of the alignment layer), `date` for daily cadence.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from urllib.parse import urlencode

import polars as pl

from fiftystate.common.http import fetch_bytes
from fiftystate.semval.align import epiweek_to_week_end
from fiftystate.semval.mapping import FederalSignal

BASE_URL = "https://api.delphi.cmu.edu/epidata/covidcast/"

# FederalSignal.cadence -> epidata time_type query param.
_CADENCE_TO_TIME_TYPE = {"weekly": "week", "daily": "day"}


def _date_col(cadence: str) -> str:
    if cadence == "weekly":
        return "week_end"
    if cadence == "daily":
        return "date"
    raise ValueError(f"unsupported cadence: {cadence!r} (expected 'weekly' or 'daily')")


def covidcast_url(
    *,
    data_source: str,
    signal: str,
    geo_type: str,
    time_type: str,
    time_values: str = "*",
    geo_values: str = "*",
    as_of: date | None = None,
) -> str:
    """Build a GET URL against the covidcast endpoint.

    `time_values="*"`/`geo_values="*"` request all available values. `as_of`,
    when given, becomes the `as_of` query param (YYYY-MM-DD) so the fetch
    returns the revision-aligned snapshot as of that date rather than latest.
    """
    params: dict[str, str] = {
        "data_source": data_source,
        "signal": signal,
        "geo_type": geo_type,
        "time_type": time_type,
        "time_values": time_values,
        "geo_values": geo_values,
    }
    if as_of is not None:
        params["as_of"] = as_of.isoformat()
    return f"{BASE_URL}?{urlencode(params)}"


def fetch_covidcast(signal: FederalSignal, *, as_of: date | None = None) -> bytes:
    """Fetch one federal signal's full time series (all times, all geos) as raw JSON bytes."""
    time_type = _CADENCE_TO_TIME_TYPE.get(signal.cadence)
    if time_type is None:
        raise ValueError(f"unsupported cadence: {signal.cadence!r} (expected 'weekly' or 'daily')")
    url = covidcast_url(
        data_source=signal.data_source,
        signal=signal.signal,
        geo_type=signal.geo_type,
        time_type=time_type,
        as_of=as_of,
    )
    return fetch_bytes(url)


def _empty_frame(cadence: str) -> pl.DataFrame:
    return pl.DataFrame(
        schema={
            "geo_value": pl.Utf8,
            _date_col(cadence): pl.Date,
            "value": pl.Float64,
            "issue": pl.Int64,
            "lag": pl.Int64,
        }
    )


def parse_covidcast(payload: bytes, *, cadence: str) -> pl.DataFrame:
    """Decode an epidata covidcast JSON envelope into a canonical frame.

    Envelope shape: {"result": 1, "epidata": [...], "message": "success"}.
    `result == 1` is success, `result == 2` is "no results" (returns an empty
    frame with the right schema — this is a normal, expected outcome, e.g. no
    data yet for a brand-new signal), anything else raises with the API's
    message.

    Output columns: geo_value (Utf8), the date column (Date; `week_end` for
    weekly cadence, `date` for daily — see module docstring), value (Float64),
    issue (Int64), lag (Int64).
    """
    envelope = json.loads(payload)
    result = envelope.get("result")
    if result == 2:
        return _empty_frame(cadence)
    if result != 1:
        raise ValueError(f"epidata covidcast error: {envelope.get('message', 'unknown error')}")

    date_col = _date_col(cadence)
    rows = envelope.get("epidata") or []

    geo_values: list[str] = []
    dates: list[date] = []
    values: list[float | None] = []
    issues: list[int | None] = []
    lags: list[int | None] = []
    for row in rows:
        geo_values.append(row["geo_value"])
        time_value = row["time_value"]
        if cadence == "weekly":
            dates.append(epiweek_to_week_end(time_value))
        else:
            dates.append(datetime.strptime(str(time_value), "%Y%m%d").date())
        values.append(row.get("value"))
        issues.append(row.get("issue"))
        lags.append(row.get("lag"))

    return pl.DataFrame(
        {
            "geo_value": geo_values,
            date_col: dates,
            "value": values,
            "issue": issues,
            "lag": lags,
        },
        schema={
            "geo_value": pl.Utf8,
            date_col: pl.Date,
            "value": pl.Float64,
            "issue": pl.Int64,
            "lag": pl.Int64,
        },
    )
