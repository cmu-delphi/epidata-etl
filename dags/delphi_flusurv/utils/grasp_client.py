"""FluSurv-NET-specific logic for talking to CDC's GRASP API.

GRASP ("Geospatial Research, Analysis, and Services Program") is the CDC's
internal API backing several GIS-hosted flu dashboards, of which FluSurv-NET
is one. Unlike Socrata, there's no ready-made dataset download: callers must
first fetch a metadata blob (available locations/seasons/strata) via an empty
POST, then fetch weekly rate observations per catchment via a second POST
carrying `{networkid, catchmentid, seasonid}` triples.

NOTE: CDC dropped the `/GRASP/` path segment from these GIS-hosted apps at
some point in 2025/2026 -- the same class of break already fixed for the
sibling `fluview` dashboard in delphi-epidata commit ea58dd77, which wasn't
extended to flusurv. Verified live 2026-08-24:
  POST https://gis.cdc.gov/GRASP/Flu3/PostPhase03DataTool -> 404
  POST https://gis.cdc.gov/Flu3/PostPhase03DataTool       -> 200
Do not restore the `/GRASP/` prefix here without re-verifying against the
live API first.

This is a port of delphi-epidata's src/acquisition/flusurv/api.py logic onto
this repo's stack (epiweeks package instead of delphi.utils.epidate/epiweek,
structlog instead of warnings.warn) -- see that file for the original
commentary on the source API's quirks (e.g. duplicate rates for the same
epiweek+group, "No Data" responses for empty catchments).
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime
from typing import Any

import requests
import structlog
from epiweeks import Week

import dags.delphi_flusurv.utils.constants as CONST
from dags.common.asset.utils.data_loading import load_dict_iterator_to_s3_csv_gz
from dags.common.asset.utils.helper_functions import retry_transient_http
from dags.common.core.constants import USER_AGENT

logger = structlog.get_logger("grasp_client")

GRASP_URL = "https://gis.cdc.gov/Flu3/PostPhase03DataTool"

# mmwrid 2179 is GRASP's earliest reported week, epiweek 2003w40. mmwrids are
# sequential week indices, so any other mmwrid's epiweek is a fixed offset
# from this reference point.
_REFERENCE_MMWRID = 2179
_REFERENCE_WEEK = Week(2003, 40, system="cdc")


@retry_transient_http
def _post(payload: dict[str, Any]) -> dict[str, Any]:
    resp = requests.post(
        GRASP_URL,
        json=payload,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "gzip"},
        timeout=30,
    )
    resp.raise_for_status()
    if "application/json" not in resp.headers.get("Content-Type", ""):
        raise ValueError(f"GRASP response was not JSON (content-type: {resp.headers.get('Content-Type')!r})")
    return resp.json()


def fetch_grasp_metadata() -> dict[str, Any]:
    """One POST returning GRASP's catchments, seasons, mmwr table and loaddatetime."""
    return _post({"appversion": "Public", "key": "", "injson": []})


def fetch_grasp_location_data(network_id: int, catchment_id: int, season_ids: list[int]) -> dict[str, Any]:
    """Fetch weekly rate observations for one catchment across the given seasons.

    A `seasonid` that doesn't exist for this catchment is silently ignored by
    the API rather than erroring. If none of the requested seasons have data
    for this catchment, the response is `{"default_data": {"response": "No Data"}}`
    instead of the usual `{"default_data": [...]}` list.
    """
    return _post(
        {
            "appversion": "Public",
            "key": "getdata",
            "injson": [{"networkid": network_id, "catchmentid": catchment_id, "seasonid": s} for s in season_ids],
        }
    )


def mmwrid_to_epiweek(mmwrid: int) -> int:
    """Convert a CDC GRASP week index into an epiweek (YYYYWW)."""
    week = _REFERENCE_WEEK + (mmwrid - _REFERENCE_MMWRID)
    return week.year * 100 + week.week


def epiweek_to_time_value(epiweek: int) -> date:
    """Return the Saturday ending the given (CDC/MMWR) epiweek."""
    year, week = divmod(epiweek, 100)
    return Week(year, week, system="cdc").enddate()


def date_to_epiweek(d: date) -> int:
    """Return the (CDC/MMWR) epiweek (YYYYWW) containing the given date."""
    week = Week.fromdate(d, system="cdc")
    return week.year * 100 + week.week


def delta_epiweeks(epiweek_a: int, epiweek_b: int) -> int:
    """Number of weeks from epiweek_a to epiweek_b (positive if b is later)."""

    def _to_week(epiweek: int) -> Week:
        year, week = divmod(epiweek, 100)
        return Week(year, week, system="cdc")

    return (_to_week(epiweek_b).startdate() - _to_week(epiweek_a).startdate()).days // 7


def parse_loaddatetime(loaddatetime: str) -> date:
    """Parse GRASP's `loaddatetime` field, e.g. "Aug 26, 2023"."""
    return datetime.strptime(loaddatetime, "%b %d, %Y").date()


def validate_mmwr_table(mmwr_rows: list[dict[str, Any]]) -> None:
    """Check the hardcoded mmwrid offset against GRASP metadata's own `mmwr` table.

    Each row pairs an mmwrid with the epiweek (`yearweek`) and date (`weekend`)
    CDC says it corresponds to. The `mmwr` table doesn't reach back to
    `_REFERENCE_MMWRID`, so it can't replace the hardcoded offset -- but every
    row it does have should agree with it. A mismatch means every derived
    time_value is wrong, so raise immediately rather than silently mis-dating data.
    """
    for row in mmwr_rows:
        mmwrid = row["mmwrid"]
        expected_epiweek = row["yearweek"]
        epiweek = mmwrid_to_epiweek(mmwrid)
        if epiweek != expected_epiweek:
            raise ValueError(
                f"mmwrid_to_epiweek({mmwrid}) = {epiweek}, but GRASP's mmwr table says {expected_epiweek}. "
                "The hardcoded _REFERENCE_MMWRID/_REFERENCE_WEEK offset is wrong."
            )
        expected_date = date.fromisoformat(row["weekend"])
        time_value = epiweek_to_time_value(expected_epiweek)
        if time_value != expected_date:
            raise ValueError(
                f"epiweek_to_time_value({expected_epiweek}) = {time_value}, but GRASP's mmwr table says "
                f"weekend={expected_date} for mmwrid {mmwrid}. The hardcoded offset is wrong."
            )


def groupid_to_signal(ageid: int, sexid: int, raceid: int, fluid: int) -> str | None:
    """Map a GRASP observation's demographic-strata ids to a `rate_*` signal name.

    Each observation should represent exactly one demographic axis (or none,
    for the overall rate). Returns None -- and logs a warning -- for
    combinations we can't confidently interpret, so the caller can skip them
    rather than guess.
    """
    ids = {"age": ageid, "sex": sexid, "race": raceid, "flu": fluid}
    nonzero = {name: value for name, value in ids.items() if value != 0}
    if len(nonzero) > 1:
        logger.warning("obs represents multiple demographic groups at once; skipping", **ids)
        return None
    if not nonzero:
        return "rate_overall"

    ((axis, value),) = nonzero.items()
    if axis == "age":
        if value == 6:
            # ageid 6 used to mean "overall"; that's now valueid 0. A live ageid
            # of 6 means something upstream has changed in a way we don't understand.
            logger.warning("ageid 6 is retired ('overall' moved to valueid 0); skipping obs", ageid=value)
            return None
        suffix = CONST.ID_TO_LABEL_MAP["Age"].get(value)
    elif axis == "sex":
        suffix = CONST.ID_TO_LABEL_MAP["Sex"].get(value)
    elif axis == "race":
        suffix = CONST.ID_TO_LABEL_MAP["Race"].get(value)
    else:  # flu
        suffix = CONST.ID_TO_LABEL_MAP["Flutype"].get(value)

    if suffix is None:
        logger.warning("unrecognized valueid for axis; skipping obs", axis=axis, valueid=value)
        return None
    return f"rate_{axis}_{suffix}"


def _location_code(area: str, network_name: str) -> str | None:
    """Map a GRASP catchment's (area, network name) to our location code."""
    if area == "Entire Network":
        return CONST.MAP_ENTIRE_NETWORK_NAMES.get(network_name)
    if area in CONST.MAP_NONSTANDARD_NAMES:
        return CONST.MAP_NONSTANDARD_NAMES[area]
    return CONST.STATE_NAME_TO_ABBR.get(area)


def _parse_catchments(catchments: list[dict[str, Any]]) -> dict[str, tuple[int, int]]:
    """Return {location_code: (network_id, catchment_id)} from GRASP metadata."""
    locations: dict[str, tuple[int, int]] = {}
    for catchment in catchments:
        code = _location_code(catchment["area"], catchment["name"])
        if code is None:
            logger.warning("unrecognized GRASP catchment; skipping", area=catchment["area"], network=catchment["name"])
            continue
        if code in locations:
            raise ValueError(f"duplicate location code {code!r} in GRASP metadata (catchments should be unique)")
        locations[code] = (int(catchment["networkid"]), int(catchment["catchmentid"]))
    return locations


def _select_season_ids(seasons: list[dict[str, Any]], issue: int, max_age_weeks: int) -> set[int]:
    """Seasons whose last reported week is within `max_age_weeks` of `issue`."""
    return {
        season["seasonid"]
        for season in seasons
        if delta_epiweeks(mmwrid_to_epiweek(season["endweek"]), issue) < max_age_weeks
    }


def _fetch_location_rows(
    network_id: int,
    catchment_id: int,
    season_ids: set[int],
    id_to_season: dict[int, str],
    location_code: str,
) -> dict[int, dict[str, Any]]:
    """Fetch and group one catchment's observations by epiweek.

    Returns {epiweek: {"season": label, <signal>: rate, ...}}. A catchment
    with no data for the requested seasons returns an empty dict -- that's
    expected (not every catchment reports every season) and not an error.
    """
    response = fetch_grasp_location_data(network_id, catchment_id, sorted(season_ids))
    data = response.get("default_data")
    if isinstance(data, dict):
        # {"default_data": {"response": "No Data"}} -- valid location, nothing reported.
        return {}

    rows: dict[int, dict[str, Any]] = {}
    for obs in data:
        epiweek = mmwrid_to_epiweek(obs["mmwrid"])
        row = rows.setdefault(epiweek, {"season": id_to_season.get(obs["seasonid"])})

        signal = groupid_to_signal(
            obs.get("ageid", 0), obs.get("sexid", 0), obs.get("raceid", 0), obs.get("flutype", 0)
        )
        if signal is None:
            continue

        # The API occasionally returns two rates for the same (epiweek, group);
        # they're usually identical, but when they differ we keep the first,
        # matching the CDC's own dashboard behavior (see delphi-epidata's
        # api.py for a pointer to the JS source of that behavior).
        rate = obs.get("weeklyrate")
        prev_rate = row.get(signal)
        if prev_rate is None:
            row[signal] = rate
        elif prev_rate != rate:
            logger.warning(
                "multiple differing rates for same epiweek+group; keeping first",
                location=location_code,
                epiweek=epiweek,
                signal=signal,
                kept=prev_rate,
                ignored=rate,
            )
    return rows


def fetch_flat_rows(
    metadata: dict[str, Any], max_age_weeks: int = CONST.DEFAULT_MAX_AGE_WEEKS
) -> Iterator[dict[str, Any]]:
    """Fetch every FluSurv-NET catchment and yield one flat dict row per (location, epiweek).

    Every yielded row has exactly the keys in `CONST.CSV_COLUMNS`, in that
    order, with `None` for any signal not reported for that location+epiweek
    -- this fixed shape is required by `load_dict_iterator_to_s3_csv_gz`,
    which derives the CSV header from the first row.
    """
    if "mmwr" in metadata:
        validate_mmwr_table(metadata["mmwr"])
    issue = date_to_epiweek(parse_loaddatetime(metadata["loaddatetime"]))
    id_to_season = {season["seasonid"]: season["label"].strip() for season in metadata["seasons"]}
    season_ids = _select_season_ids(metadata["seasons"], issue, max_age_weeks)
    locations = _parse_catchments(metadata["catchments"])
    logger.info("fetched GRASP metadata", issue=issue, locations=len(locations), seasons=len(season_ids))

    for location_code, (network_id, catchment_id) in sorted(locations.items()):
        rows_by_epiweek = _fetch_location_rows(network_id, catchment_id, season_ids, id_to_season, location_code)
        logger.info("fetched GRASP location data", location=location_code, epiweeks=len(rows_by_epiweek))
        for epiweek, values in sorted(rows_by_epiweek.items()):
            row = {
                "location": location_code,
                "epiweek": epiweek,
                "time_value": epiweek_to_time_value(epiweek).isoformat(),
                "season": values.get("season"),
            }
            row.update({signal: values.get(signal) for signal in CONST.EXPECTED_GROUPS})
            yield row


def load_grasp_to_s3(aws_conn_id: str, bucket: str, key: str, metadata: dict[str, Any], max_age_weeks: int) -> None:
    """Fetch every catchment and stream the flat rows to S3 as one gzipped CSV."""
    load_dict_iterator_to_s3_csv_gz(aws_conn_id, fetch_flat_rows(metadata, max_age_weeks), key=key, bucket=bucket)
