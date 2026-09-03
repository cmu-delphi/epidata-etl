"""Spot-check the local `flusurv` pipeline output against the production Epidata API.

This is a live-data parity check, not a self-contained unit test: it requires

  1. a local Postgres with *real* flusurv data already ingested by an actual
     `flusurv`/`flusurv_asset_ingestion` DAG run (not data seeded by a test
     fixture), and
  2. network access to the production Epidata API.

Both are unusual requirements for this repo's test suite, so -- following the
same convention as the MinIO/Postgres integration tests in
tests/common/test_helper_functions.py -- this test *skips* (rather than
fails) whenever either prerequisite isn't met, instead of asserting on
prerequisites it can't control.

Run manually after a real pipeline run:
    uv run pytest tests/delphi_flusurv/test_prod_parity.py -v

KNOWN FAILURE (as of 2026-08-24): the first real run of this test found
production's own `flusurv` data measurably stale relative to GRASP's current
API -- not a bug in this pipeline. See
~/Documents/CMU/epidata-deprecate/flusurv_prod_parity.ipynb for the full
investigation (a completely missing most-recent epiweek across nearly every
location, plus ~10% of older values disagreeing in ways inconsistent with the
documented "duplicate rate, keep first" quirk). Leading hypothesis: production's
acquisition has been hitting the same dead GRASP URL fixed here (see
dags/delphi_flusurv/utils/grasp_client.py). A failure here is a prompt to
re-check that investigation/production's scrape logs, not to assume this
pipeline regressed.
"""

from collections import defaultdict
from datetime import date, timedelta

import pytest
import requests

from dags.delphi_flusurv.utils.grasp_client import date_to_epiweek

PROD_API_URL = "https://api.delphi.cmu.edu/epidata/flusurv/"

# Only compare epiweeks old enough to have stabilized. Comparing the most
# recent week or two would mean diffing two independent live pulls of data
# CDC is still actively revising -- a mismatch there wouldn't mean much either
# way, since our pull and prod's pull happened at different moments.
MIN_AGE_DAYS = 28
# Cap how many (location, epiweek) pairs we diff per location, so this stays a
# quick spot-check rather than an exhaustive (and prod-API-unfriendly) scan.
MAX_SAMPLES_PER_LOCATION = 5


def _fetch_local_rows(pg_hook) -> dict[tuple[str, date], dict[str, float]]:
    """{(geo_value, time_value): {signal: value}} for every currently-valid flusurv row."""
    rows = pg_hook.get_records("SELECT geo_value, time_value, signal, value FROM flusurv_versioned.main_latest")
    by_location_week = defaultdict(dict)
    for geo_value, time_value, signal, value in rows:
        by_location_week[(geo_value, time_value)][signal] = value
    return by_location_week


def _sample_location_weeks(by_location_week, cutoff_date: date) -> list[tuple[str, date]]:
    """Pick up to MAX_SAMPLES_PER_LOCATION stable (older than cutoff_date) weeks per location."""
    weeks_by_location = defaultdict(list)
    for geo_value, time_value in by_location_week:
        if time_value <= cutoff_date:
            weeks_by_location[geo_value].append(time_value)

    sample = []
    for geo_value, time_values in weeks_by_location.items():
        # Newest-first: still all older than cutoff_date, but favors the weeks
        # GRASP has had the least extra time (beyond our own buffer) to revise.
        for time_value in sorted(time_values, reverse=True)[:MAX_SAMPLES_PER_LOCATION]:
            sample.append((geo_value, time_value))
    return sample


def _fetch_prod_rows(locations: list[str], epiweeks: list[str]) -> dict[tuple[str, int], dict[str, float]]:
    """{(location, epiweek): {signal: value}} from the production Epidata API."""
    resp = requests.get(
        PROD_API_URL,
        params={"locations": ",".join(locations), "epiweeks": ",".join(epiweeks)},
        timeout=30,
    )
    resp.raise_for_status()
    payload = resp.json()

    by_location_week = defaultdict(dict)
    for row in payload.get("epidata") or []:
        key = (row["location"].lower(), row["epiweek"])
        for field, value in row.items():
            if field.startswith("rate_"):
                by_location_week[key][field] = value
    return by_location_week


def _values_differ(local_value, prod_value) -> bool:
    if prod_value is None or local_value is None:
        return local_value is not prod_value
    return local_value != pytest.approx(prod_value, rel=1e-6, abs=1e-9)


@pytest.fixture(scope="module")
def prod_epidata_reachable():
    try:
        requests.get(PROD_API_URL, params={"locations": "ca", "epiweeks": "202001"}, timeout=10).raise_for_status()
    except requests.exceptions.RequestException as e:
        pytest.skip(f"Could not reach production Epidata API: {e}")


def test_flusurv_matches_production_api(pg_hook_delphi, prod_epidata_reachable):
    exists = pg_hook_delphi.get_first("SELECT to_regclass('flusurv_versioned.main_latest')")
    if not exists or exists[0] is None:
        pytest.skip("flusurv_versioned.main_latest does not exist yet -- run the flusurv pipeline first.")

    local_rows = _fetch_local_rows(pg_hook_delphi)
    if not local_rows:
        pytest.skip("flusurv_versioned.main_latest is empty -- run the flusurv pipeline first.")

    cutoff_date = date.today() - timedelta(days=MIN_AGE_DAYS)
    sample = _sample_location_weeks(local_rows, cutoff_date)
    if not sample:
        pytest.skip(f"No flusurv rows older than {MIN_AGE_DAYS} days old to compare against a stabilized value.")

    locations = sorted({geo_value for geo_value, _ in sample})
    epiweeks = sorted({str(date_to_epiweek(time_value)) for _, time_value in sample})
    prod_rows = _fetch_prod_rows(locations, epiweeks)

    mismatches = []
    checked = 0
    for geo_value, time_value in sample:
        epiweek = date_to_epiweek(time_value)
        prod_signals = prod_rows.get((geo_value, epiweek))
        if prod_signals is None:
            # Nothing to compare against for this key -- not necessarily a bug
            # (e.g. prod's own re-pull cadence differs from ours).
            continue
        local_signals = local_rows[(geo_value, time_value)]
        for signal, prod_value in prod_signals.items():
            checked += 1
            local_value = local_signals.get(signal)
            if _values_differ(local_value, prod_value):
                mismatches.append((geo_value, epiweek, signal, local_value, prod_value))

    if checked == 0:
        pytest.skip("No overlapping (location, epiweek) rows found between the local DB and production API.")

    assert not mismatches, (
        f"{len(mismatches)}/{checked} signal values differ from production "
        f"(geo_value, epiweek, signal, local, prod): {mismatches[:20]}"
    )
