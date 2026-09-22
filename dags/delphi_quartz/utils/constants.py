"""Constants for the Quartz Instrument antigen-test DAGs (covid + flu).

Quartz Corp privately delivers daily CSV exports of Instrument point-of-care
antigen test results to Delphi -- both a SARS-CoV-2 assay and a flu assay,
delivered the same way (same S3 bucket, byte-identical raw CSV schema,
distinguished only by S3 prefix and the `Assay` column's value). There is no
live credential access to that private feed in this repo: raw files are
expected to already be staged in a separate "stash" S3 bucket/connection
(`quartz_default`) by a process outside Airflow -- see
INDICATOR_ANALYSIS_SUMMARY.md for the full picture (including why this
differs from every other pipeline in this repo).

Because the two assays share one raw schema and one transform, they're
ingested by their own asset/backfill DAGs (so each can be paused/scheduled
independently -- see `SOURCES` below and `quartz_asset.py`/
`quartz_backfill_asset.py`) but land in one shared `quartz`/`quartz_versioned`
Postgres schema via a single `quartz` pipeline DAG, matching
`delphi_claims_data`'s inpatient/outpatient split (same shape: one raw
schema, two independently-schedulable sources, one shared transform).

Column mappings and estimator formulas are ported from covidcast-indicators'
`quartz_covidtest` package (the actively-maintained pipeline that produces
the real `covid_ag_*` covidcast signals), NOT from delphi-epidata's legacy
`quartz` MySQL table (a different, much simpler, long-dead flu-only signal).
The flu side additionally cross-checked against covidcast-indicators PR #181
("pipeline for Quartz flu test") -- a stale, unmerged, IMAP-email-era draft
whose acquisition mechanism doesn't apply here, but which confirms the
MIN_OBS/POOL_DAYS/borrowing math below is the intended design for flu too.
"""

import os
from typing import NamedTuple

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# The shared pipeline: one dag_id, one Postgres schema/versioned table for
# both assays (signals are distinguished by the existing `signal` text
# column, e.g. `covid_ag_*` vs `flu_ag_*` -- no different in kind from how
# the 28 covid-only signal variants already shared one long table).
PIPELINE_ID = "quartz"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# Where the external (non-Airflow) process deposits raw daily exports. Distinct
# from the main data lake (GLOBAL_CONST.AWS_S3_BUCKET/AWS_CONN_ID) -- this is
# effectively a mailbox we copy out of, not our own managed storage. Shared by
# both assays -- same connection/bucket, different prefix (see SOURCES).
STASH_AWS_CONN_ID = "quartz_default"


def get_stash_bucket() -> str:
    """Bucket name for the `quartz_default` connection.

    Read from the connection's own `extra.bucket_name` -- same place
    `endpoint_url` already lives for local MinIO -- so the real bucket travels
    with the real credentials in `.airflow_connections.local.yaml`/the Airflow
    UI, with nothing bucket-related needed in `.env`. Falls back to the
    QUARTZ_STASH_S3_BUCKET env var for back-compat, then "localdev".

    Deliberately lazy (called from within task functions, not at DAG-parse
    time) -- fetching a connection hits the metadata DB, which every other
    lookup in this module avoids doing at import time.
    """
    from airflow.hooks.base import BaseHook

    extra = BaseHook.get_connection(STASH_AWS_CONN_ID).extra_dejson
    return extra.get("bucket_name") or os.getenv("QUARTZ_STASH_S3_BUCKET", "localdev")


class QuartzSource(NamedTuple):
    """Per-assay config for the two Instrument tests sharing this pipeline.

    Everything else (raw schema, age groups, geo levels, MIN_OBS/POOL_DAYS,
    borrowing logic, Postgres schema) is shared -- only where each assay is
    watched in the stash bucket, how its lake files are named/found, and its
    signal name prefix differ.
    """

    key: str  # "covid" / "flu" -- builds this assay's own asset/backfill dag_id: f"quartz_{key}_..."
    stash_prefix: str  # S3 prefix for this assay under the quartz_default connection's bucket
    lake_prefix: str  # filename token for the RAW drop, re-homed into our own lake by
    #                   quartz_asset.py -- only ever read by quartz_asset.py itself now (the
    #                   accumulate/aggregate step), not by the pipeline DAG anymore.
    agg_lake_prefix: str  # filename token for the AGGREGATED delivery quartz_asset.py drops after
    #                       accumulating -- this is what quartz_pipeline.py actually watches and
    #                       dispatches on now (see docs/raw_accumulation_proposal.md's "two-DAG
    #                       split" section). Deliberately a different token from lake_prefix so
    #                       the two file kinds can never be confused by S3FileMetadata parsing.
    signal_prefix: str  # e.g. "covid_ag" / "flu_ag"


SOURCES = [
    QuartzSource(
        key="covid", stash_prefix="quartz-sars", lake_prefix="covid", agg_lake_prefix="covidagg", signal_prefix="covid_ag"
    ),
    QuartzSource(
        key="flu", stash_prefix="quartz-flu", lake_prefix="flu", agg_lake_prefix="fluagg", signal_prefix="flu_ag"
    ),
]
SOURCES_BY_LAKE_PREFIX = {source.lake_prefix: source for source in SOURCES}
SOURCES_BY_AGG_LAKE_PREFIX = {source.agg_lake_prefix: source for source in SOURCES}

POKE_INTERVAL_IN_MIN = 30
TIMEOUT_IN_DAYS = 10


def asset_schedule(key: str) -> str | None:
    """Schedule for one assay's asset-ingestion DAG.

    QUARTZ_COVID_ASSET_SCHEDULE / QUARTZ_FLU_ASSET_SCHEDULE env var overrides
    (the covid one is the exact pre-existing name, so nothing needs
    reconfiguring); otherwise unscheduled (manual trigger only) locally, or
    @continuous everywhere else.

    The explicit `None` default matters: `.astro/test_dag_integrity_default.py`
    monkeypatches `os.getenv` during DAG-parse tests to return a
    `MOCKED_<KEY>_VALUE` placeholder for any call with no default -- which
    Airflow then tries (and fails) to parse as a cron expression.
    """
    override = os.getenv(f"QUARTZ_{key.upper()}_ASSET_SCHEDULE", None)
    return override or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


# ============================================================================
# Raw schema
# ============================================================================
#
# Matches the raw CSV columns as currently exported (confirmed against
# covidcast-indicators' live test fixture, and directly against a real
# quartz-flu drop -- byte-identical header to the covid assay's); Result3/
# SCO3/TestNumber are kept here (rather than trimmed to exactly 21 columns)
# since earlier/combo-assay exports historically included them and nothing
# breaks by tolerating extra columns -- see INDICATOR_ANALYSIS_SUMMARY.md's
# "raw schema" note. Shared by both assays.
ALL_SOURCE_COLUMNS = {
    "DeviceSerNum": "text",  # Serial number, text-based
    "TestDate": "text",  # Date of the test TODO: should be converted to date
    "Facility": "text",  # Facility name, text-based
    "City": "text",  # City name, text-based
    "State": "text",  # State name, text-based
    "Zip": "text",  # Zip code, text-based
    "PatientAge": "text",  # Age of the patient, text-based, as it can be '<1', etc.
    "Result1": "text",  # Test result, text-based
    "Result2": "text",  # Test result, text-based
    "Result3": "text",  # Test result, text-based
    "OverallResult": "text",  # Overall test result, text-based
    "County": "text",  # County name, text-based
    "FacilityType": "text",  # Type of facility, text-based
    "Assay": "text",  # Assay type, text-based ("Sars" / "Flu")
    "SCO1": "float8",  # Numeric score with decimals
    "SCO2": "float8",  # Numeric score with decimals
    "SCO3": "float8",  # Numeric score with decimals
    "CLN": "text",  # Clinical information, text-based
    "CSN": "text",  # Clinical serial number, text-based
    "InstrType": "text",  # Instrument type, text-based
    "StorageDate": "text",  # Date of storage TODO: should be converted to date
    "ResultId": "text",  # Result ID, text-based
    "TestNumber": "integer",  # Test number, numeric
}

# ============================================================================
# Age groups (ported from quartz_covidtest's pull.py binning)
# ============================================================================
#
# `label -> SQL boolean condition on the normalized `age_years` column`. Drives
# aggregate_by_zip.sql's per-age-group UNION ALL blocks -- each `label` lands
# as its own `age_group` row value (see LONG_TABLE_PRIMARY_KEYS below), not a
# suffix on the signal name.
# "total" has no condition (every valid test counts, including missing-age
# rows, which get no other bucket) -- matches upstream's `.groupby(...).count()`
# over the whole frame, vs. per-bucket boolean-masked counts.
# "age_0_17" is a derived union of age_0_4 + age_5_17, not a disjoint bucket --
# also matches upstream (computed as a second, overlapping pass), meaning a
# given test row legitimately contributes to more than one age_group row.
# Shared by both assays -- PatientAge is populated the same way for flu as for
# covid.
AGE_GROUPS = [
    ("total", "TRUE"),
    ("age_0_4", "age_years >= 0 AND age_years < 5"),
    ("age_5_17", "age_years >= 5 AND age_years < 18"),
    ("age_18_49", "age_years >= 18 AND age_years < 50"),
    ("age_50_64", "age_years >= 50 AND age_years < 65"),
    ("age_65plus", "age_years >= 65"),
    ("age_0_17", "age_years >= 0 AND age_years < 18"),
]

# ============================================================================
# Geography
# ============================================================================
#
# msa/hrr use the same generic zip->geo_res geomap/insert path as every other
# level here (verified directly against crosswalk_20251017) -- no borrowing,
# unlike county (see BORROWING_GEO_LEVELS below): kept as a first pass rather
# than generalizing insert_smoothed_signal_county.sql's parent-state lookup,
# since neither hrr nor msa need it to produce a real signal. See
# INDICATOR_ANALYSIS_SUMMARY.md for the known zip->hrr population-weighting
# deviation from upstream's GeoMapper (msa is unaffected).
#
# Shared by both assays. covidcast-indicators PR #181's flu prototype instead
# used state/hrr/msa (no county/nation/hhs), citing ~2020-era sample-size
# concerns -- real 2026 flu volume looks comparable to or higher than covid's,
# so we start with the same full set used for covid and let real-data
# validation (same process used for covid) tell us if county needs dropping.
GEO_LEVELS = ["nation", "hhs", "state", "county", "hrr", "msa"]
# Geo levels that borrow from a parent state when undersampled (matches
# upstream: state/hhs/nation have no parent to borrow from). hrr/msa are
# undersampled too but don't borrow here yet -- see the comment above.
BORROWING_GEO_LEVELS = ["county"]

CROSSWALK_VERSION = 20251017

# ============================================================================
# Estimator constants (ported from quartz_covidtest's constants.py/data_tools.py)
# ============================================================================
# Shared by both assays -- also matches covidcast-indicators PR #181's flu
# prototype (MIN_OBS=50, POOL_DAYS=7, same borrowing formula), independent
# confirmation this is the right design for flu, not just covid.
MIN_OBS = 50  # Minimum pooled test count to publish a cell (raw or smoothed) at all.
POOL_DAYS = 7  # Trailing window (inclusive of the current day) for the smoothed signal.

# ============================================================================
# Table schemas
# ============================================================================

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "value": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    "metadata_keys": ["signal", "age_group", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}

# `age_group` is a real column/primary-key member (matches pophive/nickel's
# shape), not baked into the signal name -- so each geo/day only ever needs
# these 2 count columns; age is carried as an extra row dimension instead of
# 7 sets of wide columns. Used as the aggregate-step's output column list and
# the geomap step's data_col list.
COUNT_COLUMNS = ["num_tests", "num_positive"]

# ============================================================================
# Persistent raw-record table (accumulates across drops -- see
# docs/raw_accumulation_proposal.md)
# ============================================================================
#
# A TestDate's true count can arrive split across several drops over time
# (stragglers) -- confirmed against real data, a 90-day gap observed between
# a drop's own receipt date and some of its rows' TestDate. Each run used to
# aggregate only its own drop's rows for whatever dates they covered, so a
# later drop touching an already-published date replaced that date's count
# with its own partial view instead of adding to it (see the proposal doc for
# the concrete before/after: 2.886 -> 0.962, real data lost, confirmed at the
# individual-record level, not a legitimate correction).
#
# This table is permanent -- unlike every other table in the `quartz` schema,
# it is never dropped, and its name deliberately has no `file_ts` in it so it
# can never collide with drop_temp_tables_by_pattern's per-run cleanup match
# (see quartz_pipeline.py's cleanup_pattern comment for the covid/flu
# collision that pattern already caused once).
#
# `result_id` (the raw CSV's `ResultId` column) is the dedup key -- checked
# against all 202 real lake files, 56,246 rows, zero collisions. `TestNumber`
# looked like a natural candidate too but isn't safe: covid and flu each run
# their own independent counter, so the same TestNumber legitimately shows up
# in both assays (5,534 collisions found in the same check) -- kept here for
# reference/debugging only, never as a key.
RAW_RECORDS_TABLE = "quartz_raw_records"
RAW_RECORDS_COLUMNS = {
    "result_id": "TEXT",
    "assay": "TEXT",
    "device_id": "TEXT",
    "test_number": "INTEGER",
    "zip5": "TEXT",
    "age_years": "DOUBLE PRECISION",
    "is_positive": "BOOLEAN",
    "is_valid_test": "BOOLEAN",
    "time_value": "DATE",
}

# Schema of the aggregated delivery quartz_asset.py drops after accumulating
# (one row per zip/date/age_group, already summed from the full raw-record
# history for whatever dates a drop touched) -- what quartz_pipeline.py pulls
# in as its own raw input now, the same way it would pull any other vendor's
# file. Column order matches aggregate_by_zip.sql's own SELECT list.
AGG_DELIVERY_COLUMNS = {
    "time_value": "date",
    "geo_value": "text",  # zip5 -- named geo_value to match run_geomap's from_geo_col default
    "age_group": "text",
    "num_tests": "integer",
    "num_positive": "integer",
}


def signal_name(signal_prefix: str, metric: str) -> str:
    """e.g. signal_name("covid_ag", "raw_pct_positive") -> "covid_ag_raw_pct_positive"

    No age suffix -- age_group is its own column now, not part of the name.
    """
    return f"{signal_prefix}_{metric}"


IGNORED_FILES = set()
