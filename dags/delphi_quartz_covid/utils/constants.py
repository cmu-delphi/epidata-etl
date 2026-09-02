"""Constants for the Quartz COVID antigen-test DAGs.

Quartz Corp privately delivers daily CSV exports of "Instrument" point-of-care
SARS-CoV-2 antigen test results to Delphi. There is no live credential access
to that private feed in this repo: raw files are expected to already be
staged in a separate "stash" S3 bucket/connection (`quartz_default`) by a
process outside Airflow -- see INDICATOR_ANALYSIS_SUMMARY.md for the full
picture (including why this differs from every other pipeline in this repo).

Column mappings and estimator formulas are ported from covidcast-indicators'
`quartz_covidtest` package (the actively-maintained pipeline that produces the
real `covid_ag_*` covidcast signals), NOT from delphi-epidata's legacy
`quartz` MySQL table (a different, much simpler, long-dead flu-only signal).
"""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

PIPELINE_ID = "quartz_covid"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# Where the external (non-Airflow) process deposits raw daily exports. Distinct
# from the main data lake (GLOBAL_CONST.AWS_S3_BUCKET/AWS_CONN_ID) -- this is
# effectively a mailbox we copy out of, not our own managed storage.
STASH_AWS_CONN_ID = "quartz_default"
STASH_PREFIX = "quartz-sars"
LAKE_PREFIX = "pull"


def get_stash_bucket() -> str:
    """Bucket name for the `quartz_default` connection.

    Read from the connection's own `extra.bucket_name` -- same place
    `endpoint_url` already lives for local MinIO -- so the real bucket travels
    with the real credentials in `.airflow_connections.local.yaml`/the Airflow
    UI, with nothing bucket-related needed in `.env`. Falls back to the
    QUARTZ_STASH_S3_BUCKET env var (still read directly by the unrelated
    delphi_quartz_flu skeleton) for back-compat, then "localdev".

    Deliberately lazy (called from within task functions, not at DAG-parse
    time) -- fetching a connection hits the metadata DB, which every other
    lookup in this module avoids doing at import time.
    """
    from airflow.hooks.base import BaseHook

    extra = BaseHook.get_connection(STASH_AWS_CONN_ID).extra_dejson
    return extra.get("bucket_name") or os.getenv("QUARTZ_STASH_S3_BUCKET", "localdev")

POKE_INTERVAL_IN_MIN = 30
TIMEOUT_IN_DAYS = 10
SCHEDULE_OVERRIDE = os.getenv("QUARTZ_COVID_ASSET_SCHEDULE", None)
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# ============================================================================
# Raw schema
# ============================================================================
#
# Matches the raw CSV columns as currently exported (confirmed against
# covidcast-indicators' live test fixture); Result3/SCO3/TestNumber are kept
# here (rather than trimmed to exactly 21 columns) since earlier/combo-assay
# exports historically included them and nothing breaks by tolerating extra
# columns -- see INDICATOR_ANALYSIS_SUMMARY.md's "raw schema" note.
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
    "Assay": "text",  # Assay type, text-based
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
# `label -> SQL boolean condition on the normalized `age_years` column`.
# "total" has no condition (every valid test counts, including missing-age
# rows, which get no other bucket) -- matches upstream's `.groupby(...).count()`
# over the whole frame, vs. per-bucket boolean-masked counts.
# "age_0_17" is a derived union of age_0_4 + age_5_17, not a disjoint bucket --
# also matches upstream (computed as a second, overlapping pass).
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
# msa/hrr are NOT implemented in this first pass -- the crosswalk already
# supports zip->msa/zip->hrr (verified directly against crosswalk_20251017),
# so adding them is mostly a matter of extending GEO_LEVELS and the
# parent-state lookup in compute_smoothed_county.sql to a general
# compute_smoothed_with_parent.sql; see INDICATOR_ANALYSIS_SUMMARY.md.
GEO_LEVELS = ["nation", "hhs", "state", "county"]
# Geo levels that borrow from a parent state when undersampled (matches
# upstream: state/hhs/nation have no parent to borrow from).
BORROWING_GEO_LEVELS = ["county"]

CROSSWALK_VERSION = 20251017

# ============================================================================
# Estimator constants (ported from quartz_covidtest's constants.py/data_tools.py)
# ============================================================================
MIN_OBS = 50  # Minimum pooled test count to publish a cell (raw or smoothed) at all.
POOL_DAYS = 7  # Trailing window (inclusive of the current day) for the smoothed signal.

# ============================================================================
# Table schemas
# ============================================================================

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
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
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}

# The 14 zip-level count columns produced by the aggregate step (2 per age
# group: num_tests_{label}, num_positive_{label}), used as both the
# aggregate-step's output column list and the geomap step's data_col list.
COUNT_COLUMNS = [f"{metric}_{label}" for label, _ in AGE_GROUPS for metric in ("num_tests", "num_positive")]


def signal_name(metric: str, age_label: str) -> str:
    """e.g. signal_name("raw_pct_positive", "total") -> "covid_ag_raw_pct_positive"
    signal_name("raw_pct_positive", "age_0_4") -> "covid_ag_raw_pct_positive_age_0_4"
    """
    suffix = "" if age_label == "total" else f"_{age_label}"
    return f"covid_ag_{metric}{suffix}"


IGNORED_FILES = set()
