"""Constants for the Quartz Instrument antigen-test DAGs (covid + flu).

Quartz Corp delivers daily CSV exports of Instrument point-of-care antigen test
results for two assays, SARS-CoV-2 and flu, sharing one raw schema, one
transform, and one Postgres schema. Each assay has its own asset/backfill DAG
so it can be paused/scheduled independently, but both feed the shared
`quartz` pipeline DAG. Raw files are staged in a separate "stash" S3 bucket,
outside Airflow, by a process this repo doesn't manage.

Column mappings and estimator formulas are ported from covidcast-indicators'
`quartz_covidtest` package, not from delphi-epidata's legacy `quartz` MySQL
table (a different, older, flu-only signal).

See INDICATOR_ANALYSIS_SUMMARY.md for the full background.
"""

import os
from typing import NamedTuple

import pendulum
from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# One pipeline and one Postgres schema for both assays; signal names are
# prefixed per assay (covid_ag_* / flu_ag_*).
PIPELINE_ID = "quartz"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# The lake keeps the vendor name: every copied drop to date lives under this
# prefix, and find_next_stash_drop reads the lake as its watermark.
# TODO: copy quartz/ to quartz/ in the dev and prod buckets, then set this
# to PIPELINE_ID in the same deploy. See INDICATOR_ANALYSIS_SUMMARY.md § Vendor name leftovers.
S3_KEY_PREFIX = "quartz"

# Where the external (non-Airflow) process deposits raw daily exports. Distinct
# from the main data lake (GLOBAL_CONST.AWS_S3_BUCKET/AWS_CONN_ID) -- this is
# effectively a mailbox we copy out of, not our own managed storage. Shared by
# both assays -- same connection/bucket, different prefix (see SOURCES).
# TODO: add quartz_default in the Astro UI of every deployment, then rename here
# and in airflow_settings.yaml. See INDICATOR_ANALYSIS_SUMMARY.md § Vendor name leftovers.
STASH_AWS_CONN_ID = "quartz_default"


def get_stash_bucket() -> str:
    """Bucket name for the stash connection.

    Read from the connection's extra.bucket_name, falling back to the
    QUARTZ_STASH_S3_BUCKET env var, then "localdev".

    Deliberately lazy (called from within task functions, not at DAG-parse
    time) -- fetching a connection hits the metadata DB, which every other
    lookup in this module avoids doing at import time.
    """
    from airflow.hooks.base import BaseHook

    extra = BaseHook.get_connection(STASH_AWS_CONN_ID).extra_dejson
    # TODO: rename to QUARTZ_STASH_S3_BUCKET once no Astro deployment sets the
    # old name. See INDICATOR_ANALYSIS_SUMMARY.md § Vendor name leftovers.
    return extra.get("bucket_name") or os.getenv("QUARTZ_STASH_S3_BUCKET", "localdev")


class QuartzSource(NamedTuple):
    """Per-assay config for the two Instrument tests sharing this pipeline.

    Everything else (raw schema, age groups, geo levels, MIN_OBS/POOL_DAYS,
    Postgres schema) is shared -- only where each assay is
    watched in the stash bucket, how its lake files are named/found, and its
    signal name prefix differ.
    """

    key: str  # "covid" / "flu" -- builds this assay's own asset/backfill dag_id: f"quartz_{key}_..."
    stash_prefix: str  # S3 prefix for this assay in the stash connection's bucket
    lake_prefix: str  # filename token for raw files in our lake; quartz_pipeline.py dispatches on it
    signal_prefix: str  # e.g. "covid_ag" / "flu_ag"


# TODO: the stash prefixes belong to the external process that fills the stash
# bucket. See INDICATOR_ANALYSIS_SUMMARY.md § Vendor name leftovers.
SOURCES = [
    QuartzSource(key="covid", stash_prefix="quartz-sars", lake_prefix="covid", signal_prefix="covid_ag"),
    QuartzSource(key="flu", stash_prefix="quartz-flu", lake_prefix="flu", signal_prefix="flu_ag"),
]
SOURCES_BY_LAKE_PREFIX = {source.lake_prefix: source for source in SOURCES}

POKE_INTERVAL_IN_MIN = 30
TIMEOUT_IN_DAYS = 10

# Retries for every task in the quartz DAGs, against transient Postgres/S3
# connection drops. Each task is safe to repeat. Without a retry, a failed
# pipeline run holds its run_queue entry for STALE_QUEUE_ENTRY_HOURS, which
# stalls a backfill for that long and then skips the drop.
DEFAULT_ARGS = {
    "retries": 4,
    "retry_delay": pendulum.duration(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": pendulum.duration(minutes=10),
}


def asset_schedule(key: str) -> str | None:
    """Schedule for one assay's asset-ingestion DAG.

    QUARTZ_COVID_ASSET_SCHEDULE / QUARTZ_FLU_ASSET_SCHEDULE env var overrides;
    otherwise unscheduled (manual trigger only) locally, or @continuous
    everywhere else.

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
# Raw CSV header, shared by both assays. Result3/SCO3/TestNumber are extra
# columns from older exports and are harmless; see INDICATOR_ANALYSIS_SUMMARY.md.
ALL_SOURCE_COLUMNS = {
    "DeviceSerNum": "text",
    "TestDate": "text",  # MM/DD/YYYY; parsed in normalize_table.sql
    "Facility": "text",
    "City": "text",
    "State": "text",
    "Zip": "text",
    "PatientAge": "text",  # Text, since values like '<1' occur.
    "Result1": "text",
    "Result2": "text",
    "Result3": "text",
    "OverallResult": "text",
    "County": "text",
    "FacilityType": "text",
    "Assay": "text",  # "Sars" / "Flu"
    # Text, since some exports use thousands separators ("240,000,000.00").
    "SCO1": "text",
    "SCO2": "text",
    "SCO3": "text",
    "CLN": "text",
    "CSN": "text",
    "InstrType": "text",
    "StorageDate": "text",  # MM/DD/YYYY; parsed in normalize_table.sql
    "ResultId": "text",
    "TestNumber": "integer",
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
# All levels come from zip through the shared geomap. No level borrows from a
# parent geo (legacy did for county/hrr/msa). The zip->hrr weighting differs
# from upstream; see INDICATOR_ANALYSIS_SUMMARY.md.
GEO_LEVELS = ["nation", "hhs", "state", "county", "hrr", "msa"]

CROSSWALK_VERSION = 20251017

# ============================================================================
# Estimator constants (ported from quartz_covidtest's constants.py/data_tools.py)
# ============================================================================
# Shared by both assays.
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

# Count columns for the aggregate and geomap steps. Age is a row dimension
# (age_group), not part of the signal name.
COUNT_COLUMNS = ["num_tests", "num_positive"]

# ============================================================================
# Persistent raw-record table (accumulates across drops)
# ============================================================================
#
# Accumulates every raw record across drops, because one TestDate's tests can
# arrive spread over several drops (up to ~90 days late). Each run
# re-aggregates the affected dates from here. Background:
# INDICATOR_ANALYSIS_SUMMARY.md, "Bug B".
#
# Permanent, never dropped. Its name must not contain file_ts, or the per-run
# cleanup pattern ({key}_%{file_ts}) could match it.
#
# result_id is the dedup key (unique across both assays in all real files
# checked). TestNumber is not: covid and flu each keep their own counter.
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

def signal_name(signal_prefix: str, metric: str) -> str:
    """e.g. signal_name("covid_ag", "raw_pct_positive") -> "covid_ag_raw_pct_positive"

    No age suffix; age_group is a separate column.
    """
    return f"{signal_prefix}_{metric}"


IGNORED_FILES = set()
