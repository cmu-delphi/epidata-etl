"""A collection of constants for the NHSN DAG."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NHSN_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


# asset and dag information
PIPELINE_ID = "nhsn"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

LONG_TABLE_NAME = "long"
GEOS = ["state", "hhs", "census_region", "census_division", "nation"]
EXTRACT_ONLY_GEOS = [
    "state",
    "nation",
    "hhs",
]
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}


MAIN_DATASET_ID: str = "ua7e-t2fy"
PRELIM_DATASET_ID: str = "mpgq-jmmr"
DATASET_ID_LOOKUP = {MAIN_DATASET_ID: "main", PRELIM_DATASET_ID: "prelim"}
REVERSE_DATASET_ID_LOOKUP = {value: key for key, value in DATASET_ID_LOOKUP.items()}
CROSSWALK_VERSION: int = 20251017

# Source column name, target Postgres type, and target column name
SCHEMA_MAP = [
    ("weekendingdate", "DATE", "time_value"),
    ("jurisdiction", "TEXT", "geo_value"),
    ("totalconfc19newadm", "DOUBLE PRECISION", "confirmed_admissions_covid_ew"),
    ("totalconfflunewadm", "DOUBLE PRECISION", "confirmed_admissions_flu_ew"),
    ("totalconfrsvnewadm", "DOUBLE PRECISION", "confirmed_admissions_rsv_ew"),
    ("totalconfc19newadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_covid_ew"),
    ("totalconfflunewadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_flu_ew"),
    ("totalconfrsvnewadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_rsv_ew"),
    ("numinptbeds", "DOUBLE PRECISION", "inpatient_beds_ew"),
    ("numinptbedsocc", "DOUBLE PRECISION", "inpatient_beds_occupied_pct_ew"),
]

# see delphi-api-nowcasters/R/model_* for available models and params
_NOWCAST_BASE = {
    "model": "delphirf",
    "geo_type": ["census_division", "census_region", "hhs", "nation", "state"],
    "params": {
        "temporal_resol": "weekly",
        "ref_lag": 182,
        "lp_solver": "glpk",
        "training_days": 189,
        "lag_pad": 1,
        "smoothed_target": False,
        "lambda": 0.1,
        "gamma": 0.1,
    },
}

NOWCAST_CONFIGS = [
    {**_NOWCAST_BASE, "signal": signal}
    for signal in [
        "confirmed_admissions_covid_ew",
        "confirmed_admissions_flu_ew",
        "confirmed_admissions_rsv_ew",
    ]
]

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()

# Dates excluded from nowcast training data. Each entry has start/end (inclusive ISO date strings)
# and an optional geo_type + geo_values list. Omitting geo_type/geo_values applies the exclusion
# to all geos.
TRAINING_EXCLUSIONS: list[dict] = [
    {
        "reason": "Government shutdown: CDC stopped publishing data",
        "start": "2025-09-27",
        "end": "2025-11-13",
        "geo_type": None,
        "geo_values": None,
    },
    {
        "reason": "Initial backfill: 4 years of data in one week",
        "start": "2024-11-20",
        "end": "2024-11-20",
        "geo_type": None,
        "geo_values": None,
    },
]
