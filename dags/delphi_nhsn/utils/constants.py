"""A collection of constants for the NHSN DAG."""

import csv
import os
from pathlib import Path

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

_COLUMN_MAP_PATH = Path(__file__).parent / "column_map.csv"


def _load_column_map() -> list[tuple[str, str, str, bool]]:
    with open(_COLUMN_MAP_PATH) as fh:
        return [(row["src"], row["pg_type"], row["target"], row["rate_like"] == "True") for row in csv.DictReader(fh)]


COLUMN_MAP: list[tuple[str, str, str, bool]] = _load_column_map()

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


# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
