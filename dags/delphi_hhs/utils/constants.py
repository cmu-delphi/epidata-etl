"""A collection of constants for the HHS (legacy covidcast `hhs` source) DAGs."""

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX

# One-time load of the historical covidcast `hhs` source. There is no live feed and no schedule.
PIPELINE_ID = "hhs"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

LONG_TABLE_NAME = "long"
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
    "partition_values": None,
}

IGNORED_FILES: set[str] = set()
