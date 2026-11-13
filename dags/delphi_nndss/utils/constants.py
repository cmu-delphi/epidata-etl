"""module used to hold constants used by delphi_nndss."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

POKE_INTERVAL_IN_MIN = 10
# somewhat more likely to be late than most weekly assets
TIMEOUT_IN_DAYS = 10
SCHEDULE_OVERRIDE = os.getenv("NNDSS_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NNDSS_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

PIPELINE_ID = "nndss"
SOCRATA_PREFIX = "socrata"
VALID_PREFIXES = [SOCRATA_PREFIX]
DATASET_MAPPING = {SOCRATA_PREFIX: "x9gk-5huc"}
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

LONG_TABLE_NAME = "long"
CROSSWALK_VERSION = 20251017

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "INTEGER",
    "value": "DOUBLE PRECISION",
    "delphi_derived": "BOOLEAN NOT NULL",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# TODO: Implement aggregating to nation later.
# GEOS = os.getenv("NNDSS_GEOS", "nation,state,hhs").split(",")
# EXTRACT_ONLY_GEOS = ["nation"]
GEOS = os.getenv("NNDSS_GEOS", "state,hhs,census_region,census_division").split(",")
EXTRACT_ONLY_GEOS = []
# Geos the source reports. They go through geomapping only to map state names
# to codes, one to one, so no value is filled.
SOURCE_GEOS = ["state"]

# Territories that are not in the state crosswalk. Puerto Rico is in it, so it
# is kept: excluding it would make geomapping fill it into HHS region 2.
# New York City is not excluded: normalize_nndss_table.sql adds it to New York.
EXCLUDED_LOCATIONS = [
    "american samoa",
    "commonwealth of northern mariana islands",
    "guam",
    "virgin islands",
    "u.s. virgin islands",
    "northern mariana islands",
]

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
