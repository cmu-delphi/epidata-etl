"""module used to hold constants used by nickel."""

import os

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10

# Name this unique to your DAG, so we can target this setting in our Astro deploys
SCHEDULE_OVERRIDE = os.getenv("NICKEL_ASSET_SCHEDULE", None)
match GLOBAL_CONST.RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run continuously
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or None


# Required constants, commonly used in most dags
PIPELINE_ID = "nickel"
ASSET_NAME = f"{PIPELINE_ID}_asset"
S3_FILEPREFIX = "pull_data"

# Connection id unique to pipeline
SSH_CONN_ID = "nickel_default"
SRC_PATH_PREFIX = "/to_cmu"

ASSET_NAME = f"{PIPELINE_ID}_{GLOBAL_CONST.ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

TIMETYPE = "day"

RAW_LOCATION_COLUMNS = {
    "state": "text",
    "county": "text",
    "zip": "text",
}
KEY_COLUMNS = {
    **RAW_LOCATION_COLUMNS,
    "encountertype": "text",
    "time_value": "date",
}
REFERENCE_COL = "total_encounters"
VALUE_COLUMNS = {
    REFERENCE_COL: "float4",
    "flu1": "float4",
    "flu3": "float4",
    "rsv": "float4",
    "rsv3": "float4",
    "covid": "float4",
    "covid3": "float4",
}
PROCESSED_DATA_COLUMNS = {**KEY_COLUMNS, **VALUE_COLUMNS}

## TODO temporary? should/could rename in source SQL script.
SOURCE_COLUMNS = {
    ("reference_date" if key == "time_value" else key): value for key, value in PROCESSED_DATA_COLUMNS.items()
}

# Not interested in
#   "OA" (Other Ambulatory Visit)
#   "IS" (Non-Acute Institutional Stay)
#   "OS" (Observational Stay)
#   "IC" (Institutional Professional Consult)
#   "OT" (Other)
ENCOUNTERTYPES_MAP = {
    "TH": "outpatient",  # Telehealth
    "ED": "outpatient",  # Emergency department
    "AV": "outpatient",  # Ambulatory Visit
    "IP": "inpatient",  # Inpatient Hospital Stay
}

SIGNAL_ENCOUNTERTYPE_COLUMNS = {
    "_".join((signal, suffix)): "_".join((REFERENCE_COL, suffix))
    for signal, sql_type in VALUE_COLUMNS.items()
    for suffix in set(ENCOUNTERTYPES_MAP.values())
}

LONG_TABLE_COLUMN_TYPES = {
    "signal": "VARCHAR(255)",
    "geo_type": "VARCHAR(255)",
    "geo_value": "VARCHAR(255)",
    "age_group": "VARCHAR(255)",
    "fill_method": "VARCHAR(255)",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # nickel retains the geomapped denominator alongside the numerator so
    # that calc_percent_positive can compute percent positivity in a single
    # pass without a self-join.
    "denom": "DOUBLE PRECISION",
}

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "denom"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}

GEOS = ["state", "msa", "county", "hrr"]
CROSSWALK_VERSION = 20251017
