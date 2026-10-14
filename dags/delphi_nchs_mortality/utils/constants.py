"""A collection of constants for the NCHS mortality DAG."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NCHS_MORTALITY_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NCHS_MORTALITY_SOCRATA_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


# asset and dag information
PIPELINE_ID = "nchs_mortality"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# NCHS "Provisional COVID-19 Death Counts by Week Ending Date and State".
DATASET_ID: str = "r8kw-7aab"
# CDC can publish the same data again with only a new data_as_of; ignore it when we look for new data.
HASH_EXCLUDE_COLUMNS = ("data_as_of",)
# Used only for the population join in build_long_table.sql (_geo_pop); the
# data is already state/nation so nothing is geomapped.
CROSSWALK_VERSION: int = 20251017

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

# Source metric column name, target Postgres type, and target column name (the
# legacy covidcast signal base name). The key columns (week_ending_date, state,
# "group") are handled directly in normalize_nchs_mortality_table.sql. Count
# metrics publish as {base}_num and {base}_prop; ratio metrics pass through
# under their base name (see build_long_table.sql).
COUNT_SCHEMA_MAP = [
    ("covid_19_deaths", "DOUBLE PRECISION", "deaths_covid_incidence"),
    ("total_deaths", "DOUBLE PRECISION", "deaths_allcause_incidence"),
    ("pneumonia_deaths", "DOUBLE PRECISION", "deaths_pneumonia_notflu_incidence"),
    ("pneumonia_and_covid_19_deaths", "DOUBLE PRECISION", "deaths_covid_and_pneumonia_notflu_incidence"),
    ("influenza_deaths", "DOUBLE PRECISION", "deaths_flu_incidence"),
    ("pneumonia_influenza_or_covid_19_deaths", "DOUBLE PRECISION", "deaths_pneumonia_or_flu_or_covid_incidence"),
]
RATIO_SCHEMA_MAP = [
    ("percent_of_expected_deaths", "DOUBLE PRECISION", "deaths_percent_of_expected"),
]
SCHEMA_MAP = COUNT_SCHEMA_MAP + RATIO_SCHEMA_MAP
COUNT_SIGNALS = [base for _, _, base in COUNT_SCHEMA_MAP]
RATIO_SIGNALS = [base for _, _, base in RATIO_SCHEMA_MAP]
INCIDENCE_BASE = 100_000

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()

HISTORICAL_CUTOFF_DATE = "2024-12-16"
