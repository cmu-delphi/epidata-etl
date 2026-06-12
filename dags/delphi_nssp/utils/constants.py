"""module used to hold constants used by delphi_nssp."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

PIPELINE_ID = "nssp"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NSSP_SOCRATA_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8

# Github endpoint variables
OWNER = "CDCgov"
REPO = "covid19-forecast-hub"
PATH = "auxiliary-data/nssp-raw-data"

LONG_TABLE_NAME = "long"

TEST_SLACK = os.getenv("NSSP_TEST_SLACK", False)
SEND_SLACK = os.getenv("NSSP_SEND_SLACK", False)

SOCRATA_PREFIX = "socrata"
DATASET_MAPPING = {SOCRATA_PREFIX: "rdmq-nq56"}

GITHUB_PREFIX = "github"
VALID_PREFIXES = [SOCRATA_PREFIX, GITHUB_PREFIX]

# data-aware constants (column names, types, and values)
DATE_COLUMN_NAME = "week_end"
GEOS = os.getenv("NSSP_GEOS", "nation,state,hhs,census_region,census_division,hrr,msa,county,hsa_nci").split(",")
EXTRACT_ONLY_GEOS = ["nation", "county", "hsa_nci"]

CROSSWALK_VERSION = 20251017

NSSP_SLACK_CONN_ID = "nssp_slack_conn_id"

# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
LEGACY_ACQ_TIME_TYPE = "week"
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "VARCHAR(255)",
    "geo_type": "VARCHAR(255)",
    "geo_value": "VARCHAR(255)",
    "fill_method": "VARCHAR(255)",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}

RAW_KEY_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "text",
    "county": "text",
    "fips": "text",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "trend_source": "text",
    "buildnumber": "date",
}
RAW_VALUE_COLUMNS = {
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_combined": "float4",
    "percent_visits_smoothed": "float4",
    "percent_visits_smoothed_covid": "float4",
    "percent_visits_smoothed_1": "float4",
    "percent_visits_smoothed_rsv": "float4",
    "percent_visits_ari": "float4",
    # "ed_trends_ari": "text",
    # "ari_threshold_classification": "float4",
    # "covid_threshold_classification": "float4",
    # "influenza_threshold_classification": "float4",
    # "rsv_threshold_classification": "float4",
}
ALL_COLUMNS = RAW_KEY_COLUMNS | RAW_VALUE_COLUMNS


SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
    "percent_visits_ari": "pct_ed_visits_ari",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
    # "partition_values": list(SIGNALS_MAP.values()),
}

# github has it's own definitions for right now until it gets turned into an asset
ALL_GITHUB_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "text",
    "county": "text",
    "fips": "text",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "trend_source": "text",
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_ari": "float4",
    "ed_trends_ari": "text",
}
GITHUB_SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_ari": "pct_ed_visits_ari",
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
