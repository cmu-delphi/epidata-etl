"""module used to hold constants used by delphi_nssp."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

PIPELINE_ID = "nssp"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NSSP_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8

# Github endpoint variables
OWNER = "CDCgov"
REPO = "covid19-forecast-hub"
PATH = "auxiliary-data/nssp-raw-data"

LONG_TABLE_NAME = "long"

# Slack notifications are skipped unless NSSP_SLACK_CHANNEL is set to a channel.
SLACK_CHANNEL = os.getenv("NSSP_SLACK_CHANNEL")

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
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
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

# flash (anomaly detection, dags/common/pipeline/utils/flash.py) config.
FLASH_EXTRA_KEY_COLS = []
# hhs/census_region/census_division/msa/hrr have zero/ave fill_method variants
# (state/nation/county/hsa_nci only have "source"); zero-filling would fake
# anomalies, so score the ave-filled variant.
FLASH_EXCLUDED_FILL_METHODS = ["zero"]
# Sibling/comparison groups: one parent per geo_type, all built off the same
# any-to-any crosswalk `_pairs` table. Nation has no parent, so it's excluded
# from scoring.
FLASH_SIBLING_PARENTS = {
    "state": "hhs",
    "hhs": "nation",
    "county": "state",
    "msa": "state",
    "hrr": "state",
    "hsa_nci": "state",
    "census_division": "census_region",
    "census_region": "nation",
}
# Force-include every state's top-scoring day so a map view is never blank.
FLASH_BACKFILL_GEO_TYPES = ["state"]
FLASH_HISTORY_DAYS = 60
FLASH_SCORES_TABLE = "flash_scores"
FLASH_GEO_AVG_TABLE = "flash_geo_avg"
FLASH_SIGNAL_COUNTS_TABLE = "flash_signal_counts"

FLASH_SCORES_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "time_value": "DATE",
    "window_days": "INT",
    "value": "DOUBLE PRECISION",
    "score": "DOUBLE PRECISION",
    "reviewed": "INT",
    "rank": "INT",
}
FLASH_GEO_AVG_COLUMN_TYPES = {
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "average_score": "DOUBLE PRECISION",
}
FLASH_SIGNAL_COUNTS_COLUMN_TYPES = {
    "signal": "TEXT",
    "count": "BIGINT",
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
