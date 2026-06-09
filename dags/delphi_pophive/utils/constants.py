"""module used to hold constants used by delphi_pophive."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# airflow config
PIPELINE_ID = "pophive"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 30
SCHEDULE_OVERRIDE = os.getenv("POPHIVE_ASSET_SCHEDULE", None)

match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
        OWNER = "PopHIVE"
    case "development":
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or None
        OWNER = "PopHIVE"
    case "local" | _:
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

        # In local, we want to change the github repo
        OWNER = "cmu-delphi"

# legacy acquisition params
# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
LEGACY_ACQ_TIME_TYPE = "week"

# Github info
GITHUB_PREFIX = "pophive_cosmos"
REPO = "Ingest"
PATH = "data/epic_resp_infections/standard/weekly.csv.gz"

# sql table info
LONG_TABLE_PREFIX = "pophive_long"
SOURCE_TABLE_PREFIX = "pull_data"
CROSSWALK_VERSION = 20251017

DATE_COLUMN_NAME = "time_value"

AGE_GROUPS_MAP = {
    "<1 Years": "0-1",
    "1-4 Years": "1-5",
    "18-49 Years": "18-50",
    "5-17 Years": "5-18",
    "50-64 Years": "50-65",
    "65+ Years": "65+",
    "Total": "all",
}

NORMALIZED_KEY_COLUMNS = [
    DATE_COLUMN_NAME,
    "age_group",
    "geography",
]

SIGNAL_COLUMNS = {
    "all_n_encounters_ed": "int",
    "covid_n_ed": "int",
    "flu_n_ed": "int",
    "rsv_n_ed": "int",
    "rsv_pct_ed": "float",
    "flu_pct_ed": "float",
    "covid_pct_ed": "float",
}

COLUMN_RENAME_MAPPING = {
    "time": "time_value",
    "age": "age_group",
    "epic_n_all_encounters_weekly": "all_n_encounters_ed",
    "epic_n_covid": "covid_n_ed",
    "epic_n_flu": "flu_n_ed",
    "epic_n_rsv": "rsv_n_ed",
    "epic_pct_rsv": "rsv_pct_ed",
    "epic_pct_flu": "flu_pct_ed",
    "epic_pct_covid": "covid_pct_ed",
}

# Suppressed flags can be derived from the counts, so they are not included here.
COMMON_SOURCE_COLUMNS = {
    "geography": "text",
    "age": "text",
    "time": "date",
}

LONG_TABLE_COLUMN_TYPES = {
    "signal": "VARCHAR(255)",
    "geo_type": "VARCHAR(255)",
    "geo_value": "VARCHAR(255)",
    "age_group": "VARCHAR(255)",
    "fill_method": "VARCHAR(255)",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "age_group", "fill_method", "time_value"]
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "age_group", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {
    # ValueError: Error inserting into Postgres table: invalid input syntax for type date: "2023"
    # CONTEXT:  COPY pull_data_20250811, line 52834, column time: "2023"
    # InvalidDatetimeFormat: invalid input syntax for type date: "2023"
    # CONTEXT:  COPY pull_data_20250811, line 52834, column time: "2023"
    "pophive/20250811/pophive_cosmos_20250811T191622.csv.gz",
    # These are having duplicate value problems. Probably worth doing a deduplication pass in normalization.
    "pophive/20260312/pophive_cosmos_20260312T144604.csv.gz",
    "pophive/20260312/pophive_cosmos_20260312T033359.csv.gz",
    "pophive/20260319/pophive_cosmos_20260319T013815.csv.gz",
    "pophive/20260323/pophive_cosmos_20260323T025950.csv.gz",
    "pophive/20260323/pophive_cosmos_20260323T024943.csv.gz",
}
