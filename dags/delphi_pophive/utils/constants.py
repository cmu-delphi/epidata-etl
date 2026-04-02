"""module used to hold constants used by delphi_pophive."""

import os

# airflow config
PIPELINE_ID = "pophive"
ASSET_NAME = "pophive_raw_asset"
POKE_INTERVAL_IN_MIN = 10
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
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

DATE_COLUMN_NAME = "time"

SQL_AGE_GROUPS = ["less_1_yo", "1_4_yo", "18_49_yo", "5_17_yo", "50_64_yo", "more_65_yo", "total"]

AGE_GROUPS_MAP = {
    "<1 Years": "less_1_yo",
    "1-4 Years": "1_4_yo",
    "18-49 Years": "18_49_yo",
    "5-17 Years": "5_17_yo",
    "50-64 Years": "50_64_yo",
    "65+ Years": "more_65_yo",
    "Total": "total",
}

NORMALIZED_KEY_COLUMNS = [
    DATE_COLUMN_NAME,
    "age",
    "geography",
]

SIGNAL_COLUMNS = {
    "epic_n_all_encounters_weekly": "int",
    "epic_n_covid": "int",
    "epic_n_flu": "int",
    "epic_n_rsv": "int",
    "epic_pct_rsv": "float",
    "epic_pct_flu": "float",
    "epic_pct_covid": "float",
}

# Suppressed flags can be derived from the counts, so they are not included here.
COMMON_SOURCE_COLUMNS = {
    "geography": "text",
    "age": "text",
    DATE_COLUMN_NAME: "date",
}

SIGNAL_AGE_COLUMNS = {
    "_".join((signal, suffix)): keys for signal, keys in SIGNAL_COLUMNS.items() for suffix in SQL_AGE_GROUPS
}
