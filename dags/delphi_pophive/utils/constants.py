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

_IS_LOCAL = RUNTIME_ENVIRONMENT == "local"
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if _IS_LOCAL else "@continuous")
# In local, point at the public github repo.
OWNER = "cmu-delphi" if _IS_LOCAL else "PopHIVE"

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

# flash (anomaly detection, dags/common/pipeline/utils/flash.py) config.
# age_group is pophive's one extra key beyond what flash natively expects
# (geo, signal, time) -- it's folded into the signal identity via
# flash.fold_extra_keys so each (signal, age_group) combination is scored as
# its own independent stream.
FLASH_EXTRA_KEY_COLS = ["age_group"]
# hhs publishes two fill_method variants (zero-filled and average-filled, to
# handle missing states before summing); state/nation only ever publish
# "source". Zero-filling would inject fake dips into a stream whenever data
# was missing, which is exactly the kind of artifact flash is trying to
# detect, so score the average-filled variant instead -- this filter is
# non-overlapping (no geo_type produces both "source" and "ave").
FLASH_EXCLUDED_FILL_METHODS = ["zero"]
# geo hierarchy for sibling/comparison groups: state's parent is its HHS
# region, HHS's parent is the nation. Nation has no parent, so nation-level
# streams get no sibling group and are excluded from scoring -- there's
# nothing to compare a single national stream to.
FLASH_SIBLING_PARENTS = {"state": "hhs", "hhs": "nation"}
# Force-include every state's single highest-scoring day each run,
# regardless of threshold, so a map view always has a value per state.
FLASH_BACKFILL_GEO_TYPES = ["state"]
FLASH_HISTORY_DAYS = 60
FLASH_SCORES_TABLE = "flash_scores"
FLASH_GEO_AVG_TABLE = "flash_geo_avg"
FLASH_SIGNAL_COUNTS_TABLE = "flash_signal_counts"

FLASH_SCORES_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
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

AGE_GROUPS_MAP = {
    "<1 Years": "<1",
    "1-4 Years": "1-4",
    "5-17 Years": "5-17",
    "18-49 Years": "18-49",
    "50-64 Years": "50-64",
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
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
    "fill_method": "TEXT",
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
    # Stays ignored: fails at S3->Postgres load on a malformed date, which the
    # normalization dedup does not address.
    "pophive/20250811/pophive_cosmos_20250811T191622.csv.gz",
    # Duplicate-value files (20260312/20260319/20260323) are no longer ignored:
    # normalize_pophive_table.sql now dedups on the normalized key (keep-last).
}
