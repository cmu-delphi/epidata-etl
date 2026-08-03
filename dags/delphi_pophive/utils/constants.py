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
REPO = "Ingest"

# Two independent signal sources are ingested into this same pipeline_id/asset,
# each via its own asset-ingestion DAG (mirrors delphi_nssp's github/socrata
# split): the file's GitHub metadata prefix (used in its S3 key and recorded as
# the asset event's `metadata` field) tells the consuming pipeline which one it
# is. RESP_PREFIX's value is unchanged from the original single-source prefix
# for backwards compatibility with files already archived in S3.
RESP_PREFIX = "pophive_cosmos"
DIARRHEA_PREFIX = "pophive_diarrhea"
VALID_PREFIXES = [RESP_PREFIX, DIARRHEA_PREFIX]

PATH_MAPPING = {
    RESP_PREFIX: "data/epic_resp_infections/standard/weekly.csv.gz",
    DIARRHEA_PREFIX: "data/epic_diarrhea/standard/data_weekly.csv.gz",
}

# Short, filesystem/identifier-friendly label per source, used to namespace
# per-run Postgres table names so concurrent resp/diarrhea pipeline runs never
# collide (e.g. pull_data_resp_<file_ts> vs pull_data_diarrhea_<file_ts>).
TABLE_KEY_MAPPING = {
    RESP_PREFIX: "resp",
    DIARRHEA_PREFIX: "diarrhea",
}

# sql table info
LONG_TABLE_PREFIX = "pophive_long"
SOURCE_TABLE_PREFIX = "pull_data"
CROSSWALK_VERSION = 20251017

DATE_COLUMN_NAME = "time_value"

# Shared across both sources: both files use the same age-bucket labels and
# the same (time, age, geography) row key.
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

RESP_SIGNAL_COLUMNS = {
    "all_n_encounters_ed": "int",
    "covid_n_ed": "int",
    "flu_n_ed": "int",
    "rsv_n_ed": "int",
    "rsv_pct_ed": "float",
    "flu_pct_ed": "float",
    "covid_pct_ed": "float",
}

RESP_COLUMN_RENAME_MAPPING = {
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

# Diarrhea reports two contexts per encounter: ED-only visits, and all care
# settings combined. Signal names are prefixed with diarrhea_ so they can
# never collide with the respiratory signals above in the shared long table.
DIARRHEA_SIGNAL_COLUMNS = {
    "diarrhea_n_ed": "int",
    "diarrhea_n_ed_encounters": "int",
    "diarrhea_pct_ed": "float",
    "diarrhea_n_all": "int",
    "diarrhea_n_all_encounters": "int",
    "diarrhea_pct_all": "float",
}

DIARRHEA_COLUMN_RENAME_MAPPING = {
    "time": "time_value",
    "age": "age_group",
    "epic_n_ed_diarrhea": "diarrhea_n_ed",
    "epic_n_ed_encounters_weekly": "diarrhea_n_ed_encounters",
    "epic_pct_ed_diarrhea": "diarrhea_pct_ed",
    "epic_n_all_diarrhea": "diarrhea_n_all",
    "epic_n_encounters_total_weekly": "diarrhea_n_all_encounters",
    "epic_pct_all_diarrhea": "diarrhea_pct_all",
}

SIGNAL_COLUMNS_MAPPING = {
    RESP_PREFIX: RESP_SIGNAL_COLUMNS,
    DIARRHEA_PREFIX: DIARRHEA_SIGNAL_COLUMNS,
}
COLUMN_RENAME_MAPPING_BY_PREFIX = {
    RESP_PREFIX: RESP_COLUMN_RENAME_MAPPING,
    DIARRHEA_PREFIX: DIARRHEA_COLUMN_RENAME_MAPPING,
}

# Suppressed flags can be derived from the counts, so they are not included
# here. Identical raw column names/types across both sources.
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
