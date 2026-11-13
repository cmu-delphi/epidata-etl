"""module used to hold constants used by delphi_pophive."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT
from dags.common.pipeline.utils.flash import FlashConfig, FlashSource

# airflow config
PIPELINE_ID = "pophive"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 30
SCHEDULE_OVERRIDE = os.getenv("POPHIVE_ASSET_SCHEDULE", None)

_IS_LOCAL = RUNTIME_ENVIRONMENT == "local"
# Continuous everywhere except local, where it's manual (set POPHIVE_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if _IS_LOCAL else "@continuous")
# In local, point at the public github repo.
OWNER = "cmu-delphi" if _IS_LOCAL else "PopHIVE"

# Github info
GITHUB_PREFIX = "pophive_cosmos"
REPO = "Ingest"
PATH = "data/epic_resp_infections/standard/weekly.csv.gz"

# sql table info
LONG_TABLE_PREFIX = "pophive_long"
SOURCE_TABLE_PREFIX = "pull_data"
CROSSWALK_VERSION = 20251017

DATE_COLUMN_NAME = "time_value"

# flash anomaly ranking, see docs/FLASH.md. Pophive is weekly.
FLASH_SOURCE = FlashSource(
    pipeline_id=PIPELINE_ID,
    # States compare against the other HHS regions; HHS regions against each
    # other. The nation is a single stream with nothing to compare.
    sibling_parents={"state": "hhs", "hhs": None},
    extra_key_cols=["age_group"],
    # HHS has zero- and ave-filled variants. Zero-filling fakes drops.
    excluded_fill_methods=["zero"],
    config=FlashConfig(
        step_days=7,
        windows=(1, 2, 4),
        history_days=182,
        scoring_days=28,
        backfill_geo_types=["state"],
    ),
)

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
    "partition_values": None,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {
    # Malformed date ("2023" in the time column) breaks the S3->Postgres COPY.
    "pophive/20250811/pophive_cosmos_20250811T191622.csv.gz",
}
