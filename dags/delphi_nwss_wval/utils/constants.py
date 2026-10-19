"""module used to hold constants used by delphi_nwss_wval."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

PIPELINE_ID = "nwss_wval"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

SCHEDULE_OVERRIDE = os.getenv("NWSS_WVAL_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NWSS_WVAL_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# CDC updates the dataset weekly on Fridays.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8

# https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Viral-Activity-Level-for-SARS-CoV-2/atcp-73re/about_data
DATASET_ID = "atcp-73re"
S3_METADATA_PREFIX = "wval"

# Raw pathogen_target values mapped to the disease names that delphi_nwss uses.
PATHOGEN_SIGNAL_MAP = {
    "SARS-CoV-2": "covid",
    "Influenza A virus": "flu",
    "RSV": "rsv",
}

# Site IDs come as "ID:<n>"; the bare <n> is the delphi_nwss sewershed geo_value.
SITE_ID_PREFIX = "ID:"

GEO_TYPE = "sewershed"

CROSSWALK_VERSION = 20251017
# Built by delphi_nwss from nwss_versioned.aux_data.
NWSS_SEWERSHED_CROSSWALK = "geomap.nwss_sewershed_crosswalk"
# State aggregates from msa_state pieces, so msas that cross state lines do not mix states.
MSA_STATE_GEO = "msa_state"
# Prefix of the msa_state piece for jurisdictions that the crosswalk does not have (for example GU and VI).
TERRITORY_PIECE_PREFIX = "territory_"
# Geos that aggregate straight from sewershed. State does not use them.
SEWERSHED_ROLLUP_GEOS = ["msa", "hsa_nci"]
STATE_ROLLUP_GEOS = ["nation", "hhs", "census_region", "census_division"]

LONG_TABLE_PK_TYPED = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_PK = list(LONG_TABLE_PK_TYPED.keys())
# wval_category comes from CDC pathogen-specific cut-offs, which can change independently of the value.
VALUE_COLUMNS_TYPED = {
    "value": "DOUBLE PRECISION",
    "wval_category": "TEXT",
}
LONG_TABLE_COLUMNS = LONG_TABLE_PK_TYPED | VALUE_COLUMNS_TYPED

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": LONG_TABLE_PK,
    "value_columns": list(VALUE_COLUMNS_TYPED.keys()),
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
