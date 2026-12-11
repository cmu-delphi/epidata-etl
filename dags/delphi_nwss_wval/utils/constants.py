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

# Raw pathogen_target values mapped to the disease names that delphi_nwss uses. These are the site signals.
PATHOGEN_SIGNAL_MAP = {
    "SARS-CoV-2": "covid",
    "Influenza A virus": "flu",
    "RSV": "rsv",
}

# Site IDs come as "ID:<n>"; the bare <n> is the delphi_nwss sewershed geo_value.
SITE_ID_PREFIX = "ID:"

GEO_TYPE = "sewershed"

CROSSWALK_VERSION = 20251017
# Built by delphi_nwss from nwss_versioned.aux_data. Only read here: it gives the
# county FIPS, and WVAL counties_served selects which of them a site keeps.
NWSS_SEWERSHED_CROSSWALK = "geomap.nwss_sewershed_crosswalk"
# State aggregates from msa_state pieces, so msas that cross state lines do not mix states.
MSA_STATE_GEO = "msa_state"
# Prefix of the msa_state piece for sites with no county: counties_served is NULL, no name
# matches, or the jurisdiction has no counties in the crosswalk (for example GU and VI).
STATE_ONLY_PIECE_PREFIX = "state_only_"
# Geos that aggregate straight from sewershed. State does not use them.
SEWERSHED_ROLLUP_GEOS = ["msa", "hsa_nci"]
STATE_ROLLUP_GEOS = ["nation", "hhs", "census_region", "census_division"]
# The sewershed weights change with each WVAL row, so these columns also join the crosswalk.
TIME_VARYING_CROSSWALK_KEYS = ["time_value", "signal"]

# Sewershed rows have the disease name as the signal. Aggregates add a suffix per method.
POP_WEIGHTED_SUFFIX = "_msa_pop_weighted"
MEDIAN_SUFFIX = "_median"
# The median takes the sites as reported and does not fill missing ones.
MEDIAN_FILL_METHOD = "source"

# The pop-weighted aggregates use site values clipped at this quantile of all site values
# before the last CDC baseline reset. The site signal and the median are not clipped.
CAP_QUANTILE = 0.99
# (month, day) on which CDC recalculates the WVAL baseline, and with it the full history.
BASELINE_RESETS = {
    "covid": [(4, 1), (10, 1)],
    "flu": [(8, 1)],
    "rsv": [(8, 1)],
}

LONG_TABLE_PK_TYPED = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_PK = list(LONG_TABLE_PK_TYPED.keys())
VALUE_COLUMNS_TYPED = {
    "value": "DOUBLE PRECISION",
}
LONG_TABLE_COLUMNS = LONG_TABLE_PK_TYPED | {"delphi_derived": "BOOLEAN NOT NULL"} | VALUE_COLUMNS_TYPED

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": LONG_TABLE_PK,
    "value_columns": list(VALUE_COLUMNS_TYPED.keys()),
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# One row per WVAL row: the site metadata that the main table does not keep.
# date_updated is left out; it is the as-of stamp and changes on every release.
AUX_DATA_PK_TYPED = {
    "signal": "TEXT",
    "geo_value": "TEXT",
    "time_value": "DATE",
}
AUX_DATA_PK = list(AUX_DATA_PK_TYPED.keys())
AUX_DATA_VALUE_COLUMNS_TYPED = {
    "state_territory": "TEXT",
    "counties_served": "TEXT",
    "population_served": "DOUBLE PRECISION",
    "source": "TEXT",
    "date_included_in_wval": "DATE",
    # CDC bins the site value with pathogen-specific cut-offs, which can change independently of the value.
    "wval_category": "TEXT",
}
AUX_DATA_COLUMNS = AUX_DATA_PK_TYPED | AUX_DATA_VALUE_COLUMNS_TYPED

AUX_DATA_VERSIONING_SCHEMA = {
    "column_types": AUX_DATA_COLUMNS,
    "primary_keys": AUX_DATA_PK,
    "value_columns": list(AUX_DATA_VALUE_COLUMNS_TYPED.keys()),
    "metadata_keys": None,
    "partition_values": None,
}
# One versioned table per name; the asset DAGs queue each of them.
VERSION_TABLE_NAMES = ["main", "aux_data"]

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
