"""Constants for the FluSurv-NET DAGs.

FluSurv-NET (CDC's Influenza Hospitalization Surveillance Network) publishes
weekly, laboratory-confirmed flu hospitalization rates broken down by age,
race, sex, and influenza type, via the CDC's GRASP API (see
`dags/delphi_flusurv/utils/grasp_client.py`).

Strata definitions and location codes below are ported from delphi-epidata's
`src/acquisition/flusurv/constants.py`, which remains the canonical reference
for what these mean.
"""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
# Schedule override based on environment.
SCHEDULE_OVERRIDE = os.getenv("FLUSURV_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set FLUSURV_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# asset and dag information
PIPELINE_ID = "flusurv"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
GRASP_PREFIX = "grasp"

# How many weeks of history (relative to GRASP's current issue) the scheduled
# asset fetches per catchment, to keep routine polls cheap. Mirrors
# delphi-epidata's MAX_AGE_TO_CONSIDER_WEEKS; a manual run can override it via
# the `max_age_weeks` DAG param.
DEFAULT_MAX_AGE_WEEKS = 52

# ============================================================================
# Strata definitions (ported from delphi-epidata's flusurv constants.py)
# ============================================================================
#
# As of Sept 2023, GRASP's `master_lookup` describes 23 demographic strata
# (Age/Race/Sex), plus flu type (A/B) and an overall bucket. See
# delphi-epidata's src/acquisition/flusurv/reference/new_grasp_result.json for
# a full example metadata response, and constants.py there for the complete
# valueid mapping history (older `ageid`s 1-9 predate the 2023 strata
# expansion but are still returned for historical seasons).
HISTORICAL_GROUPS = (
    "rate_overall",
    "rate_age_0",
    "rate_age_1",
    "rate_age_2",
    "rate_age_3",
    "rate_age_4",
    "rate_age_5",
    "rate_age_6",
    "rate_age_7",
)
NEW_AGE_GROUPS = (
    "rate_age_18t29",
    "rate_age_30t39",
    "rate_age_40t49",
    "rate_age_5t11",
    "rate_age_12t17",
    "rate_age_lt18",
    "rate_age_gte18",
    "rate_age_1t4",
    "rate_age_gte75",
    "rate_age_0tlt1",
)
RACE_GROUPS = (
    "rate_race_white",
    "rate_race_black",
    "rate_race_hisp",
    "rate_race_asian",
    "rate_race_natamer",
)
SEX_GROUPS = (
    "rate_sex_male",
    "rate_sex_female",
)
FLU_GROUPS = (
    "rate_flu_a",
    "rate_flu_b",
)
# Every rate_* column we know how to parse. Each becomes its own "signal" in
# the long table -- the signal name is the raw GRASP-derived column name
# itself, to stay consistent with the field names already documented in
# delphi-epidata's docs/api/flusurv.md.
EXPECTED_GROUPS = HISTORICAL_GROUPS + NEW_AGE_GROUPS + RACE_GROUPS + SEX_GROUPS + FLU_GROUPS

# dict(Variable: dict(valueid: output_col_suffix)). See delphi-epidata's
# src/acquisition/flusurv/constants.py for the full historical rationale
# behind this mapping (why ageid 6 is retired, why some ids skip around, etc).
ID_TO_LABEL_MAP = {
    "Age": {
        1: "0",  # '0-4 yr'
        2: "1",  # '5-17 yr'
        3: "2",  # '18-49 yr'
        4: "3",  # '50-64 yr'
        5: "4",  # '65+ yr'
        7: "5",  # '65-74 yr'
        8: "6",  # '75-84 yr'
        9: "7",  # '85+ yr'
        10: "18t29",
        11: "30t39",
        12: "40t49",
        13: "0tlt1",
        14: "1t4",
        15: "gte75",
        21: "5t11",
        22: "12t17",
        97: "lt18",
        98: "gte18",
    },
    "Race": {
        1: "white",
        2: "black",
        3: "hisp",
        4: "asian",
        5: "natamer",
    },
    "Sex": {
        1: "male",
        2: "female",
    },
    "Flutype": {
        1: "a",
        2: "b",
    },
}

# ============================================================================
# Locations
# ============================================================================
#
# GRASP's `catchments` list identifies each location by a (networkid,
# catchmentid) pair and a human-readable `area`/`name`. Most catchments are US
# states (`area` is the full state name); a handful are network-wide
# aggregates (`area` == "Entire Network") or NY sub-state sites. Full list of
# codes: delphi-epidata's labels/flusurv_locations.txt.
#
# US state full name -> USPS 2-letter code, for every state plus DC (built by
# hand rather than pulled from a GeoMapper crosswalk, since asset-ingestion
# tasks don't have Postgres/crosswalk-table access). Covering all states, not
# just the ones GRASP reports today, means a newly added catchment (as North
# Carolina was in 2023-24) is ingested rather than silently skipped.
STATE_NAME_TO_ABBR = {
    "Alabama": "AL",
    "Alaska": "AK",
    "Arizona": "AZ",
    "Arkansas": "AR",
    "California": "CA",
    "Colorado": "CO",
    "Connecticut": "CT",
    "Delaware": "DE",
    "District of Columbia": "DC",
    "Florida": "FL",
    "Georgia": "GA",
    "Hawaii": "HI",
    "Idaho": "ID",
    "Illinois": "IL",
    "Indiana": "IN",
    "Iowa": "IA",
    "Kansas": "KS",
    "Kentucky": "KY",
    "Louisiana": "LA",
    "Maine": "ME",
    "Maryland": "MD",
    "Massachusetts": "MA",
    "Michigan": "MI",
    "Minnesota": "MN",
    "Mississippi": "MS",
    "Missouri": "MO",
    "Montana": "MT",
    "Nebraska": "NE",
    "Nevada": "NV",
    "New Hampshire": "NH",
    "New Jersey": "NJ",
    "New Mexico": "NM",
    "New York": "NY",
    "North Carolina": "NC",
    "North Dakota": "ND",
    "Ohio": "OH",
    "Oklahoma": "OK",
    "Oregon": "OR",
    "Pennsylvania": "PA",
    "Rhode Island": "RI",
    "South Carolina": "SC",
    "South Dakota": "SD",
    "Tennessee": "TN",
    "Texas": "TX",
    "Utah": "UT",
    "Vermont": "VT",
    "Virginia": "VA",
    "Washington": "WA",
    "West Virginia": "WV",
    "Wisconsin": "WI",
    "Wyoming": "WY",
}
# `area` values that don't correspond to a whole state.
MAP_NONSTANDARD_NAMES = {
    "New York - Albany": "NY_albany",
    "New York - Rochester": "NY_rochester",
}
# `area` == "Entire Network" is disambiguated by the catchment's network `name`.
MAP_ENTIRE_NETWORK_NAMES = {
    "FluSurv-NET": "network_all",
    "EIP": "network_eip",
    "IHSP": "network_ihsp",
}
# The real 2-letter state codes above -> geo_type='state'. FluSurv-NET's
# states are themselves sentinel catchments (not full-state population
# coverage), but at least share the same 2-letter code as other state-level
# indicators.
STATE_LOCATIONS = frozenset(STATE_NAME_TO_ABBR.values())
# NY sub-state sites -> geo_type='msa', using their real CBSA codes -- same
# sentinel-coverage caveat as the states above, but still their real metro
# identity.
MSA_LOCATION_CODES = {
    "NY_albany": "10580",  # Albany-Schenectady-Troy, NY MSA
    "NY_rochester": "40380",  # Rochester, NY MSA
}
# `network_all` is CDC's own whole-network rollup (not a rollup we'd compute
# ourselves), so it's reported as geo_type='nation', matching the 'nation'/'us'
# convention used by other indicators (e.g. nssp, nhsn).
NATION_LOCATION_CODES = {
    "network_all": "us",
}
# `network_eip`/`network_ihsp` are CDC's partial-network rollups (EIP-only,
# IHSP-only) -- not a standard geo, so they get a custom geo_type='misc'.
MISC_LOCATIONS = frozenset({"network_eip", "network_ihsp"})
# Defensive fallback only. Every location code reaching normalize_table.sql
# should already be covered by one of the categories above, since
# `_parse_catchments` drops any catchment `_location_code` can't resolve.
FALLBACK_GEO_TYPE = "flusurv_site"

# ============================================================================
# Table schemas
# ============================================================================

# Columns written to the raw (pre-normalize) S3 CSV / Postgres load table, one
# row per (location, epiweek). `season` is CDC's human-readable season label
# (e.g. "2025-26") -- purely descriptive, fully derivable from `epiweek`, and
# dropped during normalization rather than carried into the long table.
CSV_COLUMNS = {
    "location": "TEXT",
    "epiweek": "INT",
    "time_value": "DATE",
    "season": "TEXT",
    **{col: "DOUBLE PRECISION" for col in EXPECTED_GROUPS},
}

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "delphi_derived": "BOOLEAN NOT NULL",
    "value": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
