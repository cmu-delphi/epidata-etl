"""module used to hold constants used by nickel."""

import os

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10

# Name this unique to your DAG, so we can target this setting in our Astro deploys
SCHEDULE_OVERRIDE = os.getenv("NICKEL_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local" else "@continuous")


# Required constants, commonly used in most dags
PIPELINE_ID = "nickel"
ASSET_NAME = f"{PIPELINE_ID}_asset"
S3_FILEPREFIX = "pull_data"

# Connection id unique to pipeline
SSH_CONN_ID = "nickel_default"
SRC_PATH_PREFIX = "/to_cmu"

ASSET_NAME = f"{PIPELINE_ID}_{GLOBAL_CONST.ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

TIMETYPE = "day"

RAW_LOCATION_COLUMNS = {
    "state": "text",
    "zip": "text",
}
KEY_COLUMNS = {
    **RAW_LOCATION_COLUMNS,
    "encountertype": "text",
    "age_group": "text",
    "time_value": "date",
}
REFERENCE_COL = "total_encounters"
VALUE_COLUMNS = {
    REFERENCE_COL: "float4",
    "flu1": "float4",
    "resp_synd": "float4",
    "rsv": "float4",
    "covid": "float4",
    "diarrhea": "float4",
}
PROCESSED_DATA_COLUMNS = {**KEY_COLUMNS, **VALUE_COLUMNS}

## TODO temporary? should/could rename in source SQL script.
SOURCE_COLUMNS = {
    ("reference_date" if key == "time_value" else key): value for key, value in PROCESSED_DATA_COLUMNS.items()
}

# The raw two-letter encountertype codes are kept as-is in the extract for
# archival purposes only ("TH", "ED", "AV", "IP", "OA", "IS", "OS", "IC",
# "OT"). What we report on is the grouped encountertype the source query
# already builds (see the `encountertype` CASE in
# dags/delphi_nickel/queries/encounters_pos_lab_in_numer_age_groups_*.sql):
# delphi_IP, delphi_OP (TH, AV, OA), delphi_ED (ED, OS). Not interested in
# "IS" (Non-Acute Institutional Stay), "IC" (Institutional Professional
# Consult), or "OT" (Other) — the source query never groups these into a
# delphi_* bucket, so they're dropped at normalization.
ENCOUNTERTYPES_MAP = {
    "delphi_IP": "ip",
    "delphi_OP": "op",
    "delphi_ED": "ed",
}

SIGNAL_ENCOUNTERTYPE_COLUMNS = {
    "_".join((signal, suffix)): "_".join((REFERENCE_COL, suffix))
    for signal, sql_type in VALUE_COLUMNS.items()
    for suffix in set(ENCOUNTERTYPES_MAP.values())
}

LONG_TABLE_COLUMN_TYPES = {
    "signal": "text",
    "geo_type": "text",
    "geo_value": "text",
    "age_group": "text",
    "fill_method": "text",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # nickel retains the geomapped denominator alongside the numerator so
    # that calc_percent_positive can compute percent positivity in a single
    # pass without a self-join.
    "denom": "DOUBLE PRECISION",
}

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "age_group", "fill_method", "time_value"]

# calc_percent_positive_task's output schema (percent positive `value` plus
# Wilson score interval bounds), not the raw-count long table -- this is what
# gets versioned, since it's the thing actually published.
PERC_POS_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # Wilson score confidence interval bounds of the percent (asymmetric, 90%
    # level); see calculate_percent_positive.sql.
    "ci_lower": "DOUBLE PRECISION",
    "ci_upper": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": PERC_POS_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value", "ci_lower", "ci_upper"],
    "metadata_keys": ["signal", "fill_method", "age_group", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}

GEOS = ["state", "county", "msa", "hrr", "census_region", "census_division", "nation"]
CROSSWALK_VERSION = 20200101

# TODO
# TEMPORARY (2026-07-24): oversized snapshots (~203M rows) are very slow to run.
# Drop pre-cutoff history right after load so the
# current run completes in a reasonable time; we will fill older reference_dates separately.
REFERENCE_DATE_CUTOFF = "2025-01-01"

# --- differential privacy -------------------------------------------------
# Key columns that uniquely identify a row within a signal partition of the
# long table. geo_values are distinct across geo_types for nickel (state
# abbreviations, county codes, MSA codes, HRR codes, "US" don't overlap), so
# geo_type is not required in the canonical key.
DP_KEY_COLS = ["geo_value", "time_value", "age_group"]

# Per-signal epsilon. Only signals listed here get noised; others (e.g.
# denominator signals) pass through untouched.
#
# Each row is an encounter event (not a person-day), so count sensitivity Δ=1
# per event.
DP_NOISE_MEASURES: dict[str, float] = {
    signal: 1.0 for signal in SIGNAL_ENCOUNTERTYPE_COLUMNS if signal not in SIGNAL_ENCOUNTERTYPE_COLUMNS.values()
}

# Non-secret, per-source label. The effective PRF secret is
# HMAC(DP_MASTER_SECRET_KEY, DP_SOURCE_KEY) -- structural domain separation from
# every other source. Bump the trailing counter ("nickel-1" -> "-2") to
# deliberately re-release this source: it re-randomizes every `u` for nickel
# only (a release epoch), leaving the master and other sources untouched.
DP_SOURCE_KEY = "nickel-1"
