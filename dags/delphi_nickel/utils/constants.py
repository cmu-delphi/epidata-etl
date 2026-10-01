"""module used to hold constants used by nickel."""

import os
from fractions import Fraction
from importlib.resources import files

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.utils.dp_noise import DpConfig

POKE_INTERVAL_IN_MIN = 10

# Name this unique to your DAG, so we can target this setting in our Astro deploys
SCHEDULE_OVERRIDE = os.getenv("NICKEL_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NICKEL_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "nickel"
S3_FILEPREFIX = "pull_data"

SSH_CONN_ID = "nickel_default"
SRC_PATH_PREFIX = "/to_cmu"
SOURCE_TYPE = "encountertype_pathogens"

# How many days back from "now" the check_for_updates sensor will scan for a
# missed drop. Bounds the per-poke SFTP existence-check loop so a long-stale
# S3 record (e.g. after an extended outage) can't turn every poke into months
# of checks.
MAX_LOOKBACK_DAYS = 14

ASSET_NAME = f"{PIPELINE_ID}_{GLOBAL_CONST.ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)

TIMETYPE = "day"

RAW_LOCATION_COLUMNS = {
    "state": "text",
    "zip": "text",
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

# Raw encountertype codes grouped into the published delphi_* buckets. See
# docs/README.md § encountertype.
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

# normalize_nickel_parquet.sql's output: one wide row per (state, zip,
# age_group, time_value), one column per signal x encountertype.
NORMALIZED_COLUMNS = {
    **RAW_LOCATION_COLUMNS,
    "age_group": "text",
    "time_value": "date",
    **{column: "float4" for column in SIGNAL_ENCOUNTERTYPE_COLUMNS},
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
    # Count-space DP noise variance; see docs/README.md § noise_var propagation
    # into the CI.
    "noise_var": "DOUBLE PRECISION",
}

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
    "primary_keys": ["signal", "geo_type", "geo_value", "age_group", "fill_method", "time_value"],
    "value_columns": ["value", "ci_lower", "ci_upper"],
    "metadata_keys": ["signal", "fill_method", "age_group", "geo_type", "geo_value"],
    "partition_values": None,
}

# county, msa, state, and hrr are small enough that adding DP noise can create
# impractical or misleading indicators, due to the low signal-to-noise ratio.
# Compute them all here (for internal QA / future use) but withhold specific
# geos from publication -- see CENSORED_GEOS and its use in
# postprocess_to_percent.sql.
CENSORED_GEOS = ["county", "msa", "hrr", "state"]
UNCENSORED_GEOS = ["hhs", "census_region", "census_division", "nation"]
GEOS = CENSORED_GEOS + UNCENSORED_GEOS
# Geos whose every state maps to exactly one of them (crosswalk weight 1).
# nickel_geomapping_other_geos aggregates them from the ~50x smaller state
# table instead of the county table. See docs/README.md § Nested geos.
STATE_NESTED_GEOS = ["hhs", "census_region", "census_division", "nation"]
CROSSWALK_VERSION = 20200101

KEEP_GEOS_LIST_PATH = files(f"dags.delphi_{PIPELINE_ID}.utils") / "geo_keep_list.csv"

# TODO TEMPORARY scaffolding -- see docs/README.md § Temporary scaffolding.
REFERENCE_DATE_CUTOFF = "2025-01-01"

# The Nickel SQL queries were finalized on this date. Source files from
# earlier drops are invalid, so the backfill does not load them.
FIRST_VALID_SOURCE_DATE = "2026-07-30"

# --- differential privacy -------------------------------------------------
# See docs/README.md § Differential privacy.
DP_KEY_COLS = ["geo_value", "time_value", "age_group"]

# Numerator signals to noise (denominators pass through un-noised).
NOISED_SIGNALS = [
    signal for signal in SIGNAL_ENCOUNTERTYPE_COLUMNS if signal not in SIGNAL_ENCOUNTERTYPE_COLUMNS.values()
]

# Time-varying DP config, keyed by source_time -- see docs/README.md
# § Differential privacy.
# TODO: epsilon is a PLACEHOLDER and is not agreed yet -- it disagrees with the
# spec doc and ignores composition across signals/age strata. Do not release on
# it. See docs/README.md § TODO: epsilon is not agreed yet.
DP_CONFIGS = [
    DpConfig(
        valid_from="2000-01-01",
        measure_epsilons={signal: Fraction(1, 3) for signal in NOISED_SIGNALS},
        key_epoch=1,
    ),
]

# Non-secret, per-source base label for the PRF source key.
DP_SOURCE_KEY_BASE = "nickel"

# Signals deliberately published WITHOUT DP noise (explicit allowlist, so an
# omission from DP_CONFIGS still hard-fails in noise_long_table). Empty today.
UNNOISED_MEASURES: set = set()
