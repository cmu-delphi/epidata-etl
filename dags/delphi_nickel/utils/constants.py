"""module used to hold constants used by nickel."""

import os
from fractions import Fraction
from importlib.resources import files

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.utils.dp_noise import DpConfig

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
    # Partition is disabled for now.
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
CROSSWALK_VERSION = 20200101

KEEP_GEOS_LIST_PATH = files(f"dags.delphi_{PIPELINE_ID}.utils") / "geo_keep_list.csv"

# TODO TEMPORARY scaffolding -- see docs/README.md § Temporary scaffolding.
REFERENCE_DATE_CUTOFF = "2025-01-01"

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
