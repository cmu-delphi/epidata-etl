"""module used to hold constants used by nickel."""

import os
from fractions import Fraction
from importlib.resources import files

from airflow.sdk import Asset

from dags.common.core import constants as GLOBAL_CONST
from dags.common.pipeline.utils.dp_noise import DpConfig

POKE_INTERVAL_IN_MIN = 10

# Unique per DAG so Astro deploys can target it.
SCHEDULE_OVERRIDE = os.getenv("NICKEL_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NICKEL_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if GLOBAL_CONST.RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "nickel"
S3_FILEPREFIX = "pull_data"

# Vendor SFTP connection, set in each Astro deployment's Environment Manager.
SSH_CONN_ID = "nickel_default"
SRC_PATH_PREFIX = "/to_cmu"
SOURCE_TYPE = "encountertype_pathogens"

# How many days back from "now" the find_new_source_files sensor looks for
# SFTP releases missing from S3. Bounds the per-poke SFTP existence checks so
# a long outage can't turn every poke into months of checks.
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

# normalize_nickel_parquet.sql output: one wide row per (state, zip, age_group, time_value).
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
    # The denominator rides with the numerator, so the percent step needs no self-join.
    "denom": "DOUBLE PRECISION",
    # Count-space DP noise variance; see README § noise_var propagation into the CI.
    "noise_var": "DOUBLE PRECISION",
}

# Output of postprocess_to_percent: what gets versioned and published.
PERC_POS_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "age_group": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    # 90% Wilson score interval; see postprocess_to_percent.sql.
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

# Too small for DP noise to leave a usable signal. Geomapped in full, but
# only their keep-list series (geo_keep_list.csv) are smoothed and published.
CENSORED_GEOS = ["county", "msa", "hrr", "state"]
UNCENSORED_GEOS = ["hhs", "census_region", "census_division", "nation"]
GEOS = CENSORED_GEOS + UNCENSORED_GEOS
# Every state maps whole to one of these, so they aggregate from the state
# table. See README § Nested geos.
STATE_NESTED_GEOS = ["hhs", "census_region", "census_division", "nation"]
CROSSWALK_VERSION = 20200101

KEEP_GEOS_LIST_PATH = files(f"dags.delphi_{PIPELINE_ID}.utils") / "geo_keep_list.csv"

# TODO TEMPORARY scaffolding -- see docs/README.md § Temporary scaffolding.
REFERENCE_DATE_CUTOFF = "2025-01-01"

# Days back from the source date that normalize keeps and versioning scans.
# The smoother drops each series' first SMOOTHING_WINDOW_DAYS - 1 days, so the
# warm-up gives the oldest published day a full window. See README § Time window.
SMOOTHING_WINDOW_DAYS = 7
WARMUP_DAYS = SMOOTHING_WINDOW_DAYS - 1
PUBLISH_WINDOW_DAYS = 90
TIME_WINDOW_DAYS = PUBLISH_WINDOW_DAYS + WARMUP_DAYS
# History-load chunks read this many extra days on each side and cut the
# smoothed rows back to the chunk. The smoother starts and ends each series at
# its own first and last real day, so without the pad a series with a hole at a
# chunk edge would lose days there. See README § History load.
CHUNK_PAD_DAYS = 4 * SMOOTHING_WINDOW_DAYS

# Vendor queries were finalized on this date; the backfill skips earlier drops.
FIRST_VALID_SOURCE_DATE = "2026-07-30"

# --- drop fingerprint ---------------------------------------------------------
# See docs/README.md § Drop fingerprint. Persistent, one row per
# (drop, window, zip, encountertype); not matched by the temp-table cleanup.
FINGERPRINT_TABLE = "drop_fingerprints"
FINGERPRINT_COLUMNS = {
    "source_date": "DATE",
    "raw_file_name": "TEXT",
    "window_start": "DATE",
    "window_end": "DATE",
    "zip": "TEXT",
    "encountertype": "TEXT",
    "encounters": "DOUBLE PRECISION",
    # TRUE once the drop passed the check or was accepted; only those are baselines.
    "accepted": "BOOLEAN",
}
# A window is a calendar quarter that ended at least this many days before the
# drop, so reporting lag (settled within ~30 days) plays no part in the diff.
FINGERPRINT_MATURITY_DAYS = 91
# Two quarters per drop, so consecutive drops share one across a quarter rollover.
FINGERPRINT_WINDOWS = 2
# Share of encounter mass allowed to sit in different zips than the previous
# drop. Observed: 0.1%-0.4% between drops with the same attribution, 8%-38%
# when the vendor re-attributed (Aug 28 and Oct 16, 2026) or grew the panel.
MAX_ATTRIBUTION_DRIFT = 0.02
# Set to a drop's YYYYMMDD source_date to publish it despite the drift.
ACCEPT_DRIFT_VARIABLE = "nickel_accept_attribution_drift"

# --- differential privacy -------------------------------------------------
# See docs/README.md § Differential privacy.
DP_KEY_COLS = ["geo_value", "time_value", "age_group"]

# Numerator signals to noise (denominators pass through un-noised).
NOISED_SIGNALS = [
    signal for signal in SIGNAL_ENCOUNTERTYPE_COLUMNS if signal not in SIGNAL_ENCOUNTERTYPE_COLUMNS.values()
]

# Time-varying DP config, keyed by source_time.
# TODO epsilon is a placeholder, not agreed; do not release on it. See README
# § TODO: epsilon is not agreed yet.
DP_CONFIGS = [
    DpConfig(
        valid_from="2000-01-01",
        measure_epsilons={signal: Fraction(1, 3) for signal in NOISED_SIGNALS},
        key_epoch=1,
    ),
]


def get_dp_source_key_base() -> str:
    """Non-secret, per-source base label for the PRF source key.

    Read from the NICKEL_DP_SOURCE_KEY_BASE environment variable, because the
    value is fixed by history: a different label re-draws every noise value.
    To start a new noise epoch, bump key_epoch in DP_CONFIGS instead.
    """
    return os.environ["NICKEL_DP_SOURCE_KEY_BASE"]


# Explicit allowlist of signals published without DP noise; a signal in
# neither list fails raise_on_invalid_measures. Empty today.
UNNOISED_MEASURES: set = set()
