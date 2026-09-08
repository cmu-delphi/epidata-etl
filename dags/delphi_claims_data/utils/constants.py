"""module used to hold constants used by Vendor claims data processing."""

import os

from airflow.sdk import Asset
from airflow.timetables.trigger import CronTriggerTimetable

from dags.common.core.constants import BASE_SQL_PATH, RUNTIME_ENVIRONMENT

SCHEDULE_OVERRIDE = os.getenv("CLAIMS_ASSET_SCHEDULE", None)
# Claims has a regular update cadence, so we use a daily cron rather than @continuous.
# Local is manual (set SCHEDULE_OVERRIDE to change).
# TODO: when we are no longer using acquisition, we can set this to a faster cadence of
# mornings at 8 and evening at 20; but for now, a latency of 12 hours on this atm is not a problem
# CronTriggerTimetable("0 8,20 * * *", timezone="UTC")
SCHEDULE = SCHEDULE_OVERRIDE or (
    None if RUNTIME_ENVIRONMENT == "local" else CronTriggerTimetable("0 22 * * *", timezone="UTC")
)
# Stagger outpatient by 30 min to avoid both sources emitting asset events simultaneously
# and causing the downstream pipeline to ingest two assets at once (airflow assets bug).
SCHEDULE_STAGGERED = SCHEDULE_OVERRIDE or (
    None if RUNTIME_ENVIRONMENT == "local" else CronTriggerTimetable("30 22 * * *", timezone="UTC")
)

# the column types expected in storage
SOURCE_COLTYPES = {
    "servicedate": "date",
    "patcountyfips": "text",
    "pathrrname": "text",
    "pathrrid": "numeric",
    "patagegroup": "text",
    "denominator": "numeric",
    "flu1": "numeric",
    "covid_like": "numeric",
    "flu_like": "numeric",
    "mixed": "numeric",
}

# data columns
DATA_COLUMNS = ["denominator", "flu1", "covid_like", "flu_like", "mixed"]

# the geos natively present in the raw data: (geo_type, raw column) pairs
GEO_LEVEL_COLUMNS = [("county", "patcountyfips"), ("hrr", "pathrrid")]

# geos, minus the already included county/fips and hrr
OTHER_GEOS = ["msa", "hhs", "state", "census_region", "census_division", "nation"]

# 7-day trailing sum window used by calc_seven_day_sum. The shared smoother
# (include/sql/common/smooth_long_table.sql) trims each series' leading
# partial windows, so the shrink cutoff keeps WARMUP_DAYS extra days beyond
# the versioning window so every day inside the versioning window still gets
# a full smoothing window -- windowed runs stay identical to full-history
# runs inside the window.
SMOOTHING_WINDOW_DAYS = 7
WARMUP_DAYS = SMOOTHING_WINDOW_DAYS - 1

CENSOR_THRESHOLD = 100
COVID_INCLUDES_UNKNOWN_END_DATE = "2021-06-01"
UNKNOWN_SIGNAL_START_DATE = "2022-08-01"
DATA_START_DATE = "2019-10-01"

# unique-ish per dag
PIPELINE_ID = "claims_data"
FTP_ROOT_DIR = "/claims/receiving"

VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

_NOWCAST_BASE = {
    "model": "delphirf",
    "geo_type": ["nation", "state"],
    "params": {
        "temporal_resol": "daily",
        "snap_output_to_preferred_dow": False,
        "ref_lag": 60,
        "lp_solver": "glpk",
        "time_limit": 1800,
        "training_days": 189,
        "lag_pad": 0,
        "smoothed": True,
        "smoothed_target": False,
        "lambda": 0.1,
        "gamma": 0.1,
    },
}

NOWCAST_CONFIGS = [
    {**_NOWCAST_BASE, "signal": signal}
    for signal in [
        "claims_outpatient_ov_pct_claims_covid",
        "claims_outpatient_ov_pct_claims_flu",
        "claims_outpatient_ov_pct_ari_other",
    ]
]

INPATIENT_NOWCAST_CONFIGS = [
    {**_NOWCAST_BASE, "signal": signal}
    for signal in [
        "claims_inpatient_adm_pct_claims_covid",
        "claims_inpatient_adm_pct_claims_flu",
        "claims_inpatient_adm_pct_ari_other",
    ]
]

# do not delete unless starting the environment from scratch
# or willing to migrate/update the airflow metadata db
ASSET_NAME = "claims_raw_asset"

ASSET = Asset(ASSET_NAME)

CROSSWALK_VERSION = 20200101
# note that we're using this crosswalk version because there is at least one fips code missing
# from geocorr that is used in this dataset


# connection id
FTP_CONN_ID = "ftp_delphi_default"
SEARCHPATH = [
    f"{BASE_SQL_PATH}/claims",
    f"{BASE_SQL_PATH}/common",
    f"{BASE_SQL_PATH}/common/versioning",
    f"{BASE_SQL_PATH}/common/geomap",
]


SOURCES = ["inpatient_adm", "outpatient_ov"]

# Signal names as they appear in the versioned long table (from censor_ratio_insert.sql).
VERSIONED_SIGNALS = [
    f"claims_{source}_{suffix}"
    for source in SOURCES
    for suffix in ["pct_claims_covid", "pct_claims_flu", "pct_ari_other"]
]

LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
    # "partition_values": VERSIONED_SIGNALS,
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {
    # CSV parser breaks on these two.
    "EDI_AGG_OUTPATIENT_20210915_1450CDT.csv.gz",
    "EDI_AGG_OUTPATIENT_20210916_0251CDT.csv.gz",
}
