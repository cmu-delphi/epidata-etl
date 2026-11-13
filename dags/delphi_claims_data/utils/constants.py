"""Constants for the claims data processing."""

import os

from airflow.sdk import Asset
from airflow.timetables.trigger import CronTriggerTimetable

from dags.common.core.constants import BASE_SQL_PATH, RUNTIME_ENVIRONMENT
from dags.common.pipeline.nowcast.model_version import NOWCAST_MODEL_VERSION

SCHEDULE_OVERRIDE = os.getenv("CLAIMS_ASSET_SCHEDULE", None)
# Claims has a regular update cadence, so a daily cron beats @continuous. Local
# runs are manual unless CLAIMS_ASSET_SCHEDULE is set.
# TODO: once acquisition is gone, move to twice daily with
# CronTriggerTimetable("0 8,20 * * *", timezone="UTC"). Latency of up to a day
# is acceptable for now.
SCHEDULE = SCHEDULE_OVERRIDE or (
    None if RUNTIME_ENVIRONMENT == "local" else CronTriggerTimetable("0 22 * * *", timezone="UTC")
)
# Stagger outpatient by 30 min so the two sources don't emit asset events at the same
# time; Airflow can coalesce simultaneous events into a single run (apache/airflow#54659).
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

DATA_COLUMNS = ["denominator", "flu1", "covid_like", "flu_like", "mixed"]

# the geos natively present in the raw data: (geo_type, raw column) pairs
GEO_LEVEL_COLUMNS = [("county", "patcountyfips"), ("hrr", "pathrrid")]

# Geos the source reports directly (county and hrr are summed from raw columns, no crosswalk).
# Everything else is geomapped and so derived.
SOURCE_GEOS = [geo for geo, _ in GEO_LEVEL_COLUMNS]

# geos, minus the already included county/fips and hrr
OTHER_GEOS = ["msa", "hhs", "state", "census_region", "census_division", "nation"]

# 7-day trailing sum window used by calc_seven_day_sum. The shared smoother
# (include/sql/common/smooth_long_table.sql) trims each series' leading partial
# windows, so shrink_melted_table keeps WARMUP_DAYS beyond the versioning
# window. Every day inside the window then gets a full smoothing window, which
# makes windowed runs identical to full-history runs there.
SMOOTHING_WINDOW_DAYS = 7
WARMUP_DAYS = SMOOTHING_WINDOW_DAYS - 1

CENSOR_THRESHOLD = 100
COVID_INCLUDES_UNKNOWN_END_DATE = "2021-06-01"
UNKNOWN_SIGNAL_START_DATE = "2022-08-01"
DATA_START_DATE = "2019-10-01"

PIPELINE_ID = "claims_data"


def get_ftp_root_dir() -> str:
    """Directory on the SFTP server that holds the vendor deliveries.

    Read from the CLAIMS_DIR environment variable at task time, the same
    setting the etlkit sftp tool uses, because the path names the vendor
    and belongs to the server, not to this code.
    """
    return os.environ["CLAIMS_DIR"]


VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

_NOWCAST_BASE = {
    "model": "delphirf",
    # One nowcast pod per geo group; see make_nowcast_dag.
    "geo_groups": [["nation", "state"]],
    "params": {
        "model_version": NOWCAST_MODEL_VERSION,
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
        # "fallback" also nowcasts the lags that are never reported; the R default TRUE does not.
        "genuine_training": "fallback",
    },
}

# AutoDelphiRF with the claims DelphiRF settings. Claims is daily data, so the
# lag terms are 1 and 7 days, and there are no report-day groups.
_AUTODELPHIRF_PARAMS = {
    "model_version": NOWCAST_MODEL_VERSION,
    "temporal_resol": "daily",
    "snap_output_to_preferred_dow": False,
    "ref_lag": 60,
    "training_days": 189,
    "lagged_term_list": [1, 7],
    "smoothed": True,
    "pool_by_geo_type": True,
    "min_pool_rows": 200,
    "genuine_training": "fallback",
}


def _nowcast_configs(signals: list[str]) -> list[dict]:
    return [{**_NOWCAST_BASE, "signal": signal} for signal in signals] + [
        {**_NOWCAST_BASE, "model": "autodelphirf", "params": _AUTODELPHIRF_PARAMS, "signal": signal}
        for signal in signals
    ]


NOWCAST_CONFIGS = _nowcast_configs(
    [
        "claims_outpatient_ov_pct_claims_covid",
        "claims_outpatient_ov_pct_claims_flu",
        "claims_outpatient_ov_pct_ari_other",
    ]
)

INPATIENT_NOWCAST_CONFIGS = _nowcast_configs(
    [
        "claims_inpatient_adm_pct_claims_covid",
        "claims_inpatient_adm_pct_claims_flu",
        "claims_inpatient_adm_pct_ari_other",
    ]
)

# Do not rename unless the environment starts from scratch, or you are willing
# to migrate the Airflow metadata DB.
ASSET_NAME = "claims_raw_asset"

ASSET = Asset(ASSET_NAME)

# This crosswalk version is pinned because geocorr is missing at least one FIPS
# code that this dataset uses.
CROSSWALK_VERSION = 20200101


FTP_CONN_ID = "ftp_delphi_default"
SEARCHPATH = [
    f"{BASE_SQL_PATH}/claims",
    f"{BASE_SQL_PATH}/common",
    f"{BASE_SQL_PATH}/common/versioning",
    f"{BASE_SQL_PATH}/common/geomap",
]


SOURCES = ["inpatient_adm", "outpatient_ov"]

LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    "delphi_derived": "BOOLEAN NOT NULL",
}
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}

# Files skipped by every scan. Workarounds may be temporary or permanent, so
# note the reason for each entry.
IGNORED_FILES = {
    # CSV parser breaks on these two.
    "EDI_AGG_OUTPATIENT_20210915_1450CDT.csv.gz",
    "EDI_AGG_OUTPATIENT_20210916_0251CDT.csv.gz",
}
