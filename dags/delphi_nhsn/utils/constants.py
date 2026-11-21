"""A collection of constants for the NHSN DAG."""

import csv
import os
from pathlib import Path

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT
from dags.common.pipeline.nowcast.model_version import NOWCAST_MODEL_VERSION
from dags.common.pipeline.nowcast.training_exclusions import GOVERNMENT_SHUTDOWN_2025

_COLUMN_MAP_PATH = Path(__file__).parent / "column_map.csv"


def _load_column_map() -> list[tuple[str, str, str, bool]]:
    with open(_COLUMN_MAP_PATH) as fh:
        return [(row["src"], row["pg_type"], row["target"], row["rate_like"] == "True") for row in csv.DictReader(fh)]


COLUMN_MAP: list[tuple[str, str, str, bool]] = _load_column_map()

# Sensor poll interval and give-up timeout.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
SCHEDULE_OVERRIDE = os.getenv("NHSN_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NHSN_SOCRATA_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "nhsn"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

LONG_TABLE_NAME = "long"
GEOS = ["state", "hhs", "census_region", "census_division", "nation"]
EXTRACT_ONLY_GEOS = [
    "state",
    "nation",
    "hhs",
]
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
}
VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "partition_values": None,
}


MAIN_DATASET_ID: str = "ua7e-t2fy"
PRELIM_DATASET_ID: str = "mpgq-jmmr"
DATASET_ID_LOOKUP = {MAIN_DATASET_ID: "main", PRELIM_DATASET_ID: "prelim"}
REVERSE_DATASET_ID_LOOKUP = {value: key for key, value in DATASET_ID_LOOKUP.items()}
CROSSWALK_VERSION: int = 20251017


# see delphi-api-nowcasters/R/model_* for available models and params
# genuine_training "fallback" also nowcasts horizon 0; the R default TRUE does not.
_NOWCAST_BASE = {
    "model": "delphirf",
    # One nowcast pod per geo group; see make_nowcast_dag.
    "geo_groups": [["census_division", "census_region", "hhs", "nation", "state"]],
    "params": {
        "model_version": NOWCAST_MODEL_VERSION,
        "temporal_resol": "weekly",
        "ref_lag": 182,
        "lp_solver": "glpk",
        "training_days": 189,
        "lag_pad": 1,
        "smoothed_target": False,
        "lambda": 0.1,
        "gamma": 0.1,
        "genuine_training": "fallback",
    },
}

NOWCAST_SIGNALS = [
    "confirmed_admissions_covid_ew",
    "confirmed_admissions_flu_ew",
    "confirmed_admissions_rsv_ew",
]

# AutoDelphiRF (RevRoute-pooled DelphiRF). The params are the AutoDelphiRF
# diagnosis for NHSN: target lag 28, 189 training days, lag terms 7 and 14, and
# Wed/Fri report-day groups. It needs smoothed=True because the daily grid
# holds weekly totals. genuine_training "fallback" also nowcasts horizon 0,
# from lags that are never reported; with TRUE there is no horizon 0.
AUTODELPHIRF_DAILY_PARAMS = {
    "model_version": NOWCAST_MODEL_VERSION,
    "temporal_resol": "daily",
    "ref_lag": 28,
    "training_days": 189,
    "lagged_term_list": [7, 14],
    "smoothed": True,
    "weekday_groups": {"wed": ["Wed"], "fri": ["Fri"]},
    "pool_by_geo_type": True,
    "min_pool_rows": 200,
    "genuine_training": "fallback",
}
# RevRoute pools the never-reported lags, instead of one pool per lag ("single",
# the default of run_autodelphirf). It is the recommended AutoDelphiRF config.
AUTODELPHIRF_DAILY_REVROUTE_PARAMS = {**AUTODELPHIRF_DAILY_PARAMS, "unreported_pooling": "revroute"}

# ref_lag 28 is the target lag that AutoDelphiRF diagnoses for NHSN. DelphiRF runs with both target lags.
NOWCAST_CONFIGS = (
    [
        {**_NOWCAST_BASE, "params": {**_NOWCAST_BASE["params"], "ref_lag": ref_lag}, "signal": signal}
        for ref_lag in [182, 28]
        for signal in NOWCAST_SIGNALS
    ]
    + [
        {
            "model": "autodelphirf",
            "geo_groups": _NOWCAST_BASE["geo_groups"],
            "params": AUTODELPHIRF_DAILY_PARAMS,
            "signal": signal,
        }
        for signal in NOWCAST_SIGNALS
    ]
    + [
        {
            "model": "autodelphirf",
            "geo_groups": _NOWCAST_BASE["geo_groups"],
            "params": AUTODELPHIRF_DAILY_REVROUTE_PARAMS,
            "signal": signal,
            "recommended": {"default": True},
        }
        for signal in NOWCAST_SIGNALS
    ]
)

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()

# Dates excluded from nowcast training data. Each entry has start/end (inclusive ISO date strings)
# and an optional geo_type + geo_values list. Omitting geo_type/geo_values applies the exclusion
# to all geos.
TRAINING_EXCLUSIONS: list[dict] = [
    GOVERNMENT_SHUTDOWN_2025,
    {
        "reason": "Initial backfill: 4 years of data in one week",
        "start": "2024-11-20",
        "end": "2024-11-20",
        "geo_type": None,
        "geo_values": None,
    },
]
