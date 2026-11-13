"""module used to hold constants used by delphi_nssp."""

import os

import pendulum
from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT
from dags.common.pipeline.nowcast.model_version import NOWCAST_MODEL_VERSION
from dags.common.pipeline.nowcast.training_exclusions import GOVERNMENT_SHUTDOWN_2025

PIPELINE_ID = "nssp"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
VERSIONED_ASSET = Asset(f"{PIPELINE_ID}_versioned_asset")

SCHEDULE_OVERRIDE = os.getenv("NSSP_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NSSP_SOCRATA_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8

LONG_TABLE_NAME = "long"
# Geomapped geos carry both 'zero' and 'ave' rows; nowcasts read one row per cell.
NOWCAST_FILL_METHODS = ["source", "ave"]
# NSSP published no data from 2025-10-03 to 2025-11-19.
TRAINING_EXCLUSIONS: list[dict] = [GOVERNMENT_SHUTDOWN_2025]
NOWCAST_GEO_TYPES = ["census_division", "census_region", "hhs", "nation", "state"]
NOWCAST_SIGNALS = ["pct_ed_visits_covid", "pct_ed_visits_influenza", "pct_ed_visits_rsv"]

# AutoDelphiRF settings from the controlled NSSP experiment in
# nowcast/autodelphirf_nhsn_nssp/EXPERIMENT_SETTINGS.md: target lag 28, 365
# training days, lag terms 7 and 14, and Wed/Fri report-day groups.
# genuine_training "fallback" nowcasts horizon 0: it trains the never-reported
# lag of the placeholder for the current week. See DelphiRF::DelphiRF() and
# run_autodelphirf() in nowcast/delphi-api-nowcasters.
AUTODELPHIRF_DAILY_PARAMS = {
    "model_version": NOWCAST_MODEL_VERSION,
    "temporal_resol": "daily",
    "ref_lag": 28,
    "training_days": 365,
    "lagged_term_list": [7, 14],
    "smoothed": True,
    "weekday_groups": {"wed": ["Wed"], "fri": ["Fri"]},
    "pool_by_geo_type": True,
    "min_pool_rows": 200,
    "genuine_training": "fallback",
}
# The unpooled DelphiRF comparator of AUTODELPHIRF_DAILY_PARAMS. DelphiRF has no
# weekday_groups or pool_by_geo_type.
DELPHIRF_DAILY_PARAMS = {
    "model_version": NOWCAST_MODEL_VERSION,
    "temporal_resol": "daily",
    "ref_lag": 28,
    "training_days": 365,
    "lagged_term_list": [7, 14],
    "smoothed": True,
    "lambda": 0.1,
    "lag_pad": 0,
    "smoothed_target": True,
    "gamma": 0.1,
    "lp_solver": "glpk",
    "genuine_training": "fallback",
}

# AutoDelphiRF is the default nowcast of each signal. Influenza also runs DelphiRF.
# The params and TRAINING_EXCLUSIONS set the artifact ID, so a change starts a new artifact.
NOWCAST_CONFIGS = [
    {"model": "autodelphirf", "signal": signal, "params": AUTODELPHIRF_DAILY_PARAMS, "geo_groups": [NOWCAST_GEO_TYPES]}
    for signal in NOWCAST_SIGNALS
] + [
    {
        "model": "delphirf",
        "signal": "pct_ed_visits_influenza",
        "params": DELPHIRF_DAILY_PARAMS,
        "geo_groups": [NOWCAST_GEO_TYPES],
    },
]

# Slack notifications are skipped unless NSSP_SLACK_CHANNEL is set to a channel.
SLACK_CHANNEL = os.getenv("NSSP_SLACK_CHANNEL")

SOCRATA_PREFIX = "socrata"
DATASET_MAPPING = {SOCRATA_PREFIX: "rdmq-nq56"}

GITHUB_SCHEDULE_OVERRIDE = os.getenv("NSSP_GITHUB_ASSET_SCHEDULE", None)
GITHUB_SCHEDULE = GITHUB_SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

GITHUB_PREFIX = "github"
GITHUB_OWNER = "CDCgov"
GITHUB_REPO = "covid19-forecast-hub"
GITHUB_PATH = "auxiliary-data/nssp-raw-data"
VALID_PREFIXES = [SOCRATA_PREFIX, GITHUB_PREFIX]

DATE_COLUMN_NAME = "week_end"
GEOS = os.getenv("NSSP_GEOS", "nation,state,hhs,census_region,census_division,hrr,msa,county,hsa_nci").split(",")
EXTRACT_ONLY_GEOS = ["nation", "county", "hsa_nci"]
# Geos the source reports directly. State is not extract-only (it still goes through the
# geomapper as a passthrough) but its values are the source's own, so it is not derived.
SOURCE_GEOS = [*EXTRACT_ONLY_GEOS, "state"]

CROSSWALK_VERSION = 20251017

NSSP_SLACK_CONN_ID = "nssp_slack_conn_id"
# Slack is notified when a run finishes on this weekday, in SLACK_NOTIFY_TZ.
SLACK_NOTIFY_WEEKDAY = pendulum.WEDNESDAY
SLACK_NOTIFY_TZ = "America/New_York"
SLACK_API_CURL = (
    "curl -X 'GET' \\\n"
    "  'https://delphi.cmu.edu/epidata/v5/snapshot/?source=nssp"
    "&signal=pct_ed_visits_influenza%2Cpct_ed_visits_covid&geo_type=state&fill_method=source&limit=-1"
    "&columns=signal%2Cfill_method%2Cgeo_value%2Creference_time%2Creport_time%2Cvalue&format=csv&header=true' \\\n"
    "  -H 'accept: text/csv'"
)

LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]
LONG_TABLE_COLUMN_TYPES = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    "delphi_derived": "BOOLEAN NOT NULL",
}

RAW_KEY_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "text",
    "county": "text",
    "fips": "text",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "trend_source": "text",
    "buildnumber": "date",
}
RAW_VALUE_COLUMNS = {
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_combined": "float4",
    "percent_visits_smoothed": "float4",
    "percent_visits_smoothed_covid": "float4",
    "percent_visits_smoothed_1": "float4",
    "percent_visits_smoothed_rsv": "float4",
    "percent_visits_ari": "float4",
    # "ed_trends_ari": "text",
    # "ari_threshold_classification": "float4",
    # "covid_threshold_classification": "float4",
    # "influenza_threshold_classification": "float4",
    # "rsv_threshold_classification": "float4",
}
ALL_COLUMNS = RAW_KEY_COLUMNS | RAW_VALUE_COLUMNS


SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
    "percent_visits_ari": "pct_ed_visits_ari",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMN_TYPES,
    "primary_keys": LONG_TABLE_PRIMARY_KEYS,
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
    # "partition_values": list(SIGNALS_MAP.values()),
}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
