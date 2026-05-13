"""module used to hold constants used by Vendor claims data processing."""

import os

from airflow.sdk import Asset, AssetAlias
from airflow.timetables.trigger import CronTriggerTimetable

from dags.common.core.constants import ASSET_SUFFIX, BASE_SQL_PATH, RUNTIME_ENVIRONMENT

SCHEDULE_OVERRIDE = os.getenv("CLAIMS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        # In the case of Claims, they have a very regular update cadence, which we know.
        # TODO: when we are no longer using acquisition, we can set this to a faster cadence of
        # mornings at 8 and evening at 20; but for now, a latency of 12 hours on this atm is not a problem
        # CronTriggerTimetable("0 8,20 * * *", timezone="UTC")
        SCHEDULE = SCHEDULE_OVERRIDE or CronTriggerTimetable(
            "0 22 * * *",  # only in the evening
            timezone="UTC",
        )
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

# the column types expected in storage
SOURCE_COLTYPES = {
    "servicedate": "date",
    "patcountyfips": "varchar(5)",
    "pathrrname": "varchar(40)",
    "pathrrid": "numeric",
    "patagegroup": "varchar(15)",
    "denominator": "numeric",
    "flu1": "numeric",
    "covid_like": "numeric",
    "flu_like": "numeric",
    "mixed": "numeric",
}

# data columns
DATA_COLUMNS = ["denominator", "flu1", "covid_like", "flu_like", "mixed"]

# geos, minus the already included county/fips and hrr
OTHER_GEOS = ["msa", "hhs", "state", "nation"]

CENSOR_THRESHOLD = 100
COVID_INCLUDES_UNKNOWN_END_DATE = "2021-06-01"
UNKNOWN_SIGNAL_START_DATE = "2022-08-01"
DATA_START_DATE = "2019-10-01"

# unique-ish per dag
PIPELINE_ID = "claims_data"
FTP_ROOT_DIR = "/claims/receiving"

# do not delete unless starting the environment from scratch
# or willing to migrate/update the airflow metadata db
ASSET_NAME = "claims_raw_asset"

ASSET = Asset(ASSET_NAME)
ASSET_ALIAS_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET_ALIAS = AssetAlias(ASSET_ALIAS_NAME)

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


# output column name map
OUTPATIENT_DATA_SIGNALS = {
    "flu1": "doctor_visits_claims_flu",
    "covid_like": "doctor_visits_claims_covid",
}
INPATIENT_DATA_SIGNALS = {
    "flu1": "hospital_admissions_claims_flu",
    "covid_like": "hospital_admissions_claims_covid",
}
# Signal names as they appear in the versioned long table (from censor_ratio_insert.sql).
VERSIONED_SIGNALS = [
    f"claims_{source}_{suffix}"
    for source in ["inpatient_adm", "outpatient_ov"]
    for suffix in ["pct_claims_covid", "pct_claims_flu", "pct_ari_other"]
]

LONG_TABLE_COLUMN_TYPES = {
    "signal": "VARCHAR(255)",
    "geo_type": "VARCHAR(255)",
    "geo_value": "VARCHAR(255)",
    "fill_method": "VARCHAR(255)",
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

# key columns
KEY_COLUMNS = {
    "servicedate": "time_value",
    "patcountyfips": "fips",
    "pathrrid": "hrr",
}
# renames of key columns effectively
EXTRA_COLUMNS = {"pathrrname": "hrr_name"}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {
    # CSV parser breaks on these two.
    "EDI_AGG_OUTPATIENT_20210915_1450CDT.csv.gz",
    "EDI_AGG_OUTPATIENT_20210916_0251CDT.csv.gz",
}
