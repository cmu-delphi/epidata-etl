"""module used to hold constants used by NREVSS."""

import os

from airflow.sdk import Asset
from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NREVSS_SOCRATA_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

PIPELINE_ID = "nrevss"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
DATASET_MAPPING = {"socrata": "rgnm-fkqb"}
SOCRATA_PREFIX = "socrata"
DATASET_MAPPING = {
    "socrata": "rgnm-fkqb",
    # "socrata_archive_seuz-s2cv": "seuz-s2cv",  # Percent of Tests Positive for Viral Respiratory Pathogens, NREVSS
    # "socrata_archive_3cxc-4k8q": "3cxc-4k8q",  # % Positivity RSV NAATs by HHS Region, NREVSS
    # "socrata_archive_52kb-ccu2": "52kb-ccu2",  # Respiratory Syncytial Virus Laboratory Data, NREVSS
    # "socrata_archive_gvsb-yw6g": "gvsb-yw6g",  # % Positivity Covid NAATs by HHS Region, NREVSS
}

# Data aware constants
CSV_COLUMNS = {
    "Mmwrweek_end": "TIMESTAMP",
    "Level": "TEXT",
    "State": "TEXT",
    "Tests": "INT",
    "Detections": "INT",
    "Percent_pos": "DOUBLE PRECISION",
    "Subtype": "TEXT",
    "Pathogen": "TEXT",
    "Posted": "TIMESTAMP",
    "Tests_3wma": "DOUBLE PRECISION",
    "Detections_5wma": "DOUBLE PRECISION",
    "Percent_Pos_3wma": "DOUBLE PRECISION",
}
DATE_COLUMN_NAME = "Mmwrweek_end"
PATHOGEN_ALIASES = {
    "Adenovirus": "adv",
    "HCOV": "hcov",
    "HMPV": "hmpv",
    "PIV": "hpiv",
    "RSV": "rsv",
    "RV/EV": "evrv",
    "SARS-COV-2": "covid",
    "Influenza": "flu",  # I'm not seeing this one in the data
}
SIGNAL_COLUMNS = {
    "Tests": "tests",
    "Detections": "positive_tests",
    "Percent_pos": "pct_positive",
    "Tests_3wma": "tests_3wav",
    "Detections_5wma": "positive_tests_5wav",  # signal so it goes through the '*.' logic during normalization
    "Percent_Pos_3wma": "pct_positive_3wav",
    "positive_tests_3wav": "positive_tests_3wav",
}

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "VARCHAR(255)",
    "time_value": "TIMESTAMP",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "value": "DOUBLE PRECISION",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}
US_CENSUS_REGIONS = {
    "NORTHEAST": ["CT", "ME", "MA", "NH", "RI", "VT", "NJ", "NY", "PA"],
    "MIDWEST": ["IL", "IN", "MI", "OH", "WI", "IA", "KS", "MN", "MO", "NE", "ND", "SD"],
    "SOUTH": ["DE", "FL", "GA", "MD", "NC", "SC", "VA", "DC", "WV", "AL", "KY", "MS", "TN", "AR", "LA", "OK", "TX"],
    "WEST": ["AZ", "CO", "ID", "MT", "NV", "NM", "UT", "WY", "AK", "CA", "HI", "OR", "WA"],
    # "TERRITORIES": ["PR", "GU", "VI", "MP", "AS"]  # Not reported?
}
SIGNAL_AGGREGATIONS = {
    "tests": "SUM",
    "positive_tests": "SUM",
    "pct_positive": "AVG",  # Should be weighted by population
    "tests_3wav": "SUM",
    "positive_tests_5wav": "SUM",
    "pct_positive_3wav": "AVG",
}
# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {}
