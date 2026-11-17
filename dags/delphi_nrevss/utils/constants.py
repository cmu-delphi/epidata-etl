"""module used to hold constants used by NREVSS."""

import os

from airflow.sdk import Asset
from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8
SCHEDULE_OVERRIDE = os.getenv("NREVSS_SOCRATA_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set NREVSS_SOCRATA_ASSET_SCHEDULE to override).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")

PIPELINE_ID = "nrevss"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
SOCRATA_PREFIX = "socrata"
DATASET_MAPPING = {
    "socrata": "rgnm-fkqb",
    # "socrata_archive_seuz-s2cv": "seuz-s2cv",  # Percent of Tests Positive for Viral Respiratory Pathogens, NREVSS
    # "socrata_archive_3cxc-4k8q": "3cxc-4k8q",  # % Positivity RSV NAATs by HHS Region, NREVSS
    # "socrata_archive_52kb-ccu2": "52kb-ccu2",  # Respiratory Syncytial Virus Laboratory Data, NREVSS
    # "socrata_archive_gvsb-yw6g": "gvsb-yw6g",  # % Positivity Covid NAATs by HHS Region, NREVSS
}

CSV_COLUMNS = {
    "Mmwrweek_end": "DATE",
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
    "Influenza": "flu",  # Not seen in the data so far.
}
# Each key is published as a signal (insert_signal.sql); normalize_table.sql also
# maps its '.'/'*' sentinels to NULL.
SIGNAL_COLUMNS = {
    "Tests": "tests",
    "Detections": "positive_tests",
    "Percent_pos": "pct_positive",
    "Tests_3wma": "tests_3wav",
    "Detections_5wma": "positive_tests_5wav",
    "Percent_Pos_3wma": "pct_positive_3wav",
    "positive_tests_3wav": "positive_tests_3wav",
    # Weekly estimates from the state 3wma
    "tests_est": "tests_est",
    "pct_positive_est": "pct_positive_est",
}
# Signals Delphi computes from time windows (our 3-week average and the weekly estimates
# built from it). The other signals come from the source as published.
DERIVED_SIGNALS = ["positive_tests_3wav", "tests_est", "pct_positive_est"]
# Restricted per spec (available on request), but server-side blocking isn't ready.
RESTRICTED_SIGNALS = ["tests_est"]

LONG_TABLE_PRIMARY_KEYS = {
    "signal": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
}
LONG_TABLE_COLUMNS = {
    **LONG_TABLE_PRIMARY_KEYS,
    "value": "DOUBLE PRECISION",
    "delphi_derived": "BOOLEAN NOT NULL",
}

VERSIONING_SCHEMA = {
    "column_types": LONG_TABLE_COLUMNS,
    "primary_keys": list(LONG_TABLE_PRIMARY_KEYS.keys()),
    "value_columns": ["value"],
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    "attribute_columns": ["delphi_derived"],
    "partition_values": None,
}
# Geomap crosswalk version to pin (registered by the geomap manager DAG); matches NSSP.
CROSSWALK_VERSION = 20251017
# Geos the source reports directly; every other geo is geomapped (see docs/DERIVED.md).
SOURCE_GEOS = ["nation", "hhs", "state"]
# Geos aggregated up from the state level via the geomapper.
CENSUS_GEOS = ["census_region", "census_division"]

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = {}
