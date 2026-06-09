"""module used to hold constants used by delphi_nwss."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

PIPELINE_ID = "nwss"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)


# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NWSS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_DAYS = 8

DATASET_MAPPING = {
    "flu": "ymmh-divb",
    "covid": "j9g8-acpt",
    "measles": "akvg-8vrb",
    "rsv": "45cq-cw4i",
    "mpox": "xpxn-rzgz",
    "flu_h5": "mtpu-urpp",
}

PCR_TARGET_SIGNAL_MAP = {
    "fluav": "flu",
    "sars-cov-2": "covid",
    "mev_wt": "measles",
    "rsv": "rsv",
    "hmpxv": "mpox_all",
    "hmpxv clade i": "mpox_clade_i",
    "hmpxv clade ii": "mpox_clade_ii",
    "nvo": "mpox_nvo",
    "fluav a h5": "flu_h5",
}

ASSET_NAME = "nwss_raw_asset"

# data-aware constants (column names, types, and values)
# summaries from https://data.cdc.gov/Public-Health-Surveillance/CDC-Wastewater-Data-for-SARS-CoV-2/j9g8-acpt/about_data
ALL_NWSS_COLUMNS = {
    "record_id": "TEXT",  # this is their pk
    "site": "TEXT",  # unique id per plant
    "state_territory": "TEXT",  # 2 letter abbreviation
    "source": "TEXT",  # public health depts, verily/biobot, scan
    "county_fips": "TEXT",  # fips
    "counties_served": "TEXT",  # names equivalent of fips
    "population_served": "INT",  # people served by the site
    "sample_collect_date": "DATE",  # when sampled
    "sample_type": "TEXT",  # e.g. flow-weighted composite
    "sample_matrix": "TEXT",  # e.g. raw influent, settled
    "sample_location": "TEXT",  # at a plant, community scale septic
    "flow_rate": "DOUBLE PRECISION",  # measure of flow over 24hrs million gallons/day
    "concentration_method": "TEXT",  # yep
    "pasteurized": "boolean",  # was the sample heat treated?
    "pcr_type": "TEXT",  # qPRC, dPCR, ddPCR
    "extraction_method": "TEXT",  # yep
    "major_lab_method": "INT",  # summary usable to distinguish comparable groups of data; this is probably the most important variable
    "inhibition_detect": "BOOLEAN",  # whether there's interference
    "inhibition_adjust": "BOOLEAN",  # whether inhibition_detect was adjusted for
    "ntc_amplify": "BOOLEAN",  # PCR contamination
    "pcr_target": "TEXT",  # target disease; likely redundant with the source
    "pcr_gene_target_agg": "TEXT",  # the targeted genes to quantify the result
    "pcr_target_avg_conc": "DOUBLE PRECISION",  # one of the target values
    "pcr_target_units": "TEXT",  # units of the above
    "lod_sewage": "DOUBLE PRECISION",  # limit of detection, back calculated to the sewage value
    "pcr_target_avg_conc_lin": "DOUBLE PRECISION",  # concentration on a sample amount basis
    "pcr_target_flowpop_lin": "DOUBLE PRECISION",  # the above normalized by flow/population (so the units are PCR/person, not PCR/L)
    "pcr_target_mic_lin": "DOUBLE PRECISION",  # microbial normalized instead
    "hum_frac_target_mic": "TEXT",  # microbe used to estimate human fecal content
    "hum_frac_mic_conc": "DOUBLE PRECISION",  # concentration of that microbe
    "hum_frac_mic_unit": "TEXT",  # the units on the concentration
    "rec_eff_percent": "DOUBLE PRECISION",  # percent of a control target recovered after full processing
    "rec_eff_target_name": "TEXT",  # the name of the control target
    "rec_eff_spike_matrix": "TEXT",  # the matrix for the above
    "rec_eff_spike_conc": "DOUBLE PRECISION",  # the average resulting concentration
    "date_updated": "DATE",  # their as-of date
}

_RENAME_MAP = {
    "site": "geo_value",
    "source": "nwss_source",
    "sample_collect_date": "time_value",
}

_EXCLUDED_COLUMNS = {"record_id", "date_updated", "sample_id"}

SIGNAL_COLUMNS = [
    "pcr_target_mic_lin",
    "pcr_target_avg_conc_lin",
    "pcr_target_flowpop_lin",
    "pcr_target_avg_conc",
]

# Signal (long) table: one row per signal/geo/time, value only.
LONG_TABLE_PK_TYPED = {
    "pcr_target": "TEXT",
    "signal": "TEXT",
    "nwss_source": "TEXT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "sample_index": "TEXT",
}
LONG_TABLE_PK = list(LONG_TABLE_PK_TYPED.keys())
SIGNAL_LONG_TABLE_COLUMNS = LONG_TABLE_PK_TYPED | {"value": "DOUBLE PRECISION"}
SIGNAL_VALUE_COLUMNS = ["value"]

# Sample details table: one row per sample, all measurement metadata.
AUX_DATA_PK_TYPED = {
    "nwss_source": "TEXT",
    "geo_value": "TEXT",
    "time_value": "DATE",
    "sample_index": "TEXT",
    "pcr_target": "TEXT",
}
AUX_DATA_PK = list(AUX_DATA_PK_TYPED.keys())

AUX_DATA_VALUE_COLUMNS_TYPED = {
    _RENAME_MAP.get(kk, kk): vv
    for kk, vv in ALL_NWSS_COLUMNS.items()
    if kk not in _EXCLUDED_COLUMNS and kk not in SIGNAL_COLUMNS and _RENAME_MAP.get(kk, kk) not in AUX_DATA_PK_TYPED
}
AUX_DATA_COLUMNS = AUX_DATA_PK_TYPED | AUX_DATA_VALUE_COLUMNS_TYPED
AUX_DATA_VALUE_COLUMNS = list(AUX_DATA_VALUE_COLUMNS_TYPED.keys())

SIGNAL_VERSIONING_SCHEMA = {
    "column_types": SIGNAL_LONG_TABLE_COLUMNS,
    "primary_keys": LONG_TABLE_PK,
    "value_columns": SIGNAL_VALUE_COLUMNS,
    "metadata_keys": ["signal", "fill_method", "geo_type", "geo_value"],
    # Partition is disabled for now.
    "partition_values": None,
}
AUX_DATA_VERSIONING_SCHEMA = {
    "column_types": AUX_DATA_COLUMNS,
    "primary_keys": AUX_DATA_PK,
    "value_columns": AUX_DATA_VALUE_COLUMNS,
    "metadata_keys": None,
    # Partition is disabled for now.
    "partition_values": None,
}

SOCRATA_PREFIX = "socrata"

DATE_COLUMN_NAME = "sample_collect_date"

CROSSWALK_VERSION = 20251017
GEOS = {
    # "state": "state_territory", # TODO add once we figure out how to aggregate in state level
    "sewershed": "site",
    # "county": "county_fips",  # TODO add after we figure out how to deal with the geo aggregations
}
DATA_SOURCES = {"cdc_verily": "cdc", "state_territory": "state_terr", "wws": "wws", "cdc_biobot": "cdc"}

# Ignore these files during backfill. These can either be temporary or permanent
# workarounds. Try to annotate a quick reason why files are ignored.
IGNORED_FILES = set()
