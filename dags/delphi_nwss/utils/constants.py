"""module used to hold constants used by delphi_nwss."""

import os

POKE_INTERVAL_IN_MIN = 10
# Schedule override based on environment
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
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

PIPELINE_ID = "nwss"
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
    "record_id": "text",  # this is their pk
    "site": "text",  # unique id per plant
    "state_territory": "text",  # 2 letter abbreviation
    "source": "text",  # public health depts, verily/biobot, scan
    "county_fips": "text",  # fips
    "counties_served": "text",  # names equivalent of fips
    "population_served": "int",  # people served by the site
    "sample_collect_date": "date",  # when sampled
    "sample_type": "text",  # e.g. flow-weighted composite
    "sample_matrix": "text",  # e.g. raw influent, settled
    "sample_location": "text",  # at a plant, community scale septic
    "flow_rate": "float",  # measure of flow over 24hrs million gallons/day
    "concentration_method": "text",  # yep
    "pasteurized": "boolean",  # was the sample heat treated?
    "pcr_type": "text",  # qPRC, dPCR, ddPCR
    "extraction_method": "text",  # yep
    "major_lab_method": "int",  # summary usable to distinguish comparable groups of data; this is probably the most important variable
    "inhibition_detect": "text",  # boolean for whether there's interference
    "inhibition_adjust": "text",  # whether inhibition_detect was adjusted for
    "ntc_amplify": "text",  # boolean for PCR contamination
    "pcr_target": "text",  # target disease; likely redundant with the source
    "pcr_gene_target_agg": "text",  # the targeted genes to quantify the result
    "pcr_target_avg_conc": "float",  # one of the target values
    "pcr_target_units": "text",  # units of the above
    "lod_sewage": "float",  # limit of detection, back calculated to the sewage value
    "pcr_target_avg_conc_lin": "float",  # concentration on a sample amount basis
    "pcr_target_flowpop_lin": "float",  # the above normalized by flow/population (so the units are PCR/person, not PCR/L)
    "pcr_target_mic_lin": "float",  # microbial normalized instead
    "hum_frac_target_mic": "text",  # microbe used to estimate human fecal content
    "hum_frac_mic_conc": "float",  # concentration of that microbe
    "hum_frac_mic_unit": "text",  # the units on the concentration
    "rec_eff_percent": "float",  # percent of a control target recovered after full processing
    "rec_eff_target_name": "text",  # the name of the control target
    "rec_eff_spike_matrix": "text",  # the matrix for the above
    "rec_eff_spike_conc": "float",  # the average resulting concentration
    "date_updated": "date",  # their as-of date
}

LONG_TABLE_COLUMNS = {
    "signal": "TEXT",
    "nwss_source": "TEXT",
    "major_lab_method": "INT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "pcr_target_units": "TEXT",
    "sample_index": "BIGINT",
    "value": "DOUBLE PRECISION",
}

SOCRATA_PREFIX = "socrata"

# data-aware constants (column names, types, and values)
DATE_COLUMN_NAME = "sample_collect_date"
LONG_TABLE_PK = [
    "signal",
    "nwss_source",
    "geo_type",
    "geo_value",
    "fill_method",
    "time_value",
    "sample_index",
]
SIGNAL_COLUMNS = [
    "pcr_target_mic_lin",
    "pcr_target_avg_conc_lin",
    "pcr_target_flowpop_lin",
    # "pcr_gene_target_agg": "TEXT",
    "pcr_target_avg_conc",
]
VERSIONING_VALUE_COLUMNS = [
    "value",
    "pcr_target_units",
    "major_lab_method",
]
VERSIONING_PK = [x for x in LONG_TABLE_PK if x not in VERSIONING_VALUE_COLUMNS]

CROSSWALK_VERSION = 20251017
GEOS = {
    # "state": "state_territory", # TODO add once we figure out how to aggregate in state level
    "sewershed": "site",
    # "county": "county_fips",  # TODO add after we figure out how to deal with the geo aggregations
}
DATA_SOURCES = {"cdc_verily": "cdc", "state_territory": "state_terr", "wws": "wws", "cdc_biobot": "cdc"}
