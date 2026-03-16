"""module used to hold constants used by delphi_nwss."""

import os

import pendulum
from airflow.timetables.events import EventsTimetable
from airflow.models import Variable

PIPELINE_ID = "nwss"
DATASET_MAPPING = {
    "flu": "ymmh-divb",
    "covid": "j9g8-acpt",
    "measle": "akvg-8vrb",
    "rsv": "45cq-cw4i",
    "mpox": "xpxn-rzgz",
    "flu_h5": "mtpu-urpp",
}

ASSET_NAME = "nwss_raw_asset"

POKE_INTERVAL_IN_MIN = 60
# Schedule override based on environment
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("NWSS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "0 0 * * 5"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2026-02-03T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )

# data-aware constants (column names, types, and values)
ALL_NWSS_COLUMNS = {
    "record_id": "text",
    "site": "text",
    "state_territory": "text",
    "source": "text",
    "county_fips": "text",
    "counties_served": "text",
    "population_served": "int",
    "sample_id": "text",
    "sample_collect_date": "date",
    "sample_type": "text",
    "sample_matrix": "text",
    "sample_location": "text",
    "flow_rate": "float",
    "concentration_method": "text",
    "pasteurized": "text",
    "pcr_type": "text",
    "extraction_method": "text",
    "major_lab_method": "int",
    "inhibition_detect": "text",
    "inhibition_adjust": "text",
    "ntc_amplify": "text",
    "pcr_target": "text",
    "pcr_gene_target_agg": "text",
    "pcr_target_avg_conc": "float",
    "pcr_target_units": "text",
    "lod_sewage": "float",
    "pcr_target_avg_conc_lin": "float",
    "pcr_target_flowpop_lin": "float",
    "pcr_target_mic_lin": "float",
    "hum_frac_target_mic": "text",
    "hum_frac_mic_conc": "float",
    "hum_frac_mic_unit": "text",
    "rec_eff_percent": "float",
    "rec_eff_target_name": "text",
    "rec_eff_spike_matrix": "text",
    "rec_eff_spike_conc": "float",
    "date_updated": "date",
}

LONG_TABLE_COLUMNS = {
    "signal": "TEXT",
    "source": "TEXT",
    "major_lab_method": "INT",
    "geo_type": "TEXT",
    "geo_value": "TEXT",
    "fill_method": "TEXT",
    "time_value": "DATE",
    "value": "DOUBLE PRECISION",
    "pcr_target_units": "TEXT",
}

DATE_COLUMN_NAME = "sample_collect_date"
LONG_TABLE_PK = [
    "signal",
    "source",
    "geo_type",
    "geo_value",
    "fill_method",
    "time_value",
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
    "major_lab_method",
    "pcr_target_units",
]
VERSIONING_PK = [x for x in LONG_TABLE_PK if x not in VERSIONING_VALUE_COLUMNS]

CROSSWALK_VERSION = 20251017
GEOS = {
    # "state": "state_territory", # TODO add once we figure out how to aggregate in state level
    "sewershed": "site",
    # "county": "county_fips",  # TODO add after we figure out how to deal with the geo aggregations
}
DATA_SOURCES = {"cdc_verily": "cdc", "state_territory": "state_terr", "wws": "wws", "cdc_biobot": "cdc"}

# If "day", then the second report in a day will be treated as a patch. If
# "week", then the second report in a week will be treated as a patch. If
# "hour", then the second report in an hour will be treated as a patch. And so
# on.
DAG_REPORT_CADENCE = "day"
