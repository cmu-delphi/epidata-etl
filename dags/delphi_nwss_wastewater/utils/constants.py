"""module used to hold constants used by delphi_nwss_wastewater."""

import os
from collections import defaultdict

import dags.common.utils.constants as GLOBAL_CONST

METRIC_ALL_SOCRATA_COLUMNS = {
    "wwtp_jurisdiction": "varchar(54)",
    "wwtp_id": "varchar(54)",
    "reporting_jurisdiction": "varchar(54)",
    "sample_location": "varchar(54)",
    "sample_location_specify": "varchar(54)",
    "key_plot_id": "text",
    "county_names": "text",
    "county_fips": "varchar(54)",
    "population_served": "int4",
    "date_start": "date",
    "date_end": "date",
    "ptc_15d": "float",
    "detect_prop_15d": "float",
    "percentile": "float",
    "sampling_prior": "varchar(54)",
    "first_sample_date": "date",
}

CONCENTRATION_ALL_SOCRATA_COLUMNS = {
    "key_plot_id": "text",
    "date": "date",
    "pcr_conc_lin": "float",
    "normalization": "varchar(54)",
}

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        SCHEDULE_DICT = defaultdict(lambda: "0 0 * * 5")
    case "development":
        SCHEDULE_DICT = GLOBAL_CONST.DEVELOPMENT_SCHEDULE_DICT
    case "local" | _:
        SCHEDULE_DICT = defaultdict(lambda: GLOBAL_CONST.DEFAULT_LOCAL_SCHEDULE)
