"""module used to hold constants used by delphi_nwss_wastewater."""

import os

import pendulum
from airflow.timetables.events import EventsTimetable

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
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )
