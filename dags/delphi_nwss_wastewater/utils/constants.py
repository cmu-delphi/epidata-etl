"""module used to hold constants used by delphi_nwss_wastewater."""

from common.utils.constants import sql_to_pd_type_dict

METRIC_ALL_COLUMNS = {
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

CONCENTRATION_ALL_COLUMNS = {
    "key_plot_id": "text",
    "date": "date",
    "pcr_conc_lin": "float",
    "normalization": "varchar(54)",
}

METRIC_ALL_COLUMNS_PANDAS = {
    key: sql_to_pd_type_dict["varchar"] if "varchar" in value else sql_to_pd_type_dict[value]
    for key, value in METRIC_ALL_COLUMNS.items()
}

CONCENTRATION_ALL_COLUMNS_PANDAS = {
    key: sql_to_pd_type_dict["varchar"] if "varchar" in value else sql_to_pd_type_dict[value]
    for key, value in CONCENTRATION_ALL_COLUMNS.items()
}

SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
}
