"""module used to hold constants used by delphi_nwss_wastewater."""

from common.utils.constants import sql_to_pd_type_dict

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
