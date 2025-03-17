type_dict = {
    'int4': 'int64',
    'float8': 'float64',
    'float': 'float64',
    'text': 'str',
    'varchar': 'str',
    'varchar(54)': 'str',
    'boolean': 'bool',
    'timestamp': 'datetime64[ns]',
    'date': 'datetime64[ns]',
    'uuid': 'object',
    'numeric': 'float64',
    'json': 'object'
}


METRIC_ALL_COLUMNS = {
    "wwtp_jurisdiction":"varchar(54)",
    "wwtp_id": "varchar(54)",
    "reporting_jurisdiction": "varchar(54)",
    "sample_location": "varchar(54)",
    "sample_location_specify": "varchar(54)",
    "key_plot_id": "text",
    "county_names": "text",
    "county_fips":"varchar(54)",
    "population_served": "int4",
    "date_start": 'date',
    "date_end": 'date',
    "ptc_15d": "float",
    "detect_prop_15d": "float",
    "percentile": "float",
    "sampling_prior": "varchar(54)",
    "first_sample_date": "date"
}

CONCENTRATION_ALL_COLUMNS = {
    "key_plot_id": "text",
    "date": "date",
    "pcr_conc_lin": "float",
    "normalization" : "varchar(54)",
}

ALL_COLUMNS_PANDAS = {
    key : type_dict[value] for key, value in METRIC_ALL_COLUMNS.items()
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