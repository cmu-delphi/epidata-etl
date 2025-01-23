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


ALL_COLUMNS = {
    "week_end": "date",
    "geography": "varchar(54)",
    "county": "varchar(54)",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "fips": "varchar(54)",
    "trend_source": "text",
    "buildnumber": "text",
    "percent_visits_combined": "float",
    "percent_visits_covid": "float",
    "percent_visits_influenza": "float",
    "percent_visits_rsv": "float",
    "percent_visits_smoothed": "float",
    "percent_visits_smoothed_covid": "float",
    "percent_visits_smoothed_1": "float",
    "percent_visits_smoothed_rsv": "float"
}

ALL_COLUMNS_PANDAS = {
    key : type_dict[value] for key, value in ALL_COLUMNS.items()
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