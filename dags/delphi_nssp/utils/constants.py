"""module used to hold constants used by delphi_nssp."""

from dags.common.utils.constants import sql_to_pandas_type_dict

DATE_COLUMN_NAME = "week_end"

ALL_SOCRATA_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "varchar(54)",
    "county": "varchar(54)",
    "fips": "varchar(54)",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "county": "varchar(54)",
    "trend_source": "text",
    "buildnumber": "text",
    "percent_visits_combined": "float4",
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_smoothed": "float4",
    "percent_visits_smoothed_covid": "float4",
    "percent_visits_smoothed_1": "float4",
    "percent_visits_smoothed_rsv": "float4",
}

ALL_SOCRATA_COLUMNS_PANDAS = {
    key: sql_to_pandas_type_dict["varchar"] if "varchar" in value else sql_to_pandas_type_dict[value]
    for key, value in ALL_SOCRATA_COLUMNS.items()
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
