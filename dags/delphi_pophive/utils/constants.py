"""module used to hold constants used by delphi_pophive."""

import os

PIPELINE_ID = "pophive"
SOCRATA_DATASET = "rdmq-nq56"
ASSET_NAME = "nssp_raw_asset"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

DATE_COLUMN_NAME = "week_end"

NORMALIZED_KEY_COLUMNS = [
    DATE_COLUMN_NAME,
    "geography",
    "county",
    "fips",
    "hsa",
    "hsa_counties",
    "hsa_nci_id",
    "county",
    "trend_source",
]

COMMON_SOURCE_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "varchar(54)",
    "age": "varchar(54)",
    "time": "date",
    "epic_n_all_encounters_weekly": "int",
    "epic_n_covid": "int",
    "epic_n_flu": "int",
    "epic_n_rsv": "int",
    "epic_pct_rsv": "float4",
    "epic_pct_flu": "float4",
    "epic_pct_covid": "float4",
    "epic_suppressed_flag_rsv": "int",
    "epic_suppressed_flag_flu": "int",
    "epic_suppressed_flag_covid": "int",
}
ALL_SOCRATA_COLUMNS = COMMON_SOURCE_COLUMNS | {
    "buildnumber": "date",
    "percent_visits_combined": "float4",
    "percent_visits_smoothed": "float4",
    "percent_visits_smoothed_covid": "float4",
    "percent_visits_smoothed_1": "float4",
    "percent_visits_smoothed_rsv": "float4",
}

ALL_GITHUB_COLUMNS = COMMON_SOURCE_COLUMNS | {
    "percent_visits_ari": "float4",
    "ed_trends_ari": "text",
    # "ari_threshold_classification": "float4",
    # "covid_threshold_classification": "float4",
    # "influenza_threshold_classification": "float4",
    # "rsv_threshold_classification": "float4",
}

COMMON_SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
}

SOCRATA_SIGNALS_MAP = COMMON_SIGNALS_MAP | {
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
}

GITHUB_SIGNALS_MAP = COMMON_SIGNALS_MAP | {"percent_visits_ari": "pct_ed_visits_ari"}
