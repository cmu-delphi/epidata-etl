"""module used to hold constants used by delphi_pophive."""

import os

PIPELINE_ID = "pophive"
SOCRATA_DATASET = "rdmq-nq56"
ASSET_NAME = "nssp_raw_asset"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

DATE_COLUMN_NAME = "time"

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
    "geography": "varchar(54)",
    "age": "varchar(54)",
    DATE_COLUMN_NAME: "date",
    "epic_n_all_encounters_weekly": "varchar(54)",
    "epic_n_covid": "varchar(54)",
    "epic_n_flu": "varchar(54)",
    "epic_n_rsv": "varchar(54)",
    "epic_pct_rsv": "varchar(54)",
    "epic_pct_flu": "varchar(54)",
    "epic_pct_covid": "varchar(54)",
    "epic_suppressed_flag_rsv": "varchar(54)",
    "epic_suppressed_flag_flu": "varchar(54)",
    "epic_suppressed_flag_covid": "varchar(54)",
}

ALL_GITHUB_COLUMNS = COMMON_SOURCE_COLUMNS | {
    "epic_n_all_encounters_weekly": "varchar(54)",
    "epic_n_covid": "varchar(54)",
    "epic_n_flu": "varchar(54)",
    "epic_n_rsv": "varchar(54)",
    "epic_pct_rsv": "varchar(54)",
    "epic_pct_flu": "varchar(54)",
    "epic_pct_covid": "varchar(54)",
    "epic_suppressed_flag_rsv": "varchar(54)",
    "epic_suppressed_flag_flu": "varchar(54)",
    "epic_suppressed_flag_covid": "varchar(54)",
}

COMMON_SIGNALS_MAP = {
    "epic_n_all_encounters_weekly": "epic_n_all_encounters_weekly",
    "epic_n_covid": "epic_n_covid",
    "epic_n_flu": "epic_n_flu",
    "epic_n_rsv": "epic_n_rsv",
    "epic_pct_rsv": "epic_pct_rsv",
    "epic_pct_flu": "epic_pct_flu",
    "epic_pct_covid": "epic_pct_covid",
    "epic_suppressed_flag_rsv": "epic_suppressed_flag_rsv",
    "epic_suppressed_flag_flu": "epic_suppressed_flag_flu",
    "epic_suppressed_flag_covid": "epic_suppressed_flag_covid",
}
