"""module used to hold constants used by delphi_pophive."""

import os

PIPELINE_ID = "pophive"
SOCRATA_DATASET = "rdmq-nq56"
ASSET_NAME = "pophive_raw_asset"

# Github info
GITHUB_PREFIX = "pophive_cosmos"
REPO = "Ingest"
PATH = "data/epic_resp_infections/standard/weekly.csv.gz"

# connection ids
GITHUB_CONN_ID = "github_api_default"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

DATE_COLUMN_NAME = "time"

SQL_AGE_GROUPS = ["less_1_yo", "1_4_yo", "18_49_yo", "5_17_yo", "50_64_yo", "more_65_yo", "total"]

AGE_GROUPS_MAP = {
    "<1 Years": "less_1_yo",
    "1-4 Years": "1_4_yo",
    "18-49 Years": "18_49_yo",
    "5-17 Years": "5_17_yo",
    "50-64 Years": "50_64_yo",
    "65+ Years": "more_65_yo",
    "Total": "total",
}

NORMALIZED_KEY_COLUMNS = [
    DATE_COLUMN_NAME,
    "age",
    "geography",
]

SIGNAL_COLUMNS = {
    "epic_n_all_encounters_weekly": "int",
    "epic_n_covid": "int",
    "epic_n_flu": "int",
    "epic_n_rsv": "int",
    "epic_pct_rsv": "float",
    "epic_pct_flu": "float",
    "epic_pct_covid": "float",
}

# Suppressed flags can be derived from the counts, so they are not included here.
COMMON_SOURCE_COLUMNS = {
    "geography": "text",
    "age": "text",
    DATE_COLUMN_NAME: "date",
}

SIGNAL_AGE_COLUMNS = {
    "_".join((signal, suffix)): keys for signal, keys in SIGNAL_COLUMNS.items() for suffix in SQL_AGE_GROUPS
}
