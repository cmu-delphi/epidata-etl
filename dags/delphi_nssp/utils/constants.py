"""module used to hold constants used by delphi_nssp."""

import os

PIPELINE_ID = "nssp"
SOCRATA_ID = "rdmq-nq56"
ASSET_NAME = "nssp_raw_asset"

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
GITHUB_CONN_ID = "github_api_default"

# Github endpoint variables
OWNER = "CDCgov"
REPO = "covid19-forecast-hub"
PATH = "auxiliary-data/nssp-raw-data"

LONG_TABLE_NAME = "long"

SOCRATA_PREFIX = "socrata"
GITHUB_PREFIX = "github"
VALID_PREFIXES = [SOCRATA_PREFIX, GITHUB_PREFIX]

# data-aware constants (column names, types, and values)
DATE_COLUMN_NAME = "week_end"
GEOS = os.getenv("NSSP_GEOS", "nation,state,hhs,hrr,msa,county,hsa_nci").split(",")
EXTRACT_ONLY_GEOS = ["nation", "county", "hsa_nci"]

RAW_KEY_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "text",
    "county": "text",
    "fips": "text",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "county": "text",
    "trend_source": "text",
    "buildnumber": "date",
}
RAW_VALUE_COLUMNS = {
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_combined": "float4",
    "percent_visits_smoothed": "float4",
    "percent_visits_smoothed_covid": "float4",
    "percent_visits_smoothed_1": "float4",
    "percent_visits_smoothed_rsv": "float4",
    "percent_visits_ari": "float4",
    # "ed_trends_ari": "text",
    # "ari_threshold_classification": "float4",
    # "covid_threshold_classification": "float4",
    # "influenza_threshold_classification": "float4",
    # "rsv_threshold_classification": "float4",
}
ALL_COLUMNS = RAW_KEY_COLUMNS | RAW_VALUE_COLUMNS


SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_combined": "pct_ed_visits_combined",
    "percent_visits_smoothed_covid": "smoothed_pct_ed_visits_covid",
    "percent_visits_smoothed_1": "smoothed_pct_ed_visits_influenza",
    "percent_visits_smoothed_rsv": "smoothed_pct_ed_visits_rsv",
    "percent_visits_smoothed": "smoothed_pct_ed_visits_combined",
    "percent_visits_ari": "pct_ed_visits_ari",
}

# github has it's own definitions for right now until it gets turned into an asset
ALL_GITHUB_COLUMNS = {
    DATE_COLUMN_NAME: "date",
    "geography": "text",
    "county": "text",
    "fips": "text",
    "ed_trends_covid": "text",
    "ed_trends_influenza": "text",
    "ed_trends_rsv": "text",
    "hsa": "text",
    "hsa_counties": "text",
    "hsa_nci_id": "text",
    "county": "text",
    "trend_source": "text",
    "percent_visits_covid": "float4",
    "percent_visits_influenza": "float4",
    "percent_visits_rsv": "float4",
    "percent_visits_ari": "float4",
    "ed_trends_ari": "text",
}
GITHUB_SIGNALS_MAP = {
    "percent_visits_covid": "pct_ed_visits_covid",
    "percent_visits_influenza": "pct_ed_visits_influenza",
    "percent_visits_rsv": "pct_ed_visits_rsv",
    "percent_visits_ari": "pct_ed_visits_ari",
}
