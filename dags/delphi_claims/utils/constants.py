"""module used to hold constants used by Vendor claims data processing."""

import os

# the column types expected in storage
SOURCE_COLTYPES = {
    "servicedate": "date",
    "patcountyfips": "varchar(5)",
    "pathrrname": "varchar(40)",
    "pathrrid": "numeric",
    "patagegroup": "varchar(15)",
    "denominator": "numeric",
    "flu1": "numeric",
    "covid_like": "numeric",
    "flu_like": "numeric",
    "mixed": "numeric",
}

# data columns
DATA_COLUMNS = ["denominator", "flu1", "covid_like", "flu_like", "mixed"]

# geos, minus the already included county/fips and hrr
OTHER_GEOS = ["msa", "hhs", "state", "nation"]

CENSOR_THRESHOLD = 100
COVID_INCLUDES_UNKNOWN_END_DATE = "2021-06-01"
UNKNOWN_SIGNAL_START_DATE = "2023-01-01"
DATA_START_DATE = "2019-10-01"

# unique-ish per dag
PIPELINE_ID = "claims_data"
FTP_ROOT_DIR = "/claims/receiving"
ASSET = "claims_raw_asset"
CROSSWALK_VERSION = 20200101
# note that we're using this crosswalk version because there is at least one fips code missing
# from geocorr that is used in this dataset

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")

# connection id
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"
GCP_CONN_ID = "gcp_conn_default"
FTP_CONN_ID = "ftp_delphi_default"
ACQ_CONN_ID = "acquisition_ssh_default"
CRON_CONN_ID = "cronicle_default"
SEARCHPATH = [
    f"{BASE_SQL_PATH}/claims",
    f"{BASE_SQL_PATH}/common",
    f"{BASE_SQL_PATH}/common/versioning",
    f"{BASE_SQL_PATH}/common/geomap",
]


# output column name map
OUTPATIENT_DATA_SIGNALS = {
    "flu1": "doctor_visits_claims_flu",
    "covid_like": "doctor_visits_claims_covid",
}
INPATIENT_DATA_SIGNALS = {
    "flu1": "hospital_admissions_claims_flu",
    "covid_like": "hospital_admissions_claims_covid",
}

# key columns
KEY_COLUMNS = {
    "servicedate": "time_value",
    "patcountyfips": "fips",
    "pathrrid": "hrr",
}
# renames of key columns effectively
EXTRA_COLUMNS = {"pathrrname": "hrr_name"}

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT")
