"""A collection of constants for the NHSN DAG."""

import os

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"
ASSET_NAME = "nhsn_raw_asset"

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 60
# Schedule override based on environment
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("NHSN_SOCRATA_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run continuously
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or None


LONG_TABLE_NAME = "long"
# TODO: this is probably a testing subset
GEOS = ["state", "hhs", "nation"]
EXTRACT_ONLY_GEOS = [
    "state",
    "nation",
    "hhs",
]
LONG_TABLE_PRIMARY_KEYS = ["signal", "geo_type", "geo_value", "fill_method", "time_value"]

# connection ids
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET", "localdev")
PG_CONN_ID = "postgres_default"
AWS_CONN_ID = "aws_default"

# dataset identifiers
PIPELINE_ID = "nhsn"
MAIN_DATASET_ID: str = "ua7e-t2fy"
PRELIM_DATASET_ID: str = "mpgq-jmmr"
DATASET_ID_LOOKUP = {MAIN_DATASET_ID: "main", PRELIM_DATASET_ID: "prelim"}
REVERSE_DATASET_ID_LOOKUP = {value: key for key, value in DATASET_ID_LOOKUP.items()}
CROSSWALK_VERSION: int = 20251017

# Source column name, target Postgres type, and target column name
SCHEMA_MAP = [
    ("weekendingdate", "DATE", "time_value"),
    ("jurisdiction", "TEXT", "geo_value"),
    ("totalconfc19newadm", "DOUBLE PRECISION", "confirmed_admissions_covid_ew"),
    ("totalconfflunewadm", "DOUBLE PRECISION", "confirmed_admissions_flu_ew"),
    ("totalconfrsvnewadm", "DOUBLE PRECISION", "confirmed_admissions_rsv_ew"),
    ("totalconfc19newadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_covid_ew"),
    ("totalconfflunewadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_flu_ew"),
    ("totalconfrsvnewadmhosprep", "DOUBLE PRECISION", "hosprep_confirmed_admissions_rsv_ew"),
    ("numinptbeds", "DOUBLE PRECISION", "inpatient_beds_ew"),
    ("numinptbedsocc ", "DOUBLE PRECISION", "inpatient_beds_occupied_pct_ew"),
]
