"""A collection of constants for the NHSN DAG."""

import os

from dags.delphi_nwss.utils.constants import SOCRATA_PREFIX

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
# Schedule override based on environment
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
# Name this unique to your DAG, so we can target this setting in our Astro deploys
SCHEDULE_OVERRIDE = os.getenv("ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run continuously
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or None


# Required constants, commonly used in most dags
PIPELINE_ID = "pipeline"
ASSET_NAME = f"{PIPELINE_ID}_asset"
S3_FILEPREFIX = "pull_data"

# Connection id unique to pipeline
SOURCE_CONN_ID = "source_conn_id"

################################# socrata specific constants #################################
DATASET_MAPPING = {
    "dataset_name1": "id1"
}