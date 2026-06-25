"""A collection of constants for the NHSN DAG."""

import os

from dags.common.core.constants import RUNTIME_ENVIRONMENT

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10

# Name this unique to your DAG, so we can target this setting in our Astro deploys
SCHEDULE_OVERRIDE = os.getenv("ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


# Required constants, commonly used in most dags
PIPELINE_ID = "pipeline"
ASSET_NAME = f"{PIPELINE_ID}_asset"
S3_FILEPREFIX = "pull_data"

# Connection id unique to pipeline
SOURCE_CONN_ID = "source_conn_id"

################################# socrata specific constants #################################
DATASET_MAPPING = {"dataset_name1": "id1"}
