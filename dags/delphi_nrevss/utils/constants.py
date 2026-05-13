"""module used to hold constants used by NREVSS."""

import os

from airflow.sdk import Asset
from dags.common.core.constants import ASSET_SUFFIX, RUNTIME_ENVIRONMENT

# How often the sensor polls for new data
POKE_INTERVAL_IN_MIN = 10
# Schedule override based on environment
SCHEDULE_OVERRIDE = os.getenv("NREVSS_SOCRATA_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or None

PIPELINE_ID = "nrevss"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
DATASET_MAPPING = {"socrata": "rgnm-fkqb"}
