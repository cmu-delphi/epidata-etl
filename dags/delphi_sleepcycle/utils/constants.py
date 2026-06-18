"""module used to hold constants used by delphi_sleepcycle."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX

# If True, will pull from API.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_HOURS = 24

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("SLEEP_CYCLE_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "development":
        # We generally want production and development to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "local" | _:
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = None
        # In local, we want to change the github repo


PIPELINE_ID = "sleepcycle"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
