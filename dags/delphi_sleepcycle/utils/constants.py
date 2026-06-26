"""module used to hold constants used by delphi_sleepcycle."""

import os

from airflow.sdk import Asset

from dags.common.core.constants import ASSET_SUFFIX

# If True, will pull from API.
POKE_INTERVAL_IN_MIN = 10
TIMEOUT_IN_HOURS = 24

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("SLEEP_CYCLE_ASSET_SCHEDULE", None)
# Continuous everywhere except local, where it's manual (set SCHEDULE_OVERRIDE to change).
SCHEDULE = SCHEDULE_OVERRIDE or (None if RUNTIME_ENVIRONMENT == "local" else "@continuous")


PIPELINE_ID = "sleepcycle"
ASSET_NAME = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
