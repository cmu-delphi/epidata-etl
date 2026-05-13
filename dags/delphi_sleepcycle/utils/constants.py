"""module used to hold constants used by delphi_sleepcycle."""

import os

import pendulum
from airflow.sdk import Asset, AssetAlias
from airflow.timetables.events import EventsTimetable

from dags.common.core.constants import ASSET_SUFFIX

# If True, will pull from API.
FORCE_DOWNLOAD_NEW = False
POKE_INTERVAL_IN_MIN = 10

RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("SLEEP_CYCLE_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or "@continuous"
    case "development":
        # Development, we want to run only on manual runs, so we set the schedule to a single date
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )
    case "local" | _:
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = None
        # In local, we want to change the github repo


PIPELINE_ID = "sleepcycle"
ASSET_NAME = "sleepcycle_asset"
ASSET_ALIAS = f"{PIPELINE_ID}_{ASSET_SUFFIX}"
ASSET = Asset(ASSET_NAME)
ASSET_ALIAS = AssetAlias(ASSET_ALIAS)
