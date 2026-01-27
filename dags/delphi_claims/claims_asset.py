"""Hospital-admissions and Doctors-visits ingestion."""

import os

import pendulum
from airflow.sdk import Asset, dag, task
from airflow.timetables.events import EventsTimetable
from airflow.timetables.trigger import CronTriggerTimetable

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.delphi_claims.utils.claims_tasks import create_asset_event, get_relevant_file_dicts

RETRY_DURATION_MIN = 240
RETRY_FREQUENCY_MIN = 5
NUM_RETRIES = RETRY_DURATION_MIN // RETRY_FREQUENCY_MIN
RUNTIME_ENVIRONMENT = os.getenv("RUNTIME_ENVIRONMENT", "local")
SCHEDULE_OVERRIDE = os.getenv("CLAIMS_ASSET_SCHEDULE", None)
match RUNTIME_ENVIRONMENT:
    case "production" | "staging":
        # We generally want production and staging to run either continuously or
        # at some regular schedule.
        # In the case of Claims, they have a very regular update cadence, which we know.
        # TODO: when we are no longer using acquisition, we can set this to a faster cadence of
        # mornings at 8 and evening at 20; but for now, a latency of 12 hours on this atm is not a problem
        # CronTriggerTimetable("0 8,20 * * *", timezone="UTC")
        SCHEDULE = SCHEDULE_OVERRIDE or CronTriggerTimetable(
            "0 22 * * *",  # only in the evening
            timezone="UTC",
        )
    case "development" | "local" | _:
        # In development, we want to run only on manual runs, so we set the schedule to a single date.
        # In local, just modify this variable to get the desired schedule.
        SCHEDULE = SCHEDULE_OVERRIDE or EventsTimetable(
            event_dates=[pendulum.from_format("2024-09-13T12:00:00", "YYYY-MM-DDTHH:mm:ss")]
        )


@dag(
    dag_id=CONST.PIPELINE_ID + "_asset",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=["indicator", "claims", GLOBAL_CONST.TAG_ASSET_GENERATOR],
    template_searchpath=CONST.SEARCHPATH,
    # this is 1 because there is a bug when assets are generated at times that are too close together, see
    # https://github.com/apache/airflow/issues/54659
    max_active_tasks=1,
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS,
)
def claims_asset():
    claims_asset = Asset(CONST.ASSET)

    @task
    def data_date_range(**context):
        for key, val in context.items():
            print(f"{key}: {val}")
        return (
            context["logical_date"] - pendulum.duration(hours=22),
            context["logical_date"] + pendulum.duration(hours=2),
        )

    dates = data_date_range()
    rel_file_dicts = get_relevant_file_dicts.override(
        retries=NUM_RETRIES,
        retry_delay=pendulum.duration(minutes=RETRY_FREQUENCY_MIN),
        retry_exponential_backoff=False,
    )(dates)
    create_asset_event.expand(file_dict=rel_file_dicts)


claims_asset()
