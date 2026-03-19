"""Hospital-admissions and Doctors-visits ingestion."""

import pendulum
from airflow.sdk import Asset, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.delphi_claims.utils.claims_tasks import create_asset_event, get_relevant_file_dicts


@dag(
    dag_id=CONST.PIPELINE_ID + "_asset",
    schedule=CONST.SCHEDULE,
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
        # Try for 4 hours with 5 minute intervals.
        retries=240 // 5,
        retry_delay=pendulum.duration(minutes=5),
        retry_exponential_backoff=False,
    )(dates)
    create_asset_event.expand(file_dict=rel_file_dicts)


claims_asset()
