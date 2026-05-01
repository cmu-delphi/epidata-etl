"""Hospital-admissions and Doctors-visits ingestion."""

import time

import pendulum
import structlog
from airflow.sdk import Asset, Metadata, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.delphi_claims.utils.claims_tasks import get_relevant_file_dicts


@dag(
    # preserving dag_id name to keep history together
    dag_id=f"{CONST.PIPELINE_ID}_asset",
    schedule=CONST.SCHEDULE,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    template_searchpath=CONST.SEARCHPATH,
    # this is 1 because there is a bug when assets are generated at times that are too close together, see
    # https://github.com/apache/airflow/issues/54659
    max_active_runs=1,
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.FORCE_DOWNLOAD_PARAM | GLOBAL_CONST.SKIP_ACQ_PARAM,
)
def claims_asset():
    claims_asset = Asset(CONST.ASSET_NAME)

    @task
    def data_date_range(**context):
        logger = structlog.get_logger("airflow.task")
        for key, val in context.items():
            logger.debug(f"{key}: {val}")
        return (
            context["logical_date"] - pendulum.duration(hours=22),
            context["logical_date"] + pendulum.duration(hours=2),
        )

    dates = data_date_range()
    files = get_relevant_file_dicts.override(
        # Try for 4 hours with 5 minute intervals.
        retries=240 // 5,
        retry_delay=pendulum.duration(minutes=5),
        retry_exponential_backoff=False,
    )(dates)

    @task(outlets=[claims_asset], map_index_template="{{ files['source_timestamp_key'] }}")
    def add_asset_metadata(files: dict, **context):
        time.sleep(1)
        extra = files | {"skip_acquisition": context["params"].get("skip_acquisition")}

        yield Metadata(asset=claims_asset, extra=extra)

    add_asset_metadata.expand(files=files)


claims_asset()
