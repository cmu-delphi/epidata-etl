"Each run represents a backfill of the claims files in the *FTP* folder."

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
from dags.delphi_claims.utils.claims_tasks import create_asset_event, get_relevant_file_dicts


@dag(
    dag_id="claims_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, "claims", GLOBAL_CONST.TAG_BACKFILL, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    # this is 1 because there is a bug when assets are generated at times that are too close together, see
    # https://github.com/apache/airflow/issues/54659
    max_active_tasks=1,
    params=GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | {
        "start_date": Param(
            type="string", format="date", description="inclusive (any data released on this day is included)."
        ),
        "end_date": Param(type="string", format="date", description="exclusive (data strictly before this date)."),
        "load_all_files": Param(
            True,
            type="boolean",
            description="True if we should add every file associated with each logical date. If False then only load the latest file.",
        ),
        "patching": Param(True, type="boolean"),
    },
)
def backfill_dag():
    @task
    def data_date_range(**context):
        logger = logging.getLogger("airflow.task")
        logger.info(context["params"])

        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")
        return (start_date, end_date)

    dates = data_date_range()
    file_dicts = get_relevant_file_dicts(dates)
    create_asset_event.expand(file_dict=file_dicts)


backfill_dag()
