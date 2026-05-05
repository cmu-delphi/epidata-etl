"Each run represents a backfill of the claims files in the *FTP* folder."

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Asset, Metadata, Param, dag, task

import dags.common.utils.constants as GLOBAL_CONST
import dags.delphi_claims.utils.constants as CONST
from dags.common.utils.helper_functions import ensure_dag_params, throttle_backfill_asset_events
from dags.delphi_claims.utils.claims_tasks import get_relevant_file_dicts

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        "start_date": Param(
            type="string", format="date", description="inclusive (any data released on this day is included)."
        ),
        "end_date": Param(type="string", format="date", description="exclusive (data strictly before this date)."),
        "source_filter": Param(
            default="both",
            type="string",
            enum=["both", "inpatient_adm", "outpatient_ov"],
            description="Only include files matching this source type. 'both' means include both inpatient and outpatient files.",
        ),
        "delay_assets": Param(
            60 * 60,
            type="integer",
            description=(
                "Seconds to sleep between asset events. Only active when queue_throttle_assets=False."
                "Default tuned to ~1 hr per legacy Acquisition run. "
                "Set queue_throttle_assets=False and keep this at 3600 when running against a deployment "
                "that includes legacy Acquisition; leave queue_throttle_assets=True otherwise."
            ),
        ),
    }
)


@dag(
    dag_id=f"{CONST.PIPELINE_ID}_backfill_asset",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=[
        GLOBAL_CONST.TAG_REAL_INDICATOR,
        CONST.PIPELINE_ID,
        GLOBAL_CONST.TAG_BACKFILL,
        GLOBAL_CONST.TAG_ASSET_GENERATOR,
    ],
    max_active_runs=1,
    params=DAG_PARAMS,
)
def backfill_dag():
    claims_asset = Asset(CONST.ASSET_NAME)

    @task
    def data_date_range(**context):
        logger = logging.getLogger("airflow.task")
        logger.info(context["params"])

        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")
        return (start_date, end_date)

    @task(
        outlets=[claims_asset],
        map_index_template="{{ file_dict['source_timestamp_key'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["is_backfill"] = True
        # report_date is report_ts_nominal and it should match the date in the
        # filename.
        file_dict["report_date"] = file_dict["date"]
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_backfill_asset_events(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=[
                merged_file["source"]
            ],  # Two queues for Claims, since inpatient and outpatient go to different versioning tables.
            queue_key=merged_file["source_timestamp_key"],
            report_ts_nominal=merged_file["date"],
        )
        yield Metadata(asset=claims_asset, extra=merged_file)

    dates = data_date_range()
    file_dicts = get_relevant_file_dicts(dates)
    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=file_dicts)


backfill_dag()
