"Each run represents a backfill of the claims files in the *FTP* folder."

import logging
from datetime import datetime

import pendulum
from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.helper_functions import ensure_dag_params, throttle_asset_event
from dags.delphi_claims_data.utils.claims_tasks import get_relevant_file_dicts

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
    | {
        "time_window_days": Param(
            default=365,
            type="integer",
            description="Restricts versioning's previous-version scan to this many days before the report date. -1 means scan all data.",
        ),
        "monthly_snapshots": Param(
            True,
            type="boolean",
            description="When True, only the first data drop of each calendar month skips time windowing (time_window_days=-1); subsequent drops in the same month use a 365-day window.",
        ),
        "source_filter": Param(
            default="both",
            type="string",
            enum=["both", "inpatient_adm", "outpatient_ov"],
            description="Only include files matching this source type. 'both' means include both inpatient and outpatient files.",
        ),
        "skip_already_loaded": Param(
            default=False,
            type="boolean",
            description="Opt-in dedupe: drop files already recorded in versioning.pipeline_runs or in-flight in "
            "run_queue, so the backfill date range doesn't need exact edges. Leave off after "
            "drop_versioning_tables — the stale ledger would suppress the re-ingest.",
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
    @task
    def data_date_range(**context):
        logger = logging.getLogger("airflow.task")
        logger.info(context["params"])

        start_date = pendulum.from_format(context["params"]["start_date"], "YYYY-MM-DD")
        end_date = pendulum.from_format(context["params"]["end_date"], "YYYY-MM-DD")
        return (start_date, end_date)

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict['source_timestamp_key'] }}",
        max_active_tis_per_dag=1,
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        # report_date is report_ts_nominal and it should match the date in the
        # filename.
        file_dict["report_date"] = file_dict["date"]
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=[
                merged_file["source"]
            ],  # Two queues for Claims, since inpatient and outpatient go to different versioning tables.
            queue_key=merged_file["source_timestamp_key"],
            report_ts_nominal=merged_file["date"],
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    dates = data_date_range()
    file_dicts = get_relevant_file_dicts(dates)
    # Due to luck, the Assets will be generated in the order of the input list,
    # but Airflow doesn't guarantee this. It might change in the future. I don't
    # know a way to future proof this. We'll just have to hope that doesn't
    # happen.
    create_asset_events.expand(file_dict=file_dicts)


backfill_dag()
