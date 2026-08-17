"""Hospital-admissions and Doctors-visits ingestion."""

import pendulum
import structlog
from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.helper_functions import ensure_dag_params, throttle_asset_event
from dags.delphi_claims_data.utils.claims_tasks import get_relevant_file_dicts

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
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
        GLOBAL_CONST.QUEUE_THROTTLE_ASSETS_PARAM_KEY: Param(
            default=True,
            type="boolean",
            description=(
                "Regular-run override: claims pipeline runs take hours, so files can bunch up and "
                "ingest out of order — correct but slow (LATERAL patch path) and mislabeled is_patch. "
                "The queue's FIFO gate keeps versioning in report_ts_nominal order."
            ),
        ),
    }
)


@dag(
    # preserving dag_id name to keep history together
    dag_id=f"{CONST.PIPELINE_ID}_asset",
    schedule=CONST.SCHEDULE,
    start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
    catchup=False,
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    template_searchpath=CONST.SEARCHPATH,
    params=DAG_PARAMS,
)
def claims_asset():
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
    files = get_relevant_file_dicts(dates)

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file['source_timestamp_key'] }}",
        max_active_tis_per_dag=1,
    )
    def add_asset_metadata(file: dict, **context):
        # report_date is report_ts_nominal and it should match the date in the
        # filename.
        file["report_date"] = file["date"]
        merged_file = ensure_dag_params(file, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=[merged_file["source"]],
            queue_key=merged_file["source_timestamp_key"],
            report_ts_nominal=merged_file["date"],
        )
        yield Metadata(
            asset=CONST.ASSET,
            extra=merged_file,
        )

    add_asset_metadata.expand(file=files)


claims_asset()
