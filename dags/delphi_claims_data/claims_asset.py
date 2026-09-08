"""Hospital-admissions and Doctors-visits ingestion — one asset DAG per source so each can be paused independently."""

import pendulum
import structlog
from airflow.sdk import Metadata, Param, dag, task

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_claims_data.utils.constants as CONST
from dags.common.asset.utils.helper_functions import ensure_dag_params, throttle_asset_event
from dags.delphi_claims_data.utils.claims_tasks import freshness_check, scan_ftp_files, select_new_files


def make_claims_asset(source: str, schedule=CONST.SCHEDULE):
    dag_params = (
        GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
        | GLOBAL_CONST.DAG_CONTROL_PARAMS
        | {
            "lookback_days": Param(
                default=7,
                type="integer",
                description="Scan FTP for files dated within this many days before the run. Combined with "
                "skip_already_loaded, late deliveries and missed runs self-heal without a manual backfill.",
            ),
            "skip_already_loaded": Param(
                default=True,
                type="boolean",
                description="Drop scanned files already recorded in versioning.pipeline_runs or in-flight in "
                "run_queue before emitting asset events. Turn off to force re-emission.",
            ),
            "freshness_max_age_days": Param(
                default=3,
                type="integer",
                description="freshness_check fails when a source has no FTP file newer than this many days. "
                "Must be smaller than lookback_days to be meaningful.",
            ),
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
        dag_id=f"{CONST.PIPELINE_ID}_{source}_asset",
        schedule=schedule,
        start_date=pendulum.datetime(2017, 8, 15, tz="America/New_York"),
        catchup=False,
        tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
        template_searchpath=CONST.SEARCHPATH,
        params=dag_params,
    )
    def claims_asset():
        @task
        def data_date_range(**context):
            logger = structlog.get_logger("airflow.task")
            for key, val in context.items():
                logger.debug(f"{key}: {val}")
            return (
                context["logical_date"] - pendulum.duration(days=context["params"]["lookback_days"]),
                context["logical_date"] + pendulum.duration(hours=2),
            )

        dates = data_date_range()
        scanned = scan_ftp_files(dates, source)
        freshness_check(scanned, source)
        files = select_new_files(scanned)

        @task(
            outlets=[CONST.ASSET],
            map_index_template="{{ file['source_timestamp_key'] }}",
            max_active_tis_per_dag=1,
        )
        def add_asset_metadata(file: dict, **context):
            # report_date is report_ts_nominal and it should match the date in the
            # filename.
            file["report_date"] = file["date"]
            merged_file = ensure_dag_params(file, dag_params, context)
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

    return claims_asset()


# Split from a single claims_data_asset DAG; history under that old dag_id is orphaned.
SCHEDULES = {
    "inpatient_adm": CONST.SCHEDULE,
    "outpatient_ov": CONST.SCHEDULE_STAGGERED,
}
for source in CONST.SOURCES:
    make_claims_asset(source, schedule=SCHEDULES[source])
