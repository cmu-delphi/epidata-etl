"Manage the datalake assets for SLEEP_CYCLE."

import re
from datetime import datetime

import pendulum
import structlog
from airflow.sdk import Label, Metadata, Param, PokeReturnValue, dag, task
from airflow.sdk.exceptions import AirflowFailException

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_sleepcycle.utils.constants as CONST
from dags.common.asset.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    ensure_dag_params,
    get_s3_latest_file_metadata,
    make_asset_result,
    throttle_asset_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS
    | GLOBAL_CONST.DAG_CONTROL_PARAMS
    | {
        # Overrides the global -1 default: the pull is unwindowed, so the
        # snapshot carries all of history and the pipeline has to narrow it.
        "time_window_days": Param(
            default=CONST.TIME_WINDOW_DAYS,
            type="integer",
            description=(
                "Days of history, back from the snapshot's report date, that normalize keeps and "
                "that versioning scans for previous versions. -1 processes the snapshot in full."
            ),
        )
    }
)


@dag(
    start_date=datetime(2025, 4, 1),
    dag_id=f"{CONST.PIPELINE_ID}_asset_ingestion",
    tags=[GLOBAL_CONST.TAG_REAL_INDICATOR, CONST.PIPELINE_ID, GLOBAL_CONST.TAG_ASSET_GENERATOR],
    schedule=CONST.SCHEDULE,
    max_active_runs=1,
    params=DAG_PARAMS,
    template_searchpath=[
        f"{GLOBAL_CONST.BASE_SQL_PATH}/sleepcycle",
        f"{GLOBAL_CONST.BASE_SQL_PATH}/common",
    ],
)
def sleep_cycle_asset():
    @task.branch
    def branch_on_run_type(**context):
        if re.search("manual", context["run_id"]):
            latest_file = get_s3_latest_file_metadata(
                GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID
            )
            if context["params"].get("force_download_new") or not latest_file:
                result = make_asset_result(CONST.PIPELINE_ID, CONST.PIPELINE_ID)
                context["ti"].xcom_push(key="filename", value=result["filename"])
                # If manual and there's no data file in S3, pull from API.
                return "pull_sleepcycle_from_api"
            else:
                # If manual and there's a data file in S3, add metadata to asset.
                context["ti"].xcom_push(key="filename", value=latest_file.filename)
                return "add_asset_metadata"

        # If scheduled, generate possible filename and use the sensor to wait for updates.
        elif re.search("scheduled", context["run_id"]):
            return "check_for_updates"
        # when
        elif re.search("backfill", context["run_id"]):
            raise AirflowFailException(f"Backfill should be run with {CONST.PIPELINE_ID}_backfill_asset")

    @task.sensor(
        poke_interval=CONST.POKE_INTERVAL_IN_MIN * 60,
        timeout=CONST.TIMEOUT_IN_HOURS * 60 * 60,
        mode="reschedule",
    )
    def check_for_updates(**context):
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

        logger = structlog.get_logger("airflow.task")
        now = pendulum.now(tz="UTC")
        latest_s3_file = get_s3_latest_file_metadata(
            GLOBAL_CONST.AWS_CONN_ID, GLOBAL_CONST.AWS_S3_BUCKET, CONST.PIPELINE_ID, file_suffix=".csv.gz"
        )
        if not latest_s3_file:
            logger.info("No S3 files found in archive. Assuming API is updated.")
            return PokeReturnValue(is_done=True)

        bq_hook = BigQueryHook(gcp_conn_id=GLOBAL_CONST.GCP_CONN_ID, use_legacy_sql=False)
        dataset = bq_hook.get_dataset(dataset_id=CONST.BIGQUERY_DATASET, project_id=CONST.BIGQUERY_PROJECT)
        table_ref = dataset.table(CONST.FRESHNESS_TABLE)
        client = bq_hook.get_client()
        table = client.get_table(table_ref)

        last_modified = pendulum.instance(table.modified)
        logger.info("Dataset last modified timestamp: ", last_modified=last_modified, tz="UTC")
        logger.info("Current time timestamp: ", now=now, tz="UTC")
        if last_modified > latest_s3_file.delphi_ts:
            # Sometimes, perhaps when the table is being updated, a pull can
            # raise AirflowFailException("Skipping task because query returned
            # no rows") and hard-fail the run. Confirm the pull table is
            # non-empty first; if not, reschedule and wait.
            pull_table = "sleeplabels.cmu_delphi.county_daily"
            if client.query(f"SELECT 1 FROM `{pull_table}` LIMIT 1").result().total_rows == 0:
                logger.info("Freshness advanced but pull table has no rows yet; rescheduling.")
                return PokeReturnValue(is_done=False)
            result = make_asset_result(CONST.PIPELINE_ID, CONST.PIPELINE_ID)
            context["ti"].xcom_push(key="filename", value=result["filename"])
            return PokeReturnValue(is_done=True)
        else:
            return PokeReturnValue(is_done=False)

    pull_sleepcycle_from_api = BigQueryToS3Operator(
        task_id="pull_sleepcycle_from_api",
        aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
        gcp_conn_id=GLOBAL_CONST.GCP_CONN_ID,
        bigquery_sql="pull_from_bigquery.sql",
        # Full-table pull, unwindowed: the S3 archive is the complete source of
        # truth that backfills replay. The pipeline narrows to a window.
        params={"table": f"{CONST.BIGQUERY_PROJECT}.{CONST.BIGQUERY_DATASET}.{CONST.DATA_TABLE}"},
        s3_bucket=GLOBAL_CONST.AWS_S3_BUCKET,
        s3_key="{{ ti.xcom_pull(task_ids='branch_on_run_type', key='filename') or ti.xcom_pull(task_ids='check_for_updates', key='filename') }}",
        trigger_rule="none_failed_min_one_success",
        retries=10,
        retry_delay=pendulum.duration(seconds=10),
        retry_exponential_backoff=True,
        max_retry_delay=pendulum.duration(minutes=5),
    )

    @task(
        outlets=[CONST.ASSET],
        trigger_rule="none_failed_min_one_success",
    )
    def add_asset_metadata(**context):
        filename = context["ti"].xcom_pull(task_ids="branch_on_run_type", key="filename") or context["ti"].xcom_pull(
            task_ids="check_for_updates", key="filename"
        )
        file_dict = S3FileMetadata.from_s3_filename(filename).__dict__
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            sources=["main"],  # Must match the pipeline's version_table_name.
            queue_key=merged_file["filename"],
            # Full file timestamp, not source_date: same-date files must have
            # distinct values for the FIFO gate's strict < comparison.
            report_ts_nominal=merged_file["delphi_ts"],
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    run_type = branch_on_run_type()
    is_source_updated = check_for_updates()
    asset_metadata = add_asset_metadata()

    # Scheduled run, try to pull from API and load to S3.
    run_type >> Label("scheduled") >> is_source_updated >> pull_sleepcycle_from_api >> asset_metadata
    # Manual run, pull from API and upload to S3.
    run_type >> Label("manual, pull from api") >> pull_sleepcycle_from_api >> asset_metadata
    # Manual run, but data is already in S3.
    run_type >> Label("manual, data in s3") >> asset_metadata


sleep_cycle_asset()


if __name__ == "__main__":
    sleep_cycle_asset().test()
