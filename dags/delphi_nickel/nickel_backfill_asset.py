"Each run represents a backfill of the nickel files in the S3 bucket."

from datetime import datetime
from itertools import chain
from typing import Dict, List

import pendulum
import structlog
from airflow.sdk import Metadata, dag, task
from airflow.sdk.exceptions import AirflowSkipException
from croniter import croniter

import dags.common.core.constants as GLOBAL_CONST
import dags.delphi_nickel.utils.constants as CONST
from dags.common.asset.utils.helper_functions import (
    apply_backfill_order_flags,
    ensure_dag_params,
    get_s3_all_files_metadata,
    get_s3_latest_file_metadata,
    throttle_asset_event,
)

DAG_PARAMS = (
    GLOBAL_CONST.VERSIONING_DAG_RUN_PARAMS | GLOBAL_CONST.DAG_CONTROL_PARAMS | GLOBAL_CONST.BACKFILL_DAG_RUN_PARAMS
)


@dag(
    dag_id="nickel_asset_backfill",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator", "nickel", "backfill"],
    params=DAG_PARAMS,
)
def nickel_backfill_dag():
    @task
    def calculate_dates(**context):
        logger = structlog.get_logger("airflow.task")
        logger.info("Context params: ", params=context["params"])

        start_date = pendulum.parse(context["params"]["start_date"])
        end_date = pendulum.parse(context["params"]["end_date"])
        dates = []

        schedule = croniter("0 0 * * *", start_date)
        current_date = start_date
        while current_date <= end_date:
            current_date = schedule.get_next(datetime)
            dates.append(str(current_date).split(" ")[0].replace("-", ""))

        return dates

    @task(map_index_template="{{ target_date }}")
    def list_files_per_date(target_date: str, **context) -> List[Dict]:
        logger = structlog.get_logger("airflow.task")
        if context["params"]["load_all_files"]:
            all_files = get_s3_all_files_metadata(
                pipeline_id=CONST.PIPELINE_ID,
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                bucket_name=GLOBAL_CONST.AWS_S3_BUCKET,
                date_to_check=target_date,
            )
            if len(all_files) == 0:
                raise AirflowSkipException
            logger.info("All files for date: ", target_date=target_date, all_files=all_files)
            return [file.__dict__ for file in all_files]
        else:
            latest_file = get_s3_latest_file_metadata(
                pipeline_id=CONST.PIPELINE_ID,
                aws_conn_id=GLOBAL_CONST.AWS_CONN_ID,
                bucket_name=GLOBAL_CONST.AWS_S3_BUCKET,
                date_to_check=target_date,
            )
            if not latest_file:
                raise AirflowSkipException
            return [latest_file.__dict__]

    @task(trigger_rule="none_failed_min_one_success")
    def join_files(all_files: list[list[dict]], **context):
        result = sorted(chain(*all_files), key=lambda f: (f["source_date"], str(f["delphi_ts"])))
        apply_backfill_order_flags(result, context)
        return result

    @task(
        outlets=[CONST.ASSET],
        map_index_template="{{ file_dict.filename }}",
        max_active_tis_per_dag=1,
        trigger_rule="all_done",
    )
    def create_asset_events(file_dict, **context):
        file_dict["init_versioning_with_indices"] = False
        merged_file = ensure_dag_params(file_dict, DAG_PARAMS, context)
        throttle_asset_event(
            context,
            dag_id=CONST.PIPELINE_ID,
            # One queue: one file source, one versioning table.
            sources=["main"],
            queue_key=merged_file["filename"],
            report_ts_nominal=pendulum.from_format(merged_file["source_date"], "YYYYMMDD"),
        )
        yield Metadata(asset=CONST.ASSET, extra=merged_file)

    all_files = join_files(list_files_per_date.expand(target_date=calculate_dates()))
    # Emits in map_index (list) order, so the list must be sorted; see docs/BACKFILL_ORDERING.md.
    create_asset_events.expand(file_dict=all_files)


nickel_backfill_dag()
