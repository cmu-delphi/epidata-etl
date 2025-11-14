"Each run represents a backfill of the dag_id_to_replace files in the S3 bucket."

import itertools
import os
from datetime import datetime

import pendulum
import structlog
from airflow.exceptions import AirflowSkipException
from airflow.sdk import Asset, Metadata, Param, dag, task
from croniter import croniter
from dags.common.utils.helper_functions import get_s3_all_files_metadata, get_s3_latest_file_metadata

PIPELINE_ID = "dag_id_to_replace"
ASSET = "dag_id_to_replace_raw_asset"
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")
AWS_CONN_ID = "aws_default"


@dag(
    dag_id="dag_id_to_replace_asset_backfill",
    schedule=None,
    start_date=datetime(2024, 4, 17),
    catchup=False,
    tags=["indicator", "dag_id_to_replace", "backfill"],
    params={
        "start_date": Param(type="string", format="date"),
        "end_date": Param(type="string", format="date"),
        "load_all_files": Param(
            False,
            type="boolean",
            description="True if we should add every file associated with each logical date. If False then only load the latest file.",
        ),
        "patching": Param(True, type="boolean"),
    },
)
def dag_id_to_replace_backfill_dag():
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
    def list_files_per_date(target_date: str, **context):
        logger = structlog.get_logger("airflow.task")
        if context["params"]["load_all_files"]:
            all_files = get_s3_all_files_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, target_date)
            # do nothing if there aren't files for this day
            if all_files is None or len(all_files) == 0:
                raise AirflowSkipException
            logger.info("All files for date: ", target_date=target_date, all_files=all_files)
            for file_dict in all_files:
                # append whether or not this run is patching
                file_dict["patching"] = context["params"]["patching"]
                file_dict["ds_nodash"] = target_date
            return all_files
        else:
            file_dict = get_s3_latest_file_metadata(PIPELINE_ID, AWS_CONN_ID, AWS_S3_BUCKET, target_date)
            if file_dict is None or file_dict.get("filename") == "":
                raise AirflowSkipException
            file_dict["patching"] = context["params"]["patching"]
            file_dict["ds_nodash"] = target_date
            return [file_dict]

    @task(trigger_rule="none_failed_min_one_success")
    def join_files(all_files: list[list[dict]]):
        return list(itertools.chain(*all_files))

    @task(outlets=[Asset(ASSET)], map_index_template="{{ file_dict['filename'] }}")
    def create_asset_events(file_dict):
        yield Metadata(Asset(ASSET), file_dict)

    all_files = join_files(list_files_per_date.expand(target_date=calculate_dates()))
    create_asset_events.expand(file_dict=all_files)


dag_id_to_replace_backfill_dag()
