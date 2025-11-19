"""module for commonly used functions"""

import json
import re
import sqlite3

import pendulum
import psycopg2
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.sdk import task

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX


def get_s3_latest_file(
    pipeline_id: str, aws_conn_id: str, bucket_name: str, date_to_check: str, file_prefix="pull_data"
) -> dict:
    """Identify the most recently uploaded data for a given date the given pipeline.
    `date_to_check=None` means check across all dates.

    TODO:
    figure out a way to map the specific file for backfill
    the current behavior always grabs the latest available file in a date

    Note: using the run_id as a part of the prefix was explored,
    but due to the difficulties of matching manual runs for backfill, is not being considered at the time
    """
    s3_hook = S3HookDelphi(aws_conn_id=aws_conn_id)

    file_prefix = f"{pipeline_id}/{date_to_check}"
    print("Looking for S3 files with prefix: ", file_prefix)
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=file_prefix)
    print("Found S3 files: ", list_of_files)

    file_dict = dict()
    # Constant 3 AD (absurdly early date to ensure first file is always the latest).
    latest_timestamp = pendulum.from_format("00030101T000000", TIMESTAMP_FORMAT, tz="UTC")
    for filename in list_of_files:
        print(f"Iterating through file: {filename}. Current latest timestamp: {latest_timestamp}")
        matched = re.search(TIMESTAMP_REGEX, filename)
        if matched is not None and file_prefix in filename:
            file_date = pendulum.from_format(matched.group(0), TIMESTAMP_FORMAT, tz="UTC")
            if file_date > latest_timestamp:
                file_dict["filename"] = filename
                file_dict["file_date"] = file_date
    return file_dict


def check_updates_socrata(dataset_id, diff_in_minutes=15):
    """determines if socrata data source was updated within 24 hours. Used for http sensors"""
    import time

    socrata_hook = SocrataHook(dataset_id=dataset_id)
    resp = socrata_hook.get_metadata()
    # TODO confirm that viewLastModified is update time for the data
    updated_ts = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
    print(f"Socrata dataset {dataset_id} last updated timestamp: {updated_ts} (in UTC)")
    # Add small delay to mitigate race conditions (metadata can change before data is updated).
    time.sleep(3)
    return updated_ts.diff(pendulum.now()).in_minutes() < diff_in_minutes


@task
def generate_s3_key(dag_id, aws_conn_id, bucket, file_prefix="pull_data", **context):
    """
    generate s3 key for different workflows
    - if pulling from new, creates a new file name with date_interval_start
    - if pulling from old, gets the filename with the latest timestamp given the date
    """
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    ds_nodash = context["ds_nodash"]
    data_interval_start = context["data_interval_start"]
    data_int_start_str = data_interval_start.format(TIMESTAMP_FORMAT)
    new_s3_key = f"{dag_id}/{ds_nodash}/{file_prefix}_{data_int_start_str}.csv.gz"
    if run_type == "scheduled":
        return new_s3_key
    else:
        prev_file = get_s3_latest_file(dag_id, aws_conn_id, bucket, ds_nodash, file_prefix).get("filename")
        return prev_file if prev_file else new_s3_key


@task
def get_report_ts_nominal(resolution: str, **context):
    """Get the nominal timestamp for the report.

    Should be approximately the logical date, but rounded to the DAG-appropriate
    resolution, i.e. for daily DAGs, round it to the start of the day, for hourly
    DAGs, round it to the start of the hour, for weekly DAGs, round it to the
    start of the week, etc.
    """
    # TODO: Being extra safe with the timezone here, but we might want to always
    # use UTC.
    from airflow.settings import TIMEZONE

    return pendulum.parse(context["ts"], tz=TIMEZONE).start_of(resolution).to_datetime_string()


@task
def get_report_ts_actual():
    """Get the actual timestamp for the report.

    Should generally be the timestamp of the pipeline run.
    """
    # TODO: Double check the timezone here.
    return pendulum.now().to_datetime_string()


def determine_pull_source(
    aws_conn_id: str,
    source: str | None = None,
    bucket: str | None = None,
    pull_old_task_id: str | None = None,
    pull_fresh_task_id: str | None = None,
    file_prefix: str | None = "pull_data",
    file_not_found_task_id: str | None = None,
    **context,
) -> str | None:
    """Determine pulling source data from api or file stash.

    Parameters
    ----------
    key_prefix: start of the json file stored in s3 (without the execution date)
    bucket: bucket name
    source: name of data being pulled (may be the source name or dataset type). Only needed if `pull_*_task_id` is `None`.
    pull_old_task_id:   A unique identifier for subsequent tasks that would pull from archive (files)
    pull_fresh_task_id: A unique identifier for subsequent tasks that would pull fresh source data (api)
    file_not_found_task_id: A unique identifier for subsequent tasks that would be run if the file is not found (cleanup work)
    """
    dag_run = context["dag_run"]
    run_type = dag_run.run_type

    # use default task_id naming paradigm
    if pull_old_task_id is None:
        pull_old_task_id = f"pull_{source}_from_file"

    if pull_fresh_task_id is None:
        pull_fresh_task_id = f"pull_{source}_from_api"

    # NOTE this function is run for the second time, because many of our components use operators
    # which makes passing return values from taskflow api difficult.
    # this is temporary as we convert the dags to use assets
    key = get_s3_latest_file(source, aws_conn_id, bucket, context["ds_nodash"], file_prefix=file_prefix)
    print("Latest S3 file data: ", key)
    key = key.get("filename")
    if run_type == "backfill":
        # Pull from file if possible, else stop backfill
        if key:
            return pull_old_task_id
        else:
            # If there is cleanup work to do, do it. Otherwise, fail the backfill.
            if file_not_found_task_id is not None:
                return file_not_found_task_id
            raise AirflowFailException("No files to backfill")
    elif run_type == "manual":
        return pull_old_task_id if key else pull_fresh_task_id
    else:
        # Pull from file if possible, else pull from API
        return pull_old_task_id if key else f"check_{source}_updates"


def get_dag_params(variable_key: str, default_params: dict | None = None) -> dict:
    """Safely get DAG parameters from Airflow Variables.

    This function creates a fallback for when DAGs don't have access to Airflow
    Variables (like in DAG load tests).

    Parameters
    ----------
    variable_key: The Airflow Variable key to retrieve
    default_params: Default values to use if Variable doesn't exist

    Returns
    -------
    dict: The parameter dictionary from Variable or defaults
    """
    if default_params is None:
        default_params = {}

    try:
        return Variable.get(variable_key, deserialize_json=True, default_var=default_params)
    # Catch database errors: psycopg (Postgres) and sqlite3 (Airflow default)
    except (psycopg2.OperationalError, sqlite3.OperationalError) as e:
        # Database error, just use default params
        print(f"Warning: Could not connect to database for Variable '{variable_key}': {e}")
        print(f"Using default parameters: {default_params}")
        return default_params
    except json.JSONDecodeError:
        # JSON is invalid
        raise ValueError(f"Variable '{variable_key}' is not a valid JSON object")
    # Error on the rest
    except Exception as e:
        raise ValueError(f"Error retrieving Variable '{variable_key}': {e}")
