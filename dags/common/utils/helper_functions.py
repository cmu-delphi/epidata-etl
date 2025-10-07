"""module for commonly used functions"""

import json
import re
import sqlite3

import pendulum
import psycopg2
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.hooks.socrata_hook import SocrataHook
from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX


def get_s3_latest_file_date(
    pipeline_id: str, aws_conn_id: str, bucket_name: str, date_to_check: str | None = None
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
    if date_to_check is None:
        file_prefix = pipeline_id
    else:
        file_prefix = pipeline_id + "/" + date_to_check
    list_of_files = s3_hook.list_keys(bucket_name=bucket_name, prefix=file_prefix)
    latest_file = ""
    # Constant 3 AD (absurdly early date to ensure first file is always the latest).
    latest_timestamp = pendulum.from_format("0003-01-01T00-00", "YYYY-MM-DDTHH-mm", tz="UTC")
    for filename in list_of_files:
        print(filename)
        matched = re.search(TIMESTAMP_REGEX, filename)
        if matched is not None:
            file_date = pendulum.from_format(matched.group(0), TIMESTAMP_FORMAT, tz="UTC")
            if file_date > latest_timestamp:
                latest_timestamp = file_date
                latest_file = filename
    return {"filename": latest_file, "file_date": latest_timestamp}


# TODO this solution does not account for race conditions (there's a small delay when metadata and data get updated)
def check_updates_socrata(dataset_id):
    """determines if socrata data source was updated within 24 hours. Used for http sensors"""
    socrata_hook = SocrataHook(dataset_id=dataset_id)
    resp = socrata_hook.get_metadata()
    # TODO confirm that viewLastModified is update time for the data
    updated_ts = pendulum.from_timestamp(int(resp["viewLastModified"]), tz="UTC")
    print(f"Updated timestamp: {updated_ts}")
    return updated_ts.diff(pendulum.now()).in_hours() < 24


def determine_pull_source(
    key_prefix: str,
    source: str | None = None,
    bucket: str | None = None,
    pull_old_task_id: str | None = None,
    pull_fresh_task_id: str | None = None,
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
    """
    s3_hook = S3Hook(aws_conn_id="aws_default")
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    # use default task_id naming paradigm
    if pull_old_task_id is None:
        pull_old_task_id = f"pull_{source}_from_file"

    if pull_fresh_task_id is None:
        pull_fresh_task_id = f"pull_{source}_from_api"

    keys = s3_hook.list_keys(bucket_name=bucket, prefix=key_prefix)
    key_present = False if len(keys) == 0 else True

    if run_type == "backfill":
        # Pull from file if possible, else stop backfill
        if key_present:
            return pull_old_task_id
        else:
            raise AirflowFailException("No files to backfill")
    elif run_type == "manual":
        return pull_old_task_id if key_present else pull_fresh_task_id
    else:
        # Pull from file if possible, else pull from API
        return pull_old_task_id if key_present else f"check_{source}_updates"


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
