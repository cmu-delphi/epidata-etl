"""module for commonly used functions"""

import json
import sqlite3
from collections.abc import Iterator
from itertools import chain
from typing import Any

import pendulum
import psycopg2
from airflow.exceptions import AirflowFailException
from airflow.models import Variable
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from dags.common.hooks.socrata_hook import SocrataHook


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

    This function avoids calling Variable.get() at DAG parse time, which causes
    issues in DAG load tests.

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


def peek_iterator(iterator: Iterator[Any]) -> tuple[Any, Iterator[Any]]:
    """Peek at the first element of an iterator.

    This is a way to check if an iterator is empty without loading all the data
    into memory (like `len(list(iterator))` would).

    Returns
    -------
    tuple[Any, Iterator[Any]]
        The first element of the iterator and the iterator with the first element peeked.
    """
    try:
        # Peek at the first row to see if we got any data.
        out = next(iterator)
        # Return first row and put the row back in the iterator.
        return out, chain([out], iterator)
    except StopIteration:
        return None, iter([])
