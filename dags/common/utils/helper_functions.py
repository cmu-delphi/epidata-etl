"""module for commonly used functions"""

import csv
import gzip
import json
import pendulum
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from common.hooks.socrata_hook import SocrataHook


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
    key = f"{key_prefix}_{context['ds_nodash']}.json.gz"
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    # use default task_id naming paradigm
    if pull_old_task_id is None:
        pull_old_task_id = f"pull_{source}_from_file"

    if pull_fresh_task_id is None:
        pull_fresh_task_id = f"pull_{source}_from_api"

    key_present = s3_hook.check_for_key(key=key, bucket_name=bucket)
    if run_type == "backfill":
        # Pull from file if possible, else stop backfill for that nwss type
        return pull_old_task_id if key_present else None
    else:
        # Pull from file if possible, else pull from API
        return pull_old_task_id if key_present else pull_fresh_task_id
