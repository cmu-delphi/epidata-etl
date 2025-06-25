"""module for commonly used functions"""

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


def determine_pull_source(source, key_prefix, bucket, **context) -> str:
    """Determine pulling source data from api or file stash.

    Parameters
    ----------
    source: name of data being pulled (may be the source name or dataset type)
    key_prefix: start of the json file stored in s3 (without the execution date)
    bucket: bucket name

    """
    s3_hook = S3Hook(aws_conn_id="aws_default")
    key = f"{key_prefix}_{context['ds_nodash']}.json.gz"
    dag_run = context["dag_run"]
    run_type = dag_run.run_type
    try:
        good_key = s3_hook.head_object(key=key, bucket_name=bucket)
    except Exception:
        good_key = None

    if run_type == "backfill":
        # Pull from file if possible, else stop backfill for that nwss type
        return f"pull_{source}_from_file" if good_key else None
    else:
        # Pull from file if possible, else pull from API
        return f"pull_{source}_from_file" if good_key else f"pull_{source}_from_api"
