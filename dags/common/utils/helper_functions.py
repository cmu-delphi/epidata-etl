"""module for commonly used functions"""

import pendulum
import gzip
import json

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


def parse_data(filepath, column_dict):
    """
    Parse data from compressed json file to list of lists.
    """
    with open(filepath, "rb") as file:
        compressed_data = file.read()
    data = gzip_decompress(compressed_data)

    # Note: it is not guaranteed that the first record has all keys/columns,
    # so we should not use the first record to determine cols.
    cols = list(column_dict.keys())
    for record in data:
        yield [get_safe_value(record, col) for col in cols]


def gzip_compress(decompressed_data):
    """
    Compress data using gzip.

    Parameters
    ----------
    decompressed_data: list of dictionaries

    Returns
    -------
    bytes object of compressed data
    """

    serialized_data = json.dumps(decompressed_data, default=str)
    encoded_data = serialized_data.encode("utf-8")
    compressed_data = gzip.compress(encoded_data)
    return compressed_data


def gzip_decompress(compressed_data):
    """
    Decompress data using gzip.

    Parameters
    ----------
    compressed_data: bytes object of compressed data

    Returns
    -------
    list of dictionaries
    """

    decompressed_data = gzip.decompress(compressed_data)
    decoded_data = decompressed_data.decode("utf-8")
    return json.loads(decoded_data)


def decompress_s3(key_value: str, conn_id: str = "aws_default") -> tuple[str, str]:
    s3_hook = S3Hook(aws_conn_id=conn_id)
    decompressed_data = gzip.decompress(s3_hook.get_key(key_value).get()["Body"].read())

    decoded_data = decompressed_data.decode("utf-8")
    return json.loads(decoded_data)


def get_safe_value(dictionary: dict[str, str], key: str):
    """
    Get the value from a dictionary given its key.
    Returns said value in str format if it exists, else None.
    """
    value = dictionary.get(key)
    return str(value) if value else None
