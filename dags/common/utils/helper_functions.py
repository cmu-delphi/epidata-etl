"""module for commonly used functions"""

import gzip
import json
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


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


def parse_data(filepath, column_dict):
    """
    Parse data from compressed json file to list of lists.
    """
    with open(filepath, "rb") as file:
        compressed_data = file.read()
    data = decompress(compressed_data)

    # Note: it is not guaranteed that the first record has all keys/columns,
    # so we should not use the first record to determine cols.
    cols = list(column_dict.keys())
    for record in data:
        yield [get_safe_value(record, col) for col in cols]


def compress(decompressed_data):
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


def decompress(compressed_data):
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


def get_safe_value(dictionary: dict[str, str], key: str):
    """
    Get the value from a dictionary given its key.
    Returns said value in str format if it exists, else None.
    """
    value = dictionary.get(key)
    return str(value) if value else None
