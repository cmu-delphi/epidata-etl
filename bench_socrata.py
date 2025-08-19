"""Memory profiling for new SocrataHook implementation and S3 to Postgres COPY."""

import csv
import os
import shutil
import sys
import time
from contextlib import contextmanager
from io import StringIO
from itertools import islice
from unittest.mock import MagicMock, patch

import polars as pl
import requests

# Append current directory to PYTHONPATH so the imports inside dags work.
dag_path = os.path.join(os.path.dirname(__file__), "dags")
sys.path.append(dag_path)

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.hooks.socrata_hook import SocrataHook

# NNDSS dataset.
DATASET_ID = "x9gk-5huc"

with patch(
    "dags.common.hooks.socrata_hook.BaseHook.get_connection",
    return_value=MagicMock(get_password=lambda: os.environ["SOCRATA_APP_TOKEN"]),
):
    socrata_hook = SocrataHook(dataset_id=DATASET_ID)

with (
    patch(
        "airflow.providers.amazon.aws.hooks.s3.S3Hook.get_connection",
        return_value=MagicMock(get_password="blabla"),
    ),
):
    s3_hook = S3HookDelphi(aws_conn_id="aws_default")
    # Patch to avoid actually writing to S3 and instead just copy the temp file
    # to the local directory.
    s3_hook.load_file = lambda *args, **kwargs: shutil.copy(kwargs["filename"], kwargs["key"])  # noqa: ARG005


# A timer context manager.
@contextmanager
def timer(description):
    start = time.time()
    yield
    print(f"{description}: {time.time() - start:.2f}s")


if __name__ == "__main__":
    args = sys.argv[1:]
    # Set this to True to only run a tiny subset of the data.
    data_subset = True

    if args[0] == "all" or "1" in args:
        # Run the single-threaded version.
        with timer("SocrataHook get_data json"):
            data = socrata_hook.get_data(content_type="json")
            for row in islice(data, 10 if data_subset else None):
                print(row)

    if args[0] == "all" or "2" in args:
        # Run the single-threaded version.
        with timer("SocrataHook get_data csv"):
            data = socrata_hook.get_data(content_type="csv")
            for row in islice(data, 10 if data_subset else None):
                print(row)

    if args[0] == "all" or "3" in args:
        with timer("SocrataToS3Operator jsonl.gz"):
            data = socrata_hook.get_data(content_type="json")
            data = islice(data, 10 if data_subset else None)
            s3_hook.dict_iterator_to_s3_jsonl_gz(data, "test.jsonl.gz", "test-bucket")

    if args[0] == "all" or "4" in args:
        with timer("SocrataToS3Operator csv.gz"):
            data = socrata_hook.get_data(content_type="csv")
            data = islice(data, 10 if data_subset else None)
            s3_hook.list_iterator_to_s3_csv_gz(data, "test.csv.gz", "test-bucket")

    # Polars can read both zipped CSV and JSONL. It infers different schemas for each.
    if "5" in args:
        df1 = pl.read_csv("test.csv.gz")
        print("csv")
        print(df1)
        print(df1.schema)
        df2 = pl.read_ndjson("test.jsonl.gz")
        print("jsonl")
        print(df2)
        print(df2.schema)

    # Test passing CSV and JSONL through with lazy loading.
    # Compare this to the above with memray.
    # memray run --output profile.bin -f benchmark2.py 5
    # memray flamegraph -f profile.bin
    # explorer memray-flamegraph-profile.html
    if "6" in args:
        # CSV streaming out of core is supported, but JSONL is not.
        # Memory flamegraphs support this.
        # https://github.com/pola-rs/polars/issues/20947
        df3 = pl.scan_csv("test.csv.gz")
        df3.sink_csv("test2.csv.gz")
        df4 = pl.scan_ndjson("test.jsonl.gz")
        df4.sink_ndjson("test2.jsonl.gz")

    if "7" in args:
        data_limit = 1_500_000
        with timer("SocrataHook streaming request and parse iter_content"):
            response = requests.get(f"https://data.cdc.gov/resource/{DATASET_ID}.csv?$limit={data_limit}", stream=True)
            with open("test.csv", "wb") as f:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)

        with timer("SocrataHook streaming request and parse raw"):
            response = requests.get(f"https://data.cdc.gov/resource/{DATASET_ID}.csv?$limit={data_limit}", stream=True)
            with open("test.csv", "wb") as f:
                f.write(response.content)

        with timer("SocrataHook streaming request and parse text"):
            response = requests.get(f"https://data.cdc.gov/resource/{DATASET_ID}.csv?$limit={data_limit}", stream=True)
            with open("test.csv", "wt") as f:
                f.write(response.text)

        with timer("SocrataHook streaming request and parse CSV"):
            response = requests.get(f"https://data.cdc.gov/resource/{DATASET_ID}.csv?$limit={data_limit}", stream=True)
            csv_stream = StringIO(response.text)
            with open("test.csv", "wt") as f:
                writer = csv.writer(f)
                for row in csv.reader(csv_stream):
                    writer.writerow(row)
