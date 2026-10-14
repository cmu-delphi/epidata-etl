"""Hash CSV content without some columns.

Some sources publish unchanged data again with a new build stamp column (e.g. the
NSSP `buildnumber`). A hash of the raw bytes sees that as new data. These helpers
parse the CSV and hash the rows without those columns, so that a new stamp alone
does not trigger a download.
"""

import csv
import gzip
import hashlib
import io
import itertools
import json
import tempfile
from collections.abc import Collection, Iterable, Sequence

from dags.common.asset.hooks.socrata_hook import SocrataHook


def rows_md5_without_columns(rows: Iterable[Sequence[str]], exclude_columns: Collection[str]) -> str:
    """Return the MD5 of ROWS without EXCLUDE_COLUMNS. The first row is the header.

    Row order and the order of the remaining columns are part of the hash.
    """
    rows = iter(rows)
    header = next(rows)
    keep = [ii for ii, name in enumerate(header) if name not in exclude_columns]
    md5 = hashlib.md5()
    for row in itertools.chain([header], rows):
        md5.update(json.dumps([row[ii] for ii in keep]).encode())
    return md5.hexdigest()


def csv_md5_without_columns(lines: Iterable[str], exclude_columns: Collection[str]) -> str:
    """Return rows_md5_without_columns of the parsed CSV LINES."""
    return rows_md5_without_columns(csv.reader(lines), exclude_columns)


def parquet_md5_without_columns(path: str, exclude_columns: Collection[str]) -> str:
    """Return rows_md5_without_columns of an all-VARCHAR parquet file.

    load_from_socrata_to_s3_parquet writes empty CSV fields as NULL. This changes
    NULL back to "", so the hash is equal to the hash of the source CSV.
    """
    import duckdb

    with duckdb.connect() as con:
        result = con.execute("SELECT * FROM read_parquet(?)", [path])
        header = [column[0] for column in result.description]

        def batches():
            while batch := result.fetchmany(100_000):
                yield from (["" if value is None else value for value in row] for row in batch)

        return rows_md5_without_columns(itertools.chain([header], batches()), exclude_columns)


def get_socrata_md5_without_columns(dataset_id: str, exclude_columns: Collection[str]) -> str:  # pragma: no cover
    """Download a Socrata dataset and return csv_md5_without_columns of it."""
    response = SocrataHook().get_data(dataset_id)
    with tempfile.TemporaryFile() as tmp:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            tmp.write(chunk)
        tmp.seek(0)
        with io.TextIOWrapper(tmp, encoding="utf-8", newline="") as text:
            return csv_md5_without_columns(text, exclude_columns)


def get_s3_csv_gz_md5_without_columns(
    aws_conn_id: str, s3_bucket: str, s3_key: str, exclude_columns: Collection[str]
) -> str:
    """Stream a gzipped CSV from S3 and return csv_md5_without_columns of it."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    body = S3Hook(aws_conn_id=aws_conn_id).get_key(s3_key, s3_bucket).get()["Body"]
    with gzip.open(body, "rt", encoding="utf-8", newline="") as text:
        return csv_md5_without_columns(text, exclude_columns)


def get_s3_parquet_md5_without_columns(
    aws_conn_id: str, s3_bucket: str, s3_key: str, exclude_columns: Collection[str]
) -> str:
    """Download a parquet file from S3 and return parquet_md5_without_columns of it."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    with tempfile.NamedTemporaryFile(suffix=".parquet") as tmp:
        S3Hook(aws_conn_id=aws_conn_id).get_conn().download_file(s3_bucket, s3_key, tmp.name)
        return parquet_md5_without_columns(tmp.name, exclude_columns)
