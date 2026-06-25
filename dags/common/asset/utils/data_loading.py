"""Functions for moving data between different storage systems."""

from __future__ import annotations

import contextlib
import csv
import gzip
import io
from typing import Any, Iterable, Iterator, Literal

from airflow.exceptions import AirflowFailException

from dags.common.core.constants import USER_AGENT


@contextlib.contextmanager
def _deterministic_gzip_writer(path: str, text: bool = False):
    """Open `path` for gzip writing with a reproducible header.

    gzip embeds a timestamp and the source filename in its header, so a random
    temp path makes the compressed bytes — and their hash — differ on every run.
    Pinning mtime=0 and an empty filename keeps S3 object hashes stable so
    freshness/dedup checks can compare them.

    `gzip.GzipFile` is the only stdlib gzip API that exposes both the `mtime` and
    `filename` header fields, so we have to use it rather than `gzip.open`. But it
    derives the on-disk path from that same `filename` field, which would put the
    temp path back into the header. So we open the file ourselves as `raw` and
    hand GzipFile that `fileobj`, leaving `filename` free to pin to "".
    """
    with open(path, "wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        if text:
            with io.TextIOWrapper(gz, encoding="utf-8", newline="") as wrapped:
                yield wrapped
        else:
            yield gz


@contextlib.contextmanager
def _stream_to_gzip_tempfile(chunks: Iterable[bytes], gzip_content: bool = True):
    """Stream byte chunks into a temp file (gzipped by default) and yield its path.

    For pull-based sources (e.g. `response.iter_content()`) that hand us chunks to
    write. The temp file is deleted on context exit, so callers must consume the
    path — typically upload it — inside the `with` block. Compression goes through
    `_deterministic_gzip_writer` for reproducible output.
    """
    import tempfile

    with tempfile.NamedTemporaryFile(suffix=".gz" if gzip_content else "") as tmp:
        sink = _deterministic_gzip_writer(tmp.name) if gzip_content else open(tmp.name, "wb")
        with sink as f:
            for chunk in chunks:
                f.write(chunk)
        yield tmp.name


def load_from_socrata_to_s3(aws_conn_id: str, socrata_conn_id: str, dataset_id: str, s3_bucket: str, s3_key: str):
    """Memory-efficient loader from Socrata to S3 using streaming and gzip."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    from dags.common.asset.hooks.socrata_hook import SocrataHook

    # Setup a streaming request for a file from Socrata.
    hook = SocrataHook(socrata_conn_id)
    r = hook.get_data(dataset_id)

    if r.status_code != 200:
        # 400 codes are client errors, and fail the dag
        if 400 <= r.status_code < 500:
            raise AirflowFailException(f"Failed to download file from Socrata: {r.status_code}")
        raise Exception(f"Failed to download file from Socrata: {r.status_code}")

    with _stream_to_gzip_tempfile(r.iter_content(chunk_size=1024 * 1024)) as upload_path:
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        s3_hook.load_file(filename=upload_path, key=s3_key, bucket_name=s3_bucket, replace=True)


def load_from_bigquery_to_s3(aws_conn_id: str, gcp_conn_id: str, bigquery_sql: str, s3_bucket: str, s3_key: str):
    """Memory-efficient loader from BigQuery to S3 using streaming and gzip."""
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    bg_hook = BigQueryHook(gcp_conn_id=gcp_conn_id, use_legacy_sql=False)
    client = bg_hook.get_client()
    row_iterator = client.query(bigquery_sql).result()

    if row_iterator.total_rows == 0:
        raise AirflowFailException("BigQuery returned zero rows. Assuming this is unexpected, failing loudly.")

    load_dict_iterator_to_s3_csv_gz(
        aws_conn_id=aws_conn_id,
        data=(dict(row) for row in row_iterator),
        key=s3_key,
        bucket=s3_bucket,
    )


def load_from_http_to_s3(
    http_conn_id: str,
    aws_conn_id: str,
    url: str,
    s3_bucket: str,
    s3_key: str,
    gzip_content: bool = False,
):
    """Stream a file from HTTP to S3, optionally gzipping it."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.http.hooks.http import HttpHook

    http_hook = HttpHook(http_conn_id=http_conn_id, method="GET")

    response = http_hook.run(url, extra_options={"stream": True}, headers={"User-Agent": USER_AGENT})

    if response.status_code != 200:
        # 400 codes are client errors, and fail the dag
        if 400 <= response.status_code < 500:
            raise AirflowFailException(f"Failed to download file from {url}: {response.status_code}")
        raise Exception(f"Failed to download file from {url}: {response.status_code}")

    with _stream_to_gzip_tempfile(response.iter_content(chunk_size=8192), gzip_content=gzip_content) as upload_path:
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        s3_hook.load_file(filename=upload_path, key=s3_key, bucket_name=s3_bucket, replace=True)


def load_from_sftp_to_postgres(
    sftp_conn_id: str,
    postgres_conn_id: str,
    remote_rootdir: str,
    remote_filename: str,
    postgres_table_name: str,
    mode: Literal["create", "append", "drop-create"],
    schema_types: dict[str, str] | None = None,
    ignore_errors: bool = False,
):
    import tempfile

    from airflow.providers.ssh.hooks.ssh import SSHHook

    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    if remote_filename.endswith(".csv.gz"):
        suffix = ".csv.gz"
    elif remote_filename.endswith(".csv"):
        suffix = ".csv"
    elif remote_filename.endswith(".parquet"):
        suffix = ".parquet"
    else:
        raise ValueError("Remote filename must end with .csv.gz, .csv, or .parquet")

    pg_hook = PostgresHookDelphi(postgres_conn_id=postgres_conn_id)
    ssh_hook = SSHHook(ssh_conn_id=sftp_conn_id)
    paramiko_client = ssh_hook.get_conn()
    sftp_client = paramiko_client.open_sftp()
    sftp_client.chdir(remote_rootdir)
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=True) as tmpfile:
        sftp_client.get(remote_filename, tmpfile.name)
        pg_hook.write_csv_file_to_postgres(
            csv_filepath=tmpfile.name,
            postgres_table_name=postgres_table_name,
            schema_types=schema_types,
            mode=mode,
            ignore_errors=ignore_errors,
        )


def load_from_sftp_to_s3(
    sftp_conn_id: str,
    aws_conn_id: str,
    remote_rootdir: str,
    remote_filename: str,
    s3_bucket: str,
    s3_key: str,
    gzip_content: bool = False,
):
    """Stream a file from SFTP to S3, optionally gzipping it."""
    import tempfile

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.ssh.hooks.ssh import SSHHook

    ssh_hook = SSHHook(ssh_conn_id=sftp_conn_id)
    paramiko_client = ssh_hook.get_conn()
    sftp_client = paramiko_client.open_sftp()
    sftp_client.chdir(remote_rootdir)
    with tempfile.NamedTemporaryFile(suffix=".gz" if gzip_content else "") as tmpfile:
        if gzip_content:
            with _deterministic_gzip_writer(tmpfile.name) as f_out:
                sftp_client.getfo(remote_filename, f_out)
        else:
            sftp_client.get(remote_filename, tmpfile.name)

        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        s3_hook.load_file(filename=tmpfile.name, key=s3_key, bucket_name=s3_bucket, replace=True)


def load_list_iterator_to_s3_csv_gz(
    aws_conn_id: str, data: Iterator[list[Any]] | list[list[Any]], key: str, bucket: str
):
    """Stream an iterator of dictionaries to S3 as a compressed CSV file.

    This function is written carefully to avoid loading all data into
    memory. It will work correctly as long as the `data` iterator also loads
    incrementally (like, for instance, `socrata_hook.get_data()` does).

    Parameters
    ----------
    data: Iterator[list[Any]] | list[list[Any]]
        Iterator of lists (each list is a row, each element is a column
        value).
    key: str
        The rows will be saved to this S3 key.
    bucket: str
        The rows will be saved to this S3 bucket.

    Returns
    -------
    None
        Saves the data to S3.
    """
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    data = data if isinstance(data, Iterator) else iter(data)

    with tempfile.NamedTemporaryFile(suffix=".csv.gz") as tmp:
        with _deterministic_gzip_writer(tmp.name, text=True) as f:
            writer = csv.writer(f)
            for row in data:
                writer.writerow(row)

        s3_hook.load_file(filename=tmp.name, key=key, bucket_name=bucket, replace=True)
    logger.info(f"Successfully saved CSV data to S3: {key} in bucket {bucket}")


def load_dict_iterator_to_s3_csv_gz(
    aws_conn_id: str,
    data: Iterator[dict[str, Any]] | list[dict[str, Any]],
    key: str,
    bucket: str,
) -> None:
    """Stream an iterator of dictionaries to S3 as a compressed CSV file.

    This function is written carefully to avoid loading all data into
    memory. It will work correctly as long as the `data` iterator also loads
    incrementally (like, for instance, `socrata_hook.get_data()` does).

    Parameters
    ----------
    data: Iterator[dict[Any]] | list[dict[Any]]
        Iterator of dicts (each dict is a row, each element is a column
        value).
    key: str
        The rows will be saved to this S3 key.
    bucket: str
        The rows will be saved to this S3 bucket.

    Returns
    -------
    None
        Saves the data to S3.
    """
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    data = data if isinstance(data, Iterator) else iter(data)

    with tempfile.NamedTemporaryFile(suffix=".csv.gz") as tmp:
        with _deterministic_gzip_writer(tmp.name, text=True) as f:
            # Look at the first row to get the header.
            first_row: dict = next(data)
            header = list(first_row.keys())
            # Write header, first row, and the rest.
            writer = csv.DictWriter(f, fieldnames=header)
            writer.writeheader()
            writer.writerow(first_row)
            writer.writerows(data)

        s3_hook.load_file(filename=tmp.name, key=key, bucket_name=bucket, replace=True)
    logger.info(f"Successfully saved CSV data to S3: {key} in bucket {bucket}")
