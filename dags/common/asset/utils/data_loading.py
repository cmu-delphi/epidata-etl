"""Functions for moving data between different storage systems."""

from __future__ import annotations

import contextlib
import csv
import gzip
import io
import itertools
from typing import Any, Iterable, Iterator, Literal

from airflow.sdk.exceptions import AirflowFailException

from dags.common.core import http_retry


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
    import os
    import tempfile

    import structlog

    logger = structlog.get_logger("data_loading")
    raw_bytes = 0
    with tempfile.NamedTemporaryFile(suffix=".gz" if gzip_content else "") as tmp:
        sink = _deterministic_gzip_writer(tmp.name) if gzip_content else open(tmp.name, "wb")
        with sink as f:
            for chunk in chunks:
                raw_bytes += len(chunk)
                f.write(chunk)
        if gzip_content:
            logger.info("Wrote stream to tempfile", raw_bytes=raw_bytes, gz_bytes=os.path.getsize(tmp.name))
        else:
            logger.info("Wrote stream to tempfile", file_bytes=os.path.getsize(tmp.name))
        yield tmp.name


def _fetch_socrata_stream(socrata_conn_id: str, dataset_id: str):
    """Open a streaming Socrata download, translating non-transient errors to hard failures."""

    from dags.common.asset.hooks.socrata_hook import SocrataHook

    with http_retry.fail_fast_unless_transient("Failed to download file from Socrata"):
        return SocrataHook(socrata_conn_id).get_data(dataset_id)


def load_from_socrata_to_s3(aws_conn_id: str, socrata_conn_id: str, dataset_id: str, s3_bucket: str, s3_key: str):
    """Memory-efficient loader from Socrata to S3 using streaming and gzip."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    r = _fetch_socrata_stream(socrata_conn_id, dataset_id)

    with _stream_to_gzip_tempfile(r.iter_content(chunk_size=1024 * 1024)) as upload_path:
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        s3_hook.load_file(filename=upload_path, key=s3_key, bucket_name=s3_bucket, replace=True)


def load_from_socrata_to_s3_parquet(
    aws_conn_id: str, socrata_conn_id: str, dataset_id: str, s3_bucket: str, s3_key: str
):
    """Download a Socrata dataset and store it as all-VARCHAR parquet in S3.

    No type interpretation happens here: every column is kept as the raw string
    Socrata served, matching the CSV path; normalize steps downstream own the
    casting. The MD5 of the raw CSV stream is attached as S3 object metadata
    (`raw-csv-md5`) so freshness checks can compare content without depending
    on parquet writers being byte-deterministic across library versions (see
    check_if_socrata_updated).
    """
    import hashlib
    import tempfile

    import duckdb
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    r = _fetch_socrata_stream(socrata_conn_id, dataset_id)

    md5 = hashlib.md5()
    with (
        tempfile.NamedTemporaryFile(suffix=".csv") as csv_tmp,
        tempfile.NamedTemporaryFile(suffix=".parquet") as parquet_tmp,
    ):
        for chunk in r.iter_content(chunk_size=1024 * 1024):
            md5.update(chunk)
            csv_tmp.write(chunk)
        csv_tmp.flush()
        duckdb.execute(
            f"COPY (SELECT * FROM read_csv('{csv_tmp.name}', all_varchar=true, header=true)) "
            f"TO '{parquet_tmp.name}' (FORMAT parquet)"
        )
        # S3Hook.load_file has no metadata passthrough, so use the boto3 client.
        S3Hook(aws_conn_id=aws_conn_id).get_conn().upload_file(
            parquet_tmp.name, s3_bucket, s3_key, ExtraArgs={"Metadata": {"raw-csv-md5": md5.hexdigest()}}
        )


def load_from_bigquery_to_s3(aws_conn_id: str, gcp_conn_id: str, bigquery_sql: str, s3_bucket: str, s3_key: str):
    """Dump a BigQuery query result to a gzipped CSV in S3.

    Results stream back as Arrow record batches via the BigQuery Storage Read
    API (far faster than the default REST row pagination) and are written
    straight into a gzip-compressed CSV without buffering the whole result set
    in memory. No parsing or casting happens here — pyarrow writes each column
    with its native CSV formatting; type normalization is left to downstream
    loaders.
    """
    import os
    import tempfile

    import pyarrow as pa
    import pyarrow.csv as pacsv
    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
    from google.cloud import bigquery_storage

    logger = structlog.get_logger("data_loading")
    bq_hook = BigQueryHook(gcp_conn_id=gcp_conn_id, use_legacy_sql=False)

    result = bq_hook.get_client().query(bigquery_sql).result()
    logger.info("BigQuery finished processing. Downloading results...")
    if result.total_rows == 0:
        raise AirflowFailException("BigQuery returned zero rows. Assuming this is unexpected, failing loudly.")

    read_client = bigquery_storage.BigQueryReadClient(credentials=bq_hook.get_credentials())

    with tempfile.NamedTemporaryFile(suffix=".csv.gz") as tmp:
        # CompressedOutputStream gzips the CSV as pyarrow writes it — one step, no buffering.
        with pa.CompressedOutputStream(tmp.name, "gzip") as out:
            writer = None
            for batch in result.to_arrow_iterable(bqstorage_client=read_client):
                if writer is None:  # first batch defines the schema/header
                    writer = pacsv.CSVWriter(out, batch.schema)
                writer.write_batch(batch)
            if writer is not None:
                writer.close()

        S3Hook(aws_conn_id=aws_conn_id).load_file(filename=tmp.name, key=s3_key, bucket_name=s3_bucket, replace=True)
        logger.info(
            "loaded bigquery result to s3", key=s3_key, rows=result.total_rows, gz_bytes=os.path.getsize(tmp.name)
        )


def load_from_http_to_s3(
    aws_conn_id: str,
    url: str,
    s3_bucket: str,
    s3_key: str,
    gzip_content: bool = False,
):
    """Stream a file from HTTP to S3, optionally gzipping it. Transient errors are retried; anything else fails the DAG."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    with http_retry.fail_fast_unless_transient(f"Failed to download file from {url}"):
        response = http_retry.request("GET", url, stream=True, timeout=120)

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
):
    import tempfile

    import structlog
    from airflow.providers.ssh.hooks.ssh import SSHHook

    from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi

    logger = structlog.get_logger("data_loading")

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
    remote_bytes = sftp_client.stat(remote_filename).st_size
    logger.info("Downloading SFTP file", remote_filename=remote_filename, remote_bytes=remote_bytes)
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=True) as tmpfile:
        sftp_client.get(remote_filename, tmpfile.name)
        pg_hook.write_csv_file_to_postgres(
            csv_filepath=tmpfile.name,
            postgres_table_name=postgres_table_name,
            schema_types=schema_types,
            mode=mode,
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
    import os
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from airflow.providers.ssh.hooks.ssh import SSHHook

    logger = structlog.get_logger("data_loading")

    ssh_hook = SSHHook(ssh_conn_id=sftp_conn_id)
    paramiko_client = ssh_hook.get_conn()
    sftp_client = paramiko_client.open_sftp()
    sftp_client.chdir(remote_rootdir)
    remote_bytes = sftp_client.stat(remote_filename).st_size
    with tempfile.NamedTemporaryFile(suffix=".gz" if gzip_content else "") as tmpfile:
        if gzip_content:
            with _deterministic_gzip_writer(tmpfile.name) as f_out:
                sftp_client.getfo(remote_filename, f_out)
        else:
            sftp_client.get(remote_filename, tmpfile.name)

        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        s3_hook.load_file(filename=tmpfile.name, key=s3_key, bucket_name=s3_bucket, replace=True)
        log_kwargs = {"s3_key": s3_key, "remote_bytes": remote_bytes}
        if gzip_content:
            log_kwargs["gz_bytes"] = os.path.getsize(tmpfile.name)
        logger.info("Loaded SFTP file to S3", **log_kwargs)


def load_from_s3_to_s3(
    source_aws_conn_id: str,
    dest_aws_conn_id: str,
    source_bucket: str,
    source_key: str,
    dest_bucket: str,
    dest_key: str,
    gzip_content: bool = False,
):
    """Copy an object from one S3-compatible bucket/connection to another.

    For private sources where an external process (outside Airflow) deposits
    raw files into a separate "stash" bucket/connection -- e.g. quartz, whose
    data arrives via a private feed handled elsewhere and is stashed for
    Airflow to pick up. This re-homes that file into our own managed lake
    under our own naming convention, so everything downstream (S3FileMetadata,
    versioning) works exactly like any other source, regardless of how
    unusual the original delivery mechanism is.
    """
    import os
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")

    source_hook = S3Hook(aws_conn_id=source_aws_conn_id)
    with tempfile.NamedTemporaryFile() as tmp:
        source_hook.get_conn().download_file(source_bucket, source_key, tmp.name)
        source_bytes = os.path.getsize(tmp.name)

        if gzip_content:
            with open(tmp.name, "rb") as raw:
                chunks = iter(lambda: raw.read(1024 * 1024), b"")
                with _stream_to_gzip_tempfile(chunks, gzip_content=True) as upload_path:
                    S3Hook(aws_conn_id=dest_aws_conn_id).load_file(
                        filename=upload_path, key=dest_key, bucket_name=dest_bucket, replace=True
                    )
        else:
            S3Hook(aws_conn_id=dest_aws_conn_id).load_file(
                filename=tmp.name, key=dest_key, bucket_name=dest_bucket, replace=True
            )
    logger.info(
        "Copied S3 object between connections",
        source_bucket=source_bucket,
        source_key=source_key,
        dest_bucket=dest_bucket,
        dest_key=dest_key,
        source_bytes=source_bytes,
    )


def concat_csvs_from_s3_to_s3(
    source_aws_conn_id: str,
    dest_aws_conn_id: str,
    source_bucket: str,
    source_keys: list[str],
    dest_bucket: str,
    dest_key: str,
    gzip_content: bool = False,
):
    """Concatenate CSV objects that share one header into one object in another bucket/connection.

    Keeps the header of the first object and removes the header of each later
    object. Raises ValueError if the headers are not the same. One key gives the
    same result as load_from_s3_to_s3.
    """
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")

    source_client = S3Hook(aws_conn_id=source_aws_conn_id).get_conn()
    with contextlib.ExitStack() as stack:
        downloads = []
        for source_key in source_keys:
            tmp = stack.enter_context(tempfile.NamedTemporaryFile())
            source_client.download_file(source_bucket, source_key, tmp.name)
            downloads.append((source_key, tmp.name))
        with _stream_to_gzip_tempfile(_concat_csv_chunks(downloads), gzip_content=gzip_content) as upload_path:
            S3Hook(aws_conn_id=dest_aws_conn_id).load_file(
                filename=upload_path, key=dest_key, bucket_name=dest_bucket, replace=True
            )
    logger.info(
        "Concatenated S3 CSV objects between connections",
        source_bucket=source_bucket,
        source_keys=source_keys,
        dest_bucket=dest_bucket,
        dest_key=dest_key,
    )


def _concat_csv_chunks(downloads: list[tuple[str, str]]) -> Iterator[bytes]:
    """Yield the bytes of each (key, path) CSV in order, with the header only once."""
    header = None
    last_byte = b"\n"
    for source_key, path in downloads:
        with open(path, "rb") as csv_file:
            header_line = csv_file.readline()
            # utf-8-sig removes a BOM, so a BOM on a later file does not cause a mismatch.
            file_header = header_line.decode("utf-8-sig").strip()
            if header is None:
                header = file_header
                chunks = [header_line]
            elif file_header != header:
                raise ValueError(f"CSV header of {source_key!r} does not match the first file: {file_header!r}")
            else:
                chunks = []
            if last_byte != b"\n":
                yield b"\n"
            chunks = itertools.chain(chunks, iter(lambda: csv_file.read(1024 * 1024), b""))
            for chunk in chunks:
                if chunk:
                    last_byte = chunk[-1:]
                    yield chunk


def fetch_fluview_metadata() -> dict:
    """Fetch the current issue, season and location IDs from CDC FluView metadata.

    Returns a dict with:
      - issue: current issue (epiweek) as int, e.g. 202540
      - season_id: current season ID as int
      - tier_ids: geo tier ("nat", "hhs", "cen", "sta") -> CDC region type ID
      - location_ids: geo tier -> sorted list of CDC location IDs
    """
    resp = http_retry.request(
        "GET",
        # The dashboard's API lives at /flu2/ on the site root; /grasp/flu2/ 404s.
        "https://gis.cdc.gov/flu2/GetPhase02InitApp?appVersion=Public",
        headers={"Accept-Encoding": "gzip"},
        timeout=60,
    )
    if "application/json" not in resp.headers.get("Content-Type", ""):
        raise ValueError(f"CDC FluView response was not JSON (content-type: {resp.headers.get('Content-Type')!r})")
    data = resp.json()

    def get_tier_id(name):
        for row in data["regiontypes"]:
            if row["description"] == name:
                return row["regiontypeid"]
        raise ValueError(f"Tier not found in CDC metadata: {name!r}")

    return {
        "issue": int(data["mmwr"][-1]["yearweek"]),
        "season_id": int(data["mmwr"][-1]["seasonid"]),
        "tier_ids": {
            "nat": get_tier_id("National"),
            "hhs": get_tier_id("HHS Regions"),
            "cen": get_tier_id("Census Divisions"),
            "sta": get_tier_id("State"),
        },
        "location_ids": {
            "nat": [0],
            "hhs": sorted(set(row["hhsregionid"] for row in data["hhsregion"])),
            "cen": sorted(set(row["censusregionid"] for row in data["censusregions"])),
            "sta": sorted(set(row["stateid"] for row in data["states"])),
        },
    }


def fetch_fluview_zip(tier_id: int, location_ids: list[int], season_ids: list[int]) -> bytes:
    """POST to CDC FluView and return one geo tier's zip bytes.

    A two-season zip is 0.01 to 0.10 MB per geo tier, about 0.2 MB per pull,
    so it is held in memory.
    """

    def entry(num, name=None):
        return {"ID": num, "Name": name if name else num}

    resp = http_retry.request(
        "POST",
        "https://gis.cdc.gov/flu2/PostPhase02DataDownload",
        json={
            "AppVersion": "Public",
            "DatasourceDT": [entry(1, "ILINet"), entry(0, "WHO_NREVSS")],
            "RegionTypeId": tier_id,
            "SubRegionsDT": [entry(loc) for loc in sorted(location_ids)],
            "SeasonsDT": [entry(s) for s in sorted(season_ids)],
        },
        headers={"Accept-Encoding": "gzip"},
        timeout=60,
    )
    return resp.content


def load_fluview_zip_to_s3(
    aws_conn_id: str, tier_id: int, location_ids: list[int], season_ids: list[int], s3_bucket: str, s3_key: str
) -> None:
    """Download one geo tier's CDC zip and store it in S3 unchanged."""
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    with http_retry.fail_fast_unless_transient("Failed to download CDC FluView zip"):
        zip_bytes = fetch_fluview_zip(tier_id, location_ids, season_ids)
    S3Hook(aws_conn_id=aws_conn_id).load_bytes(zip_bytes, key=s3_key, bucket_name=s3_bucket, replace=True)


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
    import os
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    data = data if isinstance(data, Iterator) else iter(data)

    rows = 0
    with tempfile.NamedTemporaryFile(suffix=".csv.gz") as tmp:
        with _deterministic_gzip_writer(tmp.name, text=True) as f:
            writer = csv.writer(f)
            for row in data:
                writer.writerow(row)
                rows += 1
        gz_bytes = os.path.getsize(tmp.name)

        s3_hook.load_file(filename=tmp.name, key=key, bucket_name=bucket, replace=True)
    logger.info("Saved CSV data to S3", key=key, bucket=bucket, rows=rows, gz_bytes=gz_bytes)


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
    import os
    import tempfile

    import structlog
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    logger = structlog.get_logger("data_loading")
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    data = data if isinstance(data, Iterator) else iter(data)

    rows = 0
    with tempfile.NamedTemporaryFile(suffix=".csv.gz") as tmp:
        with _deterministic_gzip_writer(tmp.name, text=True) as f:
            # Look at the first row to get the header.
            first_row: dict = next(data)
            header = list(first_row.keys())
            # Write header, first row, and the rest.
            writer = csv.DictWriter(f, fieldnames=header)
            writer.writeheader()
            writer.writerow(first_row)
            rows += 1
            for row in data:
                writer.writerow(row)
                rows += 1
        gz_bytes = os.path.getsize(tmp.name)

        s3_hook.load_file(filename=tmp.name, key=key, bucket_name=bucket, replace=True)
    logger.info("Saved CSV data to S3", key=key, bucket=bucket, rows=rows, gz_bytes=gz_bytes)
