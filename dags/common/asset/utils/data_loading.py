"""Functions for moving data between different storage systems."""

from __future__ import annotations

import contextlib
import csv
import gzip
import io
from typing import Any, Iterable, Iterator, Literal

from airflow.sdk.exceptions import AirflowFailException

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
    import requests

    from dags.common.asset.hooks.socrata_hook import SocrataHook
    from dags.common.asset.utils.helper_functions import is_transient_http_error

    try:
        return SocrataHook(socrata_conn_id).get_data(dataset_id)
    except requests.exceptions.RequestException as e:
        if is_transient_http_error(e):
            raise  # retryable; leave it to Airflow task retries
        raise AirflowFailException(f"Failed to download file from Socrata: {e}") from e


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


def fetch_fluview_metadata() -> dict:
    """Fetch current issue, season, and location IDs from CDC FluView.

    Returns a dict with:
      - issue: current epiweek as int (e.g. 202540)
      - season_id: current season ID as int
      - tier_ids: dict mapping geo tier name ("nat","hhs","cen","sta") to CDC region type ID
      - location_ids: dict mapping geo tier name to sorted list of CDC location IDs
    """
    import requests

    resp = requests.get(
        # CDC moved the GRASP FluView API off the /grasp path prefix (mid-2026);
        # the dashboard now calls /flu2/... at the site root. The old
        # /grasp/flu2/... path 404s.
        "https://gis.cdc.gov/flu2/GetPhase02InitApp?appVersion=Public",
        headers={"User-Agent": "delphibot/1.0 (+https://delphi.cmu.edu/)"},
    )
    resp.raise_for_status()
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
    """POST to CDC FluView and return raw zip bytes for one geo tier.

    Measured zip sizes across 2 seasons (2025-03):
      nat: ~0.01 MB, hhs: ~0.05 MB, cen: ~0.04 MB, sta: ~0.10 MB
    Total across all 4 geo tiers: ~0.20 MB compressed. Safe to hold in memory.
    """
    import requests

    def entry(num, name=None):
        return {"ID": num, "Name": name if name else num}

    resp = requests.post(
        "https://gis.cdc.gov/flu2/PostPhase02DataDownload",  # off /grasp since mid-2026; see fetch_fluview_metadata
        json={
            "AppVersion": "Public",
            "DatasourceDT": [entry(1, "ILINet"), entry(0, "WHO_NREVSS")],
            "RegionTypeId": tier_id,
            "SubRegionsDT": [entry(loc) for loc in sorted(location_ids)],
            "SeasonsDT": [entry(s) for s in sorted(season_ids)],
        },
        headers={"User-Agent": "delphibot/1.0 (+https://delphi.cmu.edu/)"},
    )
    resp.raise_for_status()
    return resp.content


def extract_sheet_from_fluview_zip(zip_bytes: bytes, sheet_name: str) -> Iterator[list[str]]:
    """Yield CSV rows from a named sheet inside a FluView zip.

    Measured uncompressed sheet sizes across 2 seasons (2025-03):
                              nat     hhs     cen     sta
      ILINet.csv:            6 KB    60 KB   61 KB  235 KB
      Clinical labs:         5 KB    47 KB   48 KB  174 KB
      Public health labs:    4 KB    37 KB   39 KB    7 KB
    Total uncompressed across all geo tiers and sheets: ~723 KB. Safe to hold in memory.
    """
    import io
    import zipfile

    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        with zf.open(sheet_name) as f:
            yield from csv.reader(io.StringIO(f.read().decode("utf-8")))


def load_fluview_tier_to_s3(
    aws_conn_id: str,
    tier_id: int,
    location_ids: list[int],
    season_ids: list[int],
    s3_bucket: str,
    s3_keys: dict[str, str],
) -> None:
    """Download one FluView geo tier and store all 3 signal sheets to S3 as csv.gz.

    ``s3_keys`` maps sheet name (ilinet / resp_lab_clinical / resp_lab_ph) to the
    S3 key to store that sheet under. Downloads the zip once and extracts each
    sheet to avoid redundant HTTP requests. All data fits comfortably in memory
    (~0.20 MB compressed total across all 4 geo tiers).
    """
    sheet_names = {
        "ilinet": "ILINet.csv",
        "resp_lab_clinical": "ICL_NREVSS_Clinical_Labs.csv",
        "resp_lab_ph": "ICL_NREVSS_Public_Health_Labs.csv",
    }
    zip_bytes = fetch_fluview_zip(tier_id, location_ids, season_ids)
    for sheet, s3_key in s3_keys.items():
        rows = extract_sheet_from_fluview_zip(zip_bytes, sheet_names[sheet])
        load_list_iterator_to_s3_csv_gz(aws_conn_id=aws_conn_id, data=rows, key=s3_key, bucket=s3_bucket)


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
