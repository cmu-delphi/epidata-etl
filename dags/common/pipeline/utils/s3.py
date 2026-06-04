"""General S3 utilities."""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook


def _s3_storage_options(s3_hook: S3Hook) -> dict[str, str]:
    """Build polars/object_store storage options from an Airflow S3 hook.

    Shared by the read and write helpers so credential handling (including the
    MinIO http endpoint used in local dev) stays in one place.
    """
    creds = s3_hook.get_credentials()
    storage_options = {
        "aws_access_key_id": creds.access_key,
        "aws_secret_access_key": creds.secret_key,
        "aws_region": s3_hook.region_name or "us-east-1",
        # MinIO (local dev) speaks http on a non-AWS endpoint; harmless against real S3.
        "aws_endpoint_url": s3_hook.get_conn().meta.endpoint_url,
        "aws_allow_http": "true",
    }
    if creds.token:
        storage_options["aws_session_token"] = creds.token
    return storage_options


def scan_parquet_from_s3(s3_hook: S3Hook, s3_bucket: str, s3_key: str) -> pl.LazyFrame:
    """Lazily scan a parquet object from S3 via range reads.

    Polars uses object_store under the hood, so operations that only need
    the footer (e.g. `collect_schema`) avoid downloading the full file.
    """
    return pl.scan_parquet(f"s3://{s3_bucket}/{s3_key}", storage_options=_s3_storage_options(s3_hook))


def write_parquet_to_s3(df: pl.DataFrame, s3_hook: S3Hook, s3_bucket: str, s3_key: str) -> None:
    """Write a polars DataFrame to S3 as parquet, overwriting any existing key."""
    df.write_parquet(f"s3://{s3_bucket}/{s3_key}", storage_options=_s3_storage_options(s3_hook))
