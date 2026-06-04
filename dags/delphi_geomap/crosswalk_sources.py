"""S3-backed cache for the remote files the crosswalk builds depend on.

The geomap crosswalk builds pull a handful of public files over the network: the
old delphi_utils per-year FIPS/ZIP tables (used to assemble the 2019/2020 legacy
crosswalks), the SEER NCI Health Service Area spreadsheet, and the state/HHS
code tables. Fetching them on every run couples crosswalk production to those
servers staying up and to upstream changing out from under us silently.

This module fetches each remote file once, stores a verbatim copy under a cache
prefix in S3 (geomap/sources/), and serves the cached bytes on later runs. The
cached copy is the build's frozen provenance; pass ``refresh=True`` (wired to the
DAG's ``refresh_source_cache`` param) to re-fetch and overwrite.

Kept thin so the airflow-free `crosswalk_build` module stays unit-testable: the
byte-level caching lives here (S3-aware), while parsing stays in `crosswalk_build`
behind injectable ``source`` arguments.
"""

from __future__ import annotations

import urllib.request
from typing import TYPE_CHECKING

import structlog

if TYPE_CHECKING:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

# Generous timeout: these are small files but the SEER/GitHub hosts can be slow.
_FETCH_TIMEOUT_S = 60


def get_or_cache_source(
    s3_hook: S3Hook,
    s3_bucket: str,
    cache_prefix: str,
    url: str,
    *,
    filename: str | None = None,
    refresh: bool = False,
) -> bytes:
    """Return the bytes of a remote file, caching a copy in S3.

    On a cache hit (object already at ``{cache_prefix}/{filename}``) the cached
    bytes are returned without touching the network. On a miss — or when
    ``refresh`` is set — the file is fetched from ``url``, written to S3, and
    returned. ``filename`` defaults to the last path segment of the URL; pass it
    explicitly to disambiguate files that share a basename (e.g. the per-year
    legacy tables, which are stored under a ``{year}/`` subkey).
    """
    logger = structlog.get_logger("get_or_cache_source")
    filename = filename or url.rsplit("/", 1)[-1]
    cache_key = f"{cache_prefix}/{filename}"

    if not refresh and s3_hook.check_for_key(cache_key, s3_bucket):
        logger.info("Source cache hit", url=url, cache_key=cache_key)
        return s3_hook.get_key(cache_key, s3_bucket).get()["Body"].read()

    logger.info("Source cache miss; fetching", url=url, cache_key=cache_key, refresh=refresh)
    with urllib.request.urlopen(url, timeout=_FETCH_TIMEOUT_S) as resp:  # noqa: S310 - trusted public URLs
        data = resp.read()
    s3_hook.load_bytes(data, key=cache_key, bucket_name=s3_bucket, replace=True)
    logger.info("Cached source", url=url, cache_key=cache_key, n_bytes=len(data))
    return data
