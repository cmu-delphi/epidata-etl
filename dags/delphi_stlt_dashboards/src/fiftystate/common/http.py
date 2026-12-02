"""Common HTTP fetch and checksum-dedup utilities for raw data sources."""

from __future__ import annotations

import hashlib
from pathlib import Path

import requests

from fiftystate.common.paths import pipeline_output_dir

_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
}


def fetch_bytes(url: str, *, timeout: int = 120) -> bytes:
    response = requests.get(url, headers=_HEADERS, timeout=timeout)
    response.raise_for_status()
    return response.content


def checksum(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def latest_parquet(state: str, source: str, name: str) -> Path | None:
    directory = pipeline_output_dir(state, source, layer="raw")
    candidates = sorted(directory.glob(f"{name}_*.parquet"))
    return candidates[-1] if candidates else None


def latest_checksum(state: str, source: str, name: str) -> str | None:
    path = latest_parquet(state, source, name)
    if path is None:
        return None
    sidecar = path.with_suffix(".parquet.sha256")
    if not sidecar.exists():
        return None
    return sidecar.read_text().strip()


def save_checksum(parquet_path: Path, digest: str) -> None:
    sidecar = parquet_path.with_suffix(".parquet.sha256")
    sidecar.write_text(digest)
