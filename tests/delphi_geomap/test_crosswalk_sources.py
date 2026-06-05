"""Unit tests for the S3-backed remote source cache.

The cache talks to S3 (via an Airflow S3Hook) and the network (urllib). Both are
faked here: a tiny in-memory hook records puts/gets, and urllib.urlopen is
monkeypatched so no real fetch happens.
"""

from __future__ import annotations

import io

import pytest

from dags.delphi_geomap import crosswalk_sources
from dags.delphi_geomap.crosswalk_sources import get_or_cache_source


class FakeS3Hook:
    """Minimal stand-in for the bits of S3Hook the cache touches."""

    def __init__(self, initial: dict[str, bytes] | None = None):
        self.store: dict[str, bytes] = dict(initial or {})
        self.loads: list[str] = []  # keys written, in order

    def check_for_key(self, key: str, bucket_name: str) -> bool:
        return key in self.store

    def get_key(self, key: str, bucket_name: str):
        data = self.store[key]

        class _Obj:
            def get(self_inner):
                return {"Body": io.BytesIO(data)}

        return _Obj()

    def load_bytes(self, bytes_data, key, bucket_name, replace=False):
        self.store[key] = bytes_data
        self.loads.append(key)


@pytest.fixture
def no_network(monkeypatch):
    """Make urlopen return canned bytes and count calls."""
    calls = {"n": 0}

    class _Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def fake_urlopen(url, timeout=None):
        calls["n"] += 1
        return _Resp(b"REMOTE:" + url.encode())

    monkeypatch.setattr(crosswalk_sources.urllib.request, "urlopen", fake_urlopen)
    return calls


def test_cache_miss_fetches_and_stores(no_network):
    hook = FakeS3Hook()
    data = get_or_cache_source(hook, "bucket", "geomap/sources", "https://x/state_codes_table.csv")
    assert data == b"REMOTE:https://x/state_codes_table.csv"
    # Stored under {prefix}/{basename}.
    assert hook.loads == ["geomap/sources/state_codes_table.csv"]
    assert no_network["n"] == 1


def test_cache_hit_skips_network(no_network):
    hook = FakeS3Hook({"geomap/sources/state_codes_table.csv": b"CACHED"})
    data = get_or_cache_source(hook, "bucket", "geomap/sources", "https://x/state_codes_table.csv")
    assert data == b"CACHED"
    assert hook.loads == []  # nothing written
    assert no_network["n"] == 0  # network untouched


def test_refresh_overwrites_even_on_hit(no_network):
    hook = FakeS3Hook({"geomap/sources/state_codes_table.csv": b"STALE"})
    data = get_or_cache_source(
        hook, "bucket", "geomap/sources", "https://x/state_codes_table.csv", refresh=True
    )
    assert data == b"REMOTE:https://x/state_codes_table.csv"
    assert no_network["n"] == 1


def test_explicit_filename_disambiguates_same_basename(no_network):
    # Per-year legacy tables share basenames; the year-prefixed filename keeps
    # them from clobbering each other in the cache.
    hook = FakeS3Hook()
    get_or_cache_source(
        hook, "bucket", "geomap/sources", "https://x/2019/fips_zip_table.csv", filename="2019/fips_zip_table.csv"
    )
    get_or_cache_source(
        hook, "bucket", "geomap/sources", "https://x/2020/fips_zip_table.csv", filename="2020/fips_zip_table.csv"
    )
    assert set(hook.store) == {
        "geomap/sources/2019/fips_zip_table.csv",
        "geomap/sources/2020/fips_zip_table.csv",
    }
