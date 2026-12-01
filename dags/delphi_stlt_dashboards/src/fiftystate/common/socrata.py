"""Socrata Open Data API client utilities."""

from __future__ import annotations

import io

import polars as pl
import requests


def bulk_download_url(domain: str, dataset_id: str) -> str:
    """Return the canonical bulk CSV export URL for a Socrata dataset."""
    return f"https://{domain}/api/views/{dataset_id}/rows.csv?accessType=DOWNLOAD"


# ── $limit/$offset paging (CDC-direct NHSN/NSSP/wastewater + PA county snapshot) ──
#
# ~20 pipelines page a Socrata CSV resource via requests.get with identical
# copy-pasted loops: fetch a page, decode just enough to detect the boundary
# (empty page, or a short page = last page), concat. Raw bytes were only ever
# held transiently inside the loop and discarded once concatenated — this pair
# of functions splits that into a raw-capture half (fetch_paged_csv) and a pure
# decode half (decode_paged_csv), so pull_raw() can persist each page's bytes
# before parse() concatenates them. See AGENTS.md.


def fetch_paged_csv(
    url: str,
    params: dict[str, str],
    *,
    limit: int,
    offset_key: str = "$offset",
    limit_key: str = "$limit",
) -> dict[str, bytes]:
    """Page a Socrata CSV endpoint; return one raw CSV byte part per non-empty
    page, keyed by deterministic page_NN.csv names (sorted order == fetch order).

    Mirrors the original per-pipeline loops exactly: a page is decoded
    transiently only to detect the boundary (an empty page is never persisted;
    a page shorter than `limit` is persisted and is the last one fetched).
    """
    parts: dict[str, bytes] = {}
    offset = 0
    page_num = 0
    while True:
        page_params = dict(params)
        page_params[limit_key] = str(limit)
        page_params[offset_key] = str(offset)
        r = requests.get(url, params=page_params, timeout=60)
        r.raise_for_status()
        chunk = pl.read_csv(io.BytesIO(r.content), infer_schema_length=0)
        if len(chunk) == 0:
            break
        parts[f"page_{page_num:02d}.csv"] = r.content
        if len(chunk) < limit:
            break
        offset += limit
        page_num += 1
    return parts


def decode_paged_csv(parts: dict[str, bytes], columns: list[str] | None = None) -> pl.DataFrame:
    """Decode + concat pages produced by fetch_paged_csv, in deterministic part order.

    All columns are read as Utf8 (infer_schema_length=0), matching every
    upstream pipeline this replaces. If `columns` is given, select only the
    ones present, and use it to build the empty-result schema (some pipelines
    document a fixed output schema; others fall back to a schemaless empty frame).
    """
    if not parts:
        return pl.DataFrame(schema={c: pl.Utf8 for c in columns} if columns else None)
    frames = [pl.read_csv(io.BytesIO(parts[name]), infer_schema_length=0) for name in sorted(parts)]
    df = pl.concat(frames)
    if columns:
        available = [c for c in columns if c in df.columns]
        return df.select(available)
    return df
