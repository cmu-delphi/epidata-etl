"""ArcGIS FeatureServer table/layer query helpers (raw page capture + decode)."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlencode

import polars as pl

from fiftystate.common.http import fetch_bytes

#: Requested page size. Servers cap it at their own maxRecordCount (often
#: 1000), so paging advances by the rows actually returned.
_PAGE_SIZE = 2000


def fetch_table_pages(
    feature_server_url: str,
    layer_id: int = 0,
    *,
    where: str = "1=1",
    out_fields: str = "*",
    order_by: str | None = None,
) -> dict[str, bytes]:
    """Page a FeatureServer query; return each non-empty page's unmodified JSON
    body keyed `page_NN.json`. Pass `order_by` (e.g. the object-id field) so
    page contents are deterministic across pulls.
    """
    endpoint = f"{feature_server_url}/{layer_id}/query"
    parts: dict[str, bytes] = {}
    offset = 0

    while True:
        params: dict[str, Any] = {
            "where": where,
            "outFields": out_fields,
            "returnGeometry": "false",
            "f": "json",
            "resultOffset": offset,
            "resultRecordCount": _PAGE_SIZE,
        }
        if order_by:
            params["orderByFields"] = order_by
        content = fetch_bytes(f"{endpoint}?{urlencode(params)}")
        data = json.loads(content)
        # ArcGIS reports query errors in a 200 response body.
        if "error" in data:
            raise RuntimeError(f"ArcGIS query error from {endpoint}: {data['error']}")

        features = data.get("features", [])
        if not features:
            break
        parts[f"page_{len(parts):02d}.json"] = content

        if not data.get("exceededTransferLimit") and len(features) < _PAGE_SIZE:
            break
        offset += len(features)

    return parts


def decode_table_pages(parts: dict[str, bytes]) -> pl.DataFrame:
    """Concat the `attributes` of every page from `fetch_table_pages` into one
    frame. Values are kept as-is (dates stay epoch milliseconds).
    """
    records: list[dict[str, Any]] = []
    for name in sorted(parts):
        data = json.loads(parts[name])
        records.extend(f["attributes"] for f in data.get("features", []))

    if not records:
        return pl.DataFrame()

    return pl.from_dicts(records, infer_schema_length=len(records))


def query_table(
    feature_server_url: str,
    layer_id: int = 0,
    *,
    where: str = "1=1",
    out_fields: str = "*",
    order_by: str | None = None,
) -> pl.DataFrame:
    """Fetch + decode in one call, for one-off scripts that don't need raw pages."""
    parts = fetch_table_pages(feature_server_url, layer_id, where=where, out_fields=out_fields, order_by=order_by)
    return decode_table_pages(parts)
