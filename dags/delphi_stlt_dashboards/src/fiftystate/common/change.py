"""Cheap "has upstream changed?" checks: one small metadata request per platform.

Each returns a token (the platform's own last-modified time, as text) that changes
when the data does. A scheduler compares it with the token it saw at its last pull
and pulls only when they differ, so a source that updates weekly costs its host a
few kilobytes per look instead of the whole download. Used by `Pipeline.change_token`.

Power BI and Tableau have no such check: Power BI's refresh time moves when the
model refreshes, whether or not the data changed, and the call that returns it is
megabytes; a Tableau session's first response is the whole dashboard.
"""

from __future__ import annotations

import json

from fiftystate.common.http import fetch_bytes

_TIMEOUT = 30


def _json(url: str) -> dict:
    data = json.loads(fetch_bytes(url, timeout=_TIMEOUT))
    if not isinstance(data, dict) or "error" in data:
        raise RuntimeError(f"unexpected metadata from {url}: {str(data)[:200]}")
    return data


def ckan_resource_token(portal: str, resource_id: str) -> str:
    """`last_modified` of a CKAN resource (data.chhs.ca.gov)."""
    result = _json(f"{portal}/api/3/action/resource_show?id={resource_id}")["result"]
    return str(result["last_modified"])


def socrata_token(domain: str, dataset_ids: list[str]) -> str:
    """`rowsUpdatedAt` of each Socrata dataset, joined."""
    return ",".join(str(_json(f"https://{domain}/api/views/{dataset_id}.json")["rowsUpdatedAt"]) for dataset_id in dataset_ids)


def arcgis_item_token(data_url: str) -> str:
    """`modified` of an ArcGIS Online item, from its `…/content/items/<id>/data` download URL."""
    return str(_json(f"{data_url.removesuffix('/data')}?f=json")["modified"])


def arcgis_layers_token(layer_urls: list[str]) -> str:
    """`dataLastEditDate` (else `lastEditDate`) of each feature layer (`…/FeatureServer/<n>`), joined."""
    tokens = []
    for url in layer_urls:
        info = _json(f"{url}?f=json").get("editingInfo") or {}
        tokens.append(str(info.get("dataLastEditDate") or info["lastEditDate"]))
    return ",".join(tokens)
