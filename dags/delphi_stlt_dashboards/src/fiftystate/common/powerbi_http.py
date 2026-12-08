"""Power BI "publish to web" reports over plain HTTP: no browser.

A public report link (`https://app.powerbigov.us/view?r=<token>`, or
`app.powerbi.com`) carries a resource key. With that key in the
`X-PowerBI-ResourceKey` header, the report's API serves the report's data
model (`conceptualschema`) and answers queries against it (`querydata`), the
same calls the page makes. So instead of replaying each chart's query, this
asks for whole tables of the model:

    parts = fetch_tables(url, ["Death Counts", "New Hosp (3)"])   # raw response bodies
    deaths = decode_table(parts["Death Counts"])                   # one column per model column

`fiftystate.common.powerbi` (Playwright capture of the page's own queries)
stays the tool for a report whose numbers exist only as measures inside
visuals. Responses here have the same DSR format, decoded by that module.

A table query returns the distinct combinations of the columns asked for, so
a table with duplicate rows comes back without them, and at most `_MAX_ROWS`.
"""

from __future__ import annotations

import base64
import json
import re
from typing import Any

import polars as pl
import requests

from fiftystate.common.http import _HEADERS
from fiftystate.common.powerbi import col_names, decode_flat_rows

SCHEMA_PART = "_schema"
_MAX_ROWS = 30_000


def _report(url: str, timeout: int) -> tuple[str, str, int]:
    """(API base, resource key, model id) of a public report link."""
    token = url.split("r=", 1)[1].split("&", 1)[0]
    key = json.loads(base64.b64decode(token + "=" * (-len(token) % 4)))["k"]
    page = requests.get(url, headers=_HEADERS, timeout=timeout)
    page.raise_for_status()
    cluster = re.search(r"resolvedClusterUri\s*=\s*'([^']+)'", page.text)
    if cluster is None:
        raise RuntimeError(f"Power BI page names no cluster: {url}")
    api = cluster.group(1).replace("-redirect", "-api").rstrip("/")
    report = requests.get(
        f"{api}/public/reports/{key}/modelsAndExploration",
        params={"preferReadOnlySession": "true"},
        headers={**_HEADERS, "X-PowerBI-ResourceKey": key},
        timeout=timeout,
    )
    report.raise_for_status()
    return api, key, report.json()["models"][0]["id"]


def _table_query(model_id: int, table: str, columns: list[str]) -> dict[str, Any]:
    select = [
        {"Column": {"Expression": {"SourceRef": {"Source": "t"}}, "Property": column}, "Name": f"{table}.{column}"}
        for column in columns
    ]
    command = {
        "Query": {"Version": 2, "From": [{"Name": "t", "Entity": table, "Type": 0}], "Select": select},
        "Binding": {
            "Primary": {"Groupings": [{"Projections": list(range(len(columns)))}]},
            "DataReduction": {"DataVolume": 3, "Primary": {"Window": {"Count": _MAX_ROWS}}},
            "Version": 1,
        },
    }
    query = {"QueryId": "", "ApplicationContext": {}, "Query": {"Commands": [{"SemanticQueryDataShapeCommand": command}]}}
    return {"version": "1.0.0", "cancelQueries": [], "modelId": model_id, "queries": [query]}


def fetch_tables(url: str, tables: list[str], *, timeout: int = 120) -> dict[str, bytes]:
    """Fetch every visible column of each named table of a public report's model.

    Returns the unmodified response bodies keyed by table name, plus the
    model's schema under `SCHEMA_PART`.
    """
    api, key, model_id = _report(url, timeout)
    headers = {**_HEADERS, "X-PowerBI-ResourceKey": key}
    schema = requests.post(f"{api}/public/reports/conceptualschema", json={"modelIds": [model_id]}, headers=headers, timeout=timeout)
    schema.raise_for_status()
    entities = {entity["Name"]: entity for entity in schema.json()["schemas"][0]["schema"]["Entities"]}
    parts = {SCHEMA_PART: schema.content}
    for table in tables:
        if table not in entities:
            raise RuntimeError(f"Power BI model has no table {table!r}; it has {sorted(entities)}")
        columns = [p["Name"] for p in entities[table]["Properties"] if "Column" in p and not p.get("Hidden")]
        response = requests.post(
            f"{api}/public/reports/querydata",
            params={"synchronous": "true"},
            json=_table_query(model_id, table, columns),
            headers=headers,
            timeout=timeout,
        )
        response.raise_for_status()
        if b'"dsr"' not in response.content:
            raise RuntimeError(f"Power BI query for table {table!r} returned no data: {response.content[:300]!r}")
        parts[table] = response.content
    return parts


def decode_table(body: bytes) -> pl.DataFrame:
    """One `fetch_tables` part as a frame, columns named as in the model (without the table prefix)."""
    response = json.loads(body)
    names = [name.split(".", 1)[1] for name in col_names(response)]
    rows = decode_flat_rows(response)
    if any(len(row) != len(names) for row in rows):
        raise ValueError("Power BI rows do not match the query's columns")
    # A column can mix numbers and numbers-as-text, so everything is read as text; callers cast.
    return pl.DataFrame(
        {name: [None if row[i] is None else str(row[i]) for row in rows] for i, name in enumerate(names)},
        schema={name: pl.String for name in names},
    )
