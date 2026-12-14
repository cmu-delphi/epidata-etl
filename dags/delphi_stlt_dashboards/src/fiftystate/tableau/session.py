"""Tableau session over plain HTTP: no browser.

A Tableau Public view (and Tableau Server views that allow guest access) hands
out a session with `startSession`, returns the whole dashboard with
`bootstrapSession`, and accepts the same commands the page's own controls
send (a filter change, a parameter change). Each response carries the data of
every worksheet on the dashboard, in the columnar format `bootstrap.py`
decodes.

    parts = fetch_session("https://public.tableau.com", "Workbook", "View", commands={
        "deaths": categorical_filter("Sheet", "View", "[ds].[none:Metric:nk]", ["Deaths"]),
    })
    frames = decode_session(parts)   # {"layout": {worksheet: DataFrame}, "deaths": {...}}

`fetch_session` returns the unmodified response bodies (for the raw archive);
`decode_session` is the parse step. Commands change the session's state, so
each one starts from the state the previous one left.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import polars as pl
import requests

from fiftystate.tableau.bootstrap import _UA

LAYOUT_PART = "layout"

#: Large enough that no worksheet is cut down to fit a small window.
_PORT_SIZE = json.dumps({"w": 1600, "h": 2400})


def categorical_filter(worksheet: str, dashboard: str, field: str, values: list[str]) -> tuple[str, dict[str, str]]:
    """The command a filter control sends: keep only `values` of `field` (its full name, `[datasource].[none:Name:nk]`)."""
    return "tabdoc/categorical-filter", {
        "visualIdPresModel": json.dumps({"worksheet": worksheet, "dashboard": dashboard}),
        "globalFieldName": field,
        "membershipTarget": "filter",
        "filterUpdateType": "filter-replace",
        "filterValues": json.dumps(values),
    }


def fetch_session(
    host: str,
    workbook: str,
    view: str,
    *,
    commands: dict[str, tuple[str, dict[str, str]]] | Callable[[bytes], dict[str, tuple[str, dict[str, str]]]] | None = None,
    timeout: int = 120,
) -> dict[str, bytes]:
    """Open a session on `{host}/views/{workbook}/{view}`, run `commands` in order, return every response body.

    The first part, `LAYOUT_PART`, is the dashboard as it first loads; the
    rest are keyed by the names in `commands`. `commands` may instead be a
    function of the first part's body, for commands that name something only
    the dashboard itself gives (a filter field whose name holds a datasource id).
    """
    root = f"{host}/vizql/w/{workbook}/v/{view}"
    http = requests.Session()
    http.headers["User-Agent"] = _UA

    started = http.post(f"{root}/startSession/viewing", params={":embed": "y", ":showVizHome": "no"}, timeout=timeout)
    started.raise_for_status()
    config = started.json()
    session = f"{root}/sessions/{config['sessionid']}"
    # Requests of one session must reach the server that holds it.
    http.headers["global-session-header"] = started.headers.get("global-session-header", "")
    http.headers["X-Tsi-Active-Tab"] = config["sheetId"]

    layout = http.post(
        f"{root}/bootstrapSession/sessions/{config['sessionid']}",
        data={
            "sheet_id": config["sheetId"],
            "stickySessionKey": config["stickySessionKey"],
            "showParams": config["showParams"],
            "worksheetPortSize": _PORT_SIZE,
            "dashboardPortSize": _PORT_SIZE,
            "clientDimension": _PORT_SIZE,
            "renderMapsClientSide": "true",
            "isBrowserRendering": "true",
            "browserRenderingThreshold": "100",
            "formatDataValueLocally": "false",
            "locale": "en_US",
            "language": "en",
        },
        timeout=timeout,
    )
    layout.raise_for_status()
    parts = {LAYOUT_PART: layout.content}

    if callable(commands):
        commands = commands(layout.content)
    for name, (command, fields) in (commands or {}).items():
        if name == LAYOUT_PART:
            raise ValueError(f"a command cannot be named {LAYOUT_PART!r}")
        # The server reads these as multipart form fields.
        response = http.post(f"{session}/commands/{command}", files={k: (None, v) for k, v in fields.items()}, timeout=timeout)
        response.raise_for_status()
        if b"paneColumnsData" not in response.content:
            raise RuntimeError(f"Tableau command {name!r} ({command}) on {workbook}/{view} returned no worksheet data")
        parts[name] = response.content
    return parts


def decode_session(parts: dict[str, bytes]) -> dict[str, dict[str, pl.DataFrame]]:
    """Decode `fetch_session`'s parts: part name -> worksheet name -> rows.

    Works on the parsed JSON rather than through `bootstrap.decode_worksheets`,
    which reads only a worksheet's first pane: a worksheet drawn as several
    panes (one per season, say) has rows in each of them.
    """
    pools: dict[str, dict[str, list[Any]]] = {}  # segment id -> data type -> values, across the session so far
    out: dict[str, dict[str, pl.DataFrame]] = {}
    for name in [LAYOUT_PART, *(n for n in parts if n != LAYOUT_PART)]:
        segments, worksheets = _layout_models(parts[name]) if name == LAYOUT_PART else _command_models(parts[name])
        for key, segment in segments.items():
            if segment is None:  # a command response can list a segment it leaves as it was
                continue
            columns: dict[str, list[Any]] = {}
            for column in segment.get("dataColumns", []):
                columns.setdefault(column["dataType"], []).extend(column["dataValues"])
            pools[key] = columns
        values: dict[str, list[Any]] = {}
        for key in sorted(pools, key=int):
            for data_type, column in pools[key].items():
                values.setdefault(data_type, []).extend(column)
        out[name] = {sheet: _worksheet_rows(model, values) for sheet, model in worksheets.items()}
    return out


def _layout_models(body: bytes) -> tuple[dict[str, Any], dict[str, Any]]:
    """Data segments and each worksheet's `paneColumnsData` from a bootstrap body: `<length>;<json><length>;<json>`."""
    text = body.decode("utf-8")
    documents = []
    while text:
        length, _, rest = text.partition(";")
        documents.append(json.loads(rest[: int(length)]))
        text = rest[int(length) :]
    models = documents[1]["secondaryInfo"]["presModelMap"]
    segments = models["dataDictionary"]["presModelHolder"]["genDataDictionaryPresModel"]["dataSegments"]
    sheets = models["vizData"]["presModelHolder"]["genPresModelMapPresModel"]["presModelMap"]
    return segments, {
        name: holder["presModelHolder"]["genVizDataPresModel"]["paneColumnsData"]
        for name, holder in sheets.items()
        if holder["presModelHolder"]["genVizDataPresModel"].get("paneColumnsData")
    }


def _command_models(body: bytes) -> tuple[dict[str, Any], dict[str, Any]]:
    """The same from a command response, where worksheets hang off the dashboard's zones."""
    application = json.loads(body)["vqlCmdResponse"]["layoutStatus"]["applicationPresModel"]
    worksheets = {}
    for zone in application["workbookPresModel"]["dashboardPresModel"]["zones"].values():
        columns = zone.get("presModelHolder", {}).get("visual", {}).get("vizData", {}).get("paneColumnsData")
        if columns and zone.get("worksheet"):
            worksheets[zone["worksheet"]] = columns
    return application.get("dataDictionary", {}).get("dataSegments", {}), worksheets


def _worksheet_rows(model: dict[str, Any], pools: dict[str, list[Any]]) -> pl.DataFrame:
    """One worksheet's rows, every pane. Numbers come from their typed pool; anything else as the page shows it.

    Panes can hold different fields (a line and the shaded bands behind it are two panes of one worksheet): a
    field is null on the rows of a pane that does not have it.
    """
    strings = pools.get("cstring", [])
    panes = model["paneColumnsList"]
    columns: dict[str, dict[int, list[Any]]] = {}  # caption -> pane -> values
    for column in model["vizDataColumns"]:
        caption = column.get("fieldCaption")
        if not caption:
            continue
        if caption in columns:  # two fields can share a caption (a sum and its percent of total)
            caption = column.get("fn") or f"{caption}#{len(columns)}"
        pool = pools.get(column["dataType"], [])
        numeric = column["dataType"] in ("integer", "real")
        by_pane: dict[int, list[Any]] = {}
        for pane, index in zip(column["paneIndices"], column["columnIndices"], strict=True):
            cells = panes[pane]["vizPaneColumns"][index]
            if numeric and cells.get("valueIndices"):
                by_pane[pane] = [pool[i] for i in cells["valueIndices"]]
            else:
                # An alias is an index into the column's own pool, or, when negative, a display string.
                by_pane[pane] = [pool[i] if i >= 0 else strings[-i - 1] for i in cells["aliasIndices"]]
        columns[caption] = by_pane
    out: dict[str, list[Any]] = {caption: [] for caption in columns}
    for pane in range(len(panes)):
        lengths = {len(by_pane[pane]) for by_pane in columns.values() if pane in by_pane}
        if len(lengths) > 1:
            raise ValueError(f"Tableau worksheet pane {pane} has columns of different lengths: {sorted(lengths)}")
        rows = lengths.pop() if lengths else 0
        for caption, by_pane in columns.items():
            out[caption].extend(by_pane.get(pane, [None] * rows))
    return pl.DataFrame(out, strict=False)
