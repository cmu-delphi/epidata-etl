"""Tableau JS API helpers, both the modern v3 web-component and the legacy VizManager API.

Two unrelated JS APIs show up across the state Tableau scrapers:

  - **v3 web component** (``<tableau-viz>``): modern embeds expose the
    workbook through the custom element's internal impl,
    ``document.querySelector('tableau-viz')._vizImpl._workbookImpl`` — see
    ``activate_sheet_v3``. This is the only API modern embeds populate.

  - **Legacy VizManager** (``tableau.VizManager.getVizs()[0]``): the
    Tableau v1/v2 embedding API. Some *older* Tableau Server embeds still use
    this and it's the only way to reach ``changeParameterValueAsync`` /
    ``getSummaryDataAsync`` on those pages (see ``legacy_change_parameter_value``,
    ``legacy_get_summary_data``).

Root cause of the id/or breakage this module fixes: both called
``tableau.VizManager.getVizs()[0]`` against dashboards that actually render
via the modern v3 ``<tableau-viz>`` web component, which never populates
``window.tableau.VizManager`` — so the call returns null and blows up with a
TypeError downstream. Callers must know which API a given dashboard actually
uses; there is no reliable feature-detection because a stale ``tableau``
global can be present-but-empty.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("fiftystate.tableau.jsapi")


async def activate_sheet_v3(page: Any, sheet_name: str, *, selector: str = "tableau-viz") -> None:
    """Activate a dashboard sheet/tab via the v3 ``<tableau-viz>`` web component.

    Raises RuntimeError if the element or its internal workbook impl isn't
    present (e.g. page hasn't finished loading, or the embed isn't v3).
    """
    result = await page.evaluate(
        """
        async (args) => {
            const [selector, sheetName] = args;
            try {
                const el = document.querySelector(selector);
                if (!el) return {ok: false, error: `${selector} element not found`};
                const wb = el._vizImpl && el._vizImpl._workbookImpl;
                if (!wb) return {ok: false, error: 'workbook impl not available on v3 element'};
                await wb.activateSheetAsync(sheetName);
                return {ok: true};
            } catch (e) {
                return {ok: false, error: e.toString()};
            }
        }
        """,
        [selector, sheet_name],
    )
    if not result.get("ok"):
        raise RuntimeError(f"activate_sheet_v3({sheet_name!r}) failed: {result.get('error')}")


async def legacy_change_parameter_value(page_or_frame: Any, param_name: str, value: str) -> None:
    """Change a workbook parameter via the legacy ``tableau.VizManager`` API."""
    result = await page_or_frame.evaluate(
        """
        async (args) => {
            const [paramName, value] = args;
            try {
                const viz = tableau.VizManager.getVizs()[0];
                const wb = viz.getWorkbook();
                if (typeof wb.changeParameterValueAsync !== 'function') {
                    return {ok: false, error: 'changeParameterValueAsync unavailable'};
                }
                await wb.changeParameterValueAsync(paramName, value);
                return {ok: true};
            } catch (e) {
                return {ok: false, error: e.toString()};
            }
        }
        """,
        [param_name, value],
    )
    if not result.get("ok"):
        raise RuntimeError(f"legacy_change_parameter_value({param_name!r}, {value!r}) failed: {result.get('error')}")


async def legacy_get_summary_data(
    page_or_frame: Any,
    worksheet_name: str,
    *,
    max_rows: int = 0,
    ignore_aliases: bool = False,
    ignore_selection: bool = True,
) -> dict[str, Any]:
    """Fetch a worksheet's summary data via the legacy ``tableau.VizManager`` API.

    Returns ``{"columns": [field_name, ...], "rows": [[formatted_value, ...], ...]}``
    — callers zip columns with each row themselves, since the shape needed
    (which columns matter, how to combine them) is state/view-specific.
    Raises RuntimeError (including when ``tableau.VizManager`` is unavailable,
    e.g. against a v3-only embed — use ``activate_sheet_v3`` instead in that case).
    """
    result = await page_or_frame.evaluate(
        """
        async (args) => {
            const [worksheetName, maxRows, ignoreAliases, ignoreSelection] = args;
            try {
                const viz = tableau.VizManager.getVizs()[0];
                const sheet = viz.getWorkbook().getActiveSheet();
                const ws = sheet.getWorksheets().find(w => w.getName() === worksheetName);
                if (!ws) return {ok: false, error: `worksheet not found: ${worksheetName}`};
                const data = await ws.getSummaryDataAsync({
                    maxRows: maxRows, ignoreAliases: ignoreAliases, ignoreSelection: ignoreSelection,
                });
                const rows = data.getData().map(row => row.map(cell => cell?.formattedValue ?? null));
                const columns = data.getColumns().map(c => c.getFieldName());
                return {ok: true, columns: columns, rows: rows};
            } catch (e) {
                return {ok: false, error: e.toString()};
            }
        }
        """,
        [worksheet_name, max_rows, ignore_aliases, ignore_selection],
    )
    if not result.get("ok"):
        raise RuntimeError(f"legacy_get_summary_data({worksheet_name!r}) failed: {result.get('error')}")
    return {"columns": result["columns"], "rows": result["rows"]}


def rows_to_dicts(summary: dict[str, Any]) -> list[dict[str, Any]]:
    """Zip a ``legacy_get_summary_data`` result into a list of column-name -> value dicts."""
    columns = summary["columns"]
    return [dict(zip(columns, row)) for row in summary["rows"]]
