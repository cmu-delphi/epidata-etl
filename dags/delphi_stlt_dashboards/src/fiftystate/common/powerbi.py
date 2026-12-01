"""Shared Playwright + DSR-decode utilities for Power BI GovCloud dashboards.

Several states publish flu surveillance via Power BI embedded at
app.powerbigov.us (Azure Government Cloud). Data APIs live at
wabi-us-gov-{region}-api.analysis.usgovcloudapi.net/public/reports/querydata.

DSR (Data Summary Result) format overview
------------------------------------------
Each querydata response has shape:
  {"results": [{"result": {"data": {"descriptor": {"Select": [...]}, "dsr": {...}}}}]}

descriptor.Select[i].Name gives the column name for index i, and
Select[i].Value its DSR slot ("G0", "M0", ...).

dsr.DS is a list of datasets; each dataset has a PH (primary header) array.
PH[0].DM0 is the list of row objects. SH[0].DM1 (when present) lists the
members of the secondary hierarchy (chart series / matrix columns).

Rows. The first row carries a schema "S" (e.g. [{"N": "G0"}, {"N": "M0"}]);
columns are in S order, which is NOT the Select order. Per row:
  - "R" is a bitmask: bit j set = column j equals the previous row's value.
  - "Ø" is a bitmask: bit j set = column j is null.
  - Other columns come from a key named after the column ("G0": ...) or,
    in order, from the "C" array.
  - A column whose schema entry has "DN" holds an index into ValueDicts[DN].

X items (intersections with the SH members), inside a row's "X" list:
  - The first X item carries its own schema "S" (e.g. [{"N": "M1"}]) and the
    same R / Ø / named-key / C rules apply over that schema.
  - Position: "I" when present (an index into SH members), else previous + 1.
    Positions with no X item have no value (None), never a carried value.
  - "R" repeats the previous X item in stream order — the item just before
    it, which for a row's first item is the last item of the previous row.
    Checked against SD's season-totals table and CT's rolling-365 total.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import Any

from fiftystate.common.raw import RawArtifact

logger = logging.getLogger("fiftystate.common.powerbi")


# ── Raw artifact (de)serialization ──────────────────────────────────────────
# Captured querydata JSON responses (pre-decode) are the genuine raw artifact
# for Power BI sources — see AGENTS.md. Shared here
# since every Power BI pipeline's pull_raw()/parse() does exactly this.


def responses_to_artifact(responses: list[dict[str, Any]]) -> RawArtifact:
    """Wrap captured querydata JSON responses as a RawArtifact, one part per response."""
    width = max(len(str(len(responses) - 1)), 1)
    parts = {f"response_{i:0{width}d}.json": json.dumps(r).encode("utf-8") for i, r in enumerate(responses)}
    return RawArtifact(parts=parts)


def artifact_to_responses(raw: RawArtifact) -> list[dict[str, Any]]:
    """Reconstruct the ordered list of querydata responses from a persisted RawArtifact."""
    return [json.loads(raw.parts[key]) for key in sorted(raw.parts)]

_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)


# ── Playwright helpers ──────────────────────────────────────────────────────


def fetch_pbi_responses(
    url: str,
    *,
    tab_label: str | None = None,
    initial_wait_ms: int = 12_000,
    tab_wait_ms: int = 8_000,
) -> list[dict[str, Any]]:
    """Load a Power BI GovCloud URL and return all querydata JSON responses.

    If tab_label is given, click that tab after initial load and capture
    additional responses triggered by the tab navigation.
    """
    return asyncio.run(_async_fetch(url, tab_label=tab_label, initial_wait_ms=initial_wait_ms, tab_wait_ms=tab_wait_ms))


async def _async_fetch(
    url: str,
    *,
    tab_label: str | None,
    initial_wait_ms: int,
    tab_wait_ms: int,
) -> list[dict[str, Any]]:
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise ImportError(
            "playwright is required. Install with: pip install playwright && playwright install chromium"
        ) from exc

    captured: list[dict[str, Any]] = []

    async def on_response(resp: Any) -> None:
        if "querydata" in resp.url and resp.status == 200:
            try:
                body = await resp.body()
                captured.append(json.loads(body))
            except Exception:
                pass

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True)
        ctx = await browser.new_context(
            user_agent=_UA,
            viewport={"width": 1440, "height": 900},
        )
        page = await ctx.new_page()
        page.on("response", on_response)

        logger.info("loading Power BI URL: %s", url[:80])
        await page.goto(url, wait_until="domcontentloaded", timeout=60_000)
        await page.wait_for_timeout(initial_wait_ms)

        if tab_label:
            tab_el = await page.query_selector(f'text="{tab_label}"')
            if tab_el is None:
                raise RuntimeError(f"Power BI tab not found: {tab_label!r}")
            logger.info("clicking tab: %s", tab_label)
            await tab_el.click()
            await page.wait_for_timeout(tab_wait_ms)

        await browser.close()

    logger.info("captured %d querydata responses", len(captured))
    return captured


# ── DSR column-name extraction ──────────────────────────────────────────────


def col_names(response: dict[str, Any]) -> list[str]:
    """Return ordered column names from a querydata response."""
    data = response.get("results", [{}])[0].get("result", {}).get("data", {})
    selects = data.get("descriptor", {}).get("Select", [])
    return [s.get("Name", f"col{i}") for i, s in enumerate(selects)]


def ds_list(response: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the DS array from a querydata response."""
    data = response.get("results", [{}])[0].get("result", {}).get("data", {})
    return data.get("dsr", {}).get("DS", [])


# ── DSR row / X-item reader ─────────────────────────────────────────────────


def _read_item(item: dict[str, Any], schema: list[dict[str, Any]], prev: list[Any] | None) -> list[Any]:
    """Decode one row or X item over `schema`, applying the R (repeat) and Ø (null) bitmasks."""
    repeat, null = item.get("R", 0), item.get("Ø", 0)
    c = iter(item.get("C", []))
    out: list[Any] = []
    for j, col in enumerate(schema):
        if repeat >> j & 1:
            out.append(prev[j] if prev is not None and j < len(prev) else None)
        elif null >> j & 1:
            out.append(None)
        elif col["N"] in item:
            out.append(item[col["N"]])
        else:
            out.append(next(c, None))
    return out


def _resolve(values: list[Any], schema: list[dict[str, Any]], value_dicts: dict[str, list[Any]]) -> dict[str, Any]:
    """Map decoded values to column names, looking up ValueDicts for DN columns."""
    named: dict[str, Any] = {}
    for col, v in zip(schema, values):
        dn = col.get("DN")
        if dn and isinstance(v, int) and dn in value_dicts:
            v = value_dicts[dn][v]
        named[col["N"]] = v
    return named


def iter_dsr_rows(response: dict[str, Any]) -> list[tuple[dict[str, Any], list[tuple[int, dict[str, Any]]]]]:
    """Decode PH[0].DM0 of every dataset into (row values by name, [(member index, X values by name)]).

    Row and X values are keyed by DSR slot ("G0", "M0", ...). See the module
    docstring for the R / Ø / I rules.
    """
    out: list[tuple[dict[str, Any], list[tuple[int, dict[str, Any]]]]] = []
    for dataset in ds_list(response):
        ph = dataset.get("PH") or [{}]
        value_dicts = dataset.get("ValueDicts", {})
        row_schema: list[dict[str, Any]] = []
        x_schema: list[dict[str, Any]] = []
        prev_row: list[Any] | None = None
        prev_x: list[Any] | None = None  # chained across rows
        for item in ph[0].get("DM0", []):
            row_schema = item.get("S", row_schema)
            prev_row = _read_item(item, row_schema, prev_row)
            xs: list[tuple[int, dict[str, Any]]] = []
            pos = -1
            for x in item.get("X", []):
                x_schema = x.get("S", x_schema)
                pos = x["I"] if "I" in x else pos + 1
                prev_x = _read_item(x, x_schema, prev_x)
                xs.append((pos, _resolve(prev_x, x_schema, value_dicts)))
            out.append((_resolve(prev_row, row_schema, value_dicts), xs))
    return out


# ── DSR flat-row decoder ────────────────────────────────────────────────────


def decode_flat_rows(response: dict[str, Any]) -> list[list[Any]]:
    """Decode flat C-array DSR rows into full rows, in DSR schema (S) order.

    Rows are padded with None to len(col_names()) so callers' fixed column
    indexes stay valid.
    """
    n_cols = len(col_names(response))
    rows: list[list[Any]] = []
    for row, _ in iter_dsr_rows(response):
        vals = list(row.values())
        rows.append(vals + [None] * (n_cols - len(vals)))
    return rows


# ── DSR G0/X grouped-row decoder ───────────────────────────────────────────


def decode_grouped_rows(
    response: dict[str, Any], n_topics: int, measure: str | None = None
) -> list[tuple[Any, list[Any]]]:
    """Decode G0/X grouped DSR rows into (group_key, [value per SH member]).

    X positions follow "I" (else previous + 1); members with no X item are
    None. `measure` names the X column to read (default: the first M column).
    """
    result: list[tuple[Any, list[Any]]] = []
    for row, xs in iter_dsr_rows(response):
        vals: list[Any] = [None] * n_topics
        for pos, x in xs:
            if 0 <= pos < n_topics:
                key = measure or next((k for k in x if k.startswith("M")), None)
                vals[pos] = x.get(key) if key else None
        result.append((row.get("G0"), vals))
    return result


def decode_sparse_grouped_rows(response: dict[str, Any], n_groups: int) -> list[tuple[Any, list[Any]]]:
    """Alias of decode_grouped_rows(), kept for existing callers."""
    return decode_grouped_rows(response, n_groups)


# ── SH label extraction ────────────────────────────────────────────────────


def sh_labels(response: dict[str, Any]) -> list[str | None]:
    """Return one label per secondary-header (SH.DM1) member, in X position order.

    A member without a value (e.g. a blank category) gives None; dictionary-
    encoded members are resolved through ValueDicts.
    """
    ds = ds_list(response)
    if not ds or not ds[0].get("SH"):
        return []
    dm1 = ds[0]["SH"][0].get("DM1", [])
    if not dm1:
        return []
    schema = dm1[0].get("S", [])
    value_dicts = ds[0].get("ValueDicts", {})
    labels: list[str | None] = []
    prev: list[Any] | None = None
    for item in dm1:
        schema = item.get("S", schema)
        prev = _read_item(item, schema, prev)
        v = next(iter(_resolve(prev, schema, value_dicts).values()), None) if schema else None
        labels.append(None if v is None else str(v))
    return labels


# ── Timestamp utilities ─────────────────────────────────────────────────────


def ms_to_date(ms: int | float) -> str:
    """Convert Power BI millisecond timestamp to ISO date string (UTC)."""
    dt = datetime.fromtimestamp(int(ms) / 1000, tz=UTC)
    return dt.strftime("%Y-%m-%d")
