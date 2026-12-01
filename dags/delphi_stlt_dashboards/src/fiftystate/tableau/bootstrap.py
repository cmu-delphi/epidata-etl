"""Unified Tableau "bootstrap XHR" decoder and Playwright capture helpers.

~10 state Tableau scrapers independently reimplemented the same trick: Tableau
Server (and Tableau Cloud / Public) embeds return a large multi-part XHR
response (the "bootstrap" or vizql-bootstrap-session payload) containing the
whole viz's data as columnar-encoded blocks. Each block has:

  - ``dataSegments``: typed value pools (``integer``, ``real``, ``cstring``,
    ``date``) — the superset of all four pools is decoded unconditionally,
    since some dashboards omit ``date`` entirely.
  - ``paneColumnsData`` / ``paneColumnsList`` pairs: per-column
    ``valueIndices`` (numeric pools) or ``aliasIndices`` (string/date pools)
    that index into the pools above to reconstruct each row.

This module is the single decoder for that format (see ``decode_body``) plus
a generic Playwright-based acquisition helper (``fetch_view``) for states
that navigate straight to a view URL. States with bespoke navigation (tab
clicks, story points, dropdown filters, JS-API sheet activation) should drive
their own Playwright session and call the lower-level capture helpers
(``open_page``, ``make_capture_callback``) plus ``decode_body`` directly.

Conventions standardized here (see survey notes in the refactor plan):
  - Negative ``aliasIndices`` use Tableau's own ones-complement convention
    (``~idx``), not Python negative-list indexing.
  - Ragged blocks (columns of differing length within one paneColumnsData)
    are truncated to the shortest column ("min-len alignment"), never raise.
  - Per-column decode failures are caught (``IndexError``, ``TypeError``) and
    logged at warning level with sheet/column context — never silently
    dropped.
  - Response capture always requires a host substring filter (some of the
    original scrapers captured by size alone, which is fragile).
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from typing import Any

import polars as pl

logger = logging.getLogger("fiftystate.tableau.bootstrap")

_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

_POOL_TYPES = ("integer", "real", "cstring", "date")


def extract_json_object(text: str, start: int) -> str:
    """Return the balanced ``{...}`` or ``[...]`` substring of ``text`` beginning at ``start``.

    Tableau bootstrap responses are not one big JSON document (they're a
    handwritten multi-part format), so we can't just ``json.loads`` the whole
    body: this walks brace/bracket depth (honoring quoted strings and escape
    sequences) to carve out one JSON value's exact text for parsing.
    """
    depth = 0
    i = start
    in_string = False
    escape = False
    while i < len(text):
        c = text[i]
        if escape:
            escape = False
        elif c == "\\" and in_string:
            escape = True
        elif c == '"':
            in_string = not in_string
        elif not in_string:
            if c in "{[":
                depth += 1
            elif c in "}]":
                depth -= 1
                if depth == 0:
                    return text[start : i + 1]
        i += 1
    raise ValueError(f"Unbalanced JSON at position {start}")


def _build_pools(body: str) -> dict[str, list[Any]]:
    """Extract the four typed dataSegments pools (superset — always all 4 keys)."""
    pools: dict[str, list[Any]] = {t: [] for t in _POOL_TYPES}
    seg_pos = body.find('"dataSegments"')
    if seg_pos == -1:
        return pools
    colon = body.index(":", seg_pos + len('"dataSegments"'))
    segs = json.loads(extract_json_object(body, body.index("{", colon)))
    for seg in segs.values():
        if not seg or not isinstance(seg, dict):
            continue
        for col in seg.get("dataColumns", []):
            if not col or not isinstance(col, dict):
                continue
            dt = col.get("dataType")
            if dt not in pools:
                # Unknown pool type — still keep it, just not part of the
                # guaranteed superset the callers rely on.
                pools.setdefault(dt, [])
            pools[dt].extend(col.get("dataValues", []))
    return pools


def _resolve_index(pool: list[Any], idx: int) -> Any:
    """Resolve one pool index using Tableau's ones-complement negative convention.

    Tableau encodes "this value is not present / null-ish" style references
    as negative indices via ones-complement (``~idx``), not Python's
    negative-list-indexing-from-the-end convention. Raises IndexError if out
    of range so the caller's per-column try/except can log it.
    """
    if idx < 0:
        idx = ~idx
    return pool[idx]  # may raise IndexError — caller handles/logs


def _resolve_indices_tolerant(
    pool: list[Any], indices: list[int], *, fc: str, dt: str, sheet_name: str, block_idx: int
) -> list[Any]:
    """Resolve a list of pool indices, substituting None for any individual failures.

    Some columns carry a few indices that don't fit the pool they are
    resolved against (seen on Indiana's dashboard, where it turned out to be a
    percent-of-total column sharing its caption with the count).
    Dropping the whole column on one bad index (as an earlier version of this
    decoder did) is needlessly lossy and can break downstream code that
    assumes the column exists; resolving per-value and nulling only the
    failing entries matches every original per-state decoder's actual
    behavior for valueIndices and is strictly more robust.
    """
    vals: list[Any] = []
    n_bad = 0
    for idx in indices:
        try:
            vals.append(_resolve_index(pool, idx))
        except IndexError:
            vals.append(None)
            n_bad += 1
    if n_bad:
        logger.warning(
            "%d/%d indices out of range for column %r (dataType=%s) in sheet=%r block=%d",
            n_bad,
            len(indices),
            fc,
            dt,
            sheet_name,
            block_idx,
        )
    return vals


def _coerce_numeric_fallback(
    vals: list[Any], *, fc: str, sheet_name: str, block_idx: int
) -> list[Any]:
    """Null out non-numeric values obtained from the real->string-alias fallback.

    The fallback exists because some views store computed reals as cstring-pool
    aliases (values like "12.5"), which coerce cleanly. But a real column with
    no `valueIndices` may instead carry `aliasIndices` that address the row
    LABELS rather than the measure — Indiana's `SUM(Pathogen Count)` resolved to
    pathogen names and publish dates that way (its percent-of-total twin was
    being read; see `decode_body`'s `dedupe_captions`), and those strings then
    flowed into `data/processed/` as a numeric measure and validated green.

    So the fallback's output has to be *checked*, not trusted: numeric-looking
    strings pass through, anything else becomes null. Nulls are visible to the
    validation layer's null-jump check and are dropped by the canonical
    conversion; a pathogen name typed as a count is neither.
    """
    out: list[Any] = []
    n_bad = 0
    for value in vals:
        if value is None:
            out.append(None)
            continue
        try:
            out.append(float(str(value).replace(",", "").strip()))
        except (TypeError, ValueError):
            out.append(None)
            n_bad += 1
    if n_bad:
        logger.warning(
            "%d/%d non-numeric values from the real->alias fallback for column %r in "
            "sheet=%r block=%d — aliasIndices likely address row labels, not the "
            "measure; nulled rather than passed through as numbers",
            n_bad,
            len(vals),
            fc,
            sheet_name,
            block_idx,
        )
    return out


# Each block sits under its worksheet's key in the viz-data presModelMap.
_WORKSHEET_KEY_RE = re.compile(r'"((?:[^"\\]|\\.)*)":\{"presModelHolder":\{"genVizDataPresModel":\{')


def decode_body(
    body: str, *, sheet_name: str = "", dedupe_captions: bool = False
) -> list[dict[str, list[Any]]]:
    """Decode every paneColumnsData/paneColumnsList block pair in a bootstrap body.

    Returns a list of blocks (one per pane), each a dict mapping field caption
    to a list of row values, with all columns in a block truncated to the
    shortest column's length (ragged blocks are never fatal).

    Two columns can share a caption (e.g. a SUM and its percent-of-total).
    By default the later one replaces the earlier, with a warning. With
    ``dedupe_captions=True`` the first keeps the caption and later ones are
    keyed by their full field name (``fn``).
    """
    return [block for _, block in _decode_blocks(body, sheet_name=sheet_name, dedupe_captions=dedupe_captions)]


def decode_worksheets(
    body: str, *, sheet_name: str = "", dedupe_captions: bool = False
) -> dict[str, dict[str, list[Any]]]:
    """Like `decode_body`, but keyed by worksheet name.

    Block order can change between pulls (e.g. when a hidden worksheet is
    added), so selecting by worksheet name is safer than by position.
    """
    out: dict[str, dict[str, list[Any]]] = {}
    for name, block in _decode_blocks(body, sheet_name=sheet_name, dedupe_captions=dedupe_captions):
        if name is None or name in out:
            raise ValueError(f"cannot name block in sheet={sheet_name!r}: worksheet {name!r}")
        out[name] = block
    return out


def _decode_blocks(
    body: str, *, sheet_name: str = "", dedupe_captions: bool = False
) -> list[tuple[str | None, dict[str, list[Any]]]]:
    pools = _build_pools(body)
    int_pool = pools.get("integer", [])
    real_pool = pools.get("real", [])
    str_pool = pools.get("cstring", [])
    date_pool = pools.get("date", [])

    pcd_positions = [m.start() for m in re.finditer(r'"paneColumnsData"', body)]
    pcl_positions = [m.start() for m in re.finditer(r'"paneColumnsList"', body)]

    key_matches = list(_WORKSHEET_KEY_RE.finditer(body))

    results: list[tuple[str | None, dict[str, list[Any]]]] = []

    for block_idx, (pcd_pos, pcl_pos) in enumerate(zip(pcd_positions, pcl_positions)):
        preceding = [m for m in key_matches if m.start() < pcd_pos]
        worksheet = json.loads(f'"{preceding[-1].group(1)}"') if preceding else None
        pcd_colon = body.index(":", pcd_pos + len('"paneColumnsData"'))
        pcd = json.loads(extract_json_object(body, body.index("{", pcd_colon)))

        pcl_colon = body.index(":", pcl_pos + len('"paneColumnsList"'))
        pcl = json.loads(extract_json_object(body, body.index("[", pcl_colon)))

        if not pcl:
            continue

        pane0_vpc = pcl[0].get("vizPaneColumns", [])
        if not pane0_vpc:
            continue

        n_rows = len(pane0_vpc[0].get("tupleIds", []))
        if n_rows == 0:
            continue

        row_data: dict[str, list[Any]] = {}
        for vdc in pcd.get("vizDataColumns", []):
            fc: str = vdc.get("fieldCaption") or vdc.get("fn", "?")
            dt: str = vdc.get("dataType", "?")
            pi_list = vdc.get("paneIndices", [])
            ci_list = vdc.get("columnIndices", [])
            if not pi_list or not ci_list:
                continue
            pane_i, col_i = pi_list[0], ci_list[0]
            if pane_i >= len(pcl):
                continue
            pane_vpc = pcl[pane_i].get("vizPaneColumns", [])
            if col_i >= len(pane_vpc):
                continue
            col = pane_vpc[col_i]

            def _resolve(pool: list[Any], indices: list[int]) -> list[Any]:
                return _resolve_indices_tolerant(
                    pool, indices, fc=fc, dt=dt, sheet_name=sheet_name, block_idx=block_idx
                )

            try:
                if dt == "integer":
                    vals: list[Any] = _resolve(int_pool, col.get("valueIndices", []))
                elif dt == "real":
                    vis = col.get("valueIndices", [])
                    if vis:
                        vals = _resolve(real_pool, vis)
                    else:
                        # real-fallback-to-alias: some views store computed
                        # reals as string-pool aliases instead of the real pool.
                        # Verified numeric — see _coerce_numeric_fallback for why
                        # the fallback's output cannot be trusted as-is.
                        vals = _coerce_numeric_fallback(
                            _resolve(str_pool, col.get("aliasIndices", [])),
                            fc=fc,
                            sheet_name=sheet_name,
                            block_idx=block_idx,
                        )
                elif dt == "date":
                    # Try the dedicated date pool via valueIndices first; fall
                    # back to aliasIndices into the cstring pool for views
                    # that alias dates as strings instead.
                    vis = col.get("valueIndices", [])
                    if vis and date_pool:
                        vals = _resolve(date_pool, vis)
                    else:
                        vals = _resolve(str_pool, col.get("aliasIndices", []))
                elif dt in ("cstring", "datetime"):
                    vals = _resolve(str_pool, col.get("aliasIndices", []))
                else:
                    continue
            except TypeError as exc:
                # Malformed column structure (not a per-value index issue) — this one
                # is genuinely fatal for the whole column.
                logger.warning(
                    "skipping column %r (dataType=%s) in sheet=%r block=%d: %s",
                    fc,
                    dt,
                    sheet_name,
                    block_idx,
                    exc,
                )
                continue

            if vals:
                if fc in row_data:
                    logger.warning(
                        "duplicate caption %r in sheet=%r block=%d (%s)",
                        fc,
                        sheet_name,
                        block_idx,
                        "keyed by field name" if dedupe_captions else "later column replaces earlier",
                    )
                    if dedupe_captions:
                        fc = vdc.get("fn") or f"{fc}#{col_i}"
                row_data[fc] = vals

        if row_data:
            min_len = min(len(v) for v in row_data.values())
            results.append((worksheet, {k: v[:min_len] for k, v in row_data.items()}))

    return results


def blocks_to_dataframe(blocks: list[dict[str, list[Any]]], block_index: int) -> pl.DataFrame:
    """Convert a specific decoded block (by index) to a Polars DataFrame."""
    if block_index >= len(blocks):
        raise IndexError(f"Block index {block_index} out of range (got {len(blocks)} blocks)")
    row_data = blocks[block_index]
    if not row_data:
        return pl.DataFrame()
    n = min(len(v) for v in row_data.values())
    rows = [{k: row_data[k][i] for k in row_data} for i in range(n)]
    return pl.from_dicts(rows, infer_schema_length=n)


_SEGMENTS_RE = re.compile(r'"dataSegments"\s*:\s*\{')


def splice_session_segments(layout: str, responses: list[str]) -> list[str]:
    """Make each command response of one Tableau session (e.g. set-parameter-value) decodable alone.

    A response's value pools continue the layout's and every earlier
    response's, so the data segments seen so far are spliced in ahead of its
    own (its own win on a repeated key). Pass responses in the order they
    were received.
    """
    def segments(text: str) -> dict[str, Any]:
        m = _SEGMENTS_RE.search(text)
        return json.loads(extract_json_object(text, m.end() - 1)) if m else {}

    seen = segments(layout)
    out = []
    for resp in responses:
        m = _SEGMENTS_RE.search(resp)
        if m is None or not seen:
            out.append(resp)
        else:
            out.append(resp[: m.end()] + json.dumps(seen)[1:-1] + "," + resp[m.end() :])
        seen = {**seen, **segments(resp)}
    return out


def decode_worksheet(body: str, worksheet: str, *, sheet_name: str = "") -> pl.DataFrame:
    """Decode one named worksheet's data block as a DataFrame; raises if it's missing."""
    blocks = decode_worksheets(body, sheet_name=sheet_name)
    if worksheet not in blocks:
        raise ValueError(f"no data block for worksheet {worksheet!r}; found {sorted(blocks)}")
    return blocks_to_dataframe([blocks[worksheet]], 0)


# ── Playwright acquisition ────────────────────────────────────────────────────


def make_capture_callback(
    response_host: str,
    *,
    min_bytes: int = 50_000,
    marker: str = '"paneColumnsData"',
) -> tuple[Any, list[str]]:
    """Build an ``on_response`` callback plus the list it appends captured bodies to.

    Requires a substring match against ``response_host`` — capturing by
    response size alone (as a couple of the original per-state scrapers did)
    is fragile and can pick up unrelated large responses. For use by callers
    driving their own Playwright navigation (tab clicks, story points,
    dropdown filters, JS-API sheet activation) who still want the shared
    capture-and-decode semantics.
    """
    bodies: list[str] = []

    async def on_response(resp: Any) -> None:
        if resp.status != 200 or response_host not in resp.url:
            return
        try:
            body = await resp.body()
            if len(body) < min_bytes:
                return
            text = body.decode("utf-8", errors="replace")
            if marker in text:
                bodies.append(text)
        except Exception as exc:  # noqa: BLE001 - Playwright can raise many transient error types here
            logger.warning("response capture failed for %s: %s", resp.url, exc)

    return on_response, bodies


async def open_page(
    pw: Any,
    *,
    ignore_https_errors: bool = False,
    browser_args: list[str] | None = None,
    viewport: dict[str, int] | None = None,
    user_agent: str = _UA,
    extra_http_headers: dict[str, str] | None = None,
) -> tuple[Any, Any]:
    """Launch a headless Chromium browser + page with common per-state options.

    Returns ``(browser, page)``; caller is responsible for ``await browser.close()``.
    """
    browser = await pw.chromium.launch(headless=True, args=browser_args or [])
    context_kwargs: dict[str, Any] = {"user_agent": user_agent, "ignore_https_errors": ignore_https_errors}
    if viewport is not None:
        context_kwargs["viewport"] = viewport
    if extra_http_headers is not None:
        context_kwargs["extra_http_headers"] = extra_http_headers
    context = await browser.new_context(**context_kwargs)
    page = await context.new_page()
    return browser, page


async def _async_fetch_view(
    url: str,
    *,
    response_host: str,
    min_bytes: int,
    wait_ms: int,
    ignore_https_errors: bool,
    browser_args: list[str] | None,
    wait_until: str,
    viewport: dict[str, int] | None,
    user_agent: str,
    goto_timeout_ms: int,
) -> list[str]:
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise ImportError(
            "playwright is required for Tableau pipelines. "
            "Install it with: pip install playwright && playwright install chromium"
        ) from exc

    on_response, bodies = make_capture_callback(response_host, min_bytes=min_bytes)

    async with async_playwright() as pw:
        browser = await pw.chromium.launch(headless=True, args=browser_args or [])
        context = await browser.new_context(
            user_agent=user_agent,
            ignore_https_errors=ignore_https_errors,
            **({"viewport": viewport} if viewport is not None else {}),
        )
        page = await context.new_page()
        page.on("response", on_response)

        logger.info("loading Tableau view %s", url)
        await page.goto(url, wait_until=wait_until, timeout=goto_timeout_ms)
        await page.wait_for_timeout(wait_ms)

        await browser.close()

    return bodies


def fetch_view(
    url: str,
    *,
    response_host: str,
    min_bytes: int = 50_000,
    wait_ms: int = 12_000,
    embed_params: str | None = "?:embed=y&:showVizHome=no",
    ignore_https_errors: bool = False,
    browser_args: list[str] | None = None,
    wait_until: str = "load",
    viewport: dict[str, int] | None = None,
    user_agent: str = _UA,
    goto_timeout_ms: int = 90_000,
) -> list[str]:
    """Navigate directly to a Tableau view URL and return captured bootstrap bodies.

    For states whose acquisition is "go to the view URL and wait" (no tab
    clicks, dropdown filters, or JS-API navigation needed). ``embed_params``
    is appended to ``url`` as-is if given (pass ``None`` to use ``url``
    unmodified, e.g. if it already has a query string).

    Returns the list of captured response bodies (as decoded text), largest
    first not guaranteed — callers typically want ``max(bodies, key=len)``.
    Raises RuntimeError if nothing was captured.
    """
    full_url = f"{url}{embed_params}" if embed_params else url
    bodies = asyncio.run(
        _async_fetch_view(
            full_url,
            response_host=response_host,
            min_bytes=min_bytes,
            wait_ms=wait_ms,
            ignore_https_errors=ignore_https_errors,
            browser_args=browser_args,
            wait_until=wait_until,
            viewport=viewport,
            user_agent=user_agent,
            goto_timeout_ms=goto_timeout_ms,
        )
    )
    if not bodies:
        raise RuntimeError(f"No bootstrap response captured for Tableau view '{url}' (host={response_host!r})")
    return bodies
