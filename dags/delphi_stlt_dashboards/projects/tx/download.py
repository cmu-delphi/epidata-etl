"""Shared download, parse, and checksum-dedup utilities for Texas DSHS ArcGIS Excel sources."""

from __future__ import annotations

import io

import openpyxl
import polars as pl
import requests

# checksum/latest_parquet/latest_checksum/save_checksum used to be verbatim copies
# of fiftystate.common.http's implementations; re-exported from there now.
from fiftystate.common.http import _HEADERS, checksum, latest_checksum, latest_parquet, save_checksum

__all__ = [
    "checksum",
    "fetch_excel",
    "latest_checksum",
    "latest_parquet",
    "parse_data_tab",
    "parse_notes_tab",
    "save_checksum",
]


def fetch_excel(url: str) -> bytes:
    """Download an Excel file from the given URL and return raw bytes."""
    response = requests.get(url, headers=_HEADERS, timeout=60)
    response.raise_for_status()
    return response.content


def _find_sheet(wb: openpyxl.Workbook, name: str) -> str | None:
    """Return the actual sheet name matching `name` case-insensitively, or None."""
    name_lower = name.lower()
    for sheet in wb.sheetnames:
        if sheet.lower() == name_lower:
            return sheet
    return None


def parse_data_tab(content: bytes, sheet_name: str = "data") -> pl.DataFrame:
    """Parse the named sheet from Excel bytes into a Polars DataFrame."""
    wb = openpyxl.load_workbook(io.BytesIO(content), data_only=True, read_only=True)
    actual = _find_sheet(wb, sheet_name)
    if actual is None:
        wb.close()
        raise KeyError(f"No sheet matching '{sheet_name}' in workbook (found: {wb.sheetnames})")
    ws = wb[actual]
    rows = list(ws.iter_rows(values_only=True))
    wb.close()
    if not rows:
        return pl.DataFrame()
    headers = [str(c) if c is not None else f"col_{i}" for i, c in enumerate(rows[0])]
    data = [dict(zip(headers, row)) for row in rows[1:]]
    return pl.from_dicts(data, infer_schema_length=len(data) or 1)


def parse_notes_tab(content: bytes, sheet_name: str = "data notes") -> str:
    """Parse the data notes sheet into a tab-separated text blob. Returns '' if absent."""
    wb = openpyxl.load_workbook(io.BytesIO(content), data_only=True, read_only=True)
    actual = _find_sheet(wb, sheet_name)
    if actual is None:
        wb.close()
        return ""
    ws = wb[actual]
    lines = ["\t".join("" if c is None else str(c) for c in row) for row in ws.iter_rows(values_only=True)]
    wb.close()
    return "\n".join(lines)


