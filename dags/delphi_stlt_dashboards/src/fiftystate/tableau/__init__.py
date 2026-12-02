"""Shared Tableau scraping mechanism: bootstrap-XHR decoder + capture, and JS API helpers.

State-specific configuration (base URLs, view/sheet maps, size/wait
thresholds) and navigation quirks (tab clicks, dropdown filters, story
points) stay in each ``projects/{state}/tableau.py``; only the decoding and
generic Playwright acquisition mechanism live here.
"""

from __future__ import annotations

from fiftystate.tableau.bootstrap import (
    blocks_to_dataframe,
    decode_body,
    decode_worksheet,
    decode_worksheets,
    extract_json_object,
    fetch_view,
    make_capture_callback,
    open_page,
    splice_session_segments,
)
from fiftystate.tableau.jsapi import (
    activate_sheet_v3,
    legacy_change_parameter_value,
    legacy_get_summary_data,
    rows_to_dicts,
)

__all__ = [
    "activate_sheet_v3",
    "blocks_to_dataframe",
    "decode_body",
    "decode_worksheet",
    "decode_worksheets",
    "extract_json_object",
    "fetch_view",
    "legacy_change_parameter_value",
    "legacy_get_summary_data",
    "make_capture_callback",
    "open_page",
    "rows_to_dicts",
    "splice_session_segments",
]
