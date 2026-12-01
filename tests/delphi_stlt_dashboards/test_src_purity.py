"""Regression guard for the Tableau-helper consolidation refactor.

State-prefixed modules directly under src/fiftystate/ (e.g. oh_tableau.py,
mi_tableau.py) used to be a "known wart" explicitly called out in AGENTS.md:
new state-specific code belongs under projects/{state}/, not src/. This test
asserts none have crept back in.
"""

from __future__ import annotations

import re
from pathlib import Path

_STATE_PREFIX_RE = re.compile(r"^[a-z]{2}_")


def test_no_state_prefixed_modules_under_src_fiftystate():
    src_root = Path(__file__).resolve().parents[2] / "dags" / "delphi_stlt_dashboards" / "src" / "fiftystate"
    offenders = [
        p
        for p in src_root.rglob("*.py")
        if _STATE_PREFIX_RE.match(p.stem) and "__pycache__" not in p.parts
    ]
    assert not offenders, (
        f"State-prefixed modules found directly under src/fiftystate/ (should live under "
        f"projects/{{state}}/ instead): {[str(p) for p in offenders]}"
    )
