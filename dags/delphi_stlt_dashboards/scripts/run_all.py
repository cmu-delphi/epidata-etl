#!/usr/bin/env python3
"""Run all (or selected) state pipelines. Primary orchestration entry point."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from fiftystate.runner import run_all  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(run_all())
