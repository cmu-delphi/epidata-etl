#!/usr/bin/env python3
"""Print each pipeline's cheap change check as JSON, keyed "<state>/<source>":

    {"check": {"token": ..., "error": ...} | null, "schedule": "change_check" | "daily", "cadence_days": 7,
     "update_weekday": 4 | null}

`check` is null when the pipeline has no cheap check (`Pipeline.change_token` returns None). Used by
`tools/stlt_scheduled.py`, as a subprocess so the caller never imports the pipelines.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "src"))

from fiftystate.registry import discover_pipelines  # noqa: E402

if __name__ == "__main__":
    out: dict[str, dict | None] = {}
    for pipeline in discover_pipelines():
        if pipeline.skip_by_default:
            continue
        check = None
        if "--no-check" not in sys.argv[1:]:  # --no-check lists the pipelines without any request
            try:
                token = pipeline.change_token()
                check = None if token is None else {"token": token, "error": None}
            except Exception as exc:  # a failed check is reported, not fatal: the caller decides
                check = {"token": None, "error": f"{type(exc).__name__}: {str(exc)[:200]}"}
        out[pipeline.pipeline_id] = {
            "check": check,
            "cadence_days": pipeline.cadence_days,
            "update_weekday": pipeline.update_weekday,
            "schedule": pipeline.schedule,
        }
    json.dump(out, sys.stdout, indent=1)
