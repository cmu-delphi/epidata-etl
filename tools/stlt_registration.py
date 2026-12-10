#!/usr/bin/env python3
"""Check that every state/local pipeline is registered: scheduled, loaded, served, and visible in Canary.

    uv run tools/stlt_registration.py
    uv run tools/stlt_registration.py --canary http://localhost:5177

For each pipeline: it declares a schedule; the run log shows a good pull; the local cast-api lists it;
Canary's catalog lists it; Canary's Pipelines page has it. It also writes every source's indicator names to
a fixture in the Canary checkout, where Canary's own test checks that each one can be tagged. Exits 1 if
anything fails. Makes no request to any dashboard. See docs/STLT_LOCAL_SCHEDULE.md, "Registering in Canary".
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from dags.delphi_stlt_dashboards.utils.lake_load import lake_source  # noqa: E402
from tools.stlt_local import CODE_DIR, local_dir  # noqa: E402

FIXTURE = REPO.parent / "epidata_canary" / "tests" / "EpidataCanary.Tests" / "Fixtures" / "stlt_indicators.tsv"
CHECKS = ("schedule", "lake", "api", "catalog", "pipelines page")


def get_json(url: str):
    """The JSON at `url`, or a string saying why not."""
    try:
        with urllib.request.urlopen(url, timeout=30) as response:  # noqa: S310 (our own local services)
            body = response.read()
    except Exception as exc:
        return f"{type(exc).__name__}: {str(exc)[:120]}"
    try:
        return json.loads(body)
    except ValueError:
        return "not JSON (an older Canary without this route?)"


def good_pulls() -> set[str]:
    """Sources with a pull in the run log that loaded."""
    log = local_dir() / "runs" / "runs.jsonl"
    done: set[str] = set()
    if log.exists():
        for line in log.read_text().splitlines():
            for look in json.loads(line).get("sources") or []:
                if look["outcome"] in ("new_data", "unchanged"):
                    done.add(look["source"])
    return done


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://localhost:8005/epidata/v5", help="the local cast-api")
    parser.add_argument("--canary", default="http://localhost:5167", help="the Canary on this machine")
    parser.add_argument("--write-indicators", type=Path, default=FIXTURE, help="where to write the indicator names")
    args = parser.parse_args()

    listed = subprocess.run(
        [sys.executable, "scripts/change_tokens.py", "--no-check"],
        cwd=CODE_DIR,
        capture_output=True,
        text=True,
        check=True,
    )
    pipelines = json.loads(listed.stdout)
    pulled = good_pulls()
    api = get_json(f"{args.api}/metadata/")
    catalog = get_json(f"{args.canary}/epidata/v5/metadata/")
    page = get_json(f"{args.canary}/api/pipelines")
    on_page = {row["source"] for row in page["sources"]} if isinstance(page, dict) else set()

    problems = [
        f"{name}: {answer}"
        for name, answer in (("local API", api), ("Canary catalog", catalog), ("Canary Pipelines page", page))
        if isinstance(answer, str)
    ]
    width = max(len(pipeline_id) for pipeline_id in pipelines)
    print(f"{'pipeline':<{width}}  " + "  ".join(CHECKS))
    failed = 0
    names: list[str] = []
    for pipeline_id, info in sorted(pipelines.items()):
        source = lake_source(*pipeline_id.split("/", 1))
        served = isinstance(api, dict) and source in api
        results = (
            info["schedule"] in ("change_check", "daily"),
            source in pulled,
            served and bool(api[source].get("signals")),
            isinstance(catalog, dict) and source in catalog,
            source in on_page,
        )
        failed += results.count(False)
        print(
            f"{pipeline_id:<{width}}  "
            + "  ".join(f"{'ok' if ok else 'NO':<{len(check)}}" for check, ok in zip(CHECKS, results))
        )
        if served:
            names += [f"{source}\t{signal}" for signal in sorted(api[source].get("signals") or [])]

    for problem in problems:
        print(f"could not ask the {problem}", file=sys.stderr)
    if names and args.write_indicators.parent.is_dir():
        args.write_indicators.write_text("\n".join(names) + "\n")
        print(
            f"\nwrote {len(names)} indicator names to {args.write_indicators}; run Canary's tests to check their tags"
        )
    elif names:
        print(
            f"\nno Canary checkout at {args.write_indicators.parent}: indicator tags were not checked", file=sys.stderr
        )
        failed += 1
    print(f"{len(pipelines)} pipelines, {failed} failed check(s)")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
