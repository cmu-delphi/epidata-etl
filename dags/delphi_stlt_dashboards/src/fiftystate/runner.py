"""Orchestrate all registered state pipelines."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import date, datetime
from pathlib import Path

from fiftystate.common.logging import setup_logging
from fiftystate.registry import discover_pipelines


def _parse_as_of(value: str | None) -> date | None:
    if value is None:
        return None
    return datetime.strptime(value, "%Y-%m-%d").date()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run 50state epidemiological data pipelines.",
    )
    parser.add_argument(
        "--state",
        action="append",
        dest="states",
        metavar="CODE",
        help="Run only pipelines for this state (repeatable, e.g. ca ny)",
    )
    parser.add_argument(
        "--source",
        action="append",
        dest="sources",
        metavar="NAME",
        help="Run only pipelines matching this source name (repeatable)",
    )
    parser.add_argument(
        "--as-of",
        dest="as_of",
        metavar="YYYY-MM-DD",
        help="Logical date for extract/transform (backfills, Airflow ds)",
    )
    parser.add_argument(
        "--failures-file",
        metavar="PATH",
        help="Write a JSON list of 'pipeline_id: error' strings here (for the Airflow task's error message)",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List discovered pipeline ids and exit",
    )
    parser.add_argument(
        "--fail-fast",
        action="store_true",
        default=False,
        help="Stop on first pipeline error",
    )
    parser.add_argument(
        "--no-fail-fast",
        action="store_false",
        dest="fail_fast",
        help="Continue running remaining pipelines after an error (default)",
    )
    parser.add_argument(
        "--include-skipped",
        action="store_true",
        dest="include_skipped",
        help="Include pipelines marked skip_by_default=True (e.g. legacy/archived sources)",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Debug logging",
    )
    return parser


def run_all(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    log = setup_logging(logging.DEBUG if args.verbose else logging.INFO)

    if args.list:
        for p in discover_pipelines():
            if p.skip_by_default and not args.include_skipped:
                continue
            print(p.pipeline_id)
        return 0

    as_of = _parse_as_of(args.as_of)
    state_filter = {s.lower() for s in args.states} if args.states else None
    source_filter = {s.lower() for s in args.sources} if args.sources else None

    pipelines = discover_pipelines()
    if not pipelines:
        log.warning("no pipelines found under projects/")
        return 0

    errors: list[str] = []
    ran = 0

    for pipeline in pipelines:
        if state_filter and pipeline.state.lower() not in state_filter:
            continue
        if source_filter and pipeline.source.lower() not in source_filter:
            continue
        if pipeline.skip_by_default and not args.include_skipped:
            continue

        try:
            path = pipeline.run(as_of=as_of)
            log.info("completed %s → %s", pipeline.pipeline_id, path)
            ran += 1
        except Exception as exc:
            msg = f"{pipeline.pipeline_id}: {str(exc)[:300]}"
            log.exception("pipeline failed: %s", pipeline.pipeline_id)
            errors.append(msg)
            if args.fail_fast:
                break

    if args.failures_file:
        Path(args.failures_file).write_text(json.dumps(errors))
    if errors:
        log.error("%d pipeline(s) failed:\n  %s", len(errors), "\n  ".join(errors))
        return 1

    log.info("finished %d pipeline(s)", ran)
    return 0
