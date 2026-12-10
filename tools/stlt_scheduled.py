#!/usr/bin/env python3
"""One scheduled look at the state/local dashboard sources: check, pull what is due, load, log.

Meant to be started every few hours by launchd (`tools/stlt_schedule/install.sh`), and safe to run
by hand. Each run:

1. takes a lock, so two runs never overlap;
2. checks the lake's catalog is reachable (nothing is pulled if it is not);
3. asks every pipeline for its cheap change token (`scripts/change_tokens.py`);
4. pulls the sources that are due (`dags/delphi_stlt_dashboards/utils/schedule.py`), one at a time;
5. loads each pulled source into the lake;
6. compares each pull's size with the previous one's (`utils/shape.py`);
7. backs everything up, if a backup clone exists (`tools/stlt_backup.py`);
8. appends one line to the run log, `$STLT_LOCAL_DIR/runs/runs.jsonl`;
9. shows a notification on this Mac if anything went wrong.

    uv run tools/stlt_scheduled.py              # a normal run
    uv run tools/stlt_scheduled.py --dry-run    # checks and decisions only: no pulls, nothing recorded
    uv run tools/stlt_scheduled.py --force --source hosp_rates   # pull now, whatever the schedule says

See docs/STLT_LOCAL_SCHEDULE.md.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import socket
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from dags.common.pipeline.ducklake.connection import connect_lake, ensure_catalog_schema  # noqa: E402
from dags.common.pipeline.ducklake.tables import ensure_tables  # noqa: E402
from dags.delphi_stlt_dashboards.utils.eastern import eastern_date  # noqa: E402
from dags.delphi_stlt_dashboards.utils.lake_load import lake_source, load_one  # noqa: E402
from dags.delphi_stlt_dashboards.utils.schedule import (  # noqa: E402
    DAILY_HOUR,
    SourceState,
    after_pull,
    decide,
)
from dags.delphi_stlt_dashboards.utils.shape import describe, measure_rows, shrink  # noqa: E402
from tools.stlt_backup import backup  # noqa: E402
from tools.stlt_local import CODE_DIR, lake_config, local_dir  # noqa: E402

#: How often launchd starts a run; written to the log so a reader knows when a run is overdue.
INTERVAL_HOURS = 3
PULL_TIMEOUT = 1800  # seconds for one pipeline's pull


def runs_dir() -> Path:
    path = local_dir() / "runs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse(text: str | None) -> datetime | None:
    return None if text is None else datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def read_state(path: Path) -> dict[str, SourceState]:
    if not path.exists():
        return {}
    return {
        key: SourceState(_parse(item["last_ok"]), item["token"], [_parse(f) for f in item["failures"]])
        for key, item in json.loads(path.read_text()).items()
    }


def write_state(path: Path, state: dict[str, SourceState]) -> None:
    body = {
        key: {"last_ok": _iso(item.last_ok), "token": item.token, "failures": [_iso(f) for f in item.failures]}
        for key, item in sorted(state.items())
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(body, indent=1))
    tmp.replace(path)


def describe_pipelines() -> dict[str, dict]:
    """Every pipeline's change check and declared cadence, from a subprocess (the pipelines are never imported here)."""
    result = subprocess.run(
        [sys.executable, "scripts/change_tokens.py"],
        cwd=CODE_DIR,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"change_tokens.py exited {result.returncode}: {result.stderr[-500:]}")
    return json.loads(result.stdout)


def pull(state: str, source: str, as_of: str, data_dir: Path) -> str | None:
    """Run one pipeline. Returns None on success, else what went wrong."""
    failures_file = data_dir / f"failures_{state}_{source}.json"
    failures_file.unlink(missing_ok=True)
    cmd = [
        sys.executable,
        "scripts/run_all.py",
        "--no-fail-fast",
        "--as-of",
        as_of,
        "--state",
        state,
        "--source",
        source,
    ]
    cmd += ["--failures-file", str(failures_file)]
    try:
        code = subprocess.run(
            cmd,
            cwd=CODE_DIR,
            env={**os.environ, "FIFTYSTATE_DATA_DIR": str(data_dir)},
            timeout=PULL_TIMEOUT,
            check=False,
        ).returncode
    except subprocess.TimeoutExpired:
        return f"timed out after {PULL_TIMEOUT} s"
    failures = json.loads(failures_file.read_text()) if failures_file.exists() else []
    failures_file.unlink(missing_ok=True)
    if code == 0 and not failures:
        return None
    return "; ".join(map(str, failures)) or f"run_all exited {code}"


def problems(record: dict) -> list[str]:
    """What in a run someone should be told about, one line each; empty when the run was fine."""
    found = []
    if record.get("error") and "another run is in progress" not in record["error"]:
        found.append(record["error"])
    looks = record.get("sources") or []
    failed = [look["pipeline"] for look in looks if look["outcome"] == "failed"]
    if failed:
        found.append(f"{len(failed)} pull{'s' if len(failed) > 1 else ''} failed: {', '.join(failed)}")
    found += [f"{look['pipeline']} shrank: {describe(look['shrunk'])}" for look in looks if look.get("shrunk")]
    saved = record.get("backup")
    if saved and not saved["ok"]:
        found.append(f"backup failed: {saved['error']}")
    return found


def notify(lines: list[str]) -> None:
    """A macOS notification. Best effort: never fails a run. STLT_NOTIFY=0 turns it off."""
    if not lines or sys.platform != "darwin" or os.environ.get("STLT_NOTIFY") == "0":
        return
    text = "; ".join(lines)[:240].replace("\\", " ").replace('"', "'")
    script = f'display notification "{text}" with title "State and local pipelines" sound name "Basso"'
    try:
        subprocess.run(["/usr/bin/osascript", "-e", script], capture_output=True, timeout=20, check=False)
    except Exception as exc:  # the log has it either way
        print(f"stlt_scheduled: could not notify: {exc}", file=sys.stderr)


def read_shapes(path: Path) -> dict[str, dict[str, int]]:
    return json.loads(path.read_text()) if path.exists() else {}


def append_log(record: dict) -> None:
    with (runs_dir() / "runs.jsonl").open("a") as log:
        log.write(json.dumps(record) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--state", help="only this state")
    parser.add_argument("--source", help="only this source (the pipeline's folder name)")
    parser.add_argument("--force", action="store_true", help="pull whatever the schedule says")
    parser.add_argument("--dry-run", action="store_true", help="checks and decisions only; pull and record nothing")
    args = parser.parse_args()

    started = datetime.now(timezone.utc).replace(microsecond=0)
    record: dict = {
        "started": _iso(started),
        "finished": None,
        "host": socket.gethostname().split(".")[0],
        "trigger": "schedule" if os.environ.get("STLT_SCHEDULED") else "manual",
        "interval_hours": INTERVAL_HOURS,
        "daily_hour_eastern": DAILY_HOUR,
        "error": None,
        "backup": None,  # {"ok", "error", "commit", "changed"} when a backup clone exists and something was pulled
        "sources": [],
    }

    def finish(error: str | None, code: int) -> int:
        record["error"] = error
        record["finished"] = _iso(datetime.now(timezone.utc))
        if error:
            print(f"stlt_scheduled: {error}", file=sys.stderr)
        if not args.dry_run:
            append_log(record)
            notify(problems(record))
        return code

    lock = (runs_dir() / "lock").open("w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return finish("another run is in progress; this one did nothing", 0)

    data_dir = local_dir() / "fiftystate"
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        cfg = lake_config()
        ensure_catalog_schema(cfg)
        con = connect_lake(cfg, temp_directory=data_dir / "duckdb_spill")
    except Exception as exc:
        return finish(
            f"the lake's catalog is not reachable (is Docker running?): {type(exc).__name__}: {str(exc)[:200]}", 1
        )

    try:
        ensure_tables(con)
        try:
            pipelines = describe_pipelines()
        except Exception as exc:
            return finish(f"could not list the pipelines: {str(exc)[:300]}", 1)

        state_path = runs_dir() / "state.json"
        states = read_state(state_path)
        shapes_path = runs_dir() / "shape.json"
        shapes = read_shapes(shapes_path)
        pulled = 0
        as_of = eastern_date(started).isoformat()
        failed = 0
        for pipeline_id, info in sorted(pipelines.items()):
            state, source = pipeline_id.split("/", 1)
            if (args.state and state != args.state) or (args.source and source != args.source):
                continue
            check = info["check"]
            token = check["token"] if check else None
            now = datetime.now(timezone.utc).replace(microsecond=0)
            before = states.get(pipeline_id, SourceState())
            decision = decide(before, now, checked=check is not None, token=token, force=args.force)
            entry = {
                "source": lake_source(state, source),
                "pipeline": pipeline_id,
                "checked": check is not None,
                "check_error": check["error"] if check else None,
                "update_weekday": info["update_weekday"],
                "cadence_days": info["cadence_days"],
                "action": "pull" if decision.pull else "skip",
                "reason": decision.reason,
                "outcome": "skipped",  # new_data | unchanged | failed | skipped
                "error": None,
                "seconds": None,
                "report_time": None,
                "measures": None,  # indicators and rows in the pulled file
                "rows": None,
                "shrunk": None,  # what was lost since the previous good pull (utils/shape.py), if anything
            }
            record["sources"].append(entry)
            print(f"{pipeline_id}: {entry['action']} ({decision.reason})", flush=True)
            if not decision.pull or args.dry_run:
                continue

            clock = time.monotonic()
            pulled += 1
            error = pull(state, source, as_of, data_dir)
            if error is None:
                try:
                    outcome, report_time = load_one(con, data_dir, date.fromisoformat(as_of), state, source)
                    if outcome == "missing":
                        error = "the pull wrote no canonical file"
                    else:
                        entry["outcome"], entry["report_time"] = outcome, _iso(report_time.replace(tzinfo=timezone.utc))
                        counts = measure_rows(
                            con, data_dir / "canonical" / state / source / f"canonical_{as_of}.parquet"
                        )
                        entry["measures"], entry["rows"] = len(counts), sum(counts.values())
                        entry["shrunk"] = shrink(shapes.get(pipeline_id), counts)
                        shapes[pipeline_id] = counts
                        shapes_path.write_text(json.dumps(shapes, indent=1, sort_keys=True))
                except Exception as exc:
                    error = f"load failed: {type(exc).__name__}: {str(exc)[:300]}"
            if error is not None:
                entry["outcome"], entry["error"] = "failed", error[:600]
                failed += 1
            entry["seconds"] = round(time.monotonic() - clock, 1)
            states[pipeline_id] = after_pull(before, now, ok=error is None, token=token)
            write_state(state_path, states)  # after every source, so a killed run loses nothing
            print(
                f"{pipeline_id}: {entry['outcome']} in {entry['seconds']} s" + (f": {error}" if error else ""),
                flush=True,
            )
    finally:
        con.close()

    if pulled and not args.dry_run:  # still holding the lock, so the files and the catalog dump match
        record["backup"] = backup(message=f"run {record['started']}")
    return finish(None, 1 if failed else 0)


if __name__ == "__main__":
    raise SystemExit(main())
