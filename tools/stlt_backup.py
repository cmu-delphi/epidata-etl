#!/usr/bin/env python3
"""Copy the local lake, its catalog, the raw archive and the run log into a git repository, and push.

    uv run tools/stlt_backup.py            # back up now
    uv run tools/stlt_backup.py --no-push  # commit only

The backup lives in a clone at $STLT_BACKUP_DIR (default $STLT_LOCAL_DIR/backup). With no clone there,
nothing is backed up: that is how a machine opts out. The scheduled runner calls `backup()` at the end
of every run that pulled something, while it still holds the run lock, so the Parquet files and the
catalog dump always belong together. See docs/STLT_LOCAL_SCHEDULE.md, "Backup".
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from tools.stlt_local import local_dir  # noqa: E402

CATALOG_CONTAINER = "stlt_lake_catalog"
#: What is copied, as (path under $STLT_LOCAL_DIR, path in the backup). Directories are mirrored.
COPIES = (
    ("lake", "lake"),
    ("fiftystate/raw", "raw"),
    ("runs/runs.jsonl", "runs/runs.jsonl"),
    ("runs/state.json", "runs/state.json"),
    ("runs/shape.json", "runs/shape.json"),
)


def backup_dir() -> Path:
    return Path(os.environ.get("STLT_BACKUP_DIR", local_dir() / "backup"))


def _run(cmd: list[str], cwd: Path | None = None, timeout: int = 600) -> str:
    result = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode != 0:
        raise RuntimeError(
            f"`{' '.join(cmd[:3])} …` exited {result.returncode}: {(result.stderr or result.stdout).strip()[-300:]}"
        )
    return result.stdout


def backup(*, push: bool = True, message: str = "backup") -> dict | None:
    """Back up now. Returns None when no backup clone exists, else {"ok", "error", "commit", "changed"}."""
    target = backup_dir()
    if not (target / ".git").exists():
        return None
    try:
        root = local_dir()
        for source, dest in COPIES:
            src = root / source
            if not src.exists():
                continue
            (target / dest).parent.mkdir(parents=True, exist_ok=True)
            if src.is_dir():
                (target / dest).mkdir(exist_ok=True)
                _run(["rsync", "-a", "--delete", f"{src}/", f"{target / dest}/"])
            else:
                _run(["rsync", "-a", str(src), str(target / dest)])
        # A plain SQL dump: a few hundred KB, and it diffs.
        dump = _run(["docker", "exec", CATALOG_CONTAINER, "pg_dump", "-U", "postgres", "--no-owner", "stlt_lake"])
        (target / "catalog.sql").write_text(dump)
        (target / "DATA_PATH").write_text(f"{root / 'lake'}/\n")

        _run(["git", "add", "-A"], cwd=target)
        changed = bool(_run(["git", "status", "--porcelain"], cwd=target).strip())
        if changed:
            _run(["git", "commit", "-q", "-m", message], cwd=target)
        if push:
            _run(["git", "push", "-q", "origin", "HEAD"], cwd=target)
        commit = _run(["git", "rev-parse", "--short", "HEAD"], cwd=target).strip()
        return {"ok": True, "error": None, "commit": commit, "changed": changed}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {str(exc)[:400]}", "commit": None, "changed": None}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--no-push", action="store_true", help="commit without pushing")
    args = parser.parse_args()
    result = backup(push=not args.no_push, message="backup (by hand)")
    if result is None:
        print(f"no backup clone at {backup_dir()}: nothing backed up", file=sys.stderr)
        return 1
    print(result)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
