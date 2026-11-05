# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "typer>=0.24.1",
# ]
# ///
"""Build the VA respiratory split manifest from a local copy of the bucket.

Historical: a one-time workflow, kept for reference; see tools/raw_fixes/README.md.

Moves every `va_respiratory/{reference date}/{cases|vaccines}_{stamp}.csv[.gz]` key to its
source's own pipeline prefix in the standard layout, where the folder is the upload (release)
date and the reference date leads the filename:

    va_respiratory/20260817/cases_20260818T051454.csv.gz
 -> va_respiratory_cases/20260818/20260817_20260818T051454.csv.gz

The stamp is a real UTC upload time (docs/REPORT_TIME.md), so the new folder is its date.

First every plain `.csv` (the earliest uploads) becomes `.csv.gz`. Each was later re-uploaded as
a byte-identical normalized `.csv.gz`, so that copy takes the `.csv`'s new key and the `.csv` is
deleted. Then the ingestion dedup the archive predates runs over both: a file whose content
matches one of the last N_DEDUP_FILES kept for its source and reference date is deleted. One
`s3-apply-manifest` run does it all.

    uv run tools/etl.py s3 sync prod:va_respiratory/ _local/prod_bucket_mirror/va_respiratory --no-dry-run
    uv run tools/raw_fixes/2026-10-19_va_respiratory_split.py
    uv run tools/etl.py s3 apply-manifest tools/raw_fixes/2026-10-19_va_respiratory_split.csv prod:
"""

import csv
import gzip
import hashlib
import re
from collections import defaultdict
from pathlib import Path

import typer

KEY_RE = re.compile(r"^va_respiratory/(?P<ref>\d{8})/(?P<kind>cases|vaccines)_(?P<stamp>\d{8}T\d{6})\.csv(?:\.gz)?$")
PIPELINE_IDS = {"cases": "va_respiratory_cases", "vaccines": "va_respiratory_vaccinations"}
MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]
N_DEDUP_FILES = 4  # as in dags/delphi_vha_respiratory/utils/constants.py

app = typer.Typer(add_completion=False)


def new_key(key: str) -> str:
    """The split-layout key for an old-layout KEY (raises on an unexpected name)."""
    m = KEY_RE.match(key)
    if m is None:
        raise ValueError(f"unexpected key {key}")
    ref, kind, stamp = m.group("ref"), m.group("kind"), m.group("stamp")
    return f"{PIPELINE_IDS[kind]}/{stamp[:8]}/{ref}_{stamp}.csv.gz"


def _md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def plan_group(files: list[tuple[str, bytes]]) -> list[list]:
    """Manifest rows for one (kind, reference date): FILES are (key, raw bytes), oldest first."""
    kept, decided = [], []
    for key, raw in files:
        content = _md5(gzip.decompress(raw) if key.endswith(".gz") else raw)
        dup = content in kept[-N_DEDUP_FILES:]
        if not dup:
            kept.append(content)
        decided.append((key, raw, content, dup))

    # A kept plain .csv becomes .csv.gz: it takes the bytes of a later duplicate .gz with its content.
    stand_in = {}
    spares = defaultdict(list)
    for key, _, content, dup in decided:
        if dup and key.endswith(".gz"):
            spares[content].append(key)
    for key, _, content, dup in decided:
        if not dup and not key.endswith(".gz"):
            stand_in[spares[content].pop(0)] = key  # raises if no .gz copy exists

    rows = []
    for key, raw, _, dup in decided:
        if key in stand_in:
            row = ["rename", new_key(stand_in[key]), f"gzipped copy of {stand_in[key]}"]
        elif dup:
            row = ["delete", "", "duplicate of an earlier upload"]
        elif not key.endswith(".gz"):
            row = ["delete", "", "plain .csv, replaced by its .gz copy"]
        else:
            row = ["rename", new_key(key), "split sources, folder = upload date"]
        rows.append([row[0], key, row[1], len(raw), _md5(raw), row[2]])
    return rows


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    groups = defaultdict(list)  # (kind, reference date) -> [(stamp, key, raw bytes)]
    for path in sorted(p for p in (mirror / "va_respiratory").rglob("*") if p.is_file()):
        key = path.relative_to(mirror).as_posix()
        m = KEY_RE.match(key)
        if m is None:
            raise ValueError(f"unexpected key {key}")
        groups[m.group("kind"), m.group("ref")].append((m.group("stamp"), key, path.read_bytes()))

    rows = [row for files in groups.values() for row in plan_group([(k, raw) for _, k, raw in sorted(files)])]
    with open(out, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(MANIFEST_FIELDS)
        w.writerows(rows)
    deletes = sum(r[0] == "delete" for r in rows)
    typer.echo(f"{len(rows) - deletes} renames, {deletes} deletes -> {out}")


if __name__ == "__main__":
    app()
