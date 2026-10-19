# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "typer>=0.24.1",
# ]
# ///
"""Build the VA respiratory split manifest from a local copy of the bucket.

Moves every `va_respiratory/{reference date}/{cases|vaccines}_{stamp}.csv.gz` key to its
source's own pipeline prefix in the standard layout, where the folder is the upload (release)
date and the reference date leads the filename:

    va_respiratory/20260817/cases_20260818T051454.csv.gz
 -> va_respiratory_cases/20260818/20260817_20260818T051454.csv.gz

The stamp is a real UTC upload time (docs/REPORT_TIME.md), so the new folder is its date. Pure
renames, no deletes; dedup already happened at ingest time.

    uv run tools/etl_utils.py s3-sync prod:va_respiratory/ _local/prod_bucket_mirror/va_respiratory --no-dry-run
    uv run tools/va_respiratory_split.py

Apply the result with `tools/etl_utils.py s3-apply-manifest`.
"""

import csv
import hashlib
import re
from pathlib import Path

import typer

KEY_RE = re.compile(r"^va_respiratory/(?P<ref>\d{8})/(?P<kind>cases|vaccines)_(?P<stamp>\d{8}T\d{6})\.csv\.gz$")
PIPELINE_IDS = {"cases": "va_respiratory_cases", "vaccines": "va_respiratory_vaccinations"}
MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]

app = typer.Typer(add_completion=False)


def new_key(key: str) -> str:
    """The split-layout key for an old-layout KEY (raises on an unexpected name)."""
    m = KEY_RE.match(key)
    if m is None:
        raise ValueError(f"unexpected key {key}")
    ref, kind, stamp = m.group("ref"), m.group("kind"), m.group("stamp")
    return f"{PIPELINE_IDS[kind]}/{stamp[:8]}/{ref}_{stamp}.csv.gz"


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    # ponytail: no collision check; the rename keeps (kind, reference date, stamp), so targets are unique.
    paths = sorted(p for p in (mirror / "va_respiratory").rglob("*") if p.is_file())
    with open(out, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(MANIFEST_FIELDS)
        for path in paths:
            key = path.relative_to(mirror).as_posix()
            w.writerow(
                ["rename", key, new_key(key), path.stat().st_size, _md5(path), "split sources, folder = upload date"]
            )
    typer.echo(f"{len(paths)} renames -> {out}")


if __name__ == "__main__":
    app()
