# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "boto3>=1.42.87",
#     "typer>=0.24.1",
# ]
# ///
"""Build the VA -> VHA S3 manifest straight from a bucket (profile local, dev or prod).

It renames the raw archive and the geomap VHA source cache to their VHA keys:

    va_respiratory_{cases,vaccinations}/...  -> vha_respiratory_{cases,vaccinations}/...
    geomap/sources/va/fips_va_facility.csv   -> geomap/sources/vha/fips_vha_facility.csv
    geomap/sources/va/<other>                -> geomap/sources/vha/<other>

Only the prefix changes, so each raw file keeps its upload folder and `{ref}_{stamp}` name (the
version stamp) and, as a single-part copy, its ETag (the backfill's dedup). Rename rows come from the
bucket listing.

It also deletes the pre-split `va_respiratory/{ref}/{cases|vaccines}_{stamp}` layout (prod only),
which the source split copied into the per-source prefixes. When that folder exists, it downloads
both layouts and deletes a pre-split file only when its decompressed content is in the split layout
for the same type and reference date, or it is empty; any other one stops the build, so nothing
unique is lost.

    uv run tools/raw_fixes/2026-11-04_vha_respiratory_prefix.py prod tools/raw_fixes/2026-11-04_vha_respiratory_prefix_prod.csv

Apply the result with `uv run tools/etl.py s3 apply-manifest`.
"""

import csv
import gzip
import hashlib
import re
import sys
from pathlib import Path

import typer

sys.path.insert(0, str(Path(__file__).parents[1]))
from etlkit.profiles import Profile, aws_session

MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]
PREFIX_MOVES = {
    "va_respiratory_cases/": "vha_respiratory_cases/",
    "va_respiratory_vaccinations/": "vha_respiratory_vaccinations/",
    "geomap/sources/va/": "geomap/sources/vha/",
}
FILE_RENAMES = {"geomap/sources/vha/fips_va_facility.csv": "geomap/sources/vha/fips_vha_facility.csv"}
PRE_SPLIT_PREFIX = "va_respiratory/"
PRE_SPLIT_RE = re.compile(r"^va_respiratory/(?P<ref>\d{8})/(?P<kind>cases|vaccines)_\d{8}T\d{6}\.csv(?:\.gz)?$")
# The split layouts, read under whichever name they have when this runs.
SPLIT_PREFIXES = {
    "cases": ("va_respiratory_cases/", "vha_respiratory_cases/"),
    "vaccines": ("va_respiratory_vaccinations/", "vha_respiratory_vaccinations/"),
}
EMPTY = hashlib.md5(b"").hexdigest()

app = typer.Typer(add_completion=False)


def new_key(key: str) -> str | None:
    """The VHA key for KEY, or None when KEY is outside the moved prefixes."""
    for old, new in PREFIX_MOVES.items():
        if key.startswith(old):
            moved = new + key[len(old) :]
            return FILE_RENAMES.get(moved, moved)
    return None


def _list(s3, bucket: str, prefix: str) -> list[dict]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return [obj for page in pages for obj in page.get("Contents") or []]


def _content(key: str, data: bytes) -> str:
    """md5 of the decompressed CSV, line endings normalized, so a re-gzipped copy still matches."""
    if key.endswith(".gz"):
        data = gzip.decompress(data)
    return hashlib.md5(data.replace(b"\r\n", b"\n").strip()).hexdigest()


def _write(rows: list[dict], out: Path) -> None:
    with open(out, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=MANIFEST_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} rows -> {out}")


def _renames(s3, bucket: str) -> list[dict]:
    """Rename rows for every key under the moved prefixes, from the bucket listing."""
    objects = [obj for old in PREFIX_MOVES for obj in _list(s3, bucket, old)]
    return [
        {
            "action": "rename",
            "key": obj["Key"],
            "new_key": new_key(obj["Key"]),
            "size": obj["Size"],
            "md5": obj["ETag"].strip('"'),
            "reason": "VA -> VHA rename",
        }
        for obj in objects
    ]


def _pre_split_deletes(s3, bucket: str) -> list[dict]:
    """Delete rows for the pre-split files whose content the split layout already holds."""
    pre_split = _list(s3, bucket, PRE_SPLIT_PREFIX)
    if not pre_split:
        return []

    def read(key: str) -> bytes:
        return s3.get_object(Bucket=bucket, Key=key)["Body"].read()

    split = {}  # (kind, reference date) -> decompressed contents in the split layout
    for kind, prefixes in SPLIT_PREFIXES.items():
        for prefix in prefixes:
            for obj in _list(s3, bucket, prefix):
                name = obj["Key"].rsplit("/", 1)[-1]
                split.setdefault((kind, name[:8]), set()).add(_content(obj["Key"], read(obj["Key"])))
    rows, unmatched = [], []
    for obj in pre_split:
        key, data = obj["Key"], read(obj["Key"])
        m = PRE_SPLIT_RE.match(key)
        content = _content(key, data)
        if not m or not (content == EMPTY or content in split.get((m["kind"], m["ref"]), set())):
            unmatched.append(key)
            continue
        reason = "pre-split layout, empty file" if content == EMPTY else "pre-split layout, content in split layout"
        rows.append(
            {
                "action": "delete",
                "key": key,
                "new_key": "",
                "size": obj["Size"],
                "md5": hashlib.md5(data).hexdigest(),
                "reason": reason,
            }
        )
    if unmatched:
        raise typer.BadParameter(f"{len(unmatched)} pre-split files have no copy in the split layout: {unmatched[:5]}")
    return rows


@app.command()
def main(profile: Profile, out: Path):
    with aws_session(profile) as (_session, s3, bucket):
        rows = _renames(s3, bucket) + _pre_split_deletes(s3, bucket)
    _write(rows, out)


if __name__ == "__main__":
    assert new_key("va_respiratory_cases/20260818/20260817_20260818T051454.csv.gz") == (
        "vha_respiratory_cases/20260818/20260817_20260818T051454.csv.gz"
    )
    assert new_key("geomap/sources/va/fips_va_facility.csv") == "geomap/sources/vha/fips_vha_facility.csv"
    assert new_key("geomap/sources/va/VAEnrolleesByCounty.xlsx") == "geomap/sources/vha/VAEnrolleesByCounty.xlsx"
    assert new_key("geomap/sources/vaccines.csv") is None and new_key("va_respiratory/x") is None
    app()
