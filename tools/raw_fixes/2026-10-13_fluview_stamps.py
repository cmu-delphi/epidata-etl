# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "typer>=0.24.1",
# ]
# ///
"""Build the FluView stamp-fix manifest from a local copy of the bucket.

Replaces the made-up `T000000` stamps that the legacy replay tools wrote with
`T150000` UTC (11am Eastern in summer, 10am in winter). Deletes made-up zips
whose sheets match the latest earlier zip of the same geo tier, or a real pull
of that tier in the same folder. See docs/REPORT_TIME.md, "Fixing raw file
timestamps".

    uv run tools/etl.py s3 sync prod:fluview/ _local/prod_bucket_mirror/fluview --no-dry-run
    uv run tools/raw_fixes/2026-10-13_fluview_stamps.py

Apply the result with `tools/etl.py s3 apply-manifest`.
"""

import csv
import hashlib
import re
import zipfile
from dataclasses import dataclass
from pathlib import Path

import typer

FAKE_TIME = "000000"
NEW_TIME = "150000"
# Replay zips carry the issue (`<tier>_<issue>_<stamp>`); live zips don't.
KEY_RE = re.compile(
    r"^fluview/(?P<folder>\d{8})/(?P<tier>nat|hhs|cen|sta)(?P<issue>_\d{6})?_(?P<date>\d{8})T(?P<time>\d{6})(?P<ext>\.zip)$"
)
MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]

app = typer.Typer(add_completion=False)


@dataclass(frozen=True)
class RawFile:
    key: str
    path: Path
    folder: str
    tier: str
    issue: str | None
    date: str
    time: str
    ext: str

    @property
    def fake(self) -> bool:
        return self.time == FAKE_TIME

    def renamed(self) -> str:
        return f"fluview/{self.folder}/{self.tier}{self.issue or ''}_{self.date}T{NEW_TIME}{self.ext}"


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _sheets(path: Path) -> frozenset[tuple[str, str]]:
    """(member, md5 of its data) for each CSV in the zip.

    Ignores zip entry times and each CSV's one-line preamble, so two downloads
    of the same release compare equal.
    """
    out = set()
    with zipfile.ZipFile(path) as zf:
        for name in zf.namelist():
            body = zf.read(name).split(b"\n", 1)[-1]
            out.add((name.rsplit("/", 1)[-1], hashlib.md5(body).hexdigest()))
    return frozenset(out)


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    files: list[RawFile] = []
    for path in sorted((mirror / "fluview").rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(mirror).as_posix()
        m = KEY_RE.match(key)
        if not m:
            raise typer.BadParameter(f"unexpected key {key}")
        files.append(RawFile(key=key, path=path, **m.groupdict()))

    keys = {f.key for f in files}
    real = [f for f in files if not f.fake]
    sheets = {f.key: _sheets(f.path) for f in files}
    rows, problems = [], []

    for f in (f for f in files if f.fake):
        same_day_real = [r for r in real if r.folder == f.folder and r.tier == f.tier]
        # A copy of the latest earlier pull is a fetch made before the new release came out.
        prior = max((o for o in files if o.tier == f.tier and o.date < f.date), key=lambda o: (o.date, o.time), default=None)
        candidates = same_day_real + ([prior] if prior else [])
        twin = next((o for o in candidates if sheets[o.key] == sheets[f.key]), None)
        if twin:
            rows.append(("delete", f.key, "", f"same sheets as {twin.key}"))
            continue

        new_key = f.renamed()
        rows.append(("rename", f.key, new_key, "made-up midnight stamp"))
        if new_key in keys:
            problems.append(f"{new_key} already exists")
        # Every tier of a pull lands in all three version tables, so the new stamp
        # must sort before every real pull on the same date.
        clash = [r.key for r in real if r.date == f.date and r.time <= NEW_TIME]
        if clash:
            problems.append(f"{new_key} would sort after {clash}")

    new_keys = [r[2] for r in rows if r[0] == "rename"]
    problems += [f"two renames target {k}" for k in {k for k in new_keys if new_keys.count(k) > 1}]
    # The backfill groups a pull's tiers by stamp, so a folder must not end up
    # with some of a made-up pull's tiers renamed and others deleted.
    acted = {}
    for action, key, _, _ in rows:
        acted.setdefault(key.split("/")[1], set()).add(action)
    problems += [f"fluview/{d}/ mixes renames and deletes" for d, a in acted.items() if len(a) > 1]
    if problems:
        for p in problems:
            typer.echo(p, err=True)
        raise typer.Exit(1)

    by_key = {f.key: f for f in files}
    with open(out, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(MANIFEST_FIELDS)
        for action, key, new_key, reason in sorted(rows, key=lambda r: r[1]):
            path = by_key[key].path
            w.writerow([action, key, new_key, path.stat().st_size, _md5(path), reason])
    counts = {a: sum(r[0] == a for r in rows) for a in ("rename", "delete")}
    typer.echo(f"Wrote {out}: {counts}")


if __name__ == "__main__":
    app()
