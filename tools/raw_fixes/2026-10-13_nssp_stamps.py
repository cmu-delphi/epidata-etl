# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.5.1",
#     "typer>=0.24.1",
# ]
# ///
"""Build the NSSP stamp-fix manifest from a local copy of the bucket.

Replaces made-up stamps (socrata `T090000` meant as 9am Eastern, and `T000000`)
with `T170000` UTC (noon Eastern in winter, 1pm in summer). Deletes made-up
files whose every row already appears in a file in the same folder or in the
latest earlier file of the same kind. See docs/REPORT_TIME.md, "Fixing raw file
timestamps".

    uv run tools/etl.py s3 sync prod:nssp/ _local/prod_bucket_mirror/nssp --no-dry-run
    uv run tools/raw_fixes/2026-10-13_nssp_stamps.py

Apply the result with `tools/etl.py s3 apply-manifest`.
"""

import csv
import hashlib
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import typer

NEW_TIME = "170000"
# 2026-06-18_nssp_archive.py wrote T090000 (9am Eastern) on socrata archive files up to this date.
EASTERN_LAST_DATE = "20260116"
KEY_RE = re.compile(r"^nssp/(?P<folder>\d{8})/(?P<kind>[a-z]+)_(?P<date>\d{8})T(?P<time>\d{6})(?P<ext>\..+)$")
MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]
# Column names that differ between exports of the same socrata dataset.
COLUMN_ALIASES = {
    "percent_visits_smoothed_combined": "percent_visits_smoothed",
    "percent_visits_smoothed_influenza": "percent_visits_smoothed_1",
}
# Id columns that some exports write with thousands separators or leading zeros.
ID_COLUMNS = {"fips", "hsa", "hsa_nci_id"}
DATE_COLUMNS = {"week_end", "buildnumber"}

app = typer.Typer(add_completion=False)


@dataclass(frozen=True)
class RawFile:
    key: str
    path: Path
    folder: str
    kind: str
    date: str
    time: str
    ext: str

    @property
    def eastern(self) -> bool:
        return self.kind == "socrata" and self.time == "090000" and self.date <= EASTERN_LAST_DATE

    @property
    def fake(self) -> bool:
        return self.time == "000000" or self.eastern

    def instant(self, time: str | None = None) -> datetime:
        """The UTC instant the stamp stands for, as queue_ts_from_key reads it."""
        tz = ZoneInfo("America/New_York") if time is None and self.eastern else ZoneInfo("UTC")
        return datetime.strptime(self.date + (time or self.time), "%Y%m%d%H%M%S").replace(tzinfo=tz)

    def renamed(self) -> str:
        return f"nssp/{self.folder}/{self.kind}_{self.date}T{NEW_TIME}{self.ext}"


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalized(con: duckdb.DuckDBPyConnection, f: RawFile) -> tuple[list[str], str]:
    """Columns and a SELECT that reads F with formatting differences removed."""
    src = f"read_parquet('{f.path}')" if f.ext == ".parquet" else f"read_csv('{f.path}', all_varchar=true, nullstr=['NA',''])"
    exprs = {}
    for (c,) in con.sql(f"SELECT column_name FROM (DESCRIBE SELECT * FROM {src})").fetchall():
        name = COLUMN_ALIASES.get(c.lower(), c.lower())
        v = f'CAST("{c}" AS VARCHAR)'
        if name in ID_COLUMNS:
            exprs[name] = f"ltrim(replace({v}, ',', ''), '0')"
        elif name in DATE_COLUMNS:
            exprs[name] = f"substr({v}, 1, 10)"
        else:
            exprs[name] = f'coalesce(CAST(round(try_cast("{c}" AS DOUBLE), 6) AS VARCHAR), {v})'
    cols = sorted(exprs)
    return cols, f"SELECT {', '.join(f'{exprs[c]} AS {c}' for c in cols)} FROM {src}"


def _covered_by(con: duckdb.DuckDBPyConnection, f: RawFile, others: list[RawFile]) -> list[RawFile]:
    """The OTHERS whose rows, together, contain every row of F. Empty when they don't.

    Only files with F's columns count. One match means F is a copy. Two or more
    means F mixes releases, e.g. a pull that paged through the dataset while it
    was being replaced.
    """
    cols, sel = _normalized(con, f)
    same = [(o, s) for o in others for c, s in [_normalized(con, o)] if c == cols]
    if not same:
        return []
    union = " UNION ALL ".join(f"SELECT * FROM ({s})" for _, s in same)
    left = con.execute(f"SELECT count(*) FROM (SELECT * FROM ({sel}) EXCEPT SELECT * FROM ({union}))").fetchall()[0][0]
    if left:
        return []
    # Keep only the files F actually draws rows from.
    return [o for o, s in same if con.execute(f"SELECT EXISTS (SELECT * FROM ({sel}) INTERSECT SELECT * FROM ({s}))").fetchall()[0][0]]


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    files: list[RawFile] = []
    for path in sorted((mirror / "nssp").rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(mirror).as_posix()
        m = KEY_RE.match(key)
        if not m:
            raise typer.BadParameter(f"unexpected key {key}")
        files.append(RawFile(key=key, path=path, **m.groupdict()))
    if not files:
        raise typer.BadParameter(f"no files under {mirror / 'nssp'}", param_hint="--mirror")

    keys = {f.key for f in files}
    real = [f for f in files if not f.fake]
    con = duckdb.connect()
    rows, problems, deleted = [], [], set()

    # Github first: a made-up github file that copies a made-up socrata file is
    # checked while the socrata original is still there, so the copy is deleted.
    for f in sorted((f for f in files if f.fake), key=lambda f: (f.kind == "socrata", f.key)):
        kept = [o for o in files if o.key not in deleted]
        same_folder = [o for o in kept if o.folder == f.folder and o.key != f.key]
        prior = max((o for o in kept if o.kind == f.kind and o.date < f.date), key=lambda o: (o.date, o.time), default=None)
        sources = _covered_by(con, f, same_folder + ([prior] if prior else []))
        if sources:
            deleted.add(f.key)
        if len(sources) == 1:
            rows.append(("delete", f.key, "", f"identical to {sources[0].key} apart from formatting"))
            continue
        if sources:
            rows.append(("delete", f.key, "", f"every row is in one of {', '.join(s.key for s in sources)}"))
            continue

        new_key = f.renamed()
        reason = "made-up 9am Eastern stamp" if f.eastern else "made-up midnight stamp"
        rows.append(("rename", f.key, new_key, reason))
        if new_key in keys:
            problems.append(f"{new_key} already exists")
        # Same-date real pulls of either kind share NSSP's one version table, so the
        # new stamp must keep the order the old one had against each of them.
        for r in (r for r in real if r.date == f.date):
            if (f.instant() < r.instant()) != (f.instant(NEW_TIME) < r.instant()):
                problems.append(f"{new_key} would swap order with {r.key}")

    new_keys = [r[2] for r in rows if r[0] == "rename"]
    problems += [f"two renames target {k}" for k in {k for k in new_keys if new_keys.count(k) > 1}]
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
