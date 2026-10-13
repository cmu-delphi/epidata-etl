# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.5.1",
#     "typer>=0.24.1",
# ]
# ///
"""Build the NHSN stamp-fix manifest from a local copy of the bucket.

Replaces made-up `T000000` stamps with `T150000` (11am Eastern in summer, 10am
in winter), and deletes `T000000` files that duplicate a live pull in the same
folder or the latest live pull before it. See docs/REPORT_TIME.md, "Fixing raw file timestamps".

    uv run tools/etl_utils.py s3-sync prod:nhsn/ _local/prod_bucket_mirror/nhsn --no-dry-run
    uv run tools/raw_fixes/2026-10-13_nhsn_stamps.py

Apply the result with `tools/etl_utils.py s3-apply-manifest`.
"""

import csv
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import duckdb
import typer

FAKE_TIME = "000000"
NEW_TIME = "150000"
KEY_RE = re.compile(r"^nhsn/(?P<folder>\d{8})/(?P<kind>[a-z]+)_(?P<date>\d{8})T(?P<time>\d{6})(?P<ext>\..+)$")
MANIFEST_FIELDS = ["action", "key", "new_key", "size", "md5", "reason"]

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
    def fake(self) -> bool:
        return self.time == FAKE_TIME

    def renamed(self) -> str:
        return f"nhsn/{self.folder}/{self.kind}_{self.date}T{NEW_TIME}{self.ext}"


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalized(con: duckdb.DuckDBPyConnection, f: RawFile) -> tuple[list[str], str]:
    """Columns and a SELECT that reads F with formatting differences removed."""
    src = f"read_parquet('{f.path}')" if f.ext == ".parquet" else f"read_csv('{f.path}', all_varchar=true, nullstr=['NA',''])"
    cols = [r[0] for r in con.sql(f"DESCRIBE SELECT * FROM {src}").fetchall()]
    exprs = [
        f'substr(CAST("{c}" AS VARCHAR), 1, 10) AS "{c}"'
        if c == "weekendingdate"
        else f'coalesce(CAST(try_cast("{c}" AS DOUBLE) AS VARCHAR), CAST("{c}" AS VARCHAR)) AS "{c}"'
        for c in cols
    ]
    return sorted(cols), f"SELECT {', '.join(exprs)} FROM {src}"


def _same_content(con: duckdb.DuckDBPyConnection, a: RawFile, b: RawFile) -> bool:
    """True when A and B have the same columns and the same rows after normalizing."""
    cols_a, sel_a = _normalized(con, a)
    cols_b, sel_b = _normalized(con, b)
    if cols_a != cols_b:
        return False
    order = ", ".join(f'"{c}"' for c in cols_a)
    diff = con.sql(
        f"SELECT count(*) FROM ("
        f"(SELECT {order} FROM ({sel_a}) EXCEPT ALL SELECT {order} FROM ({sel_b})) UNION ALL "
        f"(SELECT {order} FROM ({sel_b}) EXCEPT ALL SELECT {order} FROM ({sel_a})))"
    ).fetchone()[0]
    return diff == 0


def _missing_dates(con: duckdb.DuckDBPyConnection, f: RawFile) -> bool:
    """True when every row of F has a null weekendingdate."""
    _, sel = _normalized(con, f)
    return con.sql(f"SELECT count(weekendingdate) = 0 FROM ({sel})").fetchone()[0]


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    files: list[RawFile] = []
    for path in sorted((mirror / "nhsn").rglob("*")):
        if not path.is_file():
            continue
        key = path.relative_to(mirror).as_posix()
        m = KEY_RE.match(key)
        if not m:
            raise typer.BadParameter(f"unexpected key {key}")
        files.append(RawFile(key=key, path=path, **m.groupdict()))

    keys = {f.key for f in files}
    real = [f for f in files if not f.fake]
    con = duckdb.connect()
    rows, problems = [], []

    for f in (f for f in files if f.fake):
        if _missing_dates(con, f):
            rows.append(("delete", f.key, "", "weekendingdate is null in every row"))
            continue
        same_day_real = [r for r in real if r.folder == f.folder and r.kind == f.kind and r.date == f.folder]
        # A copy of the latest earlier pull is a fetch made before the new release came out.
        prior_real = max((r for r in real if r.kind == f.kind and r.date < f.date), key=lambda r: (r.date, r.time), default=None)
        candidates = same_day_real + ([prior_real] if prior_real else [])
        twin = next((r for r in candidates if _same_content(con, f, r)), None)
        if twin:
            rows.append(("delete", f.key, "", f"identical to {twin.key} apart from formatting"))
            continue

        new_key = f.renamed()
        if f.date > f.folder:
            reason = "stamp date is after the folder; moved there by dedup-archive --move-to-earliest"
        elif same_day_real:
            reason = "earlier release than the live pulls in this folder"
        else:
            reason = "made-up midnight stamp"
        rows.append(("rename", f.key, new_key, reason))

        if new_key in keys:
            problems.append(f"{new_key} already exists")
        # The new stamp has to sort before every real pull on the same date.
        clash = [r.key for r in real if r.date == f.date and r.time <= NEW_TIME]
        if clash:
            problems.append(f"{new_key} would sort after {clash}")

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
