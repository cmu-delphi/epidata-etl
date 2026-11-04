# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.5.1",
#     "typer>=0.24.1",
# ]
# ///
"""Build the nchs_mortality stamp-fix manifest from a local copy of the bucket.

Replaces the made-up `T000000` stamps with `T170000` UTC (1pm Eastern in
summer, noon in winter). Deletes made-up files identical to a file in the same
folder or the latest earlier file of the same kind. See docs/REPORT_TIME.md,
"Fixing raw file timestamps".

    uv run tools/etl.py s3 sync prod:nchs_mortality/ _local/prod_bucket_mirror/nchs_mortality --no-dry-run
    uv run tools/raw_fixes/2026-10-13_nchs_mortality_stamps.py

Apply the result with `tools/etl.py s3 apply-manifest`.
"""

import csv
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import duckdb
import typer

FAKE_TIME = "000000"
NEW_TIME = "170000"
KEY_RE = re.compile(
    r"^nchs_mortality/(?P<folder>\d{8})/(?P<kind>[a-z0-9_]+?)_(?P<date>\d{8})T(?P<time>\d{6})(?P<ext>\.parquet)$"
)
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
        return f"nchs_mortality/{self.folder}/{self.kind}_{self.date}T{NEW_TIME}{self.ext}"


def _md5(path: Path) -> str:
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalized(con: duckdb.DuckDBPyConnection, f: RawFile) -> tuple[list[str], str]:
    """Columns and a SELECT that reads F with column order and number formatting removed."""
    src = f"read_parquet('{f.path}')"
    cols = sorted(r[0] for r in con.sql(f"DESCRIBE SELECT * FROM {src}").fetchall())
    exprs = [
        f'coalesce(CAST(try_cast("{c}" AS DOUBLE) AS VARCHAR), CAST("{c}" AS VARCHAR)) AS "{c}"' for c in cols
    ]
    return cols, f"SELECT {', '.join(exprs)} FROM {src}"


def _same_content(con: duckdb.DuckDBPyConnection, a: RawFile, b: RawFile) -> bool:
    """True when A and B have the same columns and the same rows after normalizing."""
    cols_a, sel_a = _normalized(con, a)
    cols_b, sel_b = _normalized(con, b)
    if cols_a != cols_b:
        return False
    diff = con.sql(
        f"SELECT count(*) FROM ("
        f"(SELECT * FROM ({sel_a}) EXCEPT ALL SELECT * FROM ({sel_b})) UNION ALL "
        f"(SELECT * FROM ({sel_b}) EXCEPT ALL SELECT * FROM ({sel_a})))"
    ).fetchone()[0]
    return diff == 0


@app.command()
def main(
    mirror: Path = typer.Option(Path("_local/prod_bucket_mirror"), help="Local copy of the bucket root."),
    out: Path = typer.Option(Path(__file__).with_suffix(".csv"), help="Manifest to write."),
):
    files: list[RawFile] = []
    for path in sorted((mirror / "nchs_mortality").rglob("*")):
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
    rows, problems, deleted = [], [], set()

    for f in (f for f in files if f.fake):
        kept = [o for o in files if o.key not in deleted and o.key != f.key and o.kind == f.kind]
        same_folder = [o for o in kept if o.folder == f.folder]
        # A copy of the latest earlier file is a daily re-pull of a weekly release.
        prior = max((o for o in kept if o.folder < f.folder), key=lambda o: (o.folder, o.date, o.time), default=None)
        twin = next((o for o in same_folder + ([prior] if prior else []) if _same_content(con, f, o)), None)
        if twin:
            deleted.add(f.key)
            rows.append(("delete", f.key, "", f"identical to {twin.key} apart from formatting"))
            continue

        if f.date != f.folder:
            problems.append(f"{f.key} has a made-up stamp dated off its folder")
        new_key = f.renamed()
        rows.append(("rename", f.key, new_key, "made-up midnight stamp"))
        if new_key in keys:
            problems.append(f"{new_key} already exists")
        # Both kinds write one version table, so the new stamp must sort before
        # every real pull versioned on the same folder day, as the old one did.
        clash = [r.key for r in real if r.folder == f.folder and f"{r.date}{r.time}" <= f"{f.date}{NEW_TIME}"]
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
