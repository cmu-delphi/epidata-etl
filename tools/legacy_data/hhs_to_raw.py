# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "polars",
#     "pyarrow",
#     "typer>=0.15.1",
# ]
# ///
"""Split the legacy covidcast `hhs` parquet into one long-table file per issue date.

Reads the snapshot written by copy_hhs.py and writes, for each issue date, the rows first
published (or revised) on that issue, laid out like the bucket:

    <out>/hhs/YYYYMMDD/main_YYYYMMDDT235959.parquet

The stamp is the end of the issue day, which is the version time the hhs pipeline records
(docs/REPORT_TIME.md). Each file has the pipeline's long-table columns, so files are loaded as is.
Files hold only that issue's rows; the versioning ingest leaves rows absent from a file alone.
Rows with a missing value keep a NULL value.

    uv run tools/legacy_data/hhs_to_raw.py
    uv run tools/etl.py s3 sync _local/prod_bucket_mirror/hhs <profile>:hhs/ --no-dry-run
"""

from pathlib import Path

import duckdb
import polars as pl
import typer

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "prod_bucket_mirror"

app = typer.Typer(add_completion=False)


def latest_snapshot() -> Path:
    paths = sorted((SCRIPT_DIR / "data").glob("hhs_full_*.parquet"))
    if not paths:
        raise typer.BadParameter("no data/hhs_full_*.parquet found; run copy_hhs.py first")
    return paths[-1]


@app.command()
def main(
    parquet: Path = typer.Option(None, help="The hhs_full parquet snapshot. Defaults to the newest in data/."),
    out_dir: Path = typer.Option(DEFAULT_OUT_DIR, help="Root of the local bucket mirror."),
    dry_run: bool = typer.Option(False, help="Print the plan without writing files."),
):
    parquet = parquet or latest_snapshot()
    con = duckdb.connect()
    # Legacy dates are YYYYMMDD integers. A missing value is NULL, not NaN or a sentinel.
    long = con.sql(f"""
        SELECT signal, geo_type, geo_value,
               'source' AS fill_method,
               strptime(CAST(time_value AS VARCHAR), '%Y%m%d')::DATE AS time_value,
               CASE WHEN missing_value = 0 AND NOT isnan(value) THEN value END AS value,
               issue
        FROM read_parquet('{parquet}')
        ORDER BY issue, signal, geo_type, geo_value, time_value
    """).pl()
    issues = long["issue"].unique().sort().to_list()
    print(f"{len(long):,} rows, {len(issues)} issues, {issues[0]} to {issues[-1]}")
    if dry_run:
        return

    for (issue,), chunk in long.group_by(["issue"], maintain_order=True):
        stamp = f"{issue}T235959"
        path = out_dir / "hhs" / str(issue) / f"main_{stamp}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        chunk.drop("issue").write_parquet(path)
    print(f"wrote {len(issues)} files under {out_dir / 'hhs'}")


if __name__ == "__main__":
    app()
