"""Convert the legacy `epidata.flusurv` table into pseudo-raw gzipped CSVs.

Each output file mimics what `dags/delphi_flusurv/flusurv_asset.py` would have
uploaded to S3 for one GRASP pull (same columns, header, and null handling as
`load_dict_iterator_to_s3_csv_gz`), so a backfill DAG can replay them.

Imports the pipeline's own column constants, so run it from the repo env:
    uv run python tools/legacy_data/flusurv_to_pseudo_raw.py
"""

import statistics
import sys
from csv import DictWriter
from gzip import open as gzip_open
from pathlib import Path

import duckdb
import typer

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_DB = SCRIPT_DIR / "data" / "duckfile.db"
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "bucket_merge"

sys.path.insert(0, str(REPO_ROOT))
from dags.delphi_flusurv.utils.constants import CSV_COLUMNS, EXPECTED_GROUPS  # noqa: E402
from dags.delphi_flusurv.utils.grasp_client import epiweek_to_time_value  # noqa: E402

CSV_COLUMN_NAMES = list(CSV_COLUMNS)
RATE_COLUMNS = list(EXPECTED_GROUPS)

app = typer.Typer(add_completion=False)


def check_db_columns(con: duckdb.DuckDBPyConnection) -> None:
    """Fail if the legacy table has a rate column the pipeline does not know."""
    db_rate_cols = {
        row[0]
        for row in con.sql(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = 'flusurv' AND column_name LIKE 'rate\\_%' ESCAPE '\\'"
        ).fetchall()
    }
    missing = db_rate_cols - set(RATE_COLUMNS)
    if missing:
        raise AssertionError(f"DB has rate_* columns not covered by EXPECTED_GROUPS: {missing}")


def build_query(rate_columns: list[str], max_issue: int) -> str:
    """One row per (source_date, epiweek, location) after filtering, folding, and dedup."""
    all_null_check = " OR ".join(f"{c} IS NOT NULL" for c in rate_columns)
    return f"""
        WITH issue_dates AS (
            SELECT issue, MIN(release_date) AS source_date
            FROM flusurv
            GROUP BY issue
        ),
        filtered AS (
            SELECT f.*, d.source_date
            FROM flusurv f
            JOIN issue_dates d USING (issue)
            WHERE f.issue <= {max_issue}
              AND f.location != 'all'
              AND ({all_null_check})
        ),
        ranked AS (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY source_date, epiweek, location ORDER BY issue DESC
            ) AS rn
            FROM filtered
        )
        SELECT source_date, issue, location, epiweek, season, {", ".join(rate_columns)}
        FROM ranked
        WHERE rn = 1
        ORDER BY source_date, location, epiweek
    """


def print_folded_issues(con: duckdb.DuckDBPyConnection, max_issue: int) -> None:
    """Print source_dates whose rows come from more than one issue."""
    folds = con.sql(f"""
        SELECT source_date, list(issue ORDER BY issue) AS issues
        FROM (SELECT issue, MIN(release_date) AS source_date FROM flusurv WHERE issue <= {max_issue} GROUP BY issue)
        GROUP BY source_date
        HAVING count(*) > 1
        ORDER BY source_date
    """).fetchall()
    for source_date, issues in folds:
        typer.echo(f"Folded issues {issues} into source_date {source_date} (highest issue wins on collisions)")


def write_csv_gz(path: Path, columns: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip_open(path, "wt", encoding="utf-8", newline="") as f:
        writer = DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


@app.command()
def main(
    db: Path = typer.Option(DEFAULT_DB, help="Path to the DuckDB file with the `flusurv` table."),
    out_dir: Path = typer.Option(DEFAULT_OUT_DIR, help="Directory to write pseudo-raw files under."),
    max_issue: int = typer.Option(202632, help="Only include issues <= this value."),
    dry_run: bool = typer.Option(False, help="Print the plan without writing any files."),
) -> None:
    con = duckdb.connect(str(db), read_only=True)
    check_db_columns(con)

    print_folded_issues(con, max_issue)

    result = con.sql(build_query(RATE_COLUMNS, max_issue))
    col_names = [d[0] for d in result.description]
    rows = result.fetchall()

    groups: dict = {}
    for record in rows:
        row = dict(zip(col_names, record))
        source_date = row.pop("source_date")
        row.pop("issue")
        row["time_value"] = epiweek_to_time_value(row["epiweek"]).isoformat()
        groups.setdefault(source_date, []).append({c: row.get(c) for c in CSV_COLUMN_NAMES})

    file_plans = []
    for source_date in sorted(groups):
        stamp = source_date.strftime("%Y%m%d")
        path = out_dir / "flusurv" / stamp / f"grasp_{stamp}T000000.csv.gz"
        file_plans.append((path, groups[source_date]))

    if dry_run:
        typer.echo(f"Would write {len(file_plans)} files:")
        for path, group_rows in file_plans:
            typer.echo(f"  {path}  ({len(group_rows)} rows)")
    else:
        for path, group_rows in file_plans:
            write_csv_gz(path, CSV_COLUMN_NAMES, group_rows)
        typer.echo(f"Wrote {len(file_plans)} files under {out_dir}")

    row_counts = [len(group_rows) for _, group_rows in file_plans]
    source_dates = sorted(groups)
    typer.echo("--- summary ---")
    typer.echo(f"files: {len(file_plans)}")
    typer.echo(f"total rows: {sum(row_counts)}")
    if source_dates:
        typer.echo(f"source_date range: {source_dates[0]} .. {source_dates[-1]}")
    if row_counts:
        typer.echo(f"rows per file: median={statistics.median(row_counts)}, max={max(row_counts)}")


if __name__ == "__main__":
    app()
