# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "typer>=0.12",
#     "epiweeks>=2.3",
# ]
# ///
"""Convert the legacy `epidata.flusurv` table into pseudo-raw gzipped CSVs.

Each output file mimics what `dags/delphi_flusurv/flusurv_asset.py` would have
uploaded to S3 for one GRASP pull (same columns, header, and null handling as
`load_dict_iterator_to_s3_csv_gz`), so a backfill DAG can replay them.
"""

import statistics
import sys
from csv import DictWriter
from gzip import open as gzip_open
from pathlib import Path

import duckdb
import typer
from epiweeks import Week

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_DB = SCRIPT_DIR / "data" / "duckfile.db"
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "bucket_merge"

# Fallback copy of dags/delphi_flusurv/utils/constants.py's EXPECTED_GROUPS, used
# when airflow isn't importable outside the DAG container.
_FALLBACK_RATE_COLUMNS = [
    "rate_overall",
    "rate_age_0",
    "rate_age_1",
    "rate_age_2",
    "rate_age_3",
    "rate_age_4",
    "rate_age_5",
    "rate_age_6",
    "rate_age_7",
    "rate_age_18t29",
    "rate_age_30t39",
    "rate_age_40t49",
    "rate_age_5t11",
    "rate_age_12t17",
    "rate_age_lt18",
    "rate_age_gte18",
    "rate_age_1t4",
    "rate_age_gte75",
    "rate_age_0tlt1",
    "rate_race_white",
    "rate_race_black",
    "rate_race_hisp",
    "rate_race_asian",
    "rate_race_natamer",
    "rate_sex_male",
    "rate_sex_female",
    "rate_flu_a",
    "rate_flu_b",
]

app = typer.Typer(add_completion=False)


def epiweek_to_time_value(epiweek: int) -> str:
    """ISO date of the Saturday ending a (CDC/MMWR) epiweek. Mirrors grasp_client.py."""
    year, week = divmod(epiweek, 100)
    return Week(year, week, system="cdc").enddate().isoformat()


def get_csv_columns(con: duckdb.DuckDBPyConnection) -> tuple[list[str], list[str]]:
    """Return (all_csv_columns, rate_columns), preferring the repo's own constants."""
    try:
        sys.path.insert(0, str(REPO_ROOT))
        from dags.delphi_flusurv.utils.constants import CSV_COLUMNS, EXPECTED_GROUPS

        return list(CSV_COLUMNS.keys()), list(EXPECTED_GROUPS)
    except Exception:
        db_rate_cols = {
            row[0]
            for row in con.sql(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'flusurv' AND column_name LIKE 'rate\\_%' ESCAPE '\\'"
            ).fetchall()
        }
        missing = db_rate_cols - set(_FALLBACK_RATE_COLUMNS)
        if missing:
            raise AssertionError(f"DB has rate_* columns not covered by the fallback list: {missing}")
        return ["location", "epiweek", "time_value", "season", *_FALLBACK_RATE_COLUMNS], list(_FALLBACK_RATE_COLUMNS)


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
    csv_columns, rate_columns = get_csv_columns(con)

    print_folded_issues(con, max_issue)

    result = con.sql(build_query(rate_columns, max_issue))
    col_names = [d[0] for d in result.description]
    rows = result.fetchall()

    groups: dict = {}
    for record in rows:
        row = dict(zip(col_names, record))
        source_date = row.pop("source_date")
        row.pop("issue")
        row["time_value"] = epiweek_to_time_value(row["epiweek"])
        groups.setdefault(source_date, []).append({c: row.get(c) for c in csv_columns})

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
            write_csv_gz(path, csv_columns, group_rows)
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
