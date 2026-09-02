# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "typer>=0.12",
# ]
# ///
"""Convert the legacy `epidata.fluview` table into pseudo-raw gzipped CSVs.

Each output file mimics the CDC ILINet sheet exactly as `fluview_asset.py` would
have uploaded it to S3 for one pre-201740 issue (preamble line, CDC header, one
row per legacy row), so `fluview_backfill_asset.py` can replay it. FluView only
went through Airflow starting with issue 201740; older issues live solely in the
legacy `fluview` table, split by geo tier (`nat` / `hhs` / `cen`) the same way
the live pipeline splits them.
"""

import csv
import gzip
from pathlib import Path

import duckdb
import typer

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
DEFAULT_DB = SCRIPT_DIR / "data" / "duckfile.db"
DEFAULT_OUT_DIR = REPO_ROOT / "_local" / "bucket_merge"
DEFAULT_MAX_ISSUE = 201739

PREAMBLE = "PERCENTAGE OF VISITS FOR INFLUENZA-LIKE-ILLNESS REPORTED BY SENTINEL PROVIDERS"
CDC_HEADER = [
    "REGION TYPE",
    "REGION",
    "YEAR",
    "WEEK",
    "% WEIGHTED ILI",
    "%UNWEIGHTED ILI",
    "AGE 0-4",
    "AGE 25-49",
    "AGE 25-64",
    "AGE 5-24",
    "AGE 50-64",
    "AGE 65",
    "ILITOTAL",
    "NUM. OF PROVIDERS",
    "TOTAL PATIENTS",
]

CENSUS_REGION_NAMES = {
    1: "New England",
    2: "Mid-Atlantic",
    3: "East North Central",
    4: "West North Central",
    5: "South Atlantic",
    6: "East South Central",
    7: "West South Central",
    8: "Mountain",
    9: "Pacific",
}

app = typer.Typer(add_completion=False)


def region_to_tier_and_cdc(region: str) -> tuple[str, str, str]:
    """Map a legacy region string to (tier, REGION TYPE, REGION)."""
    if region == "nat":
        return "nat", "National", "X"
    if region.startswith("hhs"):
        num = int(region.removeprefix("hhs"))
        return "hhs", "HHS Regions", f"Region {num}"
    if region.startswith("cen"):
        num = int(region.removeprefix("cen"))
        return "cen", "Census Regions", CENSUS_REGION_NAMES[num]
    raise ValueError(f"Unrecognized legacy region: {region!r}")


def null_to_x(value) -> str:
    return "X" if value is None else str(value)


def row_to_cdc(row: dict) -> list[str]:
    """Legacy row dict -> one CDC-ordered ILINet row, NULL -> 'X'."""
    tier, region_type, region = region_to_tier_and_cdc(row["region"])
    year, week = divmod(row["epiweek"], 100)
    return [
        region_type,
        region,
        str(year),
        str(week),
        null_to_x(row["wili"]),
        null_to_x(row["ili"]),
        null_to_x(row["num_age_0"]),
        null_to_x(row["num_age_3"]),
        null_to_x(row["num_age_2"]),
        null_to_x(row["num_age_1"]),
        null_to_x(row["num_age_4"]),
        null_to_x(row["num_age_5"]),
        null_to_x(row["num_ili"]),
        null_to_x(row["num_providers"]),
        null_to_x(row["num_patients"]),
    ]


def build_query(max_issue: int) -> str:
    """One row per legacy record, with source_date = the issue's own MIN(release_date)."""
    return f"""
        SELECT issue, region, epiweek, num_ili, num_patients, num_providers, wili, ili,
               num_age_0, num_age_1, num_age_2, num_age_3, num_age_4, num_age_5,
               MIN(release_date) OVER (PARTITION BY issue) AS source_date
        FROM fluview
        WHERE issue <= {max_issue}
        ORDER BY issue, region, epiweek
    """


def write_csv_gz(path: Path, rows: list[list[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with gzip.open(path, "wt", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([PREAMBLE])
        writer.writerow(CDC_HEADER)
        writer.writerows(rows)


@app.command()
def main(
    db: Path = typer.Option(DEFAULT_DB, help="Path to the DuckDB file with the `fluview` table."),
    out_dir: Path = typer.Option(DEFAULT_OUT_DIR, help="Directory to write pseudo-raw files under."),
    max_issue: int = typer.Option(DEFAULT_MAX_ISSUE, help="Only include issues <= this value."),
    dry_run: bool = typer.Option(False, help="Print the plan without writing any files."),
) -> None:
    con = duckdb.connect(str(db), read_only=True)
    result = con.sql(build_query(max_issue))
    col_names = [d[0] for d in result.description]
    records = result.fetchall()

    issue_to_source_date: dict[int, str] = {}
    groups: dict[tuple[int, str], list[list[str]]] = {}
    for record in records:
        row = dict(zip(col_names, record))
        issue = row["issue"]
        source_date = row["source_date"]
        stamp = source_date.strftime("%Y%m%d")
        prev = issue_to_source_date.setdefault(issue, stamp)
        if prev != stamp:
            raise AssertionError(f"Issue {issue} has rows spanning multiple source_dates: {prev} vs {stamp}")

        tier, _, _ = region_to_tier_and_cdc(row["region"])
        groups.setdefault((issue, tier), []).append(row_to_cdc(row))

    # Two issues mapping to the same source_date would collide on the output
    # filename and silently overwrite each other -- fail loudly instead.
    source_date_to_issues: dict[str, set[int]] = {}
    for issue, stamp in issue_to_source_date.items():
        source_date_to_issues.setdefault(stamp, set()).add(issue)
    collisions = {sd: issues for sd, issues in source_date_to_issues.items() if len(issues) > 1}
    if collisions:
        for stamp, issues in sorted(collisions.items()):
            typer.echo(f"Collision: source_date {stamp} claimed by issues {sorted(issues)}", err=True)
        raise typer.Exit(code=1)

    file_plans = []
    for (issue, tier), rows in sorted(groups.items()):
        stamp = issue_to_source_date[issue]
        path = out_dir / "fluview" / stamp / f"ilinet_{tier}_{issue}_{stamp}T000000.csv.gz"
        file_plans.append((path, rows))

    if dry_run:
        typer.echo(f"Would write {len(file_plans)} files:")
        for path, rows in file_plans:
            typer.echo(f"  {path}  ({len(rows)} rows)")
    else:
        for path, rows in file_plans:
            write_csv_gz(path, rows)
        typer.echo(f"Wrote {len(file_plans)} files under {out_dir}")

    issues = sorted(issue_to_source_date)
    source_dates = sorted(issue_to_source_date.values())
    typer.echo("--- summary ---")
    typer.echo(f"files: {len(file_plans)}")
    typer.echo(f"total rows: {sum(len(rows) for _, rows in file_plans)}")
    if issues:
        typer.echo(f"issue range: {issues[0]} .. {issues[-1]} ({len(issues)} issues)")
    if source_dates:
        typer.echo(f"source_date range: {source_dates[0]} .. {source_dates[-1]}")


if __name__ == "__main__":
    app()
