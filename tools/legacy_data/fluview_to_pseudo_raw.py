# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "typer>=0.12",
# ]
# ///
"""Convert the legacy `epidata.fluview` table into pseudo-raw zips.

Each output file mimics the zip `fluview_asset.py` would have uploaded to S3 for
one pre-201740 issue, with `ILINet.csv` as its only member (preamble line, CDC
header, one row per legacy row), so `fluview_backfill_asset.py` can replay it.
FluView only went through Airflow starting with issue 201740; older issues live
solely in the legacy `fluview` table, split by geo tier (`nat` / `hhs` / `cen`)
the same way the live pipeline splits them.
"""

import csv
import io
import zipfile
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
        # Live CDC sheets carry division names; normalize_table.sql also accepts the number.
        return "cen", "Census Regions", str(num)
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


def write_zip(path: Path, rows: list[list[str]]) -> None:
    """Write one geo tier's pseudo-raw zip whose only member is ILINet.csv."""
    path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([PREAMBLE])
    writer.writerow(CDC_HEADER)
    writer.writerows(rows)
    with zipfile.ZipFile(path, "w") as zf:
        # Fixed date_time keeps the output byte-stable across runs; an explicit
        # ZipInfo ignores the ZipFile-level compression default, so it's passed here too.
        zf.writestr(
            zipfile.ZipInfo("ILINet.csv", date_time=(1980, 1, 1, 0, 0, 0)),
            buf.getvalue(),
            compress_type=zipfile.ZIP_DEFLATED,
        )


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
        path = out_dir / "fluview" / stamp / f"{tier}_{issue}_{stamp}T000000.zip"
        file_plans.append((path, rows))

    if dry_run:
        typer.echo(f"Would write {len(file_plans)} zips:")
        for path, rows in file_plans:
            typer.echo(f"  {path}  ({len(rows)} rows)")
    else:
        for path, rows in file_plans:
            write_zip(path, rows)
        typer.echo(f"Wrote {len(file_plans)} zips under {out_dir}")

    issues = sorted(issue_to_source_date)
    source_dates = sorted(issue_to_source_date.values())
    typer.echo("--- summary ---")
    typer.echo(f"zips: {len(file_plans)}")
    typer.echo(f"total rows: {sum(len(rows) for _, rows in file_plans)}")
    if issues:
        typer.echo(f"issue range: {issues[0]} .. {issues[-1]} ({len(issues)} issues)")
    if source_dates:
        typer.echo(f"source_date range: {source_dates[0]} .. {source_dates[-1]}")


if __name__ == "__main__":
    app()
