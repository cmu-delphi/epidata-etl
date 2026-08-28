# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "epidatpy",
#     "polars",
#     "pyarrow",
#     "requests",
#     "typer",
# ]
# ///
"""NCHS Mortality covidcast-indicators version history downloader.

Downloads all published versions of NCHS mortality signals from the Delphi
covidcast API (2020-12-06 through 2024-12-15) and writes a single parquet file
for direct ingestion into the versioning table.

See README.md for context on why this exists.

Usage:
    uv run tools/nchs_cli.py check-source        # inspect available sources/signals before fetching
    uv run tools/nchs_cli.py fetch
    uv run tools/nchs_cli.py upload local --no-dry-run
    uv run tools/nchs_cli.py upload development --no-dry-run
    uv run tools/nchs_cli.py upload production --no-dry-run
"""

import os
import subprocess
from pathlib import Path

import polars as pl
import requests
import typer

app = typer.Typer()

# --- CONFIGURATION ---

COVIDCAST_SOURCE = "nchs-mortality"

# All signals published under this source in covidcast-indicators.
# Count signals publish with _num and _prop suffixes; the ratio signal does not.
_COUNT_BASES = [
    "deaths_covid_incidence",
    "deaths_allcause_incidence",
    "deaths_pneumonia_notflu_incidence",
    "deaths_covid_and_pneumonia_notflu_incidence",
    "deaths_flu_incidence",
    "deaths_pneumonia_or_flu_or_covid_incidence",
]
SIGNALS = [f"{base}_{suffix}" for base in _COUNT_BASES for suffix in ("num", "prop")] + [
    "deaths_percent_of_expected"
]
GEO_TYPES = ["state", "nation"]

# Full version history range in YYYYWW epiweek format (time_type="week").
# 202049 = week of 2020-12-06; 202450 = week of 2024-12-15.
TIME_START = 202049
TIME_END = 202450

OUTPUT_DIR = Path("tools/nchs_raw_data")
PARQUET_PATH = OUTPUT_DIR / "covidcast_version_history.parquet"

S3_KEY = "nchs_mortality/covidcast_version_history.parquet"
S3_BUCKETS = {
    "development": "delphi-forecasting-s3-development",
    "production": "delphi-forecasting-s3-production",
}
S3_LOCAL_BUCKET = "localdev"


# --- COMMANDS ---


@app.command()
def check_source(
    source_filter: str = typer.Argument(default="nchs", help="Substring to filter source names on."),
):
    """Query the covidcast meta endpoint and print signals/geo_types for matching sources.

    Useful for verifying exact source names, signal names, and geo_type values
    before running fetch.
    """
    from epidatpy import EpiDataContext

    epi = EpiDataContext()
    print("Fetching covidcast metadata…", flush=True)
    meta = pl.from_pandas(epi.pub_covidcast_meta().df())

    print(f"Columns: {meta.columns}")

    source_col = next((c for c in meta.columns if "source" in c.lower()), None)
    if source_col is None:
        print("Cannot find a source column. Raw schema:")
        print(meta.schema)
        return

    matches = meta.filter(pl.col(source_col).str.contains(source_filter))
    if matches.is_empty():
        print(f"No sources matching '{source_filter}'. All available sources:")
        for src in sorted(meta[source_col].unique().to_list()):
            print(f"  {src}")
        return

    for src in sorted(matches[source_col].unique().to_list()):
        rows = matches.filter(pl.col(source_col) == src)
        print(f"\nSource: {src}")
        print(rows.to_pandas().to_string())


def _epiweek_to_date(yyyyww, day_offset: int):
    """Convert a CDC epiweek (YYYYWW) to a date within that week.

    CDC epiweek 1 is the week (Sun–Sat) that contains January 4.
    day_offset=0 → Sunday (start), 5 → Friday, 6 → Saturday (end).
    Accepts int or str since epidatpy may return either.
    """
    from datetime import date, timedelta

    year, week = divmod(int(yyyyww), 100)
    jan4 = date(year, 1, 4)
    # isoweekday(): Mon=1 … Sun=7 → % 7 gives Sun=0, Mon=1 … Sat=6
    dow = jan4.isoweekday() % 7
    week1_sunday = jan4 - timedelta(days=dow)
    return week1_sunday + timedelta(weeks=week - 1) + timedelta(days=day_offset)


@app.command()
def fetch(
    output: Path = PARQUET_PATH,
    time_start: int = TIME_START,
    time_end: int = TIME_END,
):
    """Fetch all versions of all NCHS signals from the covidcast API and write to parquet."""
    # Issues use the same YYYYWW epiweek format; cast wide from week 1 of 2020
    # through our cutoff so we don't miss any version that was published late.
    issue_range = f"202001-{time_end}"
    time_range = f"{time_start}-{time_end}"

    api_key = os.environ.get("DELPHI_EPIDATA_KEY")
    if not api_key:
        print("WARNING: DELPHI_EPIDATA_KEY not set; requests will be unauthenticated.")

    chunks: list[pl.DataFrame] = []
    total = len(SIGNALS) * len(GEO_TYPES)
    done = 0

    for signal in SIGNALS:
        for geo_type in GEO_TYPES:
            done += 1
            print(f"[{done}/{total}] {signal} / {geo_type}", flush=True)
            try:
                resp = requests.get(
                    "https://api.delphi.cmu.edu/epidata/covidcast/",
                    params={
                        "data_source": COVIDCAST_SOURCE,
                        "signals": signal,
                        "geo_type": geo_type,
                        "time_type": "week",
                        "geo_values": "*",
                        "time_values": time_range,
                        "issues": issue_range,
                        **({"api_key": api_key} if api_key else {}),
                    },
                    timeout=120,
                )
                resp.raise_for_status()
                payload = resp.json()
            except Exception as exc:
                print(f"  WARNING: request failed ({exc}), skipping.")
                continue

            records = payload.get("epidata") or []
            if not records:
                print(f"  (no data returned, result={payload.get('result')})")
                continue

            chunk = (
                pl.DataFrame(records)
                .select(["issue", "time_value", "signal", "geo_type", "geo_value", "value"])
                .filter(pl.col("value").is_not_null())
                .cast({"issue": pl.Utf8, "time_value": pl.Utf8})
            )
            print(f"  {len(chunk):,} rows")
            chunks.append(chunk)

    if not chunks:
        print("No data fetched; nothing written.")
        raise typer.Exit(1)

    result = (
        pl.concat(chunks)
        .with_columns([
            pl.col("issue").map_elements(lambda ww: _epiweek_to_date(ww, 5), return_dtype=pl.Date),
            pl.col("time_value").map_elements(lambda ww: _epiweek_to_date(ww, 6), return_dtype=pl.Date),
        ])
    )

    print(f"\nTotal rows: {len(result):,}")
    print(f"Signals: {sorted(result['signal'].unique().to_list())}")
    print(f"Issue range: {result['issue'].min()} – {result['issue'].max()}")
    print(f"Schema: {result.schema}")

    output.parent.mkdir(parents=True, exist_ok=True)
    result.write_parquet(output)
    print(f"Written to {output}")


@app.command()
def upload(
    target: str = typer.Argument(help="Target: 'development', 'production', 'local', or 'both'"),
    parquet: Path = PARQUET_PATH,
    dry_run: bool = True,
):
    """Upload the parquet file to the target S3 bucket under the nchs_mortality/ prefix."""
    valid = [*S3_BUCKETS.keys(), "both", "local"]
    if target not in valid:
        print(f"Error: unknown target '{target}'. Valid: {', '.join(valid)}")
        raise typer.Exit(1)

    if not parquet.exists():
        print(f"Error: parquet not found at {parquet}. Run `fetch` first.")
        raise typer.Exit(1)

    minio_vars = {
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    }
    aws_env = {k: v for k, v in os.environ.items() if k not in minio_vars}

    targets = list(S3_BUCKETS.keys()) if target == "both" else [target]

    for env_name in targets:
        bucket = S3_LOCAL_BUCKET if env_name == "local" else S3_BUCKETS[env_name]
        target_env = os.environ.copy() if env_name == "local" else aws_env
        dest = f"s3://{bucket}/{S3_KEY}"

        print(f"\n{'=' * 60}")
        print(f"Target: {env_name} ({bucket})")
        cmd = ["aws", "s3", "cp", str(parquet), dest]

        if dry_run:
            print(f"  Dry run: would upload {parquet} -> {dest}")
        else:
            print(f"  Uploading {parquet} -> {dest}")
            subprocess.run(cmd, check=True, env=target_env)

    print("\nDone.")


if __name__ == "__main__":
    app()
