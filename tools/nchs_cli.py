# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb",
#     "polars",
#     "pyarrow",
#     "typer",
# ]
# ///
"""NCHS Mortality version history downloader (direct MySQL pull).

Downloads all published versions of NCHS mortality signals from the production
epidata MySQL database (epimetric_full) and produces a parquet file ready for
direct ingestion into the versioning table.

Requires env vars: EPIDATA_PROD_HOST, EPIDATA_PROD_PORT, EPIDATA_PROD_USER,
EPIDATA_PROD_PASSWORD.

Two-step process:
  fetch      → raw download (issue/time_value as Date, original column names)
  transform  → rename/reshape into versioning-table schema (re-runnable on raw)
  upload     → push transformed parquet to S3

See README.md for context on why this exists.

Usage:
    uv run tools/nchs_cli.py check-source        # inspect available sources/signals
    uv run tools/nchs_cli.py fetch
    uv run tools/nchs_cli.py transform           # re-runnable without re-fetching
    uv run tools/nchs_cli.py upload local --no-dry-run
    uv run tools/nchs_cli.py upload development --no-dry-run
    uv run tools/nchs_cli.py upload production --no-dry-run
"""

import os
import subprocess
from pathlib import Path

import polars as pl
import typer

app = typer.Typer()

# --- CONFIGURATION ---

# All signals published under nchs-mortality in the epidata signal_dim.
# Count signals publish with _num and _prop suffixes; the ratio signal does not.
_COUNT_BASES = [
    "deaths_covid_incidence",
    "deaths_allcause_incidence",
    "deaths_pneumonia_notflu_incidence",
    "deaths_covid_and_pneumonia_notflu_incidence",
    "deaths_flu_incidence",
    "deaths_pneumonia_or_flu_or_covid_incidence",
]
SIGNALS = [f"{base}_{suffix}" for base in _COUNT_BASES for suffix in ("num", "prop")] + ["deaths_percent_of_expected"]
GEO_TYPES = ["state", "nation"]

# Full version history range in YYYYWW epiweek format (time_type="week").
# 202049 = week of 2020-12-06; 202450 = week of 2024-12-15.
TIME_START = 202049
TIME_END = 202450

OUTPUT_DIR = Path("tools/nchs_raw_data")
RAW_PARQUET_PATH = OUTPUT_DIR / "covidcast_version_history_raw.parquet"
PARQUET_PATH = OUTPUT_DIR / "covidcast_version_history.parquet"

S3_KEY = "nchs_mortality/covidcast_version_history.parquet"
S3_BUCKETS = {
    "development": "delphi-forecasting-s3-development",
    "production": "delphi-forecasting-s3-production",
}
S3_LOCAL_BUCKET = "localdev"


# --- HELPERS ---


def _epiweek_to_date(yyyyww, day_offset: int):
    """Convert a CDC epiweek (YYYYWW) to a date within that week.

    CDC epiweek 1 is the week (Sun–Sat) that contains January 4.
    day_offset=0 → Sunday (start), 5 → Friday, 6 → Saturday (end).
    Accepts int or str since the API may return either.
    """
    from datetime import date, timedelta

    year, week = divmod(int(yyyyww), 100)
    jan4 = date(year, 1, 4)
    # isoweekday(): Mon=1 … Sun=7 → % 7 gives Sun=0, Mon=1 … Sat=6
    dow = jan4.isoweekday() % 7
    week1_sunday = jan4 - timedelta(days=dow)
    return week1_sunday + timedelta(weeks=week - 1) + timedelta(days=day_offset)


# --- HELPERS (DB) ---


def _db_connect():
    """Attach the production MySQL epidata database via DuckDB's mysql scanner."""
    import duckdb

    host = os.environ.get("EPIDATA_PROD_HOST", "")
    port = os.environ.get("EPIDATA_PROD_PORT", "3306")
    user = os.environ.get("EPIDATA_PROD_USER", "")
    password = os.environ.get("EPIDATA_PROD_PASSWORD", "")

    conn = duckdb.connect()
    conn.sql(f"""
        INSTALL mysql;
        LOAD mysql;
        ATTACH 'host={host} port={port} user={user} passwd={password} db=covid'
            AS mysql_db (TYPE mysql, READ_ONLY);
    """)
    return conn


# --- COMMANDS ---


@app.command()
def check_source(
    source_filter: str = typer.Argument(default="nchs", help="Substring to filter source names on."),
):
    """Query signal_dim in the production epidata database for matching sources.

    Useful for verifying exact source names, signal names, and geo_type values
    before running fetch.
    """
    conn = _db_connect()
    result = conn.sql(f"""
        SELECT * FROM mysql_query('mysql_db',
            'SELECT signal_key_id, source, `signal` FROM signal_dim WHERE source LIKE ''%{source_filter}%''')
    """).fetchdf()

    if result.empty:
        print(f"No sources matching '{source_filter}'.")
        return

    for src in sorted(result["source"].unique().tolist()):
        rows = result[result["source"] == src]
        print(f"\nSource: {src}")
        print(rows.to_string())


@app.command()
def fetch(
    output: Path = RAW_PARQUET_PATH,
    time_start: int = TIME_START,
    time_end: int = TIME_END,
    run_transform: bool = True,
    from_parquet: Path = typer.Option(
        None, help="Use a local nchs_mortality_full parquet instead of pulling from MySQL."
    ),
):
    """Fetch all versions of all NCHS signals from the production epidata MySQL DB.

    Pulls from epimetric_full, filters server-side by signal_key_id (same
    technique as legacy_data/copy_nchs_mortality.py) to avoid scanning the
    full fact table. Saves issue and time_value as Date (Friday and Saturday
    of the epiweek respectively). Calls transform automatically unless
    --no-run-transform is passed.

    Pass --from-parquet to skip the DB entirely and use a local
    nchs_mortality_full snapshot (as produced by copy_nchs_mortality.py).
    """
    if from_parquet is not None:
        if not from_parquet.exists():
            print(f"Error: {from_parquet} not found.")
            raise typer.Exit(1)
        print(f"Reading local parquet: {from_parquet}")
        result = (
            pl.read_parquet(from_parquet)
            .select(["issue", "time_value", "signal", "geo_type", "geo_value", "value"])
            .filter(
                pl.col("value").is_not_null()
                & pl.col("geo_type").is_in(GEO_TYPES)
                & (pl.col("time_value") >= time_start)
                & (pl.col("time_value") <= time_end)
            )
        )
    else:
        conn = _db_connect()

        # Step 1: resolve signal_key_ids for nchs-mortality.
        conn.sql("""
            CREATE OR REPLACE TABLE nchs_signal_dim AS
            SELECT * FROM mysql_query('mysql_db',
                'SELECT signal_key_id, source, `signal` FROM signal_dim WHERE source = ''nchs-mortality''')
        """)
        signal_dim = conn.sql("SELECT * FROM nchs_signal_dim").fetchdf()
        print(signal_dim)
        if signal_dim.empty:
            print("No nchs-mortality signals found in signal_dim.")
            raise typer.Exit(1)
        signal_key_ids = signal_dim["signal_key_id"].tolist()

        # Step 2: geo_dim is small, safe to read directly.
        conn.sql("CREATE OR REPLACE TABLE geo_dim AS FROM mysql_db.geo_dim")

        # Step 3: pull epimetric_full per signal_key_id, filtering server-side.
        # No issue filter — we want the full version history.
        columns = "signal_key_id, geo_key_id, issue, time_value, value"
        for ii, signal_key_id in enumerate(signal_key_ids):
            query = (
                f"SELECT {columns} FROM epimetric_full"
                f" WHERE signal_key_id = {signal_key_id}"
                f" AND time_type = 'week'"
                f" AND time_value >= {time_start}"
                f" AND time_value <= {time_end}"
            )
            verb = "CREATE OR REPLACE TABLE" if ii == 0 else "INSERT INTO"
            action = "AS" if ii == 0 else ""
            conn.sql(f"{verb} nchs_epimetric {action} SELECT * FROM mysql_query('mysql_db', '{query}')")
            nn = conn.sql(f"SELECT COUNT(*) FROM nchs_epimetric WHERE signal_key_id = {signal_key_id}").fetchone()[0]
            print(f"signal_key_id={signal_key_id}: {nn:,} rows", flush=True)

        # Step 4: join fact table with dimension tables to get signal/geo labels.
        conn.sql("""
            CREATE OR REPLACE TABLE nchs_flat AS
            SELECT issue, time_value, signal, geo_type, geo_value, value
            FROM nchs_epimetric
            JOIN nchs_signal_dim USING (signal_key_id)
            JOIN geo_dim USING (geo_key_id)
            WHERE value IS NOT NULL
        """)

        result = pl.from_arrow(conn.sql("SELECT * FROM nchs_flat").arrow())

    # Step 5: convert YYYYWW epiweek integers to dates.
    result = result.cast({"issue": pl.Utf8, "time_value": pl.Utf8}).with_columns(
        [
            pl.col("issue").map_elements(lambda ww: _epiweek_to_date(ww, 5), return_dtype=pl.Date),
            pl.col("time_value").map_elements(lambda ww: _epiweek_to_date(ww, 6), return_dtype=pl.Date),
        ]
    )

    print(f"\nTotal rows: {len(result):,}")
    print(f"Signals: {sorted(result['signal'].unique().to_list())}")
    print(f"Issue range: {result['issue'].min()} – {result['issue'].max()}")
    print(f"Schema: {result.schema}")

    output.parent.mkdir(parents=True, exist_ok=True)
    result.write_parquet(output)
    print(f"Raw parquet written to {output}")

    if run_transform:
        transform(raw=output)


@app.command()
def transform(
    raw: Path = RAW_PARQUET_PATH,
    output: Path = PARQUET_PATH,
):
    """Reshape the raw download into the versioning-table schema.

    Renames issue → report_ts_nominal_start, computes report_ts_nominal_end
    (next issue per series, NULL for latest), and adds fill_method='source'.
    Re-runnable on the saved raw parquet without re-fetching.
    """
    if not raw.exists():
        print(f"Error: raw parquet not found at {raw}. Run `fetch` first.")
        raise typer.Exit(1)

    df = pl.read_parquet(raw)

    result = (
        df.with_columns(pl.col("issue").cast(pl.Datetime).alias("report_ts_nominal_start"))
        .with_columns(
            pl.col("report_ts_nominal_start")
            .shift(-1)
            .over(
                ["signal", "geo_type", "geo_value", "time_value"],
                order_by="report_ts_nominal_start",
            )
            .alias("report_ts_nominal_end")
        )
        .with_columns(pl.lit("source").alias("fill_method"))
        .select(
            [
                "report_ts_nominal_start",
                "report_ts_nominal_end",
                "signal",
                "geo_type",
                "geo_value",
                "fill_method",
                "time_value",
                "value",
            ]
        )
    )

    print(f"Rows: {len(result):,}")
    print(f"Schema: {result.schema}")
    print(
        f"report_ts_nominal_start range: {result['report_ts_nominal_start'].min()} – {result['report_ts_nominal_start'].max()}"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    result.write_parquet(output)
    print(f"Transformed parquet written to {output}")


@app.command()
def upload(
    target: str = typer.Argument(help="Target: 'development', 'production', 'local', or 'both'"),
    parquet: Path = PARQUET_PATH,
    dry_run: bool = True,
):
    """Upload the transformed parquet to the target S3 bucket under the nchs_mortality/ prefix."""
    valid = [*S3_BUCKETS.keys(), "both", "local"]
    if target not in valid:
        print(f"Error: unknown target '{target}'. Valid: {', '.join(valid)}")
        raise typer.Exit(1)

    if not parquet.exists():
        print(f"Error: parquet not found at {parquet}. Run `fetch` (or `transform`) first.")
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
