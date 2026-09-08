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
epidata MySQL database (epimetric_full) and writes one parquet per issue date,
ready for ingestion via the nchs_mortality pipeline's from-v4 path.

Requires env vars: EPIDATA_PROD_HOST, EPIDATA_PROD_PORT, EPIDATA_PROD_USER,
EPIDATA_PROD_PASSWORD.

Usage:
    uv run tools/nchs_cli.py check-source        # inspect available sources/signals
    uv run tools/nchs_cli.py fetch               # raw download to nchs_raw_data/
    uv run tools/nchs_cli.py fetch-split         # split by issue date into organized_data/
    uv run tools/nchs_cli.py upload-split local --no-dry-run
    uv run tools/nchs_cli.py upload-split development --no-dry-run
    uv run tools/nchs_cli.py upload-split production --no-dry-run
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

# First S3 file date after historical data ends; caps open-ended versioning rows.
HISTORICAL_CUTOFF_DATE = "2024-12-16"

OUTPUT_DIR = Path("tools/nchs_raw_data")
RAW_PARQUET_PATH = OUTPUT_DIR / "covidcast_version_history_raw.parquet"
ORGANIZED_DIR = OUTPUT_DIR / "organized_data"

S3_NCHS_PREFIX = "nchs_mortality/"
S3_BUCKETS = {
    "development": "delphi-source-stash-test",
    "production": "delphi-data-ops-s3-production",
}
S3_AWS_PROFILES = {
    "development": "delphi-etl-development",
    "production": "delphi-etl-production",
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


def _fetch_raw(
    time_start: int,
    time_end: int,
    from_parquet: Path | None,
) -> pl.DataFrame:
    """Pull all NCHS version rows and return them with Date-typed issue/time_value."""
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

    # Convert YYYYWW epiweek integers to dates.
    # issue → Thursday (day_offset=4): NCHS typically releases on Thursdays.
    # time_value → Saturday (day_offset=6): CDC epiweek ending date.
    result = result.cast({"issue": pl.Utf8, "time_value": pl.Utf8}).with_columns(
        [
            pl.col("issue").map_elements(lambda ww: _epiweek_to_date(ww, 4), return_dtype=pl.Date),
            pl.col("time_value").map_elements(lambda ww: _epiweek_to_date(ww, 6), return_dtype=pl.Date),
        ]
    )

    print(f"\nTotal rows: {len(result):,}")
    print(f"Signals: {sorted(result['signal'].unique().to_list())}")
    print(f"Issue range: {result['issue'].min()} – {result['issue'].max()}")
    print(f"Schema: {result.schema}")
    return result


@app.command()
def fetch(
    output: Path = RAW_PARQUET_PATH,
    time_start: int = TIME_START,
    time_end: int = TIME_END,
    from_parquet: Path = typer.Option(
        None, help="Use a local nchs_mortality_full parquet instead of pulling from MySQL."
    ),
):
    """Fetch all versions of all NCHS signals from the production epidata MySQL DB.

    Pulls from epimetric_full, filters server-side by signal_key_id (same
    technique as legacy_data/copy_nchs_mortality.py) to avoid scanning the
    full fact table. Saves issue and time_value as Date (Thursday and Saturday
    of the epiweek respectively).

    Pass --from-parquet to skip the DB entirely and use a local
    nchs_mortality_full snapshot (as produced by copy_nchs_mortality.py).
    """
    result = _fetch_raw(time_start, time_end, from_parquet)

    output.parent.mkdir(parents=True, exist_ok=True)
    result.write_parquet(output)
    print(f"Raw parquet written to {output}")


@app.command()
def fetch_split(
    output_dir: Path = ORGANIZED_DIR,
    time_start: int = TIME_START,
    time_end: int = TIME_END,
    from_parquet: Path = typer.Option(
        None, help="Use a local nchs_mortality_full parquet instead of pulling from MySQL."
    ),
):
    """Fetch NCHS data and write one parquet per issue date into organized_data/.

    Mirrors the NHSN folder layout: organized_data/YYYYMMDD/nchs_YYYYMMDDTHHMMSS.parquet,
    where the timestamp is the issue (publication) date at midnight. Each file
    contains only the rows published on that date.

    Pass --from-parquet to skip the DB pull and use a local snapshot.
    """
    from datetime import date

    result = _fetch_raw(time_start, time_end, from_parquet)

    cutoff = date.fromisoformat(HISTORICAL_CUTOFF_DATE)
    result = result.filter(pl.col("issue") < cutoff)

    issues = result["issue"].unique().sort().to_list()
    print(f"\nWriting {len(issues)} issue-date folders to {output_dir} (issue < {cutoff})")

    result_sorted = result.sort(["signal", "geo_type", "geo_value", "time_value", "issue"])

    for issue_date in issues:
        date_str = issue_date.strftime("%Y%m%d")
        folder = output_dir / date_str
        folder.mkdir(parents=True, exist_ok=True)

        # As-of snapshot: for each (signal, geo_type, geo_value, time_value),
        # the most recently published value where issue <= issue_date.
        chunk = (
            result_sorted.filter(pl.col("issue") <= issue_date)
            .group_by(["signal", "geo_type", "geo_value", "time_value"])
            .last()
            .drop("issue")
            .with_columns(pl.lit("source").alias("fill_method"))
            .select(["signal", "geo_type", "geo_value", "fill_method", "time_value", "value"])
        )
        out_path = folder / f"nchs_from_v4_{date_str}T000000.parquet"
        chunk.write_parquet(out_path)
        print(f"  {date_str}: {len(chunk):,} rows → {out_path}", flush=True)

    print("\nDone.")


@app.command()
def upload_split(
    target: str = typer.Argument(help="Target: 'development', 'production', 'local', or 'both'"),
    data_dir: Path = ORGANIZED_DIR,
    dry_run: bool = True,
):
    """Sync organized_data/ to the nchs_mortality/ S3 prefix (mirrors NHSN upload pattern).

    Uses aws s3 sync so only new/changed files are transferred.
    Defaults to dry-run; pass --no-dry-run to apply.
    """
    valid = [*S3_BUCKETS.keys(), "both", "local"]
    if target not in valid:
        print(f"Error: unknown target '{target}'. Valid: {', '.join(valid)}")
        raise typer.Exit(1)

    if not data_dir.exists():
        print(f"Error: data directory not found: {data_dir}. Run `fetch-split` first.")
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
        remote = f"s3://{bucket}/{S3_NCHS_PREFIX}"
        profile = S3_AWS_PROFILES.get(env_name)
        sync_cmd = ["aws", "s3", "sync", str(data_dir) + "/", remote]
        if profile:
            sync_cmd = ["aws", "--profile", profile, "s3", "sync", str(data_dir) + "/", remote]

        print(f"\n{'=' * 60}")
        print(f"Target: {env_name} ({bucket})")

        if dry_run:
            print(f"  Dry run: would sync {data_dir}/ -> {remote}")
            subprocess.run(sync_cmd + ["--dryrun"], check=True, env=target_env)
        else:
            print(f"  Syncing {data_dir}/ -> {remote}")
            subprocess.run(sync_cmd, check=True, env=target_env)

    print("\nDone.")


if __name__ == "__main__":
    app()
