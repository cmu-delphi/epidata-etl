"""Shared helper for copying one covidcast source from the production database to local DuckDB.

The MySQL fact table `epimetric_full` is enormous. DuckDB's mysql scanner does
push simple filters down to the server (`mysql_enable_filter_pushdown` is on by
default), but a pushdown miss would mean streaming the whole table. Reads of
`epimetric_full` / `epimetric_latest` therefore go through
`mysql_query('mysql_db', '<sql>')`, which sends the SQL verbatim so the
`signal_key_id` filter is guaranteed to run server-side against the indexes.
"""

import os
from datetime import date
from pathlib import Path

import duckdb
import typer

DATA_DIR = Path(__file__).parent / "data"


def copy_covidcast_source(
    source: str,
    prefix: str,
    name: str,
    skip_latest: bool,
    duckdb_path: Path,
) -> None:
    """Copy one covidcast `source` into DuckDB.

    Writes `signal_dim`, `geo_dim`, `{prefix}_epimetric_full[/_latest]`, the joined
    `{name}_full[/_latest]` tables, and a date-stamped `{name}_full_*.parquet` snapshot.
    """
    DATA_DIR.mkdir(exist_ok=True)

    duck_conn = duckdb.connect(str(duckdb_path))
    duck_conn.sql(f"""
        INSTALL mysql;
        LOAD mysql;
        ATTACH 'host={os.getenv("EPIDATA_PROD_HOST")} port={os.getenv("EPIDATA_PROD_PORT")} user={os.getenv("EPIDATA_PROD_USER")} passwd={os.getenv("EPIDATA_PROD_PASSWORD")} db=covid' AS mysql_db (TYPE mysql, READ_ONLY);
    """)

    # Steps 1-2: signal_dim (~800 rows) and geo_dim (~5k rows) are small, so copy them whole.
    # Then pick the source's signal_key_ids from the local copy.
    duck_conn.sql("CREATE OR REPLACE TABLE signal_dim AS FROM mysql_db.signal_dim")
    duck_conn.sql("CREATE OR REPLACE TABLE geo_dim AS FROM mysql_db.geo_dim")
    signal_dim = duck_conn.execute(
        "SELECT signal_key_id, source, signal FROM signal_dim WHERE source = ?", [source]
    ).fetchdf()
    print(signal_dim)
    if signal_dim.empty:
        raise typer.Exit(code=1)
    signal_key_ids = signal_dim["signal_key_id"].tolist()

    # Step 3: pull epimetric_full (and epimetric_latest) per signal_key_id, filtering server-side.
    def copy_fact_table(mysql_table: str, duck_table: str):
        columns = """epimetric_id, signal_key_id, geo_key_id, strat_key_id, issue, time_type,
            time_value, value, stderr, sample_size, `lag`, value_updated_timestamp,
            missing_value, missing_stderr, missing_sample_size"""
        for i, signal_key_id in enumerate(signal_key_ids):
            query = f"SELECT {columns} FROM {mysql_table} WHERE signal_key_id = {signal_key_id}"
            verb = "CREATE OR REPLACE TABLE" if i == 0 else "INSERT INTO"
            action = "AS" if i == 0 else ""
            duck_conn.sql(f"{verb} {duck_table} {action} SELECT * FROM mysql_query('mysql_db', '{query}')")
            n = duck_conn.execute(f"SELECT COUNT(*) FROM {duck_table} WHERE signal_key_id = {signal_key_id}").fetchall()[0][0]
            print(f"{duck_table}: signal_key_id={signal_key_id} rows={n}")

    copy_fact_table("epimetric_full", f"{prefix}_epimetric_full")
    if not skip_latest:
        copy_fact_table("epimetric_latest", f"{prefix}_epimetric_latest")

    # Step 4: join the fact tables with dimension tables into flat, human-readable tables.
    duck_conn.sql(f"""
        CREATE OR REPLACE TABLE {name}_full AS
        SELECT * FROM {prefix}_epimetric_full
        JOIN (SELECT signal_key_id, source, signal FROM signal_dim) USING (signal_key_id)
        JOIN geo_dim USING (geo_key_id)
    """)
    if not skip_latest:
        duck_conn.sql(f"""
            CREATE OR REPLACE TABLE {name}_latest AS
            SELECT * FROM {prefix}_epimetric_latest
            JOIN (SELECT signal_key_id, source, signal FROM signal_dim) USING (signal_key_id)
            JOIN geo_dim USING (geo_key_id)
        """)

    # Step 5: summarize the full table by signal and geo_type.
    summary = duck_conn.sql(f"""
        SELECT signal, geo_type, COUNT(*) AS n_rows,
            MIN(issue) AS min_issue, MAX(issue) AS max_issue,
            MIN(time_value) AS min_time_value, MAX(time_value) AS max_time_value
        FROM {name}_full
        GROUP BY signal, geo_type
        ORDER BY signal, geo_type
    """).fetchdf()
    print(summary.to_string())

    # Step 6: export the denormalized full table as a date-stamped parquet snapshot.
    parquet_path = DATA_DIR / f"{name}_full_{date.today():%Y%m%d}.parquet"
    duck_conn.sql(f"COPY {name}_full TO '{parquet_path}' (FORMAT parquet, COMPRESSION zstd)")
    print(f"wrote {parquet_path} ({parquet_path.stat().st_size / 1e6:.1f} MB)")
