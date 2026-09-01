# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "pandas>=3.0.1",
#     "typer>=0.15.1",
# ]
# ///
"""Copy nchs-mortality tables from the production database to a local DuckDB instance.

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

app = typer.Typer()


@app.command()
def main(
    skip_latest: bool = typer.Option(False, help="Skip copying the epimetric_latest / nchs_mortality_latest tables."),
    duckdb_path: Path = typer.Option(DATA_DIR / "duckfile.db", help="Path to the local DuckDB file."),
):
    DATA_DIR.mkdir(exist_ok=True)

    duck_conn = duckdb.connect(str(duckdb_path))
    duck_conn.sql(f"""
        INSTALL mysql;
        LOAD mysql;
        ATTACH 'host={os.getenv("EPIDATA_PROD_HOST")} port={os.getenv("EPIDATA_PROD_PORT")} user={os.getenv("EPIDATA_PROD_USER")} passwd={os.getenv("EPIDATA_PROD_PASSWORD")} db=covid' AS mysql_db (TYPE mysql, READ_ONLY);
    """)

    # Step 1: find the signal_key_ids for nchs-mortality.
    duck_conn.sql("""
        CREATE OR REPLACE TABLE nchs_signal_dim AS
        SELECT * FROM mysql_query('mysql_db', 'SELECT signal_key_id, source, `signal` FROM signal_dim WHERE source = ''nchs-mortality''')
    """)
    signal_dim = duck_conn.sql("SELECT * FROM nchs_signal_dim").fetchdf()
    print(signal_dim)
    if signal_dim.empty:
        raise typer.Exit(code=1)
    signal_key_ids = signal_dim["signal_key_id"].tolist()

    # Step 2: geo_dim is small, safe to read directly.
    duck_conn.sql("CREATE OR REPLACE TABLE geo_dim AS FROM mysql_db.geo_dim")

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
            n = duck_conn.sql(f"SELECT COUNT(*) FROM {duck_table} WHERE signal_key_id = {signal_key_id}").fetchone()[0]
            print(f"{duck_table}: signal_key_id={signal_key_id} rows={n}")

    copy_fact_table("epimetric_full", "nchs_epimetric_full")
    if not skip_latest:
        copy_fact_table("epimetric_latest", "nchs_epimetric_latest")

    # Step 4: join the fact tables with dimension tables into flat, human-readable tables.
    duck_conn.sql("""
        CREATE OR REPLACE TABLE nchs_mortality_full AS
        SELECT * FROM nchs_epimetric_full
        JOIN nchs_signal_dim USING (signal_key_id)
        JOIN geo_dim USING (geo_key_id)
    """)
    if not skip_latest:
        duck_conn.sql("""
            CREATE OR REPLACE TABLE nchs_mortality_latest AS
            SELECT * FROM nchs_epimetric_latest
            JOIN nchs_signal_dim USING (signal_key_id)
            JOIN geo_dim USING (geo_key_id)
        """)

    # Step 5: summarize the full table by signal and geo_type.
    summary = duck_conn.sql("""
        SELECT signal, geo_type, COUNT(*) AS n_rows,
            MIN(issue) AS min_issue, MAX(issue) AS max_issue,
            MIN(time_value) AS min_time_value, MAX(time_value) AS max_time_value
        FROM nchs_mortality_full
        GROUP BY signal, geo_type
        ORDER BY signal, geo_type
    """).fetchdf()
    print(summary.to_string())

    # Step 6: export the denormalized full table as a date-stamped parquet snapshot.
    parquet_path = DATA_DIR / f"nchs_mortality_full_{date.today():%Y%m%d}.parquet"
    duck_conn.sql(f"COPY nchs_mortality_full TO '{parquet_path}' (FORMAT parquet, COMPRESSION zstd)")
    print(f"wrote {parquet_path} ({parquet_path.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    app()
