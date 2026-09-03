# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "pandas>=3.0.1",
# ]
# ///
"""Copy flusurv tables from the production database to a local DuckDB instance."""

import os
from pathlib import Path

import duckdb

DATA_DIR = Path(__file__).parent / "data"
DATA_DIR.mkdir(exist_ok=True)

# Switch to DuckDB to copy tables to a local DuckDB instance.
duck_conn = duckdb.connect(str(DATA_DIR / "duckfile.db"))
duck_conn.sql(f"""
    INSTALL mysql;
    LOAD mysql;
    ATTACH 'host={os.getenv("EPIDATA_PROD_HOST")} port={os.getenv("EPIDATA_PROD_PORT")} user={os.getenv("EPIDATA_PROD_USER")} passwd={os.getenv("EPIDATA_PROD_PASSWORD")} db=epidata' AS mysql_db (TYPE mysql, READ_ONLY);
""")
duck_conn.sql("""DROP TABLE IF EXISTS flusurv;""")
duck_conn.sql("""CREATE TABLE flusurv AS FROM mysql_db.flusurv;""")
