# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "duckdb>=1.4.4",
#     "pandas>=3.0.1",
# ]
# ///
"""Copy fluview tables from the production database to a local DuckDB instance."""

import os

import duckdb

# Switch to DuckDB to copy tables to a local DuckDB instance.
duck_conn = duckdb.connect("duckfile.db")
duck_conn.sql(f"""
    INSTALL mysql;
    LOAD mysql;
    ATTACH 'host={os.getenv("PROD_HOST")} port={os.getenv("PROD_PORT")} user={os.getenv("PROD_USER")} passwd={os.getenv("PROD_PASSWORD")} db=epidata' AS mysql_db (TYPE mysql, READ_ONLY);
""")
duck_conn.sql("""CREATE TABLE fluview AS FROM mysql_db.fluview;""")
