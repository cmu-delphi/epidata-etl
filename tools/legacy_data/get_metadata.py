# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "pandas>=3.0.1",
#     "pymysql>=1.1.2",
#     "sqlalchemy>=2.0.48",
# ]
# ///
"""Get estimates of table sizes in production database.

I would use DuckDB, but it doesn't support the `information_schema` database,
which is where MySQL stores metadata about table sizes.
"""

import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine

connection_string = "mysql+pymysql://%s:%s@%s:%s/%s" % (
    os.getenv("EPIDATA_PROD_USER"),
    os.getenv("EPIDATA_PROD_PASSWORD"),
    os.getenv("EPIDATA_PROD_HOST"),
    os.getenv("EPIDATA_PROD_PORT"),
    "epidata",
)
engine = create_engine(connection_string)
conn = engine.connect()
df = pd.read_sql(
    """SELECT table_schema, table_name, table_rows, data_length, index_length
    FROM information_schema.tables
    WHERE table_schema IN ('epidata', 'covid')
    ORDER BY table_rows DESC""",
    conn,
)

DATA_DIR = Path(__file__).parent / "data"
DATA_DIR.mkdir(exist_ok=True)
df.to_csv(DATA_DIR / "prod_table_sizes.csv", index=False)

conn.close()
