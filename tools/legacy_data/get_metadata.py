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

import pandas as pd
from sqlalchemy import create_engine


connection_string = "mysql+pymysql://%s:%s@%s:%s/%s" % (
    os.getenv("PROD_USER"),
    os.getenv("PROD_PASSWORD"),
    os.getenv("PROD_HOST"),
    os.getenv("PROD_PORT"),
    "epidata",
)
engine = create_engine(connection_string)
conn = engine.connect()
df = pd.read_sql(
    """SELECT table_name, table_rows, data_length, index_length
    FROM information_schema.tables
    WHERE table_schema = 'epidata'
    ORDER BY table_rows DESC""",
    conn,
)
df.to_csv("prod_table_sizes.csv", index=False)

conn.close()
