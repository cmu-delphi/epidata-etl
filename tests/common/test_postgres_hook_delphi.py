"""Tests for the PostgresHookDelphi class.

TL;DR:
- The tests using the pg_hook fixture require the Postgres service to be
running (using the default Astro Docker configs). See conftest.py for more
details.

Notes:
- Seems important to actually test the copy_export commands in
upload_streaming_csv_to_postgres rather than mocking it, so Postgres is required
for that.
"""

import io
from unittest import mock
import pandas as pd
import polars as pl

from tests.conftest import create_postgres_table, get_table_data


def test_s3_to_postgres_csv_create(pg_hook_delphi, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    # No need to create schema, it's created by the upload_streaming_csv_to_postgres method.

    # We need a stream because the copy_export command requires a file-like object.
    csv_stream = io.StringIO(sample_csv_data)
    csv_stream.seek(0)

    try:
        pg_hook_delphi.upload_streaming_csv_to_postgres(
            csv_stream=csv_stream,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="create",
        )

        # Verify data was loaded correctly
        result = get_table_data(pg_hook_delphi.get_conn(), f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with pg_hook_delphi.get_conn() as conn:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            conn.cursor().execute(f"DROP SCHEMA IF EXISTS {schema}")
            conn.commit()


def test_s3_to_postgres_csv_append(pg_hook_delphi, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres with append mode."""
    schema = "test_schema"
    table_name = "test_table"

    # No need to create schema, it's created by the upload_streaming_csv_to_postgres method.
    create_postgres_table(pg_hook_delphi.get_conn(), schema_types, schema, table_name)

    # We need a stream because the copy_export command requires a file-like object.
    csv_stream = io.StringIO(sample_csv_data)
    csv_stream.seek(0)

    try:
        # write twice to make sure it is included twice
        pg_hook_delphi.upload_streaming_csv_to_postgres(
            csv_stream=csv_stream,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="append",
        )
        # reset the stream
        csv_stream.seek(0)
        pg_hook_delphi.upload_streaming_csv_to_postgres(
            csv_stream=csv_stream,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="append",
        )

        # Verify data was loaded correctly
        result = get_table_data(pg_hook_delphi.get_conn(), f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected + expected

    finally:
        with pg_hook_delphi.get_conn() as conn:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            conn.cursor().execute(f"DROP SCHEMA IF EXISTS {schema}")
            conn.commit()


def test_s3_to_postgres_csv_truncate(pg_hook_delphi, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres with truncate mode."""
    schema = "test_schema"
    table_name = "test_table"

    # Create schema
    create_postgres_table(pg_hook_delphi.get_conn(), schema_types, schema, table_name)

    # We need a stream because the copy_export command requires a file-like object.
    csv_stream = io.StringIO(sample_csv_data)
    csv_stream.seek(0)

    try:
       # run twice to make sure it doesn't just append
        pg_hook_delphi.upload_streaming_csv_to_postgres(
            csv_stream=csv_stream,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="truncate",
        )

        # reset the stream
        csv_stream.seek(0)
        pg_hook_delphi.upload_streaming_csv_to_postgres(
            csv_stream=csv_stream,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="truncate",
        )

        # Verify data was loaded correctly
        result = get_table_data(pg_hook_delphi.get_conn(), f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with pg_hook_delphi.get_conn() as conn:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            conn.cursor().execute(f"DROP SCHEMA IF EXISTS {schema}")
            conn.commit()


def test_write_polars_df_to_postgres(pg_hook_delphi, sample_csv_data, schema_types):
    """Test writing a Polars DataFrame to Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    # Create schema
    create_postgres_table(pg_hook_delphi.get_conn(), schema_types, schema, table_name)

    # Create a Polars DataFrame from the sample CSV data
    df = pl.read_csv(io.StringIO(sample_csv_data))

    try:
        pg_hook_delphi.write_polars_df_to_postgres(
            df=df,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="create",
        )

        # Verify data was loaded correctly
        result = get_table_data(pg_hook_delphi.get_conn(), f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with pg_hook_delphi.get_conn() as conn:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            conn.cursor().execute(f"DROP SCHEMA IF EXISTS {schema}")
            conn.commit()

def test_get_df(pg_hook_delphi, sample_csv_data, schema_types):
    """Test getting a Polars DataFrame from Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    # Create schema
    create_postgres_table(pg_hook_delphi.get_conn(), schema_types, schema, table_name)

    # Create a Polars and Pandas DataFrame from the sample CSV data
    pl_df = pl.read_csv(io.StringIO(sample_csv_data))
    pd_df = pd.read_csv(io.StringIO(sample_csv_data))

    try:
        pg_hook_delphi.write_polars_df_to_postgres(
            df=pl_df,
            postgres_table_name=f"{schema}.{table_name}",
            schema_types=schema_types,
            mode="create",
        )

        # Verify data was loaded correctly
        result = pg_hook_delphi.get_df(f"SELECT * FROM {schema}.{table_name}", df_type="polars")
        assert result.equals(pl_df)
        result = pg_hook_delphi.get_df(f"SELECT * FROM {schema}.{table_name}", df_type="pandas")
        assert result.equals(pd_df)

    finally:
        with pg_hook_delphi.get_conn() as conn:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            conn.cursor().execute(f"DROP SCHEMA IF EXISTS {schema}")
            conn.commit()
