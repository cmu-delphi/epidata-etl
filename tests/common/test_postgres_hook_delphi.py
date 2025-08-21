"""Tests for the PostgresHookDelphi class.

TL;DR:
- The tests using the pg_hook fixture require the Postgres service to be
running (using the default Astro Docker configs). See conftest.py for more
details.

Notes:
- Seems important to actually test the copy_export commands in
write_csv_text_to_postgres rather than mocking it, so Postgres is required
for that.
"""

import io
import pandas as pd
import polars as pl

from tests.conftest import create_postgres_table, get_table_data


def test_write_csv_text_to_postgres_truncate(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test CSV loading from S3 to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # We need a stream because the copy_export command requires a file-like object.
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


def test_write_csv_text_to_postgres_truncate(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test CSV loading from S3 to Postgres with append mode."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # We need a stream because the copy_export command requires a file-like object.
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    # write twice to make sure it is included twice
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="append",
    )
    # reset the stream
    csv_reader.seek(0)
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="append",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected + expected



def test_write_csv_text_to_postgres_truncate(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test CSV loading from S3 to Postgres with truncate mode."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # We need a stream because the copy_export command requires a file-like object.
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    # run twice to make sure it doesn't just append
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="truncate",
    )

    # reset the stream
    csv_reader.seek(0)
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="truncate",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


def test_write_polars_df_to_postgres(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a Polars DataFrame to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a Polars DataFrame from the sample CSV data
    df = pl.read_csv(io.StringIO(sample_csv_data))

    pg_hook_delphi.write_polars_df_to_postgres(
        df=df,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_write_csv_text_to_postgres2_append(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres2(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_write_csv_text_to_postgres2_truncate(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres2(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )
    csv_reader.seek(0)
    pg_hook_delphi.write_csv_text_to_postgres2(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="truncate",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_write_csv_text_to_postgres2_create(pg_hook_delphi, sample_csv_data):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres2(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    # All the data is strings.
    expected = [("1", "Alice", "25", "95.5"), ("2", "Bob", "30", "87.2"), ("3", "Charlie", "35", "92.1")]
    assert result == expected

def test_write_csv_text_to_postgres2_wrong_order(pg_hook_delphi):
    """Test writing a CSV file to Postgres."""
    wrong_order_csv_data = """score,name,id,age
95.5,Alice,1,25
87.2,Bob,2,30
92.1,Charlie,3,35"""
    wrong_order_schema_types = {"id": "int4", "name": "text", "age": "int4", "score": "float8"}
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, wrong_order_schema_types, f"{schema}.{table_name}")

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(wrong_order_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres2(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_get_df(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test getting a Polars DataFrame from Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a Polars and Pandas DataFrame from the sample CSV data
    pl_df = pl.read_csv(io.StringIO(sample_csv_data))
    pd_df = pd.read_csv(io.StringIO(sample_csv_data))

    pg_hook_delphi.write_polars_df_to_postgres(
        df=pl_df,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "polars")
    assert result.equals(pl_df)
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "pandas")
    assert result.equals(pd_df)
