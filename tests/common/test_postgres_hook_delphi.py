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

import gzip
import io
from datetime import date
from unittest.mock import patch

import pandas as pd
import polars as pl
import pytest

from tests.conftest import create_postgres_table, get_table_data


@pytest.fixture(autouse=True)
def clean_test_table(pg_hook_delphi):
    pg_hook_delphi.run("DROP TABLE IF EXISTS test_schema.test_table")
    yield


def test_write_polars_df_to_postgres(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a Polars DataFrame to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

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

def test_write_csv_text_to_postgres_append(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_write_csv_text_to_postgres_drop(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create table with the correct schema.
    create_postgres_table(pg_hook_delphi, sample_schema_types, f"{schema}.{table_name}")

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )
    csv_reader.seek(0)
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="drop-create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected

def test_write_csv_text_to_postgres_requires_existing_schema(pg_hook_delphi, sample_csv_data):
    """write_csv_text_to_postgres no longer creates schemas.

    Schema creation is centralized in the create_schemas task, so writing to a
    nonexistent schema must surface an error rather than silently create it.
    """
    schema = "brand_new_schema"
    table_name = "test_table"
    pg_hook_delphi.run(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")

    csv_reader = io.StringIO(sample_csv_data)
    with pytest.raises(ValueError, match=f'schema "{schema}" does not exist'):
        pg_hook_delphi.write_csv_text_to_postgres(
            csv_reader=csv_reader,
            postgres_table_name=f"{schema}.{table_name}",
            mode="create",
        )


def test_write_csv_text_to_postgres_create(pg_hook_delphi, sample_csv_data):
    """Test writing a CSV file to Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create a CSV file from the sample CSV data
    csv_reader = io.StringIO(sample_csv_data)
    csv_reader.seek(0)

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    # All the data is strings.
    expected = [("1", "Alice", "25", "95.5"), ("2", "Bob", "30", "87.2"), ("3", "Charlie", "35", "92.1")]
    assert result == expected

def test_write_csv_text_to_postgres_quoted_empty_is_null(pg_hook_delphi):
    """Quoted empty strings load as NULL, even in non-text columns.

    Some sources quote their nulls (claims files, 2026-05-19 failure); without
    FORCE_NULL, "" fails the cast in a numeric column and kills the load.
    """
    quoted_empty_csv_data = '''id,name,hrrid
1,Alice,"12"
2,"",""
3,Charlie,34'''
    schema_types = {"id": "int4", "name": "text", "hrrid": "numeric"}
    schema = "test_schema"
    table_name = "test_table"

    create_postgres_table(pg_hook_delphi, schema_types, f"{schema}.{table_name}")
    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=io.StringIO(quoted_empty_csv_data),
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )

    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 12), (2, None, None), (3, "Charlie", 34)]
    assert result == expected


def test_write_csv_text_to_postgres_wrong_order(pg_hook_delphi):
    """Test writing a CSV file to Postgres where the CSV file has a different column order from the schema."""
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

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=csv_reader,
        postgres_table_name=f"{schema}.{table_name}",
        mode="append",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


def test_write_csv_text_to_postgres_strips_bom_from_header(pg_hook_delphi):
    """A leading UTF-8 BOM on the first line must not attach itself to the
    first column's parsed name (confirmed directly on real Quartz raw drops,
    2026-09-02). schema_types references columns by their clean names, so an
    unstripped BOM broke every ALTER COLUMN with "column ... does not exist"
    the moment any schema_types was supplied -- i.e. this was silent under
    mode="append"/no schema_types, and only surfaced with real data.
    """
    bom_csv_data = "\ufeffid,name,age,score\n1,Alice,25,95.5\n2,Bob,30,87.2"
    schema_types = {"id": "int4", "name": "text", "age": "int4", "score": "float8"}
    schema = "test_schema"  # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    pg_hook_delphi.write_csv_text_to_postgres(
        csv_reader=io.StringIO(bom_csv_data),
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=schema_types,
        mode="drop-create",
    )

    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2)]
    assert result == expected


def test_get_df(pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test getting a Polars DataFrame from Postgres."""
    schema = "test_schema" # This is created by the pg_hook_delphi fixture.
    table_name = "test_table"

    # Create a Polars and Pandas DataFrame from the sample CSV data
    pl_df = pl.read_csv(io.StringIO(sample_csv_data))

    pg_hook_delphi.write_polars_df_to_postgres(
        df=pl_df,
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "polars")
    assert result.equals(pl_df)


def test_get_polars_df_binds_psycopg2_parameters(pg_hook_delphi):
    """Scalar and list parameters bind client-side; Arrow types map to polars types."""
    result = pg_hook_delphi.get_polars_df(
        "SELECT %s::date AS day, 2::int AS num, NULL::boolean AS flag, val"
        " FROM unnest(ARRAY['a', 'b', 'c']) AS val WHERE val = ANY(%s) ORDER BY val",
        ("2024-01-03", ["a", "c"]),
    )
    assert result.schema == {"day": pl.Date, "num": pl.Int32, "flag": pl.Boolean, "val": pl.String}
    assert result["val"].to_list() == ["a", "c"]
    assert result["day"].to_list() == [date(2024, 1, 3)] * 2


def test_get_polars_df_empty_result_keeps_types(pg_hook_delphi):
    result = pg_hook_delphi.get_polars_df("SELECT 1.5::double precision AS val WHERE FALSE")
    assert result.is_empty()
    assert result.schema == {"val": pl.Float64}


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres(mock_download_file, pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test loading a CSV.GZ file from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    def write_gzipped_csv_to_path(**kwargs):
        local_path = kwargs["local_path"]
        """Write gzipped CSV data to the temp file path."""
        with gzip.open(local_path + "data.csv.gz", "wt", encoding="utf-8") as f:
            f.write(sample_csv_data)
        return local_path + "data.csv.gz"

    mock_download_file.side_effect = write_gzipped_csv_to_path

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.csv.gz",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres_csv(mock_download_file, pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test loading a CSV file from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    def write_csv_to_path(**kwargs):
        local_path = kwargs["local_path"]
        """Write CSV data to the temp file path."""
        with open(local_path + "data.csv", "wt", encoding="utf-8") as f:
            f.write(sample_csv_data)
        return local_path + "data.csv"

    mock_download_file.side_effect = write_csv_to_path

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.csv",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres_parquet(mock_download_file, pg_hook_delphi, sample_csv_data, sample_schema_types):
    """Test loading a Parquet file from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    def write_parquet_to_path(**kwargs):
        local_path = kwargs["local_path"]
        """Write gzipped CSV data to the temp file path."""
        pl.read_csv(io.StringIO(sample_csv_data)).write_parquet(local_path + "data.parquet")
        return local_path + "data.parquet"

    mock_download_file.side_effect = write_parquet_to_path

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.parquet",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=sample_schema_types,
        mode="create",
    )

    # Verify data was loaded correctly
    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
    assert result == expected


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres_parquet_no_schema_types_loads_as_text(mock_download_file, pg_hook_delphi, sample_csv_data):
    """Without schema_types, parquet columns are loaded as TEXT regardless of the parquet schema types."""
    schema = "test_schema"
    table_name = "test_table"

    def write_parquet_to_path(**kwargs):
        local_path = kwargs["local_path"]
        pl.read_csv(io.StringIO(sample_csv_data)).write_parquet(local_path + "data.parquet")
        return local_path + "data.parquet"

    mock_download_file.side_effect = write_parquet_to_path

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.parquet",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types=None,
        mode="create",
    )

    col_types = dict(
        pg_hook_delphi.get_records(
            f"SELECT column_name, data_type FROM information_schema.columns "
            f"WHERE table_schema = '{schema}' AND table_name = '{table_name}'"
        )
    )
    assert all(dtype in ("text", "character varying") for dtype in col_types.values()), f"Expected all text columns, got: {col_types}"


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres_parquet_nulls_drop_create(mock_download_file, pg_hook_delphi):
    """Parquet nulls arrive as SQL NULL; drop-create replaces an existing table."""
    schema = "test_schema"
    table_name = "test_table"

    def write_parquet_to_path(**kwargs):
        local_path = kwargs["local_path"]
        df = pl.DataFrame(
            {
                "id": [1, 2, 3],
                "name": ["Alice", None, "Charlie"],
                "score": [95.5, 87.2, None],
            }
        )
        df.write_parquet(local_path + "data.parquet")
        return local_path + "data.parquet"

    mock_download_file.side_effect = write_parquet_to_path
    pg_hook_delphi.run(f"CREATE TABLE {schema}.{table_name} (stale text);")

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.parquet",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types={"id": "int4", "name": "text", "score": "float8"},
        mode="drop-create",
    )

    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    expected = [(1, "Alice", 95.5), (2, None, 87.2), (3, "Charlie", None)]
    assert result == expected


@patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.download_file")
def test_write_s3_file_to_postgres_parquet_select_sql(mock_download_file, pg_hook_delphi, sample_csv_data):
    """select_sql runs in DuckDB over the parquet_source view, and only its result reaches Postgres."""
    schema = "test_schema"
    table_name = "test_table"

    def write_parquet_to_path(**kwargs):
        local_path = kwargs["local_path"]
        pl.read_csv(io.StringIO(sample_csv_data)).write_parquet(local_path + "data.parquet")
        return local_path + "data.parquet"

    mock_download_file.side_effect = write_parquet_to_path

    pg_hook_delphi.write_s3_file_to_postgres(
        aws_conn_id="aws_default",
        s3_bucket="test-bucket",
        s3_key="test/data.parquet",
        postgres_table_name=f"{schema}.{table_name}",
        schema_types={"name": "text", "doubled_age": "int4"},
        mode="create",
        select_sql="SELECT name, age * 2 AS doubled_age FROM parquet_source WHERE age > 25",
    )

    result = get_table_data(pg_hook_delphi, f"{schema}.{table_name}", "records")
    assert sorted(result) == [("Bob", 60), ("Charlie", 70)]
