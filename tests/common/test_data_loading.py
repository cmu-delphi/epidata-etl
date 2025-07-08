"""Tests for the data loading functions.

TL;DR:
- The tests using the postgres_conn fixture require the Postgres service to be
running (using the default Astro Docker configs). See conftest.py for more
details.
- The tests using the minio_client fixture require the Minio service to be
running (using the default Astro Docker configs). See conftest.py for more
details.

Notes:
- The reason for using Minio is because I couldn't find a way to mock out the
network call from under Polars. Without mocking that out, we don't get to test
the parsing and I think it's important to do that.
- Also seemed important to actually test the copy_export commands in
upload_streaming_csv_to_postgres, so Postgres is required for that.
"""

import io
import json
from unittest import mock

import polars as pl
import pytest
from dags.common.utils.data_loading import (
    compress_json,
    decompress_json,
    get_safe_value,
    list_of_dicts_to_s3_json,
    parse_json_gz_file,
    s3_json_to_list_of_dicts,
    s3_to_postgres,
    check_schema,
    sql_to_pandas_schema,
    sql_to_polars_schema,
)
from airflow.models.connection import Connection

from ..conftest import (
    SOCRATA_DATA_FILEPATH,
    add_minio_files,
    create_minio_bucket,
    get_table_data,
)


@pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
def test_compress_decompress_round_trip(filepath):
    """
    Test that compress results can be decompressed back to the original data.
    And that compressed data is smaller than the original serialized data.
    """

    with open(filepath) as f:
        original_data = json.load(f)

    compressed_data = compress_json(original_data)
    decompressed_data = decompress_json(compressed_data)
    assert decompressed_data == original_data

    serialized_data = json.dumps(original_data, default=str).encode("utf-8")
    assert len(compressed_data) < len(serialized_data)


@pytest.mark.parametrize(
    "dictionary, key, expected",
    [
        # key exists with a valid value
        ({"geography": "United States", "county": "All"}, "geography", "United States"),
        ({"geography": "United States", "county": "All"}, "county", "All"),
        # key does not exist
        ({"geography": "United States", "county": "All"}, "percent_visits_combined", None),
        # key exists and value is None
        ({"geography": "United States", "county": None}, "county", None),
        # key exists and value is an empty string
        ({"geography": ""}, "geography", None),
        # key exists and value is an object
        (
            {"sort_order": "20220100507", "geocode": {"type": "Point", "coordinates": [-85.730977, 44.874798]}},
            "geocode",
            "{'type': 'Point', 'coordinates': [-85.730977, 44.874798]}",
        ),
    ],
)
def test_get_safe_value(dictionary, key, expected):
    assert get_safe_value(dictionary, key) == expected


# tmp_path is a built-in pytest fixture
def test_parse_json_gz_file(tmp_path):
    """Test parsing a compressed JSON file with column dictionary."""
    test_data = [
        {"col1": "value1", "col2": "value2", "col3": "value3"},
        {"col1": "value4", "col2": None, "col3": ""},
        {"col1": "value7", "col2": "value8"},  # Missing col3
    ]

    # Create a compressed JSON file
    compressed_data = compress_json(test_data)
    test_file = tmp_path / "test.json.gz"
    test_file.write_bytes(compressed_data)

    # Define column dictionary
    column_dict = {"col1": "text", "col2": "text", "col3": "text"}

    # Parse the file
    result = list(parse_json_gz_file(test_file, column_dict))

    expected = [["value1", "value2", "value3"], ["value4", None, None], ["value7", "value8", None]]

    assert result == expected


def test_list_of_dicts_to_s3_json():
    """Test saving list of dicts to S3 as compressed JSON."""
    test_data = [{"key1": "value1", "key2": "value2", "key3": None, "key4": "", "key5": 123}]

    mock_s3_hook = mock.MagicMock()
    mock_logger = mock.MagicMock()

    with mock.patch("dags.common.utils.data_loading.S3Hook", return_value=mock_s3_hook):
        list_of_dicts_to_s3_json(
            data=test_data, s3_key="test-key", s3_bucket="test-bucket", aws_conn_id="test-conn", logger=mock_logger
        )

    # Verify S3Hook was called correctly
    mock_s3_hook.load_bytes.assert_called_once()
    call_args = mock_s3_hook.load_bytes.call_args
    assert call_args[1]["key"] == "test-key"
    assert call_args[1]["bucket_name"] == "test-bucket"
    assert call_args[1]["replace"] is True

    # Verify the compressed data can be decompressed back to original
    compressed_data = call_args[1]["bytes_data"]
    decompressed_data = decompress_json(compressed_data)
    assert decompressed_data == test_data

    # Verify logger was called
    mock_logger.info.assert_called_once_with("Successfully saved data to S3: test-key")


def test_s3_json_to_list_of_dicts():
    """Test loading compressed JSON from S3 as list of dicts."""
    test_data = [{"key1": "value1", "key2": "value2", "key3": None, "key4": "", "key5": 123}]
    compressed_data = compress_json(test_data)

    # Mock S3 response
    mock_s3_key = mock.MagicMock()
    mock_s3_key.get.return_value = {"Body": mock.MagicMock(read=lambda: compressed_data)}

    mock_s3_hook = mock.MagicMock()
    mock_s3_hook.get_key.return_value = mock_s3_key

    with mock.patch("dags.common.utils.data_loading.S3Hook", return_value=mock_s3_hook):
        result = s3_json_to_list_of_dicts(s3_key="test-key", s3_bucket="test-bucket", aws_conn_id="test-conn")

    assert result == test_data
    mock_s3_hook.get_key.assert_called_once_with("test-key", "test-bucket")


def test_sql_to_polars_schema():
    """Test conversion from SQL schema to Polars schema."""
    sql_schema = {"id": "int4", "name": "text", "score": "float8", "is_active": "boolean", "created_at": "timestamp"}

    result = sql_to_polars_schema(sql_schema)

    expected = pl.Schema(
        {
            "id": pl.Int32(),
            "name": pl.String(),
            "score": pl.Float64(),
            "is_active": pl.Boolean(),
            "created_at": pl.Datetime(),
        }
    )

    assert result == expected


def test_sql_to_pandas_schema():
    """Test conversion from SQL schema to Pandas schema."""
    sql_schema = {"id": "int4", "name": "text", "score": "float8", "is_active": "boolean", "created_at": "timestamp"}

    result = sql_to_pandas_schema(sql_schema)

    expected = {
        "id": "Int32",
        "name": "string",
        "score": "float64",
        "is_active": "bool",
        "created_at": "datetime64[ns]",
    }

    assert result == expected


def test_check_schema():
    """Test schema validation against valid Postgres types."""
    # Valid schema should not raise exception
    valid_schema = {"id": "int4", "name": "text", "score": "float8"}
    check_schema(valid_schema)  # Should not raise

    # Invalid schema should raise ValueError
    invalid_schema = {"id": "invalid_type", "name": "text"}

    with pytest.raises(ValueError, match="Invalid schema types"):
        check_schema(invalid_schema)


def test_s3_to_postgres_csv(postgres_conn, minio_client, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.csv"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the CSV file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: sample_csv_data})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                schema_types=schema_types,
                mode="create",
            )

        # Verify data was loaded correctly
        result = get_table_data(postgres_conn, f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_csv_wrong_order(postgres_conn, minio_client, wrong_order_csv_data, schema_types):
    """Test CSV loading with columns in the S3 file out of order from the Postgres table schema."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.csv"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the CSV file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: wrong_order_csv_data})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                schema_types=schema_types,
                mode="create",
            )

        # Verify data was loaded correctly (should be reordered to match schema)
        result = get_table_data(postgres_conn, f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_json(postgres_conn, minio_client, sample_json_data, schema_types):
    """Test JSON loading from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.json"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the JSON file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: sample_json_data})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                schema_types=schema_types,
                mode="create",
            )

        # Verify data was loaded correctly
        result = get_table_data(postgres_conn, f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_json_gz(postgres_conn, minio_client, sample_json_data, schema_types):
    """Test JSON.gz loading from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.json.gz"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the JSON.gz file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: compress_json(sample_json_data)})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                schema_types=schema_types,
                mode="create",
            )

        # Verify data was loaded correctly
        result = get_table_data(postgres_conn, f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_parquet(postgres_conn, minio_client, sample_csv_data, schema_types):
    """Test Parquet loading from S3 to Postgres."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.parquet"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the Parquet file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    parquet_bytes = io.BytesIO()
    pl.read_csv(io.StringIO(sample_csv_data)).write_parquet(parquet_bytes)
    parquet_bytes.seek(0)
    add_minio_files(minio_client, s3_bucket, {s3_key: parquet_bytes.getvalue()})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                schema_types=schema_types,
                mode="create",
            )

        # Verify data was loaded correctly
        result = get_table_data(postgres_conn, f"{schema}.{table_name}")
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected

    finally:
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_csv_append(postgres_conn, minio_client, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres with append mode."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.csv"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the CSV file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: sample_csv_data})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            # Write once
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                mode="create",
                schema_types=schema_types,
            )
            # Write again with append mode
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                mode="append",
                schema_types=schema_types,
            )

        # Verify data was loaded correctly
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"SELECT * FROM {schema}.{table_name}")
            result = cursor.fetchall()
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)] * 2
        assert result == expected
    finally:
        # Cleanup
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()


def test_s3_to_postgres_csv_truncate(postgres_conn, minio_client, sample_csv_data, schema_types):
    """Test CSV loading from S3 to Postgres with truncate mode."""
    schema = "test_schema"
    table_name = "test_table"
    s3_key = "test/data.csv"
    s3_bucket = "test-bucket"

    def mock_get_conn():
        return postgres_conn

    # Add the CSV file to MinIO
    create_minio_bucket(minio_client, s3_bucket)
    add_minio_files(minio_client, s3_bucket, {s3_key: sample_csv_data})

    try:
        with (
            mock.patch("dags.common.utils.data_loading.PostgresHook.get_conn", return_value=mock_get_conn()),
            mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
                conn_id="test_conn",
                conn_type="aws",
                login="localdev",
                password="localdev4321!",
                extra='{"endpoint_url": "http://localhost:9000"}',
            )),
        ):
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                mode="create",
                schema_types=schema_types,
            )
            # Should overwrite the existing data
            s3_to_postgres(
                s3_key=s3_key,
                s3_bucket=s3_bucket,
                aws_conn_id="test_conn",
                postgres_table_name=f"{schema}.{table_name}",
                postgres_conn_id="test_conn",
                mode="truncate",
                schema_types=schema_types,
            )

        with postgres_conn.cursor() as cursor:
            cursor.execute(f"SELECT * FROM {schema}.{table_name}")
            result = cursor.fetchall()
        expected = [(1, "Alice", 25, 95.5), (2, "Bob", 30, 87.2), (3, "Charlie", 35, 92.1)]
        assert result == expected
    finally:
        # Cleanup
        with postgres_conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {schema}.{table_name}")
            cursor.execute(f"DROP SCHEMA IF EXISTS {schema}")
            postgres_conn.commit()

def test_s3_to_postgres_unsupported_file_type(schema_types):
    """Test that an error is raised for an unsupported file type."""
    with (
        mock.patch("dags.common.utils.data_loading.Connection.get_connection_from_secrets", return_value=Connection(
            conn_id="test_conn",
            conn_type="aws",
            login="localdev",
            password="localdev4321!",
            extra='{"endpoint_url": "http://localhost:9000"}',
        )),
        pytest.raises(ValueError, match="Unsupported file type"),
    ):
        s3_to_postgres(
            s3_key="test/data.unsupported",
            s3_bucket="test-bucket",
            aws_conn_id="test_conn",
            postgres_table_name="test_table",
            postgres_conn_id="test_conn",
            schema_types=schema_types,
        )