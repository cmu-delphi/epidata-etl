"""Tests for the S3HookDelphi class."""

import io
from unittest import mock

import polars as pl
import pytest
from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.utils.data_loading import (
    compress_json,
    sql_to_polars_schema,
)


def test_s3_hook_delphi_init():
    """Test that the S3HookDelphi class is initialized correctly."""
    s3_hook = S3HookDelphi(aws_conn_id="aws_default")
    assert s3_hook.aws_conn_id == "aws_default"


def test_list_iterator_to_s3_csv_gz():
    """Test saving list of lists to S3 as compressed CSV.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    test_data = [["key1", "key2", "key3", "key4", "key5"], ["value1", "value2", None, "", 123]]

    with (
        mock.patch.object(S3HookDelphi, "load_file") as mock_load_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        s3_hook_delphi.list_iterator_to_s3_csv_gz(data=iter(test_data), key="test-key", bucket="test-bucket")

        # Verify load_file was called correctly
        mock_load_file.assert_called_once()
        call_args = mock_load_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["replace"] is True

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully saved CSV data to S3: test-key in bucket test-bucket"
        )


def test_dict_iterator_to_s3_jsonl_gz():
    """Test saving list of dicts to S3 as compressed JSONL.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    test_data = [{"key1": "value1", "key2": "value2", "key3": None, "key4": "", "key5": 123}]

    with (
        mock.patch.object(S3HookDelphi, "load_file") as mock_load_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        s3_hook_delphi.dict_iterator_to_s3_jsonl_gz(data=iter(test_data), key="test-key", bucket="test-bucket")

        # Verify load_file was called correctly
        mock_load_file.assert_called_once()
        call_args = mock_load_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["replace"] is True

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully saved JSONL data to S3: test-key in bucket test-bucket"
        )


def test_dict_iterator_to_s3_json_gz():
    """Test saving list of dicts to S3 as compressed JSON.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    test_data = [{"key1": "value1", "key2": "value2", "key3": None, "key4": "", "key5": 123}]

    with (
        mock.patch.object(S3HookDelphi, "load_file") as mock_load_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        s3_hook_delphi.dict_iterator_to_s3_json_gz(data=iter(test_data), key="test-key", bucket="test-bucket")

        # Verify load_file was called correctly
        mock_load_file.assert_called_once()
        call_args = mock_load_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["replace"] is True

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully saved JSON data to S3: test-key in bucket test-bucket"
        )


def test_s3_csv_gz_to_list_iterator():
    """Test downloading compressed CSV from S3 to a dict iterator.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    with (
        mock.patch.object(S3HookDelphi, "download_file") as mock_download_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        output = list(s3_hook_delphi.s3_csv_gz_to_list_iterator(key="test-key", bucket="test-bucket"))

        # Verify download_file was called correctly
        mock_download_file.assert_called_once()
        call_args = mock_download_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["filename"].endswith(".csv.gz")

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully read CSV data from S3: test-key in bucket test-bucket"
        )


def test_s3_jsonl_gz_to_dict_iterator():
    """Test downloading compressed JSONL from S3 to a dict iterator.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    with (
        mock.patch.object(S3HookDelphi, "download_file") as mock_download_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        output = list(s3_hook_delphi.s3_jsonl_gz_to_dict_iterator(key="test-key", bucket="test-bucket"))

        # Verify download_file was called correctly
        mock_download_file.assert_called_once()
        call_args = mock_download_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["filename"].endswith(".jsonl.gz")

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully read JSONL data from S3: test-key in bucket test-bucket"
        )


def test_s3_json_gz_to_dict_iterator():
    """Test downloading compressed JSON from S3 to a dict iterator.

    Just tests the interface, the data core is tested in test_data_loading.py.
    """
    with (
        mock.patch.object(S3HookDelphi, "download_file") as mock_download_file,
        mock.patch.object(S3HookDelphi, "logger") as mock_logger,
    ):
        s3_hook_delphi = S3HookDelphi(aws_conn_id="aws_default")
        output = list(s3_hook_delphi.s3_json_gz_to_dict_iterator(key="test-key", bucket="test-bucket"))
        print(output)

        # Verify download_file was called correctly
        mock_download_file.assert_called_once()
        call_args = mock_download_file.call_args
        assert call_args[1]["key"] == "test-key"
        assert call_args[1]["bucket_name"] == "test-bucket"
        assert call_args[1]["filename"].endswith(".json.gz")

        # Verify logger was called
        mock_logger.return_value.info.assert_called_once_with(
            "Successfully read JSON data from S3: test-key in bucket test-bucket"
        )


def test_s3_hook_delphi_read_csv_to_polars(sample_csv_data, schema_types):
    """Test that the S3HookDelphi class can read a CSV file to a Polars DataFrame."""
    s3_key = "test/data.csv"

    # Create expected DataFrame
    expected = pl.read_csv(io.StringIO(sample_csv_data))

    with mock.patch("polars.read_csv", return_value=expected):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)

    assert df.equals(expected)


def test_s3_hook_delphi_read_csv_to_polars_wrong_order(wrong_order_csv_data, schema_types):
    """Test that the S3HookDelphi class can read a CSV file with wrong column order to a Polars DataFrame."""
    s3_key = "test/data.csv"

    # Create DataFrame from wrong order CSV data, then reorder according to schema
    raw_df = pl.read_csv(io.StringIO(wrong_order_csv_data))
    expected = raw_df.cast(sql_to_polars_schema(schema_types)).select(schema_types.keys())

    with mock.patch("polars.read_csv", return_value=raw_df):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)

    assert df.equals(expected)


def test_s3_hook_delphi_read_csv_to_polars(csv_screwy_dates, date_schema_types):
    """Test that the S3HookDelphi class can read a CSV file to a Polars DataFrame."""
    s3_key = "test/data.csv"

    # Create expected DataFrame
    rawish_csv = pl.read_csv(io.StringIO(csv_screwy_dates))
    expected = rawish_csv.with_columns(
        pl.col("normal").str.to_date(),
        pl.col("slashes").str.to_date(format="%Y/%m/%d"),
        pl.col("slashes_extra").str.to_date(format="%Y/%m/%d"),
        pl.col("datetime_treat_as_date").str.to_date(format="%Y-%m-%d", exact=False),
        pl.col("datetime_treat_as").str.to_datetime(),
    )

    with mock.patch("polars.read_csv", return_value=rawish_csv):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(
            s3_key,
            schema_types=date_schema_types,
            date_formats={
                "%Y/%m/%d": ["slashes", "slashes_extra"],
                "%Y-%m-%d": "datetime_treat_as_date",
                "%Y-%m-%dT%H:%M:%S.%f": "datetime_treat_as",
            },
            date_kwargs={"exact": False},
        )

    assert df.equals(expected)


def test_s3_hook_delphi_read_parquet_to_polars(sample_parquet_data, schema_types):
    """Test that the S3HookDelphi class can read a Parquet file to a Polars DataFrame."""
    s3_key = "test/data.parquet"

    # Create expected DataFrame
    expected = pl.read_parquet(io.BytesIO(sample_parquet_data))

    with mock.patch("polars.read_parquet", return_value=expected):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)

    assert df.equals(expected)


def test_s3_hook_delphi_read_json_to_polars(sample_json_data, schema_types):
    """Test that the S3HookDelphi class can read a JSON file to a Polars DataFrame."""
    s3_key = "test/data.json"

    # Mock the S3 key object for JSON reading
    mock_s3_key = mock.MagicMock()
    import json

    json_data = json.dumps(sample_json_data).encode("utf-8")
    mock_s3_key.get.return_value = {"Body": io.BytesIO(json_data)}

    with (
        mock.patch.object(S3HookDelphi, "get_key", return_value=mock_s3_key),
        mock.patch.object(S3HookDelphi, "logger"),
    ):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)

    expected = pl.DataFrame(sample_json_data).cast(sql_to_polars_schema(schema_types)).select(schema_types.keys())
    assert df.equals(expected)


def test_s3_hook_delphi_read_json_gz_to_polars(sample_json_data, schema_types):
    """Test that the S3HookDelphi class can read a JSON.gz file to a Polars DataFrame."""
    s3_key = "test/data.json.gz"

    # Mock the S3 key object for JSON.gz reading
    mock_s3_key = mock.MagicMock()
    compressed_data = compress_json(sample_json_data)
    mock_s3_key.get.return_value = {"Body": io.BytesIO(compressed_data)}

    with (
        mock.patch.object(S3HookDelphi, "get_key", return_value=mock_s3_key),
        mock.patch.object(S3HookDelphi, "logger"),
    ):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        df = s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)

    expected = pl.DataFrame(sample_json_data).cast(sql_to_polars_schema(schema_types)).select(schema_types.keys())
    assert df.equals(expected)


def test_s3_hook_delphi_read_unsupported_file_type(schema_types):
    """Test that the S3HookDelphi class raises an error for an unsupported file type."""
    s3_key = "test/data.txt"

    with mock.patch.object(S3HookDelphi, "logger"):
        s3_hook = S3HookDelphi(aws_conn_id="aws_default")
        with pytest.raises(ValueError, match="Unsupported file type"):
            s3_hook.read_file_to_polars(s3_key, schema_types=schema_types)
