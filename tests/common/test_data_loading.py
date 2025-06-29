"""Tests for the data loading functions."""

import json

import polars as pl
import pytest
from dags.common.utils.data_loading import (
    compress_json,
    decompress_json,
    get_safe_value,
    parse_json_gz_file,
    check_schema,
    sql_to_pandas_schema,
    sql_to_polars_schema,
)
from airflow.models.connection import Connection

from ..conftest import SOCRATA_DATA_FILEPATH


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
