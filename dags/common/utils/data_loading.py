"""Functions for moving data between different storage systems."""

import gzip
import json
from collections.abc import Generator
from typing import Any

import polars as pl

from dags.common.utils.constants import (
    pandas_to_sql_type_dict,
    polars_to_sql_type_dict,
    postgres_types,
    sql_to_pandas_type_dict,
    sql_to_polars_type_dict,
)


def compress_json(data: list[dict[str, Any]]) -> bytes:
    """
    Compress JSON (expressed as a list of dictionaries) using gzip.

    Parameters
    ----------
    data: list[dict[str, Any]]
        List of dictionaries (each dict is a row, each key - value pair is column name - value)

    Returns
    -------
    bytes
        Bytes object of compressed JSON data
    """
    if isinstance(data, Generator):
        serialized_data = json.dumps(list(data), default=str)
    else:
        serialized_data = json.dumps(data, default=str)
    encoded_data = serialized_data.encode("utf-8")
    compressed_data = gzip.compress(encoded_data)
    return compressed_data


def decompress_json(data: bytes) -> list[dict[str, Any]]:
    """
    Decompress JSON (expressed as a list of dictionaries) using gzip.

    Parameters
    ----------
    data: bytes
        Bytes object of compressed JSON data

    Returns
    -------
    list[dict[str, Any]]
        List of dictionaries (each dict is a row, each key - value pair is column name - value)
    """
    decompressed_data = gzip.decompress(data)
    decoded_data = decompressed_data.decode("utf-8")
    return json.loads(decoded_data)


def get_safe_value(dictionary: dict[str, Any], key: str) -> str | None:
    """
    Get the value from a dictionary given its key.
    Returns said value in str format if it exists, else None.
    """
    value = dictionary.get(key)
    return str(value) if value else None


def parse_json_gz_file(filepath, column_dict):
    """
    Parse data from compressed json file to list of lists.
    """
    with open(filepath, "rb") as file:
        compressed_data = file.read()
    data = decompress_json(compressed_data)

    # Note: it is not guaranteed that the first record has all keys/columns,
    # so we should not use the first record to determine cols.
    cols = list(column_dict.keys())
    for record in data:
        yield [get_safe_value(record, col) for col in cols]


def drop_n(x: str) -> str:
    """Tiny utility to grab everything before the first parenthesis.

    Almost doesn't deserve to be a function, but it's used in three functions
    below.
    """
    return x.split("(")[0]


def drop_n(x: str) -> str:
    """Tiny utility to grab everything before the first parenthesis.

    Almost doesn't deserve to be a function, but it's used in three functions
    below.
    """
    return x.split("(")[0]


def sql_to_polars_schema(schema: dict[str, str]) -> pl.Schema:
    """Convert a dictionary of column names and Postgres types to a Polars Schema.

    See common.utils.constants.sql_to_polars_type_dict for commentary.

    Parameters
    ----------
    schema: dict[str, str]
        A dictionary of column names and types.

    Returns
    -------
        A Polars Schema.
    """

    # For varchar(n) and float(n), we need to strip off the (n), to match
    # against the postgres_types set. drop_n just grabs everything before the
    # first parenthesis.
    new_schema = {key: drop_n(value) for key, value in schema.items()}

    return pl.Schema({col: sql_to_polars_type_dict[sql_type] for col, sql_type in new_schema.items()})


def sql_to_pandas_schema(schema: dict[str, str]) -> dict[str, str]:
    """Convert a dictionary of column names and Postgres types to a Pandas Schema.

    See common.utils.constants.sql_to_pandas_type_dict for commentary.

    Parameters
    ----------
    schema: dict[str, str]
        A dictionary of column names and types.

    Returns
    -------
        A dictionary of column names and types.
    """

    # For varchar(n) and float(n), we need to strip off the (n), to match
    # against the postgres_types set. drop_n just grabs everything before the
    # first parenthesis.
    new_schema = {key: drop_n(value) for key, value in schema.items()}

    return {col: sql_to_pandas_type_dict[sql_type] for col, sql_type in new_schema.items()}


def polars_to_sql_schema(schema: pl.Schema) -> dict[str, str]:
    """Convert a Polars Schema to a dictionary of column names and Postgres types.

    See common.utils.constants.polars_to_sql_type_dict for commentary.
    """

    return {col: polars_to_sql_type_dict[col] for col in schema.columns}


def pandas_to_sql_schema(schema: dict[str, str]) -> dict[str, str]:
    """Convert a dictionary of column names and Postgres types to Pandas types.

    See common.utils.constants.pandas_to_sql_type_dict for commentary.
    """

    return {col: pandas_to_sql_type_dict[sql_type] for col, sql_type in schema.items()}


def check_schema(schema: dict[str, str]) -> None:
    """Check that the schema (column names to type mappings) contains valid Postgres types.

    Note: this is a basic check. It is not guaranteed that the schema is valid,
    but it is guaranteed that the types are valid.

    Parameters
    ----------
    schema: dict[str, str]
        A dictionary of column names and types.

    Returns
    -------
        None
    """

    # For varchar(n) and float(n), we need to strip off the (n), to match
    # against the postgres_types set. drop_n just grabs everything before the
    # first parenthesis.
    schema_types = set([drop_n(x) for x in schema.values()])

    if not schema_types.issubset(postgres_types):
        raise ValueError(f"Invalid schema types: {schema_types - postgres_types}")
