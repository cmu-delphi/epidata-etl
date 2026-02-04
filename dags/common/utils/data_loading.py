"""Functions for moving data between different storage systems."""

from __future__ import annotations

import csv
import gzip
import json
from collections.abc import Generator
from typing import TYPE_CHECKING, Any, Iterator

from dags.common.utils.constants import (
    get_pandas_to_sql_type_dict,
    get_polars_to_sql_type_dict,
    get_postgres_types,
    get_sql_to_pandas_type_dict,
    get_sql_to_polars_type_dict,
)

# These only exist for type checkers, allowing us to save memory at runtime.
if TYPE_CHECKING:
    from pathlib import Path

    import polars as pl


def compress_json(data: list[dict[str, Any]]) -> bytes:
    """Compress JSON (expressed as a list of dictionaries) using gzip.

    Warning: this function loads ~three copies of the data in memory.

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

    Warning: this function loads ~two copies of the data in memory.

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
    """Get the value from a dictionary given its key.

    Returns said value in str format if it exists, else None.
    """
    value = dictionary.get(key)
    return str(value) if value else None


def parse_json_gz_file(filepath, column_dict):
    """Parse data from compressed json file to list of lists.

    Warning: this function loads ~two copies of the data in memory.
    """
    with open(filepath, "rb") as file:
        compressed_data = file.read()
    data = decompress_json(compressed_data)

    # Note: it is not guaranteed that the first record has all keys/columns,
    # so we should not use the first record to determine cols.
    cols = list(column_dict.keys())
    for record in data:
        yield [get_safe_value(record, col) for col in cols]


def read_csv_gz_to_list_iterator(path: str | Path | bytes, skip_header: bool = False) -> Iterator[list[Any]]:
    """Iterate over the rows of a compressed CSV file.

    This stub helps separate the core logic for testing.

    Parameters
    ----------
    path: str
        The path to the file to read from.

    Returns
    -------
    Iterator[list[Any]]
        Iterator of lists (each list is a row, each element is a column
        value). We assume the first row is the header.
    """
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        if skip_header:
            next(reader)
        for row in reader:
            yield [None if x == "" else x for x in row]


def write_list_iterator_to_csv_gz_path(
    data: Iterator[list[Any]], path: str | Path | bytes, header: list[Any] | None = None
) -> None:
    """Write an iterator of lists to a compressed CSV file.

    This stub helps separate the core logic for testing.

    Parameters
    ----------
    data: Iterator[list[Any]]
        Iterator of lists (each list is a row). We assume the first row is the
        header.
    path: str
        The path to the file to write to.
    header: list[Any] | None
        The header of the CSV file. If None, the header will not be
        written. If provided, the header will be written once, and then
        skipped for the rest of the data. See:
        https://github.com/afeld/sodapy/issues/107

    Returns
    -------
    None
        Writes the data to a local gzipped CSV file.
    """
    with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        # Write the header if provided.
        if header:
            writer.writerow(header)
        for row in data:
            # Skip the header if it comes around again.
            if row == header:
                continue
            writer.writerow(row)


def read_csv_gz_to_dict_iterator(path: str | Path | bytes) -> Iterator[dict[str, Any]]:
    """Iterate over the rows of a compressed CSV file as dictionaries.

    This stub helps separate the core logic for testing.
    """
    with gzip.open(path, "rt", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            yield row


def write_dict_iterator_to_csv_gz_path(
    data: Iterator[dict[str, Any]], path: str | Path | bytes, header: list[Any] | None = None
) -> None:
    """Write an iterator of dictionaries to a compressed CSV file.

    This stub helps separate the core logic for testing.

    Parameters
    ----------
    data: Iterator[dict[str, Any]]
        Iterator of dictionaries (each dict is a row).
    path: str
        The path to the file to write to.
    header: list[Any] | None
        The header of the CSV file.

    Returns
    -------
    None
        Writes the data to a local gzipped CSV file.
    """
    with gzip.open(path, "wt", encoding="utf-8", newline="") as f:
        # Look at the first row to get the header.
        first_row = next(data)
        # The given header takes precedence over what's found in the first row.
        header = header or list(first_row.keys())
        # Write header, first row, and the rest.
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        writer.writerow(first_row)
        writer.writerows(data)


def drop_n(x: str) -> str:
    """Tiny utility to grab everything before the first parenthesis.

    Almost doesn't deserve to be a function, but it's used in three functions
    below.
    """
    return x.split("(")[0]


def sql_to_polars_schema(schema: dict[str, str]) -> pl.Schema:
    """Convert a dictionary of column names and Postgres types to a Polars Schema.

    See common.utils.constants.get_sql_to_polars_type_dict for commentary.

    Parameters
    ----------
    schema: dict[str, str]
        A dictionary of column names and types.

    Returns
    -------
        A Polars Schema.
    """
    import polars as pl

    # For varchar(n) and float(n), we need to strip off the (n), to match
    # against the postgres_types set. drop_n just grabs everything before the
    # first parenthesis.
    new_schema = {key: drop_n(value) for key, value in schema.items()}
    sql_to_polars_type_dict = get_sql_to_polars_type_dict()

    return pl.Schema({col: sql_to_polars_type_dict[sql_type] for col, sql_type in new_schema.items()})


def sql_to_pandas_schema(schema: dict[str, str]) -> dict[str, str]:
    """Convert a dictionary of column names and Postgres types to a Pandas Schema.

    See common.utils.constants.get_sql_to_pandas_type_dict for commentary.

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
    sql_to_pandas_type_dict = get_sql_to_pandas_type_dict()

    return {col: sql_to_pandas_type_dict[sql_type] for col, sql_type in new_schema.items()}


def polars_to_sql_schema(schema: pl.Schema) -> dict[str, str]:
    """Convert a Polars Schema to a dictionary of column names and Postgres types.

    See common.utils.constants.get_polars_to_sql_type_dict for commentary.
    """
    polars_to_sql_type_dict = get_polars_to_sql_type_dict()

    return {col: polars_to_sql_type_dict[dtype] for col, dtype in schema.items()}


def pandas_to_sql_schema(schema: dict[str, str]) -> dict[str, str]:
    """Convert a dictionary of column names and Postgres types to Pandas types.

    See common.utils.constants.get_pandas_to_sql_type_dict for commentary.
    """
    pandas_to_sql_type_dict = get_pandas_to_sql_type_dict()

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
    postgres_types = get_postgres_types()

    if not schema_types.issubset(postgres_types):
        raise ValueError(f"Invalid schema types: {schema_types - postgres_types}")
