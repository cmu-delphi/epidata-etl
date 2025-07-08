"""Functions for moving data between different storage systems."""

import gzip
import io
import json
import logging
import tempfile
import uuid
from typing import Any, Literal

import polars as pl
from airflow.models.connection import Connection
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

from common.utils.constants import (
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


def decompress_s3(filename, aws_conn_id="aws_default"):
    """
    Fetch from S3 and decompress JSON (expressed as a list of dictionaries) using gzip.

    Parameters
    ----------
    data: bytes
        Bytes object of compressed JSON data

    Returns
    -------
    list[dict[str, Any]]
        List of dictionaries (each dict is a row, each key - value pair is column name - value)
    """
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    key_value = s3_hook.get_key(filename).get()["Body"].read()
    return decompress_json(key_value)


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


def list_of_dicts_to_s3_json(
    data: list[dict[str, Any]], s3_key: str, s3_bucket: str, aws_conn_id: str, logger: logging.Logger | None = None
) -> None:
    """
    Save a list of dictionaries to S3 as a compressed JSON file.

    Parameters
    ----------
    data: list[dict[str, Any]]
        List of dictionaries (each dict is a row, each key - value pair is column name - value)
    s3_key: str
        S3 key to save the data to
    s3_bucket: str
        S3 bucket to save the data to
    aws_conn_id: str
        AWS connection ID
    logger: logging.Logger
        Logger to log the success message

    Returns
    -------
    None
        Saves the data to S3
    """
    compressed_bytes_data = compress_json(data)
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    s3_hook.load_bytes(bytes_data=compressed_bytes_data, key=s3_key, bucket_name=s3_bucket, replace=True)
    if logger:
        logger.info(f"Successfully saved data to S3: {s3_key}")


def s3_json_to_list_of_dicts(s3_key: str, s3_bucket: str, aws_conn_id: str) -> list[dict[str, Any]]:
    """
    Load a compressed JSON file from S3 and return it as a list of dictionaries.

    Parameters
    ----------
    s3_key: str
        S3 key to load the data from
    s3_bucket: str
        S3 bucket to load the data from
    aws_conn_id: str
        AWS connection ID

    Returns
    -------
    list[dict[str, Any]]
        List of dictionaries (each dict is a row, each key - value pair is column name - value)
    """
    s3_hook = S3Hook(aws_conn_id=aws_conn_id)
    decompressed_data = gzip.decompress(s3_hook.get_key(s3_key, s3_bucket).get()["Body"].read())
    return json.loads(decompressed_data)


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

    # If we encounter varchar(n) or float(n) types, we need to strip off the (n)
    # and use the base type.
    def drop_n(x: str) -> str:
        return x.split("(")[0]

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

    # If we encounter varchar(n) or float(n) types, we need to strip off the (n)
    # and use the base type.
    def drop_n(x: str) -> str:
        return x.split("(")[0]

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

    return {col: sql_to_pandas_type_dict[sql_type] for col, sql_type in schema.items()}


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

    # Detect varchar(n) and float(n) types and strip off the (n), so we can
    # check against the postgres_types set.
    def drop_n(x: str) -> str:
        return x.split("(")[0]

    schema_types = set([drop_n(x) for x in schema.values()])

    if not schema_types.issubset(postgres_types):
        raise ValueError(f"Invalid schema types: {schema_types - postgres_types}")


def s3_to_postgres(
    s3_key: str,
    s3_bucket: str,
    aws_conn_id: str,
    postgres_table_name: str,
    postgres_conn_id: str,
    schema_types: dict[str, str],
    mode: Literal["create", "append", "truncate"] = "truncate",
) -> None:
    """Load data from S3 and save it to Postgres.

    Supports CSV, Parquet, JSON, and JSON.gz files.

    Parameters
    ----------
    s3_key: str
        The key of the file in S3.
    s3_bucket: str
        The name of the S3 bucket.
    aws_conn_id: str
        The Airflow connection ID for the S3 bucket.
    postgres_table_name: str
        The name of the table in Postgres to copy the data to. Should likely be
        in the format "schema.table".
    postgres_conn_id: str
        The Airflow connection ID for the Postgres database.
    schema_types: dict[str, str]
        A dictionary of column names and Postgres types. The types must be valid
        Postgres types. Will be used to create a Postgres table if mode is "create".
        Regardless of mode, the schema will be used to enforce the types and order
        of columns on the file being loaded.
    mode: Literal["create", "append", "truncate"]
        Whether to create the table before loading the data, truncate it, or
        append to it.

    Returns
    -------
    None
        Saves the data to Postgres.
    """
    if s3_key.endswith(".csv"):
        # Polars CSV reader uses s3fs, which expects credentials in a specific format.
        conn = Connection.get_connection_from_secrets(aws_conn_id)
        extras = json.loads(conn.extra)
        aws_creds = {
            "key": conn.login,
            "secret": conn.password,
            "client_kwargs": {"endpoint_url": extras["endpoint_url"]},
        }
        df = pl.read_csv(f"s3://{s3_bucket}/{s3_key}", storage_options=aws_creds)
    elif s3_key.endswith(".parquet"):
        # Polars Parquet reader uses a different reader, with a different format.
        conn = Connection.get_connection_from_secrets(aws_conn_id)
        extras = json.loads(conn.extra)
        aws_creds = {
            "aws_access_key_id": conn.login,
            "aws_secret_access_key": conn.password,
            "aws_endpoint_url": extras["endpoint_url"],
        }
        df = pl.read_parquet(f"s3://{s3_bucket}/{s3_key}", storage_options=aws_creds)
    elif s3_key.endswith(".json.gz"):
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        with gzip.open(s3_hook.get_key(s3_key, s3_bucket).get()["Body"], "rb") as byte_stream:
            df = pl.read_json(byte_stream)
    elif s3_key.endswith(".json"):
        s3_hook = S3Hook(aws_conn_id=aws_conn_id)
        with s3_hook.get_key(s3_key, s3_bucket).get()["Body"] as byte_stream:
            df = pl.read_json(byte_stream)
    else:
        raise ValueError(f"Unsupported file type: {s3_key}")

    # Enforce the schema and order of columns.
    df = df.cast(sql_to_polars_schema(schema_types)).select(schema_types.keys())

    # Write the data to Postgres.
    polars_df_to_postgres(df, postgres_table_name, schema_types, postgres_conn_id, mode)


def polars_df_to_postgres(
    df: pl.DataFrame,
    postgres_table_name: str,
    schema_types: dict[str, str],
    postgres_conn_id: str,
    mode: Literal["create", "append", "truncate"] = "truncate",
) -> None:
    """
    Save a Polars DataFrame to a PostgreSQL table.

    Parameters
    ----------
    df: pl.DataFrame
        Polars DataFrame to save to PostgreSQL
    postgres_table_name: str
        Name of the PostgreSQL table to save the data to
    schema_types: dict[str, str]
        Dictionary of column names and their corresponding PostgreSQL types
    postgres_conn_id: str
        ID of the PostgreSQL connection to use
    mode: Literal["create", "append", "truncate"]
        Mode to use when saving the data to PostgreSQL

    Returns
    -------
    None
        Saves the data to PostgreSQL
    """
    with tempfile.NamedTemporaryFile(delete=True) as temp_file:
        # Write the data to a temporary CSV file to save memory.
        df.write_csv(temp_file.name)
        with open(temp_file.name, "rb") as f:
            upload_streaming_csv_to_postgres(
                f, postgres_table_name, postgres_conn_id, mode=mode, schema_types=schema_types
            )


def upload_streaming_csv_to_postgres(
    csv_stream: io.BytesIO,
    postgres_table_name: str,
    postgres_conn_id: str,
    mode: Literal["create", "append", "truncate"] = "truncate",
    schema_types: dict[str, str] | None = None,
) -> None:
    """Efficiently upload a CSV into a postgres database.

    Example:
    ```python
    with open("data.csv", "rb") as f:
        upload_streaming_csv_to_postgres(f, "my_table", "my_conn_id", "create", {"col1": "int", "col2": "str"})
    ```

    See S3ToPostgresOperator for more context.

    Caution: schema of the table and the CSV must match exactly, order included.

    Parameters
    ----------
    csv_stream: io.BytesIO
        A stream of CSV bytes (e.g. from an open file, memory, or a network
        connection). It should be at the start of the file.
    postgres_table_name: str
        The specific table to upload to; it must match the columns and types of
        the streamed csv. Currently unchecked.
    postgres_conn_id: str
        The id of the postgres connection.
    mode: Literal["create", "append", "truncate"]
        If "truncate", the table will be emptied before the new data is
        uploaded. If "append", the new data will be appended to the table.
    schema_types: dict[str, str] | None
        A dictionary of column names and Postgres types to use when creating the
        table. If None, the schema of the table is assumed to match the CSV. If
        not in "create" mode, does nothing.

    Returns
    -------
        None
    """
    check_schema(schema_types)
    if "." in postgres_table_name:
        schema_name, table_name = postgres_table_name.split(".")
    else:
        schema_name, table_name = "public", postgres_table_name

    make_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema_name};"
    truncate_sql = f"TRUNCATE TABLE {postgres_table_name};"
    column_defs = [f"{k} {v}" for k, v in schema_types.items()]
    create_table_sql = f"CREATE TABLE IF NOT EXISTS {postgres_table_name} ({', '.join(column_defs)});"
    copy_sql = f"COPY {postgres_table_name} FROM STDIN (FORMAT CSV, HEADER);"

    if mode == "append":
        # just append it to the table and move on
        sql_to_execute = copy_sql
    elif mode == "create":
        sql_to_execute = f"{make_schema_sql} {create_table_sql} {copy_sql}"
    elif mode == "truncate":
        sql_to_execute = f"{truncate_sql} {copy_sql}"
    elif mode == "unique":
        raise NotImplementedError("needs a better method of handling duplicate keys")
        # Build a temporary table, delete the entries to overwrite, add the new
        # table, then delete the temporary table.
        unique_id = uuid.uuid1().hex[:5]
        create_table = f"""
            create table {table_name}__{unique_id}
            (like {table_name} INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES);
        """
        sql_to_execute = f"""
            {create_table}
            COPY {table_name}__{unique_id} FROM STDIN (FORMAT CSV, HEADER);
            INSERT INTO {table_name}
            SELECT * FROM {table_name}__{unique_id}
            ON CONFLICT {",".join(primary_key)} DO UPDATE;
        """
    else:
        raise NotImplementedError(f"you gave the mode {mode}, which is not implemented")

    # Get a handle to the cursor so we can use copy_expert to submit
    # a user-provided COPY command. See
    # https://www.psycopg.org/docs/cursor.html#cursor.copy_expert
    pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
    with pg_hook.get_conn() as conn, conn.cursor() as cursor:
        # Stream CSV bytes from buffer to postgres.
        cursor.copy_expert(sql_to_execute, csv_stream)
