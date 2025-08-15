"""Delphi Postgres Hook."""

import io
import tempfile
from typing import Literal

import polars as pl
import psycopg2
from airflow.providers.postgres.hooks.postgres import PostgresHook

from dags.common.utils.data_loading import check_schema


class PostgresHookDelphi(PostgresHook):
    """Delphi Postgres Hook.

    Collects common Postgres operations for Delphi in a single class.

    Operations:
    - writing dataframes to Postgres (polars)
    - efficiently uploading CSV files to Postgres
    - getting dataframes from Postgres (polars and pandas) can be done with
      `self.get_df` (see:
      https://airflow.apache.org/docs/apache-airflow-providers-common-sql/stable/_api/airflow/providers/common/sql/hooks/sql/index.html#airflow.providers.common.sql.hooks.sql.DbApiHook.get_df)
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def write_polars_df_to_postgres(
        self,
        df: pl.DataFrame,
        postgres_table_name: str,
        schema_types: dict[str, str],
        mode: Literal["create", "append", "truncate"],
    ) -> None:
        """Save a Polars DataFrame to a PostgreSQL table.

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
                self.upload_streaming_csv_to_postgres(f, postgres_table_name, mode=mode, schema_types=schema_types)

    def upload_streaming_csv_to_postgres(
        self,
        csv_stream: io.BytesIO,
        postgres_table_name: str,
        mode: Literal["create", "append", "truncate"],
        schema_types: dict[str, str] | None = None,
    ) -> None:
        """Efficiently upload a CSV into a postgres database.

        One of the most critical parts of the pipeline is the data loading. In our
        previous system, this was the bottleneck. To avoid repeating the same issue,
        we've implemented this method, which is a more efficient way to load data into
        Postgres. It uses the COPY command, which is much faster than the default method
        of using INSERT INTO statements.

        Caveats:
        - Currently supports CSV files.
        - You must specify the schema, since otherwise it can be very easy to insert
        the wrong data in the wrong columns. The load table schema must match
        exactly, including column order. Note that this means it can't have a PRIMARY
        SERIAL KEY id column for instance (unless your file also has that column);
        you will need to get the data into a loading table first and then move it to
        something more permanent.
        - If you run into performance issues with memory, it is possible to stream
        the data directly from S3 to Postgres (since boto3 returns a StreamingBody
        object when getting an S3 object), however this removes the ability to
        validate the schema and only works with CSV files. So the current methods
        are prioritizing safety and broad file support. We can add methods for large
        datasets as we encounter them.

        References:
        - Recommendation for a similar approach from Pandas:
        https://pandas.pydata.org/docs/user_guide/io.html#insertion-method
        - A rough analysis of bulk load performance in Postgres:
        https://www.cybertec-postgresql.com/en/bulk-load-performance-in-postgresql/
        - S3ToSQLOperator's insert_rows method:
        https://github.com/apache/airflow/blob/8dd60798a762bd4676f4292ce97484c61cc20179/providers/common/sql/src/airflow/providers/common/sql/hooks/sql.py#L879

        Example:
        ```python
        with open("data.csv", "rb") as f:
            upload_streaming_csv_to_postgres(f, "my_table", "create", {"col1": "int", "col2": "str"})
        ```

        Parameters
        ----------
        csv_stream: io.BytesIO
            A stream of CSV bytes (e.g. from an open file, memory, or a network
            connection). It should be at the start of the file.
        postgres_table_name: str
            The specific table to upload to (including the schema). It must
            match the columns and types of the streamed csv. There are no guard
            rails for this in this function. If you need something safer, use
            the write_polars_df_to_postgres in combination with
            read_file_to_polars method (the latter of which has guard rails for
            the schema).
        mode: Literal["create", "append", "truncate"]
            If "truncate", the table will be emptied before the new data is
            uploaded. If "append", the new data will be appended to the table or
            error if there is no such table. "create" will create the table if
            it doesn't exist and append if it does.
        schema_types: dict[str, str] | None
            A dictionary of column names and Postgres types to use when creating
            the table. If None, the schema of the table is assumed to match the
            CSV. If not in "create" mode, does nothing.

        Returns
        -------
            None
        """
        # The common COPY command.
        copy_sql = f"COPY {postgres_table_name} FROM STDIN (FORMAT CSV, HEADER);"

        if mode == "append":
            # Just copy the data into the table.
            sql_to_execute = copy_sql
        elif mode == "create":
            # Extract the schema name from the table name, so we can create it.
            # Otherwise, error.
            if "." not in postgres_table_name:
                raise ValueError("postgres_table_name must include the schema name in create mode")
            schema_name = postgres_table_name.split(".")[0]
            # Create the schema if it doesn't exist.
            make_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema_name};"
            # We need the schema types to create the table.
            if schema_types is None:
                raise ValueError("schema_types must be provided in create mode")
            check_schema(schema_types)
            # Create the table.
            column_defs = [f"{k} {v}" for k, v in schema_types.items()]
            create_table_sql = f"CREATE TABLE IF NOT EXISTS {postgres_table_name} ({', '.join(column_defs)});"
            # Make full SQL to execute.
            sql_to_execute = f"{make_schema_sql} {create_table_sql} {copy_sql}"
        elif mode == "truncate":
            # Truncate the table.
            truncate_sql = f"TRUNCATE TABLE {postgres_table_name};"
            # Make full SQL to execute.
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
        with self.get_conn() as conn, conn.cursor() as cursor:
            try:
                # Stream CSV bytes from buffer to postgres.
                cursor.copy_expert(sql_to_execute, csv_stream)
            # See https://www.psycopg.org/docs/errors.html for more details on
            # the error codes.
            except psycopg2.errors.DataError as e:
                # TODO: Test this.
                # Write a special error message to the user.
                raise ValueError(
                    f"Error inserting into Postgres table. Check that schema_types matches the table schema (row order, data types): {e.pgerror}"
                )
            except Exception as e:
                # TODO: Test this.
                raise ValueError(f"Error inserting into Postgres table: {e}")
