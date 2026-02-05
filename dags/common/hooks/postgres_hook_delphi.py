"""Delphi Postgres Hook."""

# This ensures lazy type annotations.
from __future__ import annotations

import gzip
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import structlog
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.helpers import render_template
from jinja2 import Template

from dags.common.utils.data_loading import check_schema

# These only exist for type checkers, allowing us to save memory at runtime.
if TYPE_CHECKING:
    from io import TextIOWrapper

    import polars as pl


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
        self.logger = structlog.get_logger("postgres_hook_delphi")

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
        check_schema(schema_types)
        with tempfile.NamedTemporaryFile(suffix=".csv") as temp_file:
            # Write the data to a temporary CSV file to save memory.
            df.write_csv(temp_file.name)
            with open(temp_file.name, "rt", encoding="utf-8") as f:
                self.write_csv_text_to_postgres(f, postgres_table_name, mode=mode, schema_types=schema_types)

    def write_csv_file_to_postgres(
        self,
        csv_filepath: str,
        postgres_table_name: str,
        mode: Literal["create", "append", "truncate"],
    ) -> None:
        """Write a CSV file to a PostgreSQL table."""
        self.logger.info(
            "Writing CSV file to Postgres: ",
            csv_filepath=csv_filepath,
            postgres_table_name=postgres_table_name,
            mode=mode,
        )
        if csv_filepath.endswith(".csv.gz"):
            with gzip.open(csv_filepath, "rt", encoding="utf-8") as f:
                self.write_csv_text_to_postgres2(f, postgres_table_name, mode=mode)
        else:
            with open(csv_filepath, "rt", encoding="utf-8") as f:
                self.write_csv_text_to_postgres2(f, postgres_table_name, mode=mode)

    def write_csv_text_to_postgres(
        self,
        csv_reader: TextIOWrapper,
        postgres_table_name: str,
        mode: Literal["create", "append", "truncate"],
        schema_types: dict[str, str] | None,
    ) -> None:
        """Efficiently upload a CSV into a postgres database.

        One of the most critical parts of the pipeline is the data loading. In our
        previous system, this was the bottleneck. To avoid repeating the same issue,
        we've implemented this method, which is a more efficient way to load data into
        Postgres. It uses the COPY command, which is much faster than the default method
        of using INSERT INTO statements.

        Caveats:
        - This method is deprecated. Use write_csv_file_to_postgres instead.
        - Currently supports CSV files.
        - You must specify the schema, since otherwise it can be very easy to insert
        the wrong data in the wrong columns. The load table schema must match
        exactly, including column order. Note that this means it can't have a PRIMARY
        SERIAL KEY id column for instance (unless your file also has that column);
        you will need to get the data into a loading table first and then move it to
        something more permanent.

        References:
        - Recommendation for a similar approach from Pandas:
        https://pandas.pydata.org/docs/user_guide/io.html#insertion-method
        - A rough analysis of bulk load performance in Postgres:
        https://www.cybertec-postgresql.com/en/bulk-load-performance-in-postgresql/
        - S3ToSQLOperator's insert_rows method:
        https://github.com/apache/airflow/blob/8dd60798a762bd4676f4292ce97484c61cc20179/providers/common/sql/src/airflow/providers/common/sql/hooks/sql.py#L879

        Parameters
        ----------
        csv_reader: TextIOWrapper
            A CSV file-like object (e.g. from an open file, memory, or a network
            connection). It should be at the start of the file. Assumes the CSV
            has a header.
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
        schema_types: dict[str, str]
            A dictionary of column names and Postgres types to use when creating
            the table. If not in "create" mode, does nothing.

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
            # Check that the table name includes the schema name.
            if "." not in postgres_table_name:
                raise ValueError("postgres_table_name must include the schema name in create mode")
            if schema_types is None:
                raise ValueError("schema_types must be specified to create the table.")
            # Create the table.
            column_defs = [f"{k} {v}" for k, v in schema_types.items()]
            create_table_sql = f"CREATE TABLE IF NOT EXISTS {postgres_table_name} ({', '.join(column_defs)});"
            # Make full SQL to execute.
            sql_to_execute = f"{create_table_sql} {copy_sql}"
        elif mode == "truncate":
            # Truncate the table.
            truncate_sql = f"TRUNCATE TABLE {postgres_table_name};"
            # Make full SQL to execute.
            sql_to_execute = f"{truncate_sql} {copy_sql}"
        else:
            raise NotImplementedError(f"you gave the mode {mode}, which is not implemented")

        # Get a handle to the cursor so we can use copy_expert to submit
        # a user-provided COPY command. See
        # https://www.psycopg.org/docs/cursor.html#cursor.copy_expert
        conn = self.get_conn()
        cursor = conn.cursor()
        try:
            # Stream CSV bytes from buffer to postgres.
            cursor.copy_expert(sql_to_execute, csv_reader)
            conn.commit()
        except Exception as e:
            raise ValueError(f"Error inserting into Postgres table: {e}")
        finally:
            cursor.close()
            conn.close()

    def write_csv_text_to_postgres2(
        self,
        csv_reader: TextIOWrapper,
        postgres_table_name: str,
        mode: Literal["create", "append", "truncate"],
    ) -> None:
        """Efficiently upload a CSV into a postgres database.

        Parameters
        ----------
        csv_reader: TextIOWrapper
            An object that supports `read` (e.g. from an open file, memory, or a
            network connection). Assumes the CSV has a header.
        postgres_table_name: str
            The table to upload to (e.g. "schema.table").
        mode: Literal["create", "append", "truncate"]
            If "truncate", the table will be emptied before the new data is
            uploaded. If "append", the new data will be appended to the table or
            error if there is no such table. If "create", will create the table
            if it doesn't exist (all types will be text) and fall back to append
            if it does.

        Returns
        -------
            None
        """
        # Get the header from the CSV reader.
        header = csv_reader.readline().split(",")
        csv_reader.seek(0)
        # The common COPY command, using the header from the CSV. If the CSV has
        # a different column order, from the table, this will correct for it.
        copy_sql = f"COPY {postgres_table_name} ({','.join(header)}) FROM STDIN (FORMAT CSV, HEADER);"

        if mode == "append":
            # Just copy the data into the table.
            sql_to_execute = copy_sql
        elif mode == "create":
            # Check that the table name includes the schema name.
            if "." not in postgres_table_name:
                raise ValueError("postgres_table_name must include the schema name in create mode")
            # Create the table.
            column_defs = [f"{k} TEXT" for k in header]
            drop_table_sql = f"DROP TABLE IF EXISTS {postgres_table_name};"
            create_table_sql = f"CREATE TABLE {postgres_table_name} ({', '.join(column_defs)});"
            # Make full SQL to execute.
            sql_to_execute = f"{drop_table_sql}\n {create_table_sql}\n {copy_sql}"
        elif mode == "truncate":
            # Truncate the table.
            truncate_sql = f"TRUNCATE TABLE {postgres_table_name};"
            # Make full SQL to execute.
            sql_to_execute = f"{truncate_sql} {copy_sql}"
        else:
            raise NotImplementedError(f"Postgres upload mode {mode} is not implemented")

        # Use copy_expert to submit a user-provided COPY command. See
        # https://www.psycopg.org/docs/cursor.html#cursor.copy_expert
        conn = self.get_conn()
        cursor = conn.cursor()
        try:
            # Stream CSV bytes from buffer to postgres.
            self.logger.info(sql_to_execute)
            cursor.copy_expert(sql_to_execute, csv_reader)
            conn.commit()
        except Exception as e:
            raise ValueError(f"Error inserting into Postgres table: {e}")
        finally:
            cursor.close()
            conn.close()

    def run_template(self, sql: str | Path, params: dict, context: dict, *args, **kwargs):
        """Render a template and run the resulting SQL.

        A simple extension to the base DBHook run that finds the relevant text
        in the template searchpath. It does *not* render anything defined
        outside of params, so you will have to pass e.g. ds_nodash in through
        that.
        """
        if isinstance(sql, Path):
            sql = sql.read_text()

        jinja_template = Template(sql)
        context_plus = context.copy()
        # Make sure the parameters are also rendered with the context.
        rendered_params = {key: context["ti"].task.render_template(value, context) for key, value in params.items()}
        context_plus["params"] = rendered_params
        self.logger.info("Context and rendered params: ", context_plus)
        sql = render_template(
            jinja_template,
            context_plus,
            native=True,
        )
        self.run(sql, *args, **kwargs)
