"""Fast operator for copying a file from S3 to a Postgres table."""

import os
from collections.abc import Collection
from inspect import getfullargspec
from typing import Any, Literal

from airflow.sdk import BaseOperator

from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi


class S3ToPostgresOperator(BaseOperator):
    """
    Airflow's S3ToSQLOperator is very general, but very slow. It doesn't know
    the format of your file in S3 and it doesn't know your database, so it
    relies on the lowest common denominator: parsing the file as Python
    dictionaries and using prepared INSERT INTO statements. Since we have some
    control over our S3 file format and our database is Postgres, we can use
    COPY from a CSV file, which is many times faster. See the docstring on
    PostgresHookDelphi.write_csv_text_to_postgres for more details.

    Parameters
    ----------
    s3_key: str
        The key of the file in S3. Assumes the bucket is specified in the Airflow
        connection.
    aws_conn_id: str
        The Airflow connection ID for the S3 bucket.
    postgres_table_name: str
        The name of the table in Postgres to copy the data to. Should likely be
        in the format "schema.table".
    postgres_conn_id: str
        The Airflow connection ID for the Postgres database.
    s3_bucket: str | None
        The name of the S3 bucket. If not provided, the bucket will be inferred
        from the Airflow connection.
    schema_types: dict[str, str]
        A dictionary of column names and Postgres types. The types must be valid
        Postgres types. Will be used to create a Postgres table if mode is "create".
        Regardless of mode, the schema will be used to enforce the types and order
        of columns on the file being loaded.
    mode: Literal["create", "append", "truncate"]
        Whether to create the table before loading the data, truncate it, or
        append to it. Note of warning: if using truncate and you have multiple
        Airflow workers running load operations, make sure they're not writing
        to the same table.
    """

    template_fields: Collection[str] = ("s3_key", "postgres_table_name")

    def __init__(
        self,
        s3_key: str,
        aws_conn_id: str,
        postgres_table_name: str,
        postgres_conn_id: str,
        schema_types: dict[str, str] | None,
        mode: Literal["create", "append", "truncate"],
        s3_bucket: str | None = None,
        truncate_ragged_lines: bool = False,
        date_formats: dict[str, str | list[str]] | None = None,
        datetime_formats: dict[str, str | list[str]] | None = None,
        date_kwargs: dict[str, Any] | None = None,
        datetime_kwargs: dict[str, Any] | None = None,
        *args,
        **kwargs,
    ):
        super(S3ToPostgresOperator, self).__init__(*args, **kwargs)
        from dags.common.hooks.s3_hook_delphi import S3HookDelphi

        # narrow args to just the relevant ones and pass along
        s3_argspec = getfullargspec(S3HookDelphi)[1]
        s3_kwargs = {item: kwargs[item] for item in kwargs if item in s3_argspec}
        self.s3_hook_delphi = S3HookDelphi(aws_conn_id=aws_conn_id, **s3_kwargs)
        # narrow args to just the relevant ones and pass along
        pg_argspec = getfullargspec(PostgresHookDelphi)[1]
        s3_kwargs = {item: kwargs[item] for item in kwargs if item in pg_argspec}
        self.pg_hook_delphi = PostgresHookDelphi(postgres_conn_id=postgres_conn_id, **kwargs)
        self.s3_key = s3_key
        self.aws_conn_id = aws_conn_id
        self.postgres_table_name = postgres_table_name
        self.postgres_conn_id = postgres_conn_id
        self.schema_types = schema_types
        self.table_mode = mode
        self.s3_bucket = s3_bucket
        self.date_formats = date_formats
        self.datetime_formats = datetime_formats
        self.date_kwargs = date_kwargs
        self.datetime_kwargs = datetime_kwargs
        self.truncate_ragged_lines = truncate_ragged_lines

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        if self.schema_types is None:
            tmp_file = self.s3_hook_delphi.download_file(
                self.s3_key,
                self.s3_bucket,
                preserve_file_name=True,
            )
            self.pg_hook_delphi.write_csv_file_to_postgres(tmp_file, self.postgres_table_name, self.table_mode)
            os.remove(tmp_file)
        else:
            df = self.s3_hook_delphi.read_file_to_polars(
                key=self.s3_key,
                bucket=self.s3_bucket,
                schema_types=self.schema_types,
                date_formats=self.date_formats,
                datetime_formats=self.datetime_formats,
                date_kwargs=self.date_kwargs,
                datetime_kwargs=self.datetime_kwargs,
                truncate_ragged_lines=self.truncate_ragged_lines,
            )
            self.pg_hook_delphi.write_polars_df_to_postgres(
                df, self.postgres_table_name, self.schema_types, self.table_mode
            )
