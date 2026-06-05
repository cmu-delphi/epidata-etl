"""Fast operator for copying a file from S3 to a Postgres table."""

from collections.abc import Collection
from typing import Literal

from airflow.sdk import BaseOperator

from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi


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
    aws_conn_id: str
        The Airflow connection ID for the S3 bucket.
    postgres_conn_id: str
        The Airflow connection ID for the Postgres database.
    s3_bucket: str | None
        The name of the S3 bucket. If not provided, the bucket will be inferred
        from the Airflow connection.
    s3_key: str
        The key of the file in S3. Assumes the bucket is specified in the Airflow
        connection.
    postgres_table_name: str
        The name of the table in Postgres to copy the data to. Should likely be
        in the format "schema.table".
    schema_types: dict[str, str] | None = None,
        A dictionary of column names and Postgres types to use when creating
        the table.
    mode: Literal["create", "append", "drop-create"] = "create"
        If "create", the table will be created before insertion (and will error
        if the table already exists). If "append", we will just append to a
        table (will error if the table doesn't exist). If "drop-create", the
        table will be dropped before creation.
    """

    template_fields: Collection[str] = ("s3_key", "postgres_table_name", "table_mode", "schema_types")

    def __init__(
        self,
        aws_conn_id: str,
        postgres_conn_id: str,
        s3_bucket: str,
        s3_key: str,
        postgres_table_name: str,
        schema_types: dict[str, str] | None,
        mode: Literal["create", "append", "drop-create"],
        *args,
        **kwargs,
    ):
        super(S3ToPostgresOperator, self).__init__(*args, **kwargs)

        self.aws_conn_id = aws_conn_id
        self.postgres_conn_id = postgres_conn_id
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.postgres_table_name = postgres_table_name
        self.schema_types = schema_types
        self.table_mode = mode

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        pg_hook_delphi = PostgresHookDelphi(postgres_conn_id=self.postgres_conn_id)
        pg_hook_delphi.write_s3_file_to_postgres(
            aws_conn_id=self.aws_conn_id,
            s3_bucket=self.s3_bucket,
            s3_key=self.s3_key,
            postgres_table_name=self.postgres_table_name,
            schema_types=self.schema_types,
            mode=self.table_mode,
        )
