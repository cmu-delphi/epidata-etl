"""Fast operator for copying a file from S3 to a Postgres table."""

from collections.abc import Sequence
from typing import Literal

from airflow.models import BaseOperator

from common.utils.data_loading import s3_to_postgres


class S3ToPostgresOperator(BaseOperator):
    """
    Airflow's S3ToSQLOperator is very general, but very slow. It doesn't know
    the format of your file in S3 and it doesn't know your database, so it
    relies on the lowest common denominator: parsing the file as Python
    dictionaries and using prepared INSERT INTO statements. Since we have some
    control over our S3 file format and our database is Postgres, we can use
    COPY from a CSV file, which is many times faster.

    Caveats:
    - Currently supports CSV, Parquet, JSON, and JSON.gzip files.
    - You must specify the schema, since otherwise it can be very easy to insert
    the wrong data in the wrong columns. The load table schema must match
    exactly, including column order. Note that this means can't have a PRIMARY
    SERIAL KEY id column for instance (unless your file also has that column);
    you will need to get the data into a loading table first and then move it to
    something more permanent.
    - If you run into performance issues with memory, it is possible to stream
    the data directly from S3 to Postgres (since boto3 returns a StreamingBody
    object when getting an S3 object), however this removes the ability to
    validate the schema and only works with CSV files. So the current methods
    are prioritizing safety and broad file support.

    References:
    - Recommendation for a similar approach from Pandas:
    https://pandas.pydata.org/docs/user_guide/io.html#insertion-method
    - Bulk load performance in Postgres:
    https://www.cybertec-postgresql.com/en/bulk-load-performance-in-postgresql/
    - S3ToSQLOperator's insert_rows method:
    https://github.com/apache/airflow/blob/8dd60798a762bd4676f4292ce97484c61cc20179/providers/common/sql/src/airflow/providers/common/sql/hooks/sql.py#L879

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
    """

    template_fields: Sequence[str] = ("s3_key", "postgres_table_name")

    def __init__(
        self,
        s3_key: str,
        s3_bucket: str,
        aws_conn_id: str,
        postgres_table_name: str,
        postgres_conn_id: str,
        schema_types: dict[str, str],
        mode: Literal["create", "append", "truncate"] = "truncate",
        *args,
        **kwargs,
    ):
        super(S3ToPostgresOperator, self).__init__(*args, **kwargs)
        self.s3_key = s3_key
        self.s3_bucket = s3_bucket
        self.aws_conn_id = aws_conn_id
        self.postgres_table_name = postgres_table_name
        self.postgres_conn_id = postgres_conn_id
        self.schema_types = schema_types
        self.mode = mode

    def execute(self, context):  # Airflow requires `context` # noqa: ARG002
        s3_to_postgres(
            s3_key=self.s3_key,
            s3_bucket=self.s3_bucket,
            aws_conn_id=self.aws_conn_id,
            postgres_table_name=self.postgres_table_name,
            postgres_conn_id=self.postgres_conn_id,
            schema_types=self.schema_types,
            mode=self.mode,
        )
