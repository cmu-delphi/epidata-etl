"""S3 Hook for Delphi."""

import gzip
import json
from typing import Any

import polars as pl
from airflow.models.connection import Connection
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from dags.common.utils.data_loading import compress_json, sql_to_polars_schema


class S3HookDelphi(S3Hook):
    """S3 Hook for Delphi.

    Adds convenience methods using the S3Hook class.
    """

    def _get_aws_conn(self) -> Connection:
        """Get the AWS connection."""
        conn = self.get_connection(self.aws_conn_id) if self.aws_conn_id else None
        if conn is None:
            raise ValueError("AWS connection not found in Airflow. Please check your Airflow connection settings.")
        return conn

    def read_file_to_polars(
        self,
        key: str,
        bucket: str | None = None,
        schema_types: dict[str, str] | None = None,
        date_formats: dict[str, str | list[str]] | None = None,
        datetime_formats: dict[str, str | list[str]] | None = None,
        date_kwargs: dict[str, Any] | None = None,
        datetime_kwargs: dict[str, Any] | None = None,
    ) -> pl.DataFrame:
        """Read a file from S3 and return it as a Polars DataFrame.

        Parameters
        ----------
        key: str
            The key of the file in S3. Assumes the bucket is specified in the Airflow
            connection.
        bucket: str | None
            The name of the S3 bucket. If not provided, the bucket will be inferred
            from the Airflow connection.
        schema_types: dict[str, str] | None
            The schema of the file. If provided, the data will be cast to the schema
            and the order of columns will be enforced.
        date_formats: dict[str,str | list[str]] | None
            A dictionary of format_str: column_name(s) used to interpret S3 file
            columns into date types. A simple example: `{"%Y/%m/%d":
            "time_value"}`, or `{"%Y/%m/%d": ["time_value", "version"]}`.
            This can also be used to process datetime strings into dates (e.g.
            `"2020-01-01T00:00:00.000"` if you include `exact=False` in
            `"date_kwargs"`. Note that this is marginally slower.
        datetime_formats: dict[str,str | list[str]] | None
            A dictionary similar to `date_formats`, but handles parsing S3 file
            datetimes instead. Since datetime parsing is more complex, there are
            extra kwargs that will pass through this function.
        date_kwargs: dict[str, Any] | None
            Any extra arguments are passed on to Polar's `to_date`.
        datetime_kwargs: dict[str, Any] | None
            Any extra arguments are passed on to Polar's `to_datetime`.

        Returns
        -------
        pl.DataFrame
            The Polars DataFrame.
        """
        # If None, set to empty dicts.
        date_formats = date_formats or {}
        datetime_formats = datetime_formats or {}
        date_kwargs = date_kwargs or {}
        datetime_kwargs = datetime_kwargs or {}

        # Get AWS credentials and config from Airflow connection.
        conn = self._get_aws_conn()

        bucket = bucket or conn.extra_dejson.get("bucket_name")
        if bucket is None:
            raise ValueError("Bucket name not found in Airflow connection")

        # Read the file into a Polars DataFrame, without attempting to infer the
        # schema (keeping everything as strings). This is necessary so we can
        # manually control date and datetime parsing, along with schema
        # enforcement, later.
        if key.endswith(".csv") or key.endswith(".csv.gz"):
            # Polars CSV reader uses s3fs, which expects credentials in a specific format.
            storage_options = {
                "key": conn.login,
                "secret": conn.password,
                "client_kwargs": {"endpoint_url": conn.extra_dejson["endpoint_url"]},
            }
            # Enforce no schema inference.
            df = pl.read_csv(f"s3://{bucket}/{key}", storage_options=storage_options, infer_schema=False)
        elif key.endswith(".parquet"):
            # Polars Parquet reader uses a different reader, with a different format.
            storage_options = {
                "aws_access_key_id": conn.login,
                "aws_secret_access_key": conn.password,
                "aws_endpoint_url": conn.extra_dejson["endpoint_url"],
            }
            # Parquet self-describes its schema, so we don't need to specify it.
            df = pl.read_parquet(f"s3://{bucket}/{key}", storage_options=storage_options)
        elif key.endswith(".json.gz"):
            with gzip.open(self.get_key(key, bucket).get()["Body"], "rb") as byte_stream:
                if not schema_types:
                    raise ValueError("schema_types are required for JSON files")
                df = pl.read_json(byte_stream, schema={key: pl.Utf8 for key in schema_types.keys()})
        elif key.endswith(".json"):
            with self.get_key(key, bucket).get()["Body"] as byte_stream:
                if not schema_types:
                    raise ValueError("schema_types are required for JSON files")
                df = pl.read_json(byte_stream, schema={key: pl.Utf8 for key in schema_types.keys()})
        else:
            raise ValueError(f"Unsupported file type: {key}")

        self.logger().info(f"Successfully loaded data to Polars from S3: {key} in bucket {bucket}")

        # Convert the columns listed to the specified date format.
        # PS. Dates are the devil.
        for format_key, columns in date_formats.items():
            df = df.with_columns(pl.col(columns).str.to_date(format_key, **date_kwargs))

        # Convert the columns listed to the specified datetime format.
        for format_key, columns in datetime_formats.items():
            df = df.with_columns(pl.col(columns).str.to_datetime(format_key, **datetime_kwargs))

        # Enforce the schema and order of columns.
        if schema_types:
            df = df.cast(sql_to_polars_schema(schema_types)).select(schema_types.keys())
            self.logger().info(f"Successfully casted data to schema: {schema_types}")

        return df

    def s3_json_to_list_of_dicts(self, key: str, bucket: str | None = None) -> list[dict[str, Any]]:
        """Load a compressed JSON file from S3 and return it as a list of dictionaries.

        Parameters
        ----------
        key: str
            S3 key to load the data from
        bucket: str | None
            S3 bucket to load the data from. If not provided, the bucket will be inferred
            from the Airflow connection.

        Returns
        -------
        list[dict[str, Any]]
            List of dictionaries (each dict is a row, each key - value pair is column name - value)
        """
        conn = self.get_connection(self.aws_conn_id)
        extras = json.loads(conn.extra)
        bucket = bucket or extras.get("bucket_name")
        if bucket is None:
            raise ValueError("Bucket name not found in Airflow connection")

        decompressed_data = gzip.decompress(self.get_key(key, bucket).get()["Body"].read())
        self.logger().info(f"Successfully loaded data from S3: {key} in bucket {bucket}")
        return json.loads(decompressed_data)

    def list_of_dicts_to_s3_json(self, data: list[dict[str, Any]], key: str, bucket: str | None = None) -> None:
        """Save a list of dictionaries to S3 as a compressed JSON file.

        Parameters
        ----------
        data: list[dict[str, Any]]
            List of dictionaries (each dict is a row, each key - value pair is column name - value)
        s3_key: str
            S3 key to save the data to
        bucket: str | None
            S3 bucket to save the data to. If not provided, the bucket will be inferred
            from the Airflow connection.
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
        conn = self.get_connection(self.aws_conn_id)
        extras = json.loads(conn.extra)
        bucket = bucket or extras.get("bucket_name")
        if bucket is None:
            raise ValueError("Bucket name not found in Airflow connection")

        self.load_bytes(bytes_data=compressed_bytes_data, key=key, bucket_name=bucket, replace=True)
        self.logger().info(f"Successfully saved data to S3: {key} in bucket {bucket}")
