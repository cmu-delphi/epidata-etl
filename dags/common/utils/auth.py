"""Get credentials for various services."""

import json

from airflow.models.connection import Connection


def get_aws_creds_for_polars(aws_conn_id: str) -> dict[str, str]:
    """Get AWS credentials for Polars.

    Polars doesn't automatically use the AWS credentials from the Airflow
    connection, so we need to get them and pass them to Polars via
    `storage_options`.

    Parameters
    ----------
    aws_conn_id: str
        The Airflow connection ID for the S3 bucket.

    Returns
    -------
        A dictionary of AWS credentials for Polars.
    """
    conn = Connection.get_connection_from_secrets(aws_conn_id)
    extras = json.loads(conn.extra)
    return {
        "aws_endpoint_url": extras["endpoint_url"],
        "aws_access_key_id": conn.login,
        "aws_secret_access_key": conn.password,
    }
