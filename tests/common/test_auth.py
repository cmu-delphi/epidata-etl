from unittest import mock

from airflow.models import Connection

from dags.common.utils.auth import get_aws_creds_for_polars


def test_get_aws_creds_for_polars():
    mock_conn = Connection(
        conn_id="test_conn",
        conn_type="aws",
        login="test_key",
        password="test_secret",
        extra='{"endpoint_url": "http://localhost:9000", "region_name": "us-east-1"}',
    )
    with mock.patch("airflow.models.connection.Connection.get_connection_from_secrets", return_value=mock_conn):
        creds = get_aws_creds_for_polars("test_conn")
        assert creds == {"aws_endpoint_url": "http://localhost:9000", "aws_access_key_id": "test_key", "aws_secret_access_key": "test_secret"}