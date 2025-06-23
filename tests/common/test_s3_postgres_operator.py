"""Tests for the S3ToPostgresOperator.

Core functionality is tested in test_data_loading.py, so this just tests that
the Operator is calling the function correctly.
"""

from unittest import mock

from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator


class TestS3ToPostgresOperator:
    def test_S3ToPostgresOperator(self):
        sample_schema_types = {"id": "Int32", "name": "string", "score": "float64", "is_active": "bool", "created_at": "datetime64[ns]"}
        with mock.patch("dags.common.operators.s3_postgres_operator.s3_to_postgres") as mock_s3_to_postgres:
            operator = S3ToPostgresOperator(
                task_id="test_s3_to_postgres_operator",
                s3_key="test/data.csv",
                s3_bucket="test-bucket",
                aws_conn_id="test_conn",
                postgres_table_name="test_table",
                schema_types=sample_schema_types,
                postgres_conn_id="test_conn",
            )
            operator.execute(None)
            mock_s3_to_postgres.assert_called_once()
            mock_s3_to_postgres.assert_called_with(
                s3_key="test/data.csv",
                s3_bucket="test-bucket",
                aws_conn_id="test_conn",
                postgres_table_name="test_table",
                postgres_conn_id="test_conn",
                schema_types=sample_schema_types,
                mode="truncate",
            )
