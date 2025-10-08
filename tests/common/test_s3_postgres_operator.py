"""Tests for the S3ToPostgresOperator.

Core functionality is tested in test_data_loading.py, so this just tests that
the Operator is calling the function correctly.
"""

from unittest import mock

import pytest

from dags.common.operators.s3_postgres_operator import S3ToPostgresOperator


@pytest.mark.parametrize("ragged", [False, True])
def test_S3ToPostgresOperator(mock_context, sample_schema_types, ragged):
    """Testing S3ToPostgresOperator.

    Just tests the operator interface, the internals are tested in
    test_data_loading.py.
    """
    with mock.patch("dags.common.operators.s3_postgres_operator.S3HookDelphi") as mock_s3_hook_delphi, \
            mock.patch("dags.common.operators.s3_postgres_operator.PostgresHookDelphi") as mock_pg_hook_delphi:
        operator = S3ToPostgresOperator(
            task_id="test_s3_to_postgres_operator",
            s3_key="test/data.csv",
            aws_conn_id="aws_default",
            postgres_table_name="test_schema.test_table",
            schema_types=sample_schema_types,
            mode="truncate",
            postgres_conn_id="postgres_default",
            truncate_ragged_lines=ragged
        )
        operator.execute(mock_context)
        mock_s3_hook_delphi.assert_called_once()
        mock_s3_hook_delphi.assert_called_with(aws_conn_id="aws_default")
        mock_s3_hook_delphi.return_value.read_file_to_polars.assert_called_once_with(
            key="test/data.csv",
            bucket=None,
            schema_types=sample_schema_types,
            date_formats=None,
            datetime_formats=None,
            date_kwargs=None,
            datetime_kwargs=None,
            truncate_ragged_lines=ragged
        )
        mock_pg_hook_delphi.assert_called_once()
        mock_pg_hook_delphi.assert_called_with(postgres_conn_id="postgres_default", default_args= {}, task_id = "test_s3_to_postgres_operator")
        mock_pg_hook_delphi.return_value.write_polars_df_to_postgres.assert_called_once_with(
            mock_s3_hook_delphi.return_value.read_file_to_polars.return_value,
            "test_schema.test_table",
            sample_schema_types,
            "truncate",
        )
