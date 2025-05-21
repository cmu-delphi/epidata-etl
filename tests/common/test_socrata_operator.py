import json
from unittest import mock
from unittest.mock import MagicMock

import pandas as pd
import pytest
from dags.common.operators.socrata_operator import SocrataOperator

from ..conftest import SOCRATA_DATA_FILEPATH


class TestSocrataOperator:
    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch("dags.common.operators.socrata_operator.SocrataOperator.save_raw_data")
    @mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook._generate_insert_sql")
    @mock.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn"
    )  # TODO figure out a better way to mock this
    def test_socrata_operator(
        self,
        mock_get_conn,
        mock_generate_insert_sql,
        mock_save_raw_data,
        mock_get_data,
        mock_context,
        source_to_column_dicts,
        filepath,
    ):
        db_conn_id = "postgres_default"
        source = filepath.stem.split("_page")[0]
        column_dict = source_to_column_dicts[filepath.stem]["column_dict"]
        rename_dict = source_to_column_dicts[filepath.stem].get("rename_column_dict")
        chunk_size = 3
        with open(filepath) as f:
            test_data = json.load(f)
        mock_get_data.return_value = test_data
        mock_get_conn.return_value = MagicMock(db_conn_id=db_conn_id)
        mock_save_raw_data.side_effect = lambda data, execution_date_str: None

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            db_conn_id="postgres_default",
            aws_conn_id="aws_default",
            schema=source,
            table="pull_data",
            dataset_id="test",
            socrata_token="test",
            column_dict=column_dict,
            columns_to_rename=rename_dict,
            chunk_size=chunk_size,
        )

        socrata_operator.execute(mock_context)

        # TODO make assertion more explicit
        assert mock_get_data.call_count == 1
        assert mock_save_raw_data.call_count == 1
        # internal method for pg_hook.insert_rows
        remainder = 1 if len(test_data) % chunk_size else 0
        assert mock_generate_insert_sql.call_count == (len(test_data) // chunk_size) + remainder

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn"
    )  # TODO figure out a better way to mock this
    @mock.patch("dags.common.operators.socrata_operator.S3Hook")
    @mock.patch("dags.common.operators.socrata_operator.compress")
    @mock.patch("os.getenv")
    def test_save_raw_data(
        self,
        mock_getenv,
        mock_compress,
        mock_s3hook,
        mock_get_conn,
        mock_get_data,
        mock_context,
        source_to_column_dicts,
        filepath,
    ):
        db_conn_id = "postgres_default"
        source = filepath.stem.split("_page")[0]
        column_dict = source_to_column_dicts[filepath.stem]

        fake_uncompressed_data = [{"col1": "value1"}, {"col1": "value2"}]
        mock_get_data.return_value = fake_uncompressed_data
        mock_get_conn.return_value = MagicMock(db_conn_id=db_conn_id)
        mock_compress.return_value = b"compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = "test-bucket"

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            db_conn_id=db_conn_id,
            aws_conn_id="aws_default",
            schema=source,
            table="pull_data",
            dataset_id="test",
            socrata_token="test",
            column_dict=column_dict,
            chunk_size=3,
        )
        socrata_operator.save_raw_data(fake_uncompressed_data, "2025-01-01")

        s3_key = f"{source}/pull_data_2025-01-01.json.gz"
        mock_compress.assert_called_once_with(fake_uncompressed_data)

        mock_s3_instance.load_bytes.assert_called_once_with(
            mock_compress.return_value, s3_key, bucket_name="test-bucket", replace=True
        )

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn"
    )  # TODO figure out a better way to mock this
    @mock.patch("dags.common.operators.socrata_operator.S3Hook")
    @mock.patch("dags.common.operators.socrata_operator.compress")
    @mock.patch("os.getenv")
    def test_save_raw_data_bad_bucket_name(
        self,
        mock_getenv,
        mock_compress,
        mock_s3hook,
        mock_get_conn,
        mock_get_data,
        mock_context,
        source_to_column_dicts,
        filepath,
    ):
        db_conn_id = "postgres_default"
        source = filepath.stem.split("_page")[0]
        column_dict = source_to_column_dicts[filepath.stem]

        fake_uncompressed_data = [{"col1": "value1"}, {"col1": "value2"}]
        mock_get_data.return_value = fake_uncompressed_data
        mock_get_conn.return_value = MagicMock(db_conn_id=db_conn_id)
        mock_compress.return_value = b"compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = None

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            db_conn_id=db_conn_id,
            aws_conn_id="aws_default",
            schema=source,
            table="pull_data",
            dataset_id="test",
            socrata_token="test",
            column_dict=column_dict,
            chunk_size=3,
        )
        with pytest.raises(ValueError, match="AWS_S3_BUCKET environment variable is not set"):
            socrata_operator.save_raw_data(fake_uncompressed_data, "2025-01-01")