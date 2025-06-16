import json
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from airflow.models import Connection
from common.operators.socrata_s3_operator import SocrataToS3Operator

from ..conftest import SOCRATA_DATA_FILEPATH


class TestSocrataToS3Operator:
    @pytest.fixture(autouse=True)
    def setup(self, mock_socrata_conn, mock_s3_conn):
        """Setup mock connections for all tests"""
        pass

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @patch("common.utils.data_loading.S3Hook")
    def test_execute(
        self,
        mock_s3hook,
        mock_get_data,
        mock_context,
        filepath,
    ):
        source = filepath.stem.split("_page")[0]
        with open(filepath) as f:
            test_data = json.load(f)
        mock_get_data.return_value = test_data
        s3_key = f"{source}/pull_data_2025-01-01.json.gz"

        # Mock S3 operations
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance

        socrata_operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test",
            s3_key=s3_key,
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
        )
        socrata_operator.execute(mock_context)

        mock_get_data.assert_called_once()
        mock_s3_instance.load_bytes.assert_called_once()

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @patch("common.utils.data_loading.S3Hook")
    def test_execute_empty_data(
        self,
        mock_s3hook,
        mock_get_data,
        mock_context,
        filepath,
    ):
        mock_get_data.return_value = []
        s3_key = f"{filepath.stem.split('_page')[0]}/pull_data_2025-01-01.json.gz"

        # Mock S3 operations
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance

        socrata_operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test",
            s3_key=s3_key,
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
        )
        socrata_operator.execute(mock_context)

        mock_get_data.assert_called_once()
        # Verify no S3 upload happened for empty data
        mock_s3_instance.load_bytes.assert_not_called()