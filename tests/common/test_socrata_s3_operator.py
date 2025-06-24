import json
from unittest import mock
from unittest.mock import MagicMock, patch

import pytest
from airflow.models import Connection
from common.operators.socrata_s3_operator import SocrataToS3Operator
from common.utils.data_loading import compress_json, decompress_json

from ..conftest import SOCRATA_DATA_FILEPATH


class TestSocrataToS3Operator:
    @pytest.fixture(autouse=True)
    def setup(self, mock_socrata_conn, mock_s3_conn):
        """Setup mock connections for all tests"""
        # Fixtures are used to set up environment variables for connections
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
            source_data = json.load(f)
        mock_get_data.return_value = source_data
        s3_key = f"{source}/pull_data_2025-01-01.json.gz"

        # Mock S3 operations to capture uploaded data
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        uploaded_data = None
        
        def capture_upload(bytes_data, **kwargs):
            nonlocal uploaded_data
            uploaded_data = bytes_data
            
        mock_s3_instance.load_bytes.side_effect = capture_upload

        socrata_operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test",
            s3_key=s3_key,
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
        )
        socrata_operator.execute(mock_context)

        # Verify method calls
        mock_get_data.assert_called_once()
        mock_s3_instance.load_bytes.assert_called_once()
        
        # Verify data equivalence: decompress uploaded data and compare with source
        assert uploaded_data is not None, "No data was uploaded to S3"
        target_data = decompress_json(uploaded_data)
        assert target_data == source_data, "Uploaded data does not match source data"
        
        # Verify data integrity: ensure compression/decompression is reversible
        recompressed_data = compress_json(target_data)
        assert decompress_json(recompressed_data) == source_data, "Data compression/decompression is not reversible"
        
        # Verify S3 upload parameters
        call_args = mock_s3_instance.load_bytes.call_args
        assert call_args[1]['key'] == s3_key
        assert call_args[1]['bucket_name'] == 'test-bucket'
        assert call_args[1]['replace'] is True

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
        source_data = []
        mock_get_data.return_value = source_data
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

        # Verify method calls
        mock_get_data.assert_called_once()
        # Verify no S3 upload happened for empty data
        mock_s3_instance.load_bytes.assert_not_called()
        
        # Verify that empty source data correctly results in no upload
        assert len(source_data) == 0, "Source data should be empty for this test"