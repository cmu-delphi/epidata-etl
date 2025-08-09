import json
from unittest.mock import MagicMock, patch

import pytest
from dags.common.operators.socrata_s3_operator import SocrataToS3Operator
from dags.common.utils.data_loading import compress_json, decompress_json

from tests.conftest import SOCRATA_DATA_FILEPATH


class TestSocrataToS3Operator:
    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @patch("dags.common.operators.socrata_s3_operator.SocrataHook.get_data")
    @patch("dags.common.operators.socrata_s3_operator.S3HookDelphi")
    def test_execute(self, mock_s3hook, mock_get_data, mock_context, filepath):
        source = filepath.stem.split("_page")[0]
        with open(filepath) as f:
            source_data = json.load(f)
        mock_get_data.return_value = source_data
        s3_key = f"{source}/pull_data_20250101.json.gz"

        # Mock S3 operations to capture uploaded data
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        uploaded_data = None

        def capture_upload(data, key, bucket):
            nonlocal uploaded_data
            uploaded_data = compress_json(data)  # Simulate what list_of_dicts_to_s3_json does

        mock_s3_instance.list_of_dicts_to_s3_json.side_effect = capture_upload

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
        mock_s3_instance.list_of_dicts_to_s3_json.assert_called_once()

        # Verify data equivalence: decompress uploaded data and compare with source
        assert uploaded_data is not None, "No data was uploaded to S3"
        target_data = decompress_json(uploaded_data)
        assert target_data == source_data, "Uploaded data does not match source data"

        # Verify data integrity: ensure compression/decompression is reversible
        recompressed_data = compress_json(target_data)
        assert decompress_json(recompressed_data) == source_data, "Data compression/decompression is not reversible"

        # Verify S3 upload parameters
        call_args = mock_s3_instance.list_of_dicts_to_s3_json.call_args
        assert call_args[0][0] == source_data  # data parameter
        assert call_args[0][1] == s3_key  # key parameter
        assert call_args[0][2] == 'test-bucket'  # bucket parameter

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @patch("dags.common.operators.socrata_s3_operator.SocrataHook.get_data")
    @patch("dags.common.operators.socrata_s3_operator.S3HookDelphi")
    def test_execute_empty_data(
        self,
        mock_s3hook,
        mock_get_data,
        mock_context,
        filepath,
    ):
        source_data = []
        mock_get_data.return_value = source_data
        s3_key = f"{filepath.stem.split('_page')[0]}/pull_data_20250101.json.gz"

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
        mock_s3_instance.list_of_dicts_to_s3_json.assert_not_called()

        # Verify that empty source data correctly results in no upload
        assert len(source_data) == 0, "Source data should be empty for this test"
