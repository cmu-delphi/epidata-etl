from unittest import mock
import pytest

from dags.common.operators.socrata_s3_operator import SocrataToS3Operator


@pytest.mark.parametrize(
    "s3_key,content_type,expected_method,expected_data",
    [
        ("test-key_20220101.json.gz", "json", "list_of_dicts_to_s3_json", [{"id": 1, "name": "test"}]),
        ("test-key_20220101.csv.gz", "csv", "list_iterator_to_s3_csv_gz", [["id", "name"], [1, "test"]]),
    ],
)
def test_socrata_to_s3_operator(mock_context, content_type, s3_key, expected_method, expected_data):
    """Testing SocrataToS3Operator for both JSON and CSV output."""

    mock_s3_hook = mock.MagicMock()
    mock_socrata_hook = mock.MagicMock()

    # Return appropriate data format for each test case
    mock_socrata_hook.get_data.return_value = iter(expected_data)

    with (
        mock.patch("dags.common.operators.delphi_s3_transfer_operator.S3HookDelphi", return_value=mock_s3_hook),
        mock.patch("dags.common.operators.socrata_s3_operator.SocrataHook", return_value=mock_socrata_hook),
    ):
        operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test-dataset",
            s3_key=s3_key,
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
        )

        # Operator attributes
        assert operator.dataset_id == "test-dataset"
        assert operator.s3_key == s3_key
        assert operator.s3_bucket == "test-bucket"
        assert operator.aws_conn_id == "aws_default"

        # Execute
        operator.execute(mock_context)

        # Verify SocrataHook was called correctly
        mock_socrata_hook.get_data.assert_called_once_with(content_type=content_type)

        # Verify S3HookDelphi was called correctly
        call_args = getattr(mock_s3_hook, expected_method).call_args[0]
        assert call_args[1] == s3_key
        assert call_args[2] == "test-bucket"



def test_socrata_to_s3_operator_chunking(mock_context):
    """Testing SocrataToS3Operator.

    In case the file names are chunking, we need to hand those parameters through correctly
    """
    mock_s3_hook = mock.MagicMock()
    mock_socrata_hook = mock.MagicMock()
    mock_socrata_hook.get_chunk.return_value = iter([{"id": 1, "name": "test"}])

    with (
        mock.patch("dags.common.operators.delphi_s3_transfer_operator.S3HookDelphi", return_value=mock_s3_hook),
        mock.patch("dags.common.operators.socrata_s3_operator.SocrataHook", return_value=mock_socrata_hook),
    ):
        total_chunks = 15
        current_chunk = 1
        test_key_value = f"pipeline/20243812/pull_data_3827-74-48T28-85_chunk_{total_chunks}_{current_chunk}.csv.gz"
        test_chunk_size = 583_982
        operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test-dataset",
            s3_key=test_key_value,
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
            chunk_size = test_chunk_size
        )

        # Operator attributes
        assert operator.dataset_id == "test-dataset"
        assert operator.s3_key == test_key_value
        assert operator.s3_bucket == "test-bucket"
        assert operator.aws_conn_id == "aws_default"
        assert operator.chunk_size == test_chunk_size

        # Execute
        operator.execute(mock_context)

        # Verify SocrataHook was called correctly
        mock_socrata_hook.get_chunk.assert_called_once_with(
            offset= current_chunk * test_chunk_size,
            chunk_size = test_chunk_size,
            content_type = 'csv',
        )

        # Verify S3HookDelphi was called correctly
        call_args = mock_s3_hook.list_iterator_to_s3_csv_gz.call_args[0]
        assert call_args[1] == test_key_value
        assert call_args[2] == "test-bucket"
