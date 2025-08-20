from unittest import mock

from dags.common.operators.socrata_s3_operator import SocrataToS3Operator


def test_socrata_to_s3_operator(mock_context):
    """Testing SocrataToS3Operator.

    Just tests the operator interface, the internals are tested in
    test_socrata_hook.py.
    """
    mock_s3_hook = mock.MagicMock()
    mock_socrata_hook = mock.MagicMock()
    mock_socrata_hook.get_data.return_value = iter([{"id": 1, "name": "test"}])

    with (
        mock.patch("dags.common.operators.socrata_s3_operator.S3HookDelphi", return_value=mock_s3_hook),
        mock.patch("dags.common.operators.socrata_s3_operator.SocrataHook", return_value=mock_socrata_hook),
    ):
        operator = SocrataToS3Operator(
            task_id="pull_from_api",
            dataset_id="test-dataset",
            s3_key="test-key_20220101.json.gz",
            s3_bucket="test-bucket",
            aws_conn_id="aws_default",
        )

        # Operator attributes
        assert operator.dataset_id == "test-dataset"
        assert operator.s3_key == "test-key_20220101.json.gz"
        assert operator.s3_bucket == "test-bucket"
        assert operator.aws_conn_id == "aws_default"

        # Execute
        operator.execute(mock_context)

        # Verify SocrataHook was called correctly
        mock_socrata_hook.get_data.assert_called_once_with(content_type="json")

        # Verify S3HookDelphi was called correctly
        call_args = mock_s3_hook.list_of_dicts_to_s3_json.call_args[0]
        assert call_args[1] == "test-key_20220101.json.gz"
        assert call_args[2] == "test-bucket"
