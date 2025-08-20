from unittest import mock

from dags.common.utils.data_loading import compress_json
from dags.common.operators.census_operator import CensusOperator

from tests.conftest import CONSTS

CENSUS_DATA_SAMPLE_ROOT = CONSTS.DATA_PATH_SAMPLE / "census"


def test_census_operator(mock_context):
    """Testing CensusOperator.

    Just tests the operator interface, the internals are tested in
    test_census_hook.py.
    """
    mock_s3_csv_gz = mock.MagicMock()
    mock_census_hook = mock.MagicMock()
    mock_census_hook.get_acs5_data.return_value = [{"id1": "id1", "id2": "id2"}]
    with (
        mock.patch("dags.common.operators.census_operator.S3Hook", return_value=mock_s3_csv_gz),
        mock.patch("dags.common.operators.census_operator.CensusHook", return_value=mock_census_hook),
    ):
        cen_op = CensusOperator(
            task_id=f"pull_from_census_api",
            aws_conn_id="aws_default",
            s3_key="test-key",
            s3_bucket="test-bucket",
            dataset_ids={"B01003_001E": "id1", "B01003_001M": "id2"},
            census_conn_id="census_default",
            geo_level=("state", "state"),
            geo_limit="*",
            year=2022,
        )

        # Operator attributes
        assert cen_op.aws_conn_id == "aws_default"
        assert cen_op.s3_key == "test-key"
        assert cen_op.s3_bucket == "test-bucket"
        assert cen_op.dataset_ids == {"B01003_001E": "id1", "B01003_001M": "id2"}
        assert cen_op.census_conn_id == "census_default"
        assert cen_op.geo_level == ("state", "state")
        assert cen_op.geo_limit == "*"
        assert cen_op.year == 2022

        # Execute
        cen_op.execute(mock_context)

        # Verify CensusHook was called correctly
        mock_census_hook.get_acs5_data.assert_called_once()
        call_args = mock_census_hook.get_acs5_data.call_args[0]
        assert call_args[0] == {"B01003_001E": "id1", "B01003_001M": "id2"}
        assert call_args[1] == ("state", "state")
        assert call_args[2] == 2022
        assert call_args[3] == "*"

        # Verify S3Hook was called correctly
        mock_s3_csv_gz.load_bytes.assert_called_once()
        call_args = mock_s3_csv_gz.load_bytes.call_args[0]
        call_kwargs = mock_s3_csv_gz.load_bytes.call_args[1]
        assert call_args[0] == compress_json([{"id1": "id1", "id2": "id2"}])
        assert call_args[1] == "test-key"
        assert call_kwargs["bucket_name"] == "test-bucket"
