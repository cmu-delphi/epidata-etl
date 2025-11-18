
from unittest import mock
from unittest.mock import MagicMock

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.operators.http_to_s3_operator import HttpToS3Operator
from airflow.providers.http.hooks.http import HttpHook

csv_lines = [
        b"col1,col2,col3",
        b"val1,val2,val3",
        b"val4,val5,val6"
    ]
class TestHTTPToS3Operator:
    def test_http_to_s3_operator(
        self,
        mock_context,
    ):

        s3_key=f"pull_data_{'{{ ds_nodash }}'}.csv.gz"

        with (
            mock.patch.object(S3HookDelphi, "list_iterator_to_s3_csv_gz") as mock_s3_csv_gz,
            mock.patch.object(HttpHook, "run") as mock_http_hook_run,
        ):
            mock_response = MagicMock()
            mock_response.iter_lines.return_value = csv_lines
            mock_http_hook_run.return_value = mock_response

            pull_from_http = HttpToS3Operator(
                task_id=f"pull_from_api",
                aws_conn_id="aws_default",
                http_conn_id="gcp_conn_default",
                endpoint="/test/",
                response_type="csv",
                s3_bucket="test-bucket",
                s3_key=s3_key
            )
            pull_from_http.execute(mock_context)

            expected_data = [line.decode("utf-8").split(",") for line in csv_lines]
            assert pull_from_http.get_data_or_path(mock_context) == expected_data


