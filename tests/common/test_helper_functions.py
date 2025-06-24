from datetime import datetime
from unittest import mock

import pytest
from airflow.models import DagRun
from dags.common.utils.helper_functions import determine_pull_source

SAMPLE_HEAD_OBJECT = {
    "AcceptRanges": "bytes",
    "ContentLength": "3191",
    "ContentType": "application/vnd.apache.parquet",
    "ETag": '"6805f2cfc46c0f04559748bb039d69ae"',
    "LastModified": datetime(2016, 12, 15),
}

@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@pytest.mark.parametrize("response", [SAMPLE_HEAD_OBJECT, dict()])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.head_object")
def test_determine_pull_source_with_file(mock_head_object, mock_context, run_type, response):
    mock_head_object.return_value = response
    mock_context["dag_run"] = DagRun(run_type=run_type)

    source = "source"
    key_prefix = f"{source}/pull_data"
    bucket = "bucket"
    task_id = determine_pull_source(source, key_prefix, bucket, **mock_context)

    # if file exists should default to task id to pull from file
    if response:
        assert task_id == f"pull_{source}_from_file"
    else:
        assert task_id is None if run_type == "backfill" else f"pull_{source}_from_api"

    mock_head_object.assert_called_once_with(
        key=f"{key_prefix}_{mock_context['ds_nodash']}.json.gz", bucket_name=bucket
    )


@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.head_object")
def test_determine_pull_source_failed(mock_s3_conn, mock_context, run_type):
    with pytest.raises(Exception):
        mock_s3_conn.head_object.return_value = {}

        mock_context["dag_run"] = DagRun(run_type=run_type)

        source = "source"
        key_prefix = f"{source}/pull_data"
        bucket = "bucket"
        task_id = determine_pull_source(source, key_prefix, bucket, **mock_context)

        assert task_id is None if run_type == "backfill" else f"pull_{source}_from_api"

        assert mock_s3_conn.head_object.assert_called_with(
            key=f"{key_prefix}_{mock_context['ds_nodash']}.parquet", bucket_name=bucket
        )
