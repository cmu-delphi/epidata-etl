import json
import time
from unittest import mock
from unittest.mock import patch

import pendulum
import pytest
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
import psycopg2

from dags.common.utils.constants import TIMESTAMP_FORMAT, TIMESTAMP_REGEX
from dags.common.utils.helper_functions import determine_pull_source, check_updates_socrata, get_dag_params, get_s3_latest_file_metadata, get_s3_all_files_metadata
from tests.conftest import SOCRATA_METADATA_FILEPATH, CONSTS


@pytest.mark.parametrize("recently_updated", [True, False], ids=["recently_updated", "stale"])
@pytest.mark.parametrize("filepath", SOCRATA_METADATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_check_updates_socrata(filepath, recently_updated):
    dataset_id = "rdmq-nq56"

    with open(filepath) as f:
        metadata = json.load(f)
        if recently_updated:
            metadata["viewLastModified"] = int(time.time())

        with patch('sodapy.Socrata.get_metadata') as mock_get_metadata:
            mock_get_metadata.return_value = metadata

            assert recently_updated == check_updates_socrata(dataset_id)

@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@pytest.mark.parametrize("response", [{"filename": "key1", "filedate": CONSTS.DEFAULT_DS_NODASH}, dict()])
@mock.patch("dags.common.utils.helper_functions.get_s3_latest_file_metadata")
def test_determine_pull_source(mock_list_keys, mock_context, run_type, response):
    mock_list_keys.return_value = response
    mock_context["dag_run"] = DagRun(run_type=run_type)

    source = "source"
    bucket = "bucket"
    aws_conn_id = "aws_default"
    # if trying to run backfill and there is no file, the task should fail with no retries
    if run_type == "backfill" and not response:
        with pytest.raises(AirflowFailException):
            determine_pull_source(aws_conn_id, source, bucket, **mock_context)

    else:
        task_id = determine_pull_source(aws_conn_id,source, bucket, **mock_context)

        # if file exists should default to task id to pull from file
        if response:
            assert task_id == f"pull_{source}_from_file"
        else:
            # manual runs should bypass sensors
            if run_type == "manual":
                assert task_id == f"pull_{source}_from_api"
            elif run_type == "scheduled":
                assert task_id == f"check_{source}_updates"

    mock_list_keys.assert_called_once_with(
        source,aws_conn_id, bucket, CONSTS.DEFAULT_DS_NODASH, file_prefix="pull_data"
    )

@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_determine_pull_source_failed(mock_s3_hook, mock_context, run_type):
    with pytest.raises(Exception):
        mock_s3_hook.head_object.return_value = {}

        mock_context["dag_run"] = DagRun(run_type=run_type)

        source = "source"
        key_prefix = f"{source}/pull_data"
        bucket = "bucket"
        task_id = determine_pull_source(key_prefix, source, bucket, **mock_context)

        assert task_id is None if run_type == "backfill" else f"pull_{source}_from_api"

        assert mock_s3_hook.head_object.assert_called_with(
            key=f"{key_prefix}_{mock_context['ds_nodash']}.parquet", bucket_name=bucket
        )

def test_get_dag_params():
    default_params = {"default": "default"}
    def mock_raise_db_error(*args, **kwargs):
        raise psycopg2.OperationalError("test")
    with patch("dags.common.utils.helper_functions.Variable.get", side_effect=mock_raise_db_error):
        out = get_dag_params("non-existent-variable", default_params)
        assert out == default_params

    def mock_raise_value_error(*args, **kwargs):
        raise ValueError("test")
    with patch("dags.common.utils.helper_functions.Variable.get", side_effect=mock_raise_value_error):
        with pytest.raises(ValueError):
            out = get_dag_params("non-existent-variable", default_params)

# example key lists
normal_key_latest = {
    "filename": "source/20200101/pull_data__20230101T010203.json.gz",
    "ts": pendulum.from_format("20230101T010203", TIMESTAMP_FORMAT, tz="UTC"),
    "metadata": "pull_data"
}
# the logical date is later for these, but we should take the latest timestamp
# regardless (since date_to_check is None)
normal_key_list = ["source/20220203/foo_bar__20200101T020304_chunk_35_3.json.gz", normal_key_latest["filename"], "source/20220203/pull_data__20200101T003300_chunk_35_2.json.gz", "source/20220205/pull_data__20220203T003500.json.gz", "source/20428372/some_unrelated_file.csv"]
nothing_list = []
@pytest.mark.parametrize("returned_list,expected_latest", [(normal_key_list, normal_key_latest), (nothing_list, None)])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_s3_latest_file_date(mock_list_keys, mock_context, returned_list, expected_latest):
    mock_list_keys.return_value = returned_list

    pipeline_id = "source"
    bucket = "bucket"
    aws_conn_id = "aws_default"
    latest_file = get_s3_latest_file_metadata(pipeline_id, aws_conn_id, bucket, None)
    assert latest_file == expected_latest

    mock_list_keys.assert_called_once_with(
        prefix="source", bucket_name=bucket
    )

list_one_day = ["source/20220203/foo_bar__20200101T020304_chunk_35_3.json.gz", "source/20220203/pull_data__20200101T003300_chunk_35_2.json.gz", "source/20220205/pull_data__20220203T003500.json.gz"]
all_parsed_one_day = [
    {
        "filename": "source/20220203/pull_data__20200101T003300_chunk_35_2.json.gz",
        "ts": pendulum.from_format("20200101T003300", TIMESTAMP_FORMAT, tz="UTC"),
        "metadata": "pull_data"
    },
    {
        "filename": "source/20220203/foo_bar__20200101T020304_chunk_35_3.json.gz",
        "ts": pendulum.from_format("20200101T020304", TIMESTAMP_FORMAT, tz="UTC"),
        "metadata": "foo_bar"
    },
    {
        "filename": "source/20220205/pull_data__20220203T003500.json.gz",
        "ts": pendulum.from_format("20220203T003500", TIMESTAMP_FORMAT, tz="UTC"),
        "metadata": "pull_data"
    },

]
normal_key_all_parsed = all_parsed_one_day.copy()
normal_key_all_parsed.append(normal_key_latest)
@pytest.mark.parametrize(
    "target_date,returned_list,expected_latest",
    [
        (None, normal_key_list, normal_key_all_parsed),
        ("20220203", list_one_day, all_parsed_one_day),
        ("20220203", nothing_list, [])
    ])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_s3_all_files_date(mock_list_keys, mock_context, target_date, returned_list, expected_latest):
    mock_list_keys.return_value = returned_list

    pipeline_id = "source"
    bucket = "bucket"
    aws_conn_id = "aws_default"
    all_files = get_s3_all_files_metadata(pipeline_id, aws_conn_id, bucket, target_date)
    assert all_files == expected_latest
    if target_date is not None:
        prefix = f"source/{target_date}"
    else:
        prefix = "source"
    mock_list_keys.assert_called_once_with(
        bucket_name=bucket, prefix=prefix
    )
