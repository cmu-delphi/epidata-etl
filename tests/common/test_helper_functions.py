import json
import time
from unittest import mock
from unittest.mock import patch

import pendulum
import pytest
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
from dags.common.utils.constants import TIMESTAMP_FORMAT
from dags.common.utils.helper_functions import (
    S3FileMetadata,
    check_updates_socrata,
    determine_pull_source,
    get_s3_all_files_metadata,
    get_s3_latest_file_metadata,
)

from tests.conftest import CONSTS, SOCRATA_METADATA_FILEPATH


@pytest.mark.parametrize("recently_updated", [True, False], ids=["recently_updated", "stale"])
@pytest.mark.parametrize("filepath", SOCRATA_METADATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_check_updates_socrata(filepath, recently_updated):
    dataset_id = "rdmq-nq56"

    with open(filepath) as f:
        metadata = json.load(f)
        if recently_updated:
            metadata["viewLastModified"] = int(time.time())

        with patch("sodapy.Socrata.get_metadata") as mock_get_metadata:
            mock_get_metadata.return_value = metadata

            assert recently_updated == check_updates_socrata(dataset_id)


@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@pytest.mark.parametrize("response", [{"filename": "key1", "filedate": CONSTS.DEFAULT_DS_NODASH}, dict()])
@mock.patch("dags.common.utils.helper_functions.get_s3_latest_file_metadata")
def test_determine_pull_source(get_s3_latest_file_metadata, mock_context, run_type, response):
    get_s3_latest_file_metadata.return_value = response
    mock_context["dag_run"] = DagRun(run_type=run_type)
    source = "source"
    bucket = "bucket"
    aws_conn_id = "aws_default"
    # if trying to run backfill and there is no file, the task should fail with no retries
    if run_type == "backfill" and not response:
        with pytest.raises(AirflowFailException):
            determine_pull_source(aws_conn_id, source, bucket, **mock_context)
    else:
        task_id = determine_pull_source(aws_conn_id, source, bucket, **mock_context)

        # if file exists should default to task id to pull from file
        if response:
            assert task_id == f"pull_{source}_from_file"
        else:
            # manual runs should bypass sensors
            if run_type == "manual":
                assert task_id == f"pull_{source}_from_api"
            elif run_type == "scheduled":
                assert task_id == f"check_{source}_updates"

    get_s3_latest_file_metadata.assert_called_once_with(aws_conn_id, bucket, source, CONSTS.DEFAULT_DS_NODASH)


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


@pytest.mark.parametrize(
    "filename,expected",
    [
        (
            "pipeline1/20220101/metadata__20220315T123456.csv.gz",
            {
                "pipeline_id": "pipeline1",
                "source_date": "20220101",
                "metadata": "metadata",
                "delphi_ts": pendulum.from_format("20220315T123456", TIMESTAMP_FORMAT, tz="UTC"),
            },
        ),
        (
            "pipeline2/20211231/otherdata__20211231T235959.json.gz",
            {
                "pipeline_id": "pipeline2",
                "source_date": "20211231",
                "metadata": "otherdata",
                "delphi_ts": pendulum.from_format("20211231T235959", TIMESTAMP_FORMAT, tz="UTC"),
            },
        ),
    ],
)
def test_s3_file_metadata_from_filename(filename, expected):
    s3_file = S3FileMetadata.from_s3_filename(filename)

    assert s3_file.filename == filename
    assert s3_file.pipeline_id == expected["pipeline_id"]
    assert s3_file.source_date == expected["source_date"]
    assert s3_file.metadata == expected["metadata"]
    assert s3_file.delphi_ts == expected["delphi_ts"]


normal_key_list = [
    "source/20220203/foo_bar__20200101T020304_chunk_35_3.json.gz",
    "source/20200101/pull_data__20230101T010203.json.gz",
    "source/20220203/pull_data__20200101T003300_chunk_35_2.json.gz",
    "source/20220205/pull_data__20220203T003500.json.gz",
    "source/20428372/some_unrelated_file.csv",
]


@pytest.mark.parametrize(
    "date_to_check,list_keys_returns,expected_latest",
    [
        ("20220203", [normal_key_list[0], normal_key_list[2]], normal_key_list[0]),
        (None, normal_key_list, normal_key_list[1]),
        (None, [], None),
    ],
)
@mock.patch("dags.common.utils.helper_functions.S3HookDelphi.list_keys")
def test_get_s3_latest_file_date(mock_list_keys, mock_context, date_to_check, list_keys_returns, expected_latest):
    mock_list_keys.return_value = list_keys_returns
    latest_file = get_s3_latest_file_metadata("aws_default", "bucket", "source", date_to_check)
    print(latest_file)
    if not latest_file:
        assert expected_latest is None
    else:
        assert latest_file.filename == expected_latest
    mock_list_keys.assert_called_once_with(
        bucket_name="bucket", prefix=f"source/{date_to_check}/" if date_to_check else "source/"
    )


@pytest.mark.parametrize(
    "date_to_check,list_keys_returns,expected_list",
    [
        (
            None,
            normal_key_list,
            sorted(
                [S3FileMetadata.from_s3_filename(x) for x in normal_key_list if "some_unrelated_file" not in x],
                key=lambda x: x.delphi_ts,
            ),
        ),
        (
            "20220203",
            [normal_key_list[0], normal_key_list[2]],
            sorted(
                [
                    S3FileMetadata.from_s3_filename(normal_key_list[0]),
                    S3FileMetadata.from_s3_filename(normal_key_list[2]),
                ],
                key=lambda x: x.delphi_ts,
            ),
        ),
        ("20220203", [], []),
    ],
)
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_s3_all_files_date(mock_list_keys, mock_context, date_to_check, list_keys_returns, expected_list):
    mock_list_keys.return_value = list_keys_returns
    all_files = get_s3_all_files_metadata("aws_default", "bucket", "source", date_to_check)
    if not all_files:
        assert expected_list == []
    else:
        assert all_files == expected_list
    mock_list_keys.assert_called_once_with(
        bucket_name="bucket", prefix=f"source/{date_to_check}/" if date_to_check else "source/"
    )
