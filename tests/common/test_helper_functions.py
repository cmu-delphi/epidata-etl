import gzip
import hashlib
import io
import json
import time
from unittest import mock
from unittest.mock import MagicMock, patch

import pendulum
import pytest
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
from dags.common.core.constants import TIMESTAMP_FORMAT
from dags.common.asset.utils.helper_functions import (
    S3FileMetadata,
    check_if_socrata_updated,
    determine_pull_source,
    get_s3_all_files_metadata,
    get_s3_etag,
    get_s3_latest_file_metadata,
    get_socrata_content_hash,
)

from tests.conftest import CONSTS, SOCRATA_METADATA_FILEPATH, add_minio_files, create_minio_bucket



@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@pytest.mark.parametrize("response", [{"filename": "key1", "filedate": CONSTS.DEFAULT_DS_NODASH}, dict()])
@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata")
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
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_get_s3_latest_file_date(mock_list_keys, mock_context, date_to_check, list_keys_returns, expected_latest):
    mock_list_keys.return_value = list_keys_returns
    latest_file = get_s3_latest_file_metadata("aws_default", "bucket", "source", date_to_check)
    if not latest_file:
        assert expected_latest is None
    else:
        assert latest_file.filename == expected_latest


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


def _make_gzip_bytes(content: bytes, dataset_id: str) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename=f"{dataset_id}.csv", fileobj=buf, mode="wb", mtime=0) as gz:
        gz.write(content)
    return buf.getvalue()


def _compute_expected_hash(content: bytes, dataset_id: str = "fake-dataset-id") -> str:
    """Compute the MD5 of content compressed with mtime=0, matching get_socrata_content_hash."""
    return hashlib.md5(_make_gzip_bytes(content, dataset_id)).hexdigest()


@mock.patch("dags.common.asset.utils.helper_functions.SocrataHook")
def test_get_socrata_content_hash(mock_socrata_hook_cls):
    content = b"col1,col2\nval1,val2\nval3,val4\n"
    mock_response = MagicMock()
    mock_response.iter_content.return_value = [content]
    mock_socrata_hook_cls.return_value.get_data.return_value = mock_response

    result = get_socrata_content_hash("fake-dataset-id")

    assert result == _compute_expected_hash(content)
    mock_socrata_hook_cls.return_value.get_data.assert_called_once_with("fake-dataset-id")


@mock.patch("dags.common.asset.utils.helper_functions.SocrataHook")
def test_get_socrata_content_hash_is_deterministic(mock_socrata_hook_cls):
    """Same content streamed in different chunk sizes should produce the same hash."""
    content = b"col1,col2\nval1,val2\n"
    for chunk_size in [1, 5, len(content)]:
        chunks = [content[ii : ii + chunk_size] for ii in range(0, len(content), chunk_size)]
        mock_response = MagicMock()
        mock_response.iter_content.return_value = chunks
        mock_socrata_hook_cls.return_value.get_data.return_value = mock_response

        assert get_socrata_content_hash("fake-dataset-id") == _compute_expected_hash(content)


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_conn")
def test_get_s3_etag_strips_quotes(mock_get_conn):
    mock_get_conn.return_value.head_object.return_value = {"ETag": '"abc123def456"'}

    result = get_s3_etag("aws_default", "my-bucket", "some/key.csv.gz")

    assert result == "abc123def456"
    mock_get_conn.return_value.head_object.assert_called_once_with(Bucket="my-bucket", Key="some/key.csv.gz")


SAMPLE_S3_FILE = S3FileMetadata.from_s3_filename("nhsn/20240102/main_20240102T000000.csv.gz")
INTEG_S3_FILE = S3FileMetadata.from_s3_filename("test/20240102/main_20240102T000000.csv.gz")
STALE_API_TS = pendulum.instance(SAMPLE_S3_FILE.delphi_ts).subtract(hours=1)
FRESH_API_TS = pendulum.instance(SAMPLE_S3_FILE.delphi_ts).add(hours=1)


@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata", return_value=None)
def test_check_if_socrata_updated_no_s3_files(mock_latest):
    assert check_if_socrata_updated("aws_default", "bucket", "nhsn", "main", "dataset-id") is True


@mock.patch("dags.common.asset.utils.helper_functions.get_updates_socrata", return_value=STALE_API_TS)
@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata", return_value=SAMPLE_S3_FILE)
def test_check_if_socrata_updated_metadata_not_newer(mock_latest, mock_api_ts):
    assert check_if_socrata_updated("aws_default", "bucket", "nhsn", "main", "dataset-id") is False


@mock.patch("dags.common.asset.utils.helper_functions.get_s3_etag", return_value="samehash")
@mock.patch("dags.common.asset.utils.helper_functions.get_socrata_content_hash", return_value="samehash")
@mock.patch("dags.common.asset.utils.helper_functions.get_updates_socrata", return_value=FRESH_API_TS)
@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata", return_value=SAMPLE_S3_FILE)
def test_check_if_socrata_updated_metadata_newer_but_content_unchanged(mock_latest, mock_api_ts, mock_hash, mock_etag):
    assert check_if_socrata_updated("aws_default", "bucket", "nhsn", "main", "dataset-id") is False
    mock_hash.assert_called_once_with("dataset-id")
    mock_etag.assert_called_once_with("aws_default", "bucket", SAMPLE_S3_FILE.filename)


@mock.patch("dags.common.asset.utils.helper_functions.get_s3_etag", return_value="oldhash")
@mock.patch("dags.common.asset.utils.helper_functions.get_socrata_content_hash", return_value="newhash")
@mock.patch("dags.common.asset.utils.helper_functions.get_updates_socrata", return_value=FRESH_API_TS)
@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata", return_value=SAMPLE_S3_FILE)
def test_check_if_socrata_updated_metadata_newer_and_content_changed(mock_latest, mock_api_ts, mock_hash, mock_etag):
    assert check_if_socrata_updated("aws_default", "bucket", "nhsn", "main", "dataset-id") is True


# --- integration tests (require MinIO) ---

INTEG_BUCKET = "test-socrata-etag"
INTEG_DATASET_ID = "test-dataset-id"
INTEG_S3_KEY = "nhsn/20240102/main_20240102T000000.csv.gz"
INTEG_CSV_CONTENT = b"col1,col2\nval1,val2\nval3,val4\n"
INTEG_CSV_CONTENT_NEW = b"col1,col2\nval1,val2\nval3,val4\nnew_val1,new_val2\n"


def test_get_s3_etag_integration(minio_client):
    gzip_bytes = _make_gzip_bytes(INTEG_CSV_CONTENT, INTEG_DATASET_ID)
    create_minio_bucket(minio_client, INTEG_BUCKET)
    add_minio_files(minio_client, INTEG_BUCKET, {INTEG_S3_KEY: gzip_bytes})

    expected_etag = hashlib.md5(gzip_bytes).hexdigest()
    assert get_s3_etag("aws_default", INTEG_BUCKET, INTEG_S3_KEY) == expected_etag


@mock.patch("dags.common.asset.hooks.socrata_hook.SocrataHook.get_data")
def test_load_from_socrata_etag_matches_content_hash_integration(mock_get_data, minio_client):
    from dags.common.asset.utils.data_loading import load_from_socrata_to_s3

    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.iter_content.return_value = [INTEG_CSV_CONTENT]
    mock_get_data.return_value = mock_response

    create_minio_bucket(minio_client, INTEG_BUCKET)
    load_from_socrata_to_s3("aws_default", "socrata_conn_id", INTEG_DATASET_ID, INTEG_BUCKET, INTEG_S3_KEY)

    s3_etag = get_s3_etag("aws_default", INTEG_BUCKET, INTEG_S3_KEY)
    expected_hash = _compute_expected_hash(INTEG_CSV_CONTENT, INTEG_DATASET_ID)
    assert s3_etag == expected_hash


@pytest.mark.parametrize("socrata_content,expected", [
    (INTEG_CSV_CONTENT, False),
    (INTEG_CSV_CONTENT_NEW, True),
])
@mock.patch("dags.common.asset.utils.helper_functions.get_updates_socrata", return_value=FRESH_API_TS)
@mock.patch("dags.common.asset.utils.helper_functions.get_s3_latest_file_metadata", return_value=INTEG_S3_FILE)
@mock.patch("dags.common.asset.hooks.socrata_hook.SocrataHook.get_data")
def test_check_if_socrata_updated_content_integration(
    mock_get_data, mock_latest, mock_api_ts, socrata_content, expected, minio_client
):
    gzip_bytes = _make_gzip_bytes(INTEG_CSV_CONTENT, INTEG_DATASET_ID)
    create_minio_bucket(minio_client, INTEG_BUCKET)
    add_minio_files(minio_client, INTEG_BUCKET, {INTEG_S3_FILE.filename: gzip_bytes})

    mock_response = MagicMock()
    mock_response.iter_content.return_value = [socrata_content]
    mock_get_data.return_value = mock_response

    assert check_if_socrata_updated("aws_default", INTEG_BUCKET, "nhsn", "main", INTEG_DATASET_ID) is expected
