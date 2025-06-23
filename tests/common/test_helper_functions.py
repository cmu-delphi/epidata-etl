import json
import time
from datetime import datetime
from unittest import mock
from unittest.mock import patch

import pytest
from airflow.models import DagRun
from dags.common.utils.helper_functions import determine_pull_source, parse_data, gzip_compress, gzip_decompress, get_safe_value

from dags.common.utils.helper_functions import determine_pull_source, check_updates_socrata
from tests.conftest import SOCRATA_DATA_FILEPATH, TEST_ROOT_DIR, SOCRATA_METADATA_FILEPATH

SAMPLE_HEAD_OBJECT = {
    "AcceptRanges": "bytes",
    "ContentLength": "3191",
    "ContentType": "application/vnd.apache.parquet",
    "ETag": '"6805f2cfc46c0f04559748bb039d69ae"',
    "LastModified": datetime(2016, 12, 15),
}

@pytest.mark.parametrize("recently_updated", [True, False], ids=["recently_updated", "stale"])
@pytest.mark.parametrize("filepath", SOCRATA_METADATA_FILEPATH, ids=lambda filepath: filepath.stem)
def test_check_updates_socrata(mock_socrata_conn, filepath, recently_updated):
    dataset_id = "rdmq-nq56"

    with open(filepath) as f:
        metadata = json.load(f)
        if recently_updated:
            metadata["viewLastModified"] = int(time.time())

        with patch('sodapy.Socrata.get_metadata') as mock_get_metadata:
            mock_get_metadata.return_value = metadata

            assert recently_updated == check_updates_socrata(dataset_id)

@pytest.mark.parametrize("run_type", ["backfill", "scheduled", "manual"])
@pytest.mark.parametrize("response", [SAMPLE_HEAD_OBJECT, dict()])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.check_for_key")
def test_determine_pull_source_with_file(mock_head_object, mock_context, run_type, response):
    mock_head_object.return_value = response
    mock_context["dag_run"] = DagRun(run_type=run_type)

    source = "source"
    key_prefix = f"{source}/pull_data"
    bucket = "bucket"
    task_id = determine_pull_source(key_prefix, source, bucket, **mock_context)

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
        task_id = determine_pull_source(key_prefix, source, bucket, **mock_context)

        assert task_id is None if run_type == "backfill" else f"pull_{source}_from_api"

        assert mock_s3_conn.head_object.assert_called_with(
            key=f"{key_prefix}_{mock_context['ds_nodash']}.parquet", bucket_name=bucket
        )

@pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
def test_compress_decompress_round_trip(filepath):
    """
    Test that compress results can be decompressed back to the original data.
    And that compressed data is smaller than the original serialized data.
    """

    with open(filepath) as f:
            original_data = json.load(f)

    compressed_data = gzip_compress(original_data)
    decompressed_data = gzip_decompress(compressed_data)
    assert decompressed_data == original_data

    serialized_data = json.dumps(original_data, default=str).encode("utf-8")
    assert len(compressed_data) < len(serialized_data)

@pytest.mark.parametrize(
    "dictionary, key, expected",
    [
        # key exists with a valid value
        ({"geography": "United States", "county": "All"}, "geography", "United States"),
        ({"geography": "United States", "county": "All"}, "county", "All"),

        # key does not exist
        ({"geography": "United States", "county": "All"}, "percent_visits_combined", None),

        # key exists and value is None
        ({"geography": "United States", "county": None}, "county", None),

        # key exists and value is an empty string
        ({"geography": ""}, "geography", None),

        # key exists and value is an object
        (
            {
                "sort_order": "20220100507",
                "geocode": {
                    "type": "Point",
                    "coordinates": [
                        -85.730977,
                        44.874798
                    ]
                }
            }, "geocode", "{'type': 'Point', 'coordinates': [-85.730977, 44.874798]}"),

    ],
)
def test_get_safe_value(dictionary, key, expected):
    assert get_safe_value(dictionary, key) == expected
