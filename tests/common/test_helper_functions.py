import json
import time
from unittest import mock
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowFailException
from airflow.models import DagRun
import psycopg2

from dags.common.utils.helper_functions import determine_pull_source, check_updates_socrata, get_dag_params
from tests.conftest import SOCRATA_METADATA_FILEPATH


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
@pytest.mark.parametrize("response", [["key1", "key2", "key3"], []])
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.list_keys")
def test_determine_pull_source(mock_list_keys, mock_context, run_type, response):
    mock_list_keys.return_value = response
    mock_context["dag_run"] = DagRun(run_type=run_type)

    source = "source"
    key_prefix = f"{source}/pull_data"
    bucket = "bucket"
    # if trying to run backfill and there is no file, the task should fail with no retries
    if run_type == "backfill" and not response:
        with pytest.raises(AirflowFailException):
            determine_pull_source(key_prefix, source, bucket, **mock_context)

    else:
        task_id = determine_pull_source(key_prefix, source, bucket, **mock_context)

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
        prefix=f"{key_prefix}", bucket_name=bucket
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
