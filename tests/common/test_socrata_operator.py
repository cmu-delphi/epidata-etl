import json
from unittest import mock
from unittest.mock import MagicMock

import pandas as pd
import pytest
from dags.common.operators.socrata_operator import SocrataOperator

from ..conftest import SOCRATA_DATA_FILEPATH


class TestSocrataOperator:
    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch("dags.common.operators.socrata_operator.SocrataOperator.save_raw_data")
    def test_save_raw_data(
        self,
        mock_save_raw_data,
        mock_get_data,
        mock_context,
        filepath,
    ):
        source = filepath.stem.split("_page")[0]
        with open(filepath) as f:
            test_data = json.load(f)
        mock_get_data.return_value = test_data
        s3_key = f"{source}/pull_data_2025-01-01.json.gz"

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            aws_conn_id="aws_default",
            s3_key=s3_key,
            dataset_id="test",
            socrata_token="test",
            chunk_size=3,
        )
        socrata_operator.execute(mock_context)

        # TODO make assertion more explicit
        assert mock_get_data.call_count == 1
        assert mock_save_raw_data.call_count == 1

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch("dags.common.operators.socrata_operator.S3Hook")
    @mock.patch("dags.common.operators.socrata_operator.compress")
    @mock.patch("os.getenv")
    def test_save_raw_data(
        self,
        mock_getenv,
        mock_compress,
        mock_s3hook,
        mock_get_data,
        filepath,
    ):
        source = filepath.stem.split("_page")[0]

        with open(filepath) as f:
            uncompressed_data = json.load(f)
        mock_get_data.return_value = uncompressed_data
        mock_compress.return_value = b"fake_compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = "test-bucket"
        s3_key = f"{source}/pull_data_2025-01-01.json.gz"

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            aws_conn_id="aws_default",
            s3_key=s3_key,
            dataset_id="test",
            socrata_token="test",
            chunk_size=3,
        )

        socrata_operator.save_raw_data(uncompressed_data)

        mock_compress.assert_called_once_with(uncompressed_data)

        mock_s3_instance.load_bytes.assert_called_once_with(
            mock_compress.return_value, s3_key, bucket_name="test-bucket", replace=True
        )

    @pytest.mark.parametrize("filepath", SOCRATA_DATA_FILEPATH, ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.socrata_hook.SocrataHook.get_data")
    @mock.patch("dags.common.operators.socrata_operator.S3Hook")
    @mock.patch("dags.common.operators.socrata_operator.compress")
    @mock.patch("os.getenv")
    def test_save_raw_data_bad_bucket_name(
        self,
        mock_getenv,
        mock_compress,
        mock_s3hook,
        mock_get_data,
        filepath,
    ):
        source = filepath.stem.split("_page")[0]

        with open(filepath) as f:
            uncompressed_data = json.load(f)
        mock_get_data.return_value = uncompressed_data
        mock_compress.return_value = b"fake_compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = None

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            aws_conn_id="aws_default",
            s3_key=f"{source}/pull_data_yyyymmdd.json.gz",
            dataset_id="test",
            socrata_token="test",
            chunk_size=3,
        )
        with pytest.raises(ValueError, match="AWS_S3_BUCKET environment variable is not set"):
            socrata_operator.save_raw_data(uncompressed_data)