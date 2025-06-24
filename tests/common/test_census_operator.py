import json
from pathlib import Path
from unittest import mock
from unittest.mock import patch
from unittest.mock import MagicMock
import census

import polars as pl
import pytest
from dags.common.hooks import census_hook

from airflow.models.connection import Connection
from dags.common.operators.census_operator import CensusOperator
from tests.conftest import CENSUS_DATA_ROOT

class TestCensusOperator:
    @pytest.mark.parametrize("filepath", Path(CENSUS_DATA_ROOT).glob("*.json"), ids=lambda filepath: filepath.stem.split("_page")[0])
    @mock.patch("common.hooks.census_hook.CensusHook.get_acs5_data")
    @mock.patch("dags.common.operators.census_operator.S3Hook")
    @mock.patch("dags.common.operators.census_operator.gzip_compress")
    @mock.patch("os.getenv")
    def test_save_data(
        self,
        mock_getenv,
        mock_gzip_compress,
        mock_s3hook,
        mock_get_data,
        filepath,
    ):
        geo_level, id1, id2, year = filepath.stem.split("_")
        with open(filepath) as f:
            uncompressed_data = json.load(f)

        mock_get_data.return_value = uncompressed_data
        mock_gzip_compress.return_value = b"fake_compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = "test-bucket"
        s3_key = f"DAG_ID/pull_data_{geo_level}_{year}_.json.gz"

        hook = CensusOperator(
            task_id=f"pull_from_census_api",
            aws_conn_id="aws_default",
            s3_key= s3_key,
            dataset_ids={"B01003_001E" : id1, "B01003_001M": id2},
            census_conn_id="census_default",
            geo_level=("state", "state"),
            geo_limit="*",
            year=int(year),
        )

        hook.save_data(uncompressed_data)
        mock_gzip_compress.assert_called_once_with(uncompressed_data)
        mock_s3_instance.load_bytes.assert_called_once_with(
            mock_gzip_compress.return_value, s3_key, bucket_name="test-bucket", replace=True
        )
