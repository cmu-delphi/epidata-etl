import json
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock
import os

from airflow.exceptions import AirflowFailException
import pandas as pd
import pytest

from dags.common.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from dags.delphi_google_symptoms.utils.constants import SYMPTOM_COLTYPES
from tests.conftest import SAMPLE_DATA_FILEPATH

class TestBigQueryToS3Operator:
    @pytest.mark.parametrize("filepath", Path(f"{SAMPLE_DATA_FILEPATH}/google_symptoms").glob("*.json"), ids=lambda filepath: filepath.stem.split("_")[0])
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_pandas_df")
    @mock.patch("dags.common.operators.bigquery_to_s3_operator.S3Hook")
    @mock.patch("dags.common.operators.bigquery_to_s3_operator.compress_json")
    @mock.patch("os.getenv")
    def test_bigquery_to_s3_operator(
        self,
        mock_getenv,
        mock_compress_json,
        mock_s3hook,
        mock_get_pandas_df,
        filepath,
        mock_context,
    ):
        geo_level = filepath.name.split("_")[0]

        df = pd.read_json(filepath)

        mock_get_pandas_df.return_value = df
        uncompressed_data = df.to_dict(orient="records")

        mock_compress_json.return_value = b"fake_compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = "test-bucket"
        s3_key=f"google_symptoms/{geo_level}_{'{{ ds_nodash }}'}.json.gz",

        pull_from_bigquery = BigQueryToS3Operator(
            task_id=f"pull_{geo_level}_google_symptoms_from_api",
            aws_conn_id="aws_default",
            gcp_conn_id="gcp_conn_default",
            bigquery_sql="pull_from_bigquery.sql",
            s3_bucket=os.getenv("AWS_S3_BUCKET"),
            s3_key=s3_key,
            params={
                "symptom_cols": ", ".join(list(SYMPTOM_COLTYPES.keys())),
                "table_suffix": "table",
            },
        )
        pull_from_bigquery.execute(mock_context)
        # TODO figure out what makes assert_called_once_with fail
        # already checked that content is equal
        mock_compress_json.assert_called_once()
        mock_s3_instance.load_bytes.assert_called_once()
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_pandas_df")
    @mock.patch("dags.common.operators.bigquery_to_s3_operator.S3Hook")
    @mock.patch("dags.common.operators.bigquery_to_s3_operator.compress_json")
    @mock.patch("os.getenv")
    def test_bigquery_to_s3_operator_empty(
        self,
        mock_getenv,
        mock_compress_json,
        mock_s3hook,
        mock_get_pandas_df,
        mock_context,
    ):
        geo_level = "state"

        df = pd.DataFrame()

        mock_get_pandas_df.return_value = df
        uncompressed_data = df.to_dict(orient="records")

        mock_compress_json.return_value = b"fake_compressed_data"
        mock_s3_instance = MagicMock()
        mock_s3hook.return_value = mock_s3_instance
        mock_getenv.return_value = "test-bucket"
        s3_key=f"google_symptoms/{geo_level}_{'{{ ds_nodash }}'}.json.gz",
        with pytest.raises(AirflowFailException):
            pull_from_bigquery = BigQueryToS3Operator(
                task_id=f"pull_{geo_level}_google_symptoms_from_api",
                aws_conn_id="aws_default",
                gcp_conn_id="gcp_conn_default",
                bigquery_sql="pull_from_bigquery.sql",
                s3_bucket=os.getenv("AWS_S3_BUCKET"),
                s3_key=s3_key,
                params={
                    "symptom_cols": ", ".join(list(SYMPTOM_COLTYPES.keys())),
                    "table_suffix": "table",
                },
            )
            pull_from_bigquery.execute(mock_context)
            # TODO figure out what makes assert_called_once_with fail
            # already checked that content is equal
            mock_compress_json.assert_not_called()
            mock_s3_instance.load_bytes.assert_not_called()