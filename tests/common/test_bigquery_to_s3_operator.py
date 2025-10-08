import json
from pathlib import Path
from unittest import mock
from unittest.mock import MagicMock
import os

from airflow.exceptions import AirflowFailException
import pandas as pd
import pytest

from dags.common.hooks.s3_hook_delphi import S3HookDelphi
from dags.common.operators.bigquery_to_s3_operator import BigQueryToS3Operator
from dags.delphi_google_symptoms.utils.constants import SYMPTOM_COLTYPES
from tests.conftest import CONSTS

class TestBigQueryToS3Operator:
    @pytest.mark.parametrize("filepath", Path(f"{CONSTS.DATA_PATH_SAMPLE}/google_symptoms").glob("*.json"), ids=lambda filepath: filepath.stem.split("_")[0])
    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_pandas_df")
    @mock.patch("os.getenv")
    def test_bigquery_to_s3_operator(
        self,
        mock_getenv,
        mock_get_pandas_df,
        filepath,
        mock_context,
    ):
        geo_level = filepath.name.split("_")[0]

        df = pd.read_json(filepath)

        mock_get_pandas_df.return_value = df

        mock_getenv.return_value = "test-bucket"
        s3_key=f"google_symptoms/{geo_level}_{'{{ ds_nodash }}'}.csv.gz"

        with (
            mock.patch.object(S3HookDelphi, "list_iterator_to_s3_csv_gz") as mock_s3_csv_gz,
        ):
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

            mock_s3_csv_gz.assert_called_once()

    @mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_pandas_df")
    @mock.patch("os.getenv")
    def test_bigquery_to_s3_operator_empty(
        self,
        mock_getenv,
        mock_get_pandas_df,
        mock_context,
    ):
        geo_level = "state"

        df = pd.DataFrame()

        mock_get_pandas_df.return_value = df

        mock_getenv.return_value = "test-bucket"
        s3_key=f"google_symptoms/{geo_level}_{'{{ ds_nodash }}'}.csv.gz"
        with pytest.raises(AirflowFailException, match="Skipping task because dataframe is empty"):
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

