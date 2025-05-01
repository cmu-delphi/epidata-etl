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
    @mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook._generate_insert_sql")
    @mock.patch(
        "airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn"
    )  # TODO figure out a better way to mock this
    def test_socrata_operator(
        self,
        mock_get_conn,
        mock_generate_insert_sql,
        mock_save_raw_data,
        mock_get_data,
        mock_context,
        source_to_column_dicts,
        filepath,
    ):
        conn_id = "postgres_default"
        source = filepath.stem.split("_page")[0]
        column_dict = source_to_column_dicts[filepath.stem]["column_dict"]
        rename_dict = source_to_column_dicts[filepath.stem].get("rename_column_dict")
        chunk_size = 3
        with open(filepath) as f:
            test_data = json.load(f)
        expected_df = pd.DataFrame(test_data)
        mock_get_data.return_value = expected_df
        mock_get_conn.return_value = MagicMock(conn_id=conn_id)
        mock_save_raw_data.side_effect = lambda df, date_str: None

        socrata_operator = SocrataOperator(
            task_id="pull_from_api",
            conn_id=conn_id,
            schema=source,
            table="pull_data",
            dataset_id="test",
            socrata_token="test",
            column_dict=column_dict,
            columns_to_rename=rename_dict,
            chunk_size=chunk_size,
        )

        socrata_operator.execute(mock_context)

        # TODO make assertion more explicit
        assert mock_get_data.call_count == 1
        assert mock_save_raw_data.call_count == 1
        # internal method for pg_hook.insert_rows
        remainder = 1 if len(test_data) % chunk_size else 0
        assert mock_generate_insert_sql.call_count == (len(test_data) // chunk_size) + remainder

    # TODO write tests
    def test_save_raw_data(self):
        pass
