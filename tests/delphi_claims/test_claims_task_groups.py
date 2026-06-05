from unittest.mock import MagicMock, call

import pytest
from airflow.exceptions import AirflowSkipException

import dags.common.core.constants as GLOBAL_CONST
from dags.delphi_claims_data.utils import claims_task_groups
from tests.conftest import get_callable_from_task


def test_load_ftp_data_into_postgres(mocker):
    mock_pg = MagicMock()
    mock_pg.get_records.return_value = [(False,)]
    mocker.patch("dags.delphi_claims_data.utils.claims_task_groups.PostgresHookDelphi", return_value=mock_pg)

    mock_load = mocker.patch("dags.delphi_claims_data.utils.claims_task_groups.load_from_sftp_to_postgres")

    load_fn = get_callable_from_task(claims_task_groups.load_ftp_data_into_postgres)
    load_fn("test_postfix", ["chunk1.csv.gz", "chunk2.csv.gz"], True)

    table_name = f"{claims_task_groups.CONST.PIPELINE_ID}.raw_test_postfix"
    assert mock_load.call_count == 2
    mock_load.assert_has_calls(
        [
            call(
                claims_task_groups.CONST.FTP_CONN_ID,
                GLOBAL_CONST.PG_CONN_ID,
                claims_task_groups.CONST.FTP_ROOT_DIR,
                "chunk1.csv.gz",
                table_name,
                mode="drop-create",
                schema_types=claims_task_groups.CONST.SOURCE_COLTYPES,
                ignore_errors=True,
            ),
            call(
                claims_task_groups.CONST.FTP_CONN_ID,
                GLOBAL_CONST.PG_CONN_ID,
                claims_task_groups.CONST.FTP_ROOT_DIR,
                "chunk2.csv.gz",
                table_name,
                mode="append",
                schema_types=claims_task_groups.CONST.SOURCE_COLTYPES,
                ignore_errors=True,
            ),
        ]
    )


def test_load_ftp_data_into_postgres_skips_when_table_exists(mocker):
    mock_pg = MagicMock()
    mock_pg.get_records.return_value = [(True,)]
    mocker.patch("dags.delphi_claims_data.utils.claims_task_groups.PostgresHookDelphi", return_value=mock_pg)

    mock_load = mocker.patch("dags.delphi_claims_data.utils.claims_task_groups.load_from_sftp_to_postgres")

    load_fn = get_callable_from_task(claims_task_groups.load_ftp_data_into_postgres)
    with pytest.raises(AirflowSkipException):
        load_fn("test_postfix", [], False)

    mock_load.assert_not_called()