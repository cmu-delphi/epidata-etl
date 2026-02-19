from datetime import datetime
from unittest.mock import MagicMock

import pytest
from airflow.models import DAG

from dags.delphi_claims.utils import claims_task_groups
from tests.conftest import get_callable_from_task


@pytest.fixture
def mock_dag():
    return DAG("mock_dag", start_date=datetime(2024, 1, 1))


def test_migrate_ftp_to_postgres(mocker, mock_dag):
    with mock_dag:
        claims_task_groups.load_ftp_data_into_postgres("test_postfix")
        migrate_task = mock_dag.get_task("load_ftp_data_into_postgres.migrate_ftp_to_postgres")
        migrate_fn = get_callable_from_task(migrate_task)

    mock_get_asset = mocker.patch("dags.delphi_claims.utils.claims_task_groups.get_asset")
    mock_get_asset.return_value = False  # table_pre-exists = False

    mock_pg_hook_cls = mocker.patch("dags.delphi_claims.utils.claims_task_groups.PostgresHookDelphi")
    mock_pg_hook = mock_pg_hook_cls.return_value

    mock_ssh_hook_cls = mocker.patch("dags.delphi_claims.utils.claims_task_groups.SSHHook")
    mock_ssh_hook = mock_ssh_hook_cls.return_value
    mock_sftp = mock_ssh_hook.get_conn.return_value.open_sftp.return_value

    # Mock gzip.open to return a file-like object
    mock_gzip_open = mocker.patch("dags.delphi_claims.utils.claims_task_groups.gzip.open")
    mock_f = MagicMock()
    mock_gzip_open.return_value.__enter__.return_value = mock_f

    context = {"triggering_asset_events": {}}
    migrate_fn("test_postfix", "file1.csv.gz", **context)

    mock_sftp.chdir.assert_called_with(claims_task_groups.CONST.FTP_ROOT_DIR)
    mock_sftp.get.assert_called_with("file1.csv.gz", mocker.ANY)
    mock_pg_hook.write_csv_text_to_postgres2.assert_called_once_with(
        csv_reader=mock_f,
        postgres_table_name=f"{claims_task_groups.CONST.PIPELINE_ID}.raw_test_postfix",
        mode="append",
    )
