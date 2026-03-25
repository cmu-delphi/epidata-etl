from datetime import datetime
from unittest.mock import MagicMock

import pytest
from airflow.models import DAG

from dags.delphi_claims.utils import claims_task_groups
import dags.common.utils.constants as GLOBAL_CONST
from tests.conftest import get_callable_from_task


@pytest.fixture
def mock_dag():
    return DAG("mock_dag", start_date=datetime(2024, 1, 1))


def test_migrate_ftp_to_postgres(mocker, mock_dag):
    with mock_dag:
        claims_task_groups.load_ftp_data_into_postgres("test_postfix")
        migrate_task = mock_dag.get_task("load_ftp_data_into_postgres.migrate_ftp_to_postgres")
        migrate_fn = get_callable_from_task(migrate_task)

    mock_get_asset = mocker.patch("dags.delphi_claims.utils.claims_task_groups.get_asset_metadata_value")
    mock_get_asset.return_value = False  # table_pre-exists = False

    mock_load = mocker.patch("dags.delphi_claims.utils.claims_task_groups.load_from_sftp_to_postgres")

    context = {"triggering_asset_events": {}}
    migrate_fn("test_postfix", "file1.csv.gz", **context)

    mock_load.assert_called_with(
        claims_task_groups.CONST.FTP_CONN_ID,
        GLOBAL_CONST.PG_CONN_ID,
        claims_task_groups.CONST.FTP_ROOT_DIR,
        "file1.csv.gz",
        f"{claims_task_groups.CONST.PIPELINE_ID}.raw_test_postfix",
        mode="append",
    )