from pathlib import Path
from unittest.mock import MagicMock

import pytest
from airflow.exceptions import AirflowFailException

from dags.delphi_claims.utils import claims_tasks
from tests.conftest import get_callable_from_task


def test_get_relevant_file_dicts_returns_expected(mocker):
    get_relevant_file_dicts_fn = get_callable_from_task(claims_tasks.get_relevant_file_dicts)

    # Patch VERSIONING_DAG_RUN_PARAMS to a simple, predictable mapping
    mocker.patch.object(
        claims_tasks.GLOBAL_CONST,
        "VERSIONING_DAG_RUN_PARAMS",
        {"run_version": "v_default"},
    )

    # Mock Postgres hook to say the raw table already exists
    mock_pg_hook_cls = mocker.patch(
        "dags.delphi_claims.utils.claims_tasks.PostgresHookDelphi",
    )
    mock_pg_hook = mock_pg_hook_cls.return_value
    mock_pg_hook.get_records.return_value = [(True,)]

    # Fake SFTP / SSH client
    file_obj_1 = object()
    file_obj_2 = object()

    base_file_dict_1 = {
        "filenames": ["file1.parquet"],
        "date": "2024-01-10",
        "source": "claims",
        "chunk": 1,
        "table_postfix": "claims_202401",
    }
    base_file_dict_2 = {
        "filenames": ["file2.parquet"],
        "date": "2024-01-11",
        "source": "claims",
        "chunk": 2,
        "table_postfix": "claims_202401",
    }

    def fake_parse(file_obj):
        if file_obj is file_obj_1:
            return dict(base_file_dict_1)
        if file_obj is file_obj_2:
            return dict(base_file_dict_2)
        return None

    mocker.patch(
        "dags.delphi_claims.utils.claims_tasks.parse_claims_ftp_filename",
        side_effect=fake_parse,
    )

    class FakeSFTPClient:
        def __init__(self, files):
            self._files = files
            self.chdir_calls: list[str] = []

        def chdir(self, path: str):
            self.chdir_calls.append(path)

        def listdir_attr(self):
            return self._files

    class FakeSSHClient:
        def __init__(self, sftp_client: FakeSFTPClient):
            self._sftp = sftp_client

        def open_sftp(self):
            return self._sftp

    fake_sftp = FakeSFTPClient([file_obj_1, file_obj_2])
    fake_ssh_client = FakeSSHClient(fake_sftp)

    mock_ssh_cls = mocker.patch(
        "dags.delphi_claims.utils.claims_tasks.SSHHook",
    )
    mock_ssh = mock_ssh_cls.return_value
    mock_ssh.get_conn.return_value = fake_ssh_client

    context = {
        "ds_nodash": "20240120",
        "params": {"run_version": "v1"},
    }

    # Date range that includes both files
    result = get_relevant_file_dicts_fn(("2024-01-01", "2024-02-01"), **context)

    # One aggregated dict for table_postfix "claims_202401"
    assert isinstance(result, list)
    assert len(result) == 1
    file_dict = result[0]

    assert file_dict["table_postfix"] == "claims_202401"
    assert file_dict["filenames"] == ["file1.parquet", "file2.parquet"]
    assert file_dict["table_pre-exists"] is True
    assert file_dict["report_date"] == "20240120"
    # Versioning param copied from context params
    assert file_dict["run_version"] == "v1"

    # Ensure SFTP chdir was called to enter and then exit the FTP directory
    assert fake_sftp.chdir_calls[0] == claims_tasks.CONST.FTP_ROOT_DIR
    assert fake_sftp.chdir_calls[-1] == ""


def test_get_relevant_file_dicts_raises_when_no_files(mocker):
    get_relevant_file_dicts_fn = get_callable_from_task(claims_tasks.get_relevant_file_dicts)

    # No files returned by the directory listing
    class FakeEmptySFTP:
        def __init__(self):
            self.chdir_calls: list[str] = []

        def chdir(self, path: str):
            self.chdir_calls.append(path)

        def listdir_attr(self):
            return []

    class FakeSSHClient:
        def __init__(self, sftp_client: FakeEmptySFTP):
            self._sftp = sftp_client

        def open_sftp(self):
            return self._sftp

    fake_sftp = FakeEmptySFTP()
    fake_ssh_client = FakeSSHClient(fake_sftp)

    mock_ssh_cls = mocker.patch(
        "dags.delphi_claims.utils.claims_tasks.SSHHook",
    )
    mock_ssh = mock_ssh_cls.return_value
    mock_ssh.get_conn.return_value = fake_ssh_client

    context = {
        "ds_nodash": "20240120",
        "params": {},
    }

    with pytest.raises(ValueError, match="No relevant data."):
        get_relevant_file_dicts_fn(("2024-01-01", "2024-02-01"), **context)


def test_create_asset_event_yields_metadata(mocker):
    create_asset_event_fn = get_callable_from_task(claims_tasks.create_asset_event)

    # Avoid test delay
    mocker.patch("dags.delphi_claims.utils.claims_tasks.time.sleep")

    # Replace Metadata with a lightweight stub to capture arguments
    class DummyMetadata:
        def __init__(self, asset, payload):
            self.asset = asset
            self.payload = payload

    mocker.patch(
        "dags.delphi_claims.utils.claims_tasks.Metadata",
        side_effect=DummyMetadata,
    )

    file_dict = {
        "date": "2024-01-10",
        "filenames": ["file1.parquet"],
        "table_postfix": "claims_202401",
    }

    events = list(create_asset_event_fn(file_dict))

    assert len(events) == 1
    event = events[0]
    assert isinstance(event, DummyMetadata)
    assert event.asset is claims_tasks.claims_asset
    assert event.payload is file_dict

