from unittest.mock import MagicMock

import pendulum
import pytest
from airflow.sdk.exceptions import AirflowFailException

from dags.delphi_claims_data.utils import claims_tasks
from dags.delphi_claims_data.utils.claims_utils import ClaimsFTPMetadata
from tests.conftest import get_callable_from_task


def test_get_relevant_file_dicts_returns_expected(mocker):
    get_relevant_file_dicts_fn = get_callable_from_task(claims_tasks.get_relevant_file_dicts)

    # Patch VERSIONING_DAG_RUN_PARAMS to a simple, predictable mapping
    mocker.patch.object(
        claims_tasks.GLOBAL_CONST,
        "VERSIONING_DAG_RUN_PARAMS",
        {"run_version": "v_default"},
    )

    # Fake SFTP / SSH client
    file_obj_1 = MagicMock(filename="file1.parquet")
    file_obj_2 = MagicMock(filename="file2.parquet")

    metadata_1 = ClaimsFTPMetadata(
        source="claims",
        date=pendulum.datetime(2024, 1, 10),
        filenames=["file1.parquet"],
        chunk=1,
    )
    metadata_2 = ClaimsFTPMetadata(
        source="claims",
        date=pendulum.datetime(2024, 1, 10),
        filenames=["file2.parquet"],
        chunk=2,
    )

    def fake_parse(file_obj):
        if file_obj is file_obj_1:
            return ClaimsFTPMetadata(
                source=metadata_1.source,
                date=metadata_1.date,
                filenames=list(metadata_1.filenames),
                chunk=metadata_1.chunk,
            )
        if file_obj is file_obj_2:
            return ClaimsFTPMetadata(
                source=metadata_2.source,
                date=metadata_2.date,
                filenames=list(metadata_2.filenames),
                chunk=metadata_2.chunk,
            )
        return None

    mocker.patch(
        "dags.delphi_claims_data.utils.claims_tasks.parse_claims_ftp_filename",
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
        "dags.delphi_claims_data.utils.claims_tasks.SSHHook",
    )
    mock_ssh = mock_ssh_cls.return_value
    mock_ssh.get_conn.return_value = fake_ssh_client

    context = {
        "ds_nodash": "20240110",
        "params": {"source_filter": "both", "run_version": "v_default"},
    }

    # Date range that includes both files
    result = get_relevant_file_dicts_fn(
        (pendulum.datetime(2024, 1, 1), pendulum.datetime(2024, 2, 1)), **context
    )

    # One aggregated dict for table_postfix "claims_202401"
    assert isinstance(result, list)
    assert len(result) == 1
    file_dict = result[0]

    assert file_dict["source_timestamp_key"] == "claims__2024_01_10t00_00"
    assert file_dict["filenames"] == ["file1.parquet", "file2.parquet"]

    # Ensure SFTP chdir was called to enter the FTP directory
    assert fake_sftp.chdir_calls[0] == claims_tasks.CONST.FTP_ROOT_DIR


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
        "dags.delphi_claims_data.utils.claims_tasks.SSHHook",
    )
    mock_ssh = mock_ssh_cls.return_value
    mock_ssh.get_conn.return_value = fake_ssh_client

    context = {
        "ds_nodash": "20240120",
        "params": {},
    }

    with pytest.raises(ValueError, match="No relevant data."):
        get_relevant_file_dicts_fn(
            (pendulum.parse("2024-01-01"), pendulum.parse("2024-02-01")), **context
        )


def test_get_relevant_file_dicts_source_filter(mocker):
    get_relevant_file_dicts_fn = get_callable_from_task(claims_tasks.get_relevant_file_dicts)

    mocker.patch.object(
        claims_tasks.GLOBAL_CONST,
        "VERSIONING_DAG_RUN_PARAMS",
        {},
    )

    file_obj_in = MagicMock(filename="in.csv.gz")
    file_obj_out = MagicMock(filename="out.csv.gz")

    def fake_parse(file_obj):
        if file_obj is file_obj_in:
            return ClaimsFTPMetadata(
                source="inpatient_adm",
                date=pendulum.parse("2024-01-10"),
                filenames=["in.csv.gz"],
            )
        if file_obj is file_obj_out:
            return ClaimsFTPMetadata(
                source="outpatient_ov",
                date=pendulum.parse("2024-01-10"),
                filenames=["out.csv.gz"],
            )
        return None

    mocker.patch(
        "dags.delphi_claims_data.utils.claims_tasks.parse_claims_ftp_filename",
        side_effect=fake_parse,
    )

    class FakeSFTPClient:
        def __init__(self, files):
            self._files = files
        def chdir(self, path): pass
        def listdir_attr(self):
            return self._files

    class FakeSSHClient:
        def __init__(self, sftp):
            self._sftp = sftp
        def open_sftp(self):
            return self._sftp

    fake_sftp = FakeSFTPClient([file_obj_in, file_obj_out])
    mock_ssh_cls = mocker.patch("dags.delphi_claims_data.utils.claims_tasks.SSHHook")
    mock_ssh_cls.return_value.get_conn.return_value = FakeSSHClient(fake_sftp)

    context = {"ds_nodash": "20240120", "params": {"source_filter": "inpatient_adm"}}
    result = get_relevant_file_dicts_fn(
        (pendulum.parse("2024-01-01"), pendulum.parse("2024-02-01")), **context
    )
    assert len(result) == 1
    assert result[0]["source"] == "inpatient_adm"
