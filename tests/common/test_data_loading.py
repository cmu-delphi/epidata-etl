"""Tests for the data loading functions."""

import csv
import gzip
import io
from unittest import mock

import pytest
import requests
from airflow.sdk.exceptions import AirflowFailException

from dags.common.asset.utils.data_loading import (
    concat_csvs_from_s3_to_s3,
    load_dict_iterator_to_s3_csv_gz,
    load_from_bigquery_to_s3,
    load_from_http_to_s3,
    load_from_sftp_to_postgres,
    load_from_sftp_to_s3,
    load_from_socrata_to_s3,
    load_list_iterator_to_s3_csv_gz,
)


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
def test_load_list_iterator_to_s3_csv_gz(mock_load_file):
    """Test saving list of lists to S3 as compressed CSV.

    Verifies that the actual file content is correctly written as gzipped CSV.
    """
    test_data = [["key1", "key2", "key3", "key4", "key5"], ["value1", "value2", None, "", 123]]

    # Capture the file content when load_file is called
    captured_content = {}
    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured_content["bytes"] = f.read()
    mock_load_file.side_effect = capture_file

    load_list_iterator_to_s3_csv_gz(
        aws_conn_id="aws_default", data=iter(test_data), key="test-key", bucket="test-bucket"
    )

    # Decompress and parse the CSV
    with gzip.open(io.BytesIO(captured_content["bytes"]), "rt", encoding="utf-8") as f:
        reader = csv.reader(f)
        rows = list(reader)

    # Verify header and data rows
    assert len(rows) == 2
    assert rows[0] == ["key1", "key2", "key3", "key4", "key5"]
    # Note: CSV writer converts None to empty string and numbers to strings
    assert rows[1] == ["value1", "value2", "", "", "123"]


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
def test_load_dict_iterator_to_s3_csv_gz(mock_load_file):
    """Test saving list of dicts to S3 as compressed CSV.

    Verifies that the actual file content is correctly written as gzipped CSV.
    """
    test_data = [
        {"key1": "value1", "key2": "value2", "key3": "value3"},
        {"key1": "value4", "key2": None, "key3": ""}
    ]

    # Capture the file content when load_file is called
    captured_content = {}
    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured_content["bytes"] = f.read()
    mock_load_file.side_effect = capture_file

    load_dict_iterator_to_s3_csv_gz(
        aws_conn_id="aws_default", data=test_data, key="test-key", bucket="test-bucket"
    )

    # Decompress and parse the CSV
    with gzip.open(io.BytesIO(captured_content["bytes"]), "rt", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)

    # Verify data rows
    assert len(rows) == 2
    assert rows[0] == {"key1": "value1", "key2": "value2", "key3": "value3"}
    # CSV DictReader returns None values as empty strings
    assert rows[1] == {"key1": "value4", "key2": "", "key3": ""}


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
@mock.patch("dags.common.asset.hooks.socrata_hook.SocrataHook.get_data")
def test_load_from_socrata_to_s3(mock_get_data, mock_load_file):
    """Test loading data from Socrata to S3 as gzipped CSV.

    Verifies that data is streamed, compressed, and written correctly.
    """
    # Mock the Socrata response with streaming chunks
    test_csv_data = b"col1,col2,col3\nvalue1,value2,value3\nvalue4,value5,value6"
    mock_response = mock.Mock()
    mock_response.status_code = 200
    mock_response.iter_content = mock.Mock(return_value=[test_csv_data[i:i+10] for i in range(0, len(test_csv_data), 10)])
    mock_get_data.return_value = mock_response

    # Capture the file content when load_file is called
    captured_content = {}
    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured_content["bytes"] = f.read()
    mock_load_file.side_effect = capture_file

    load_from_socrata_to_s3(
        aws_conn_id="aws_default",
        socrata_conn_id="socrata_default",
        dataset_id="test-dataset",
        s3_bucket="test-bucket",
        s3_key="test-key.csv.gz"
    )

    # Verify the file content
    with gzip.open(io.BytesIO(captured_content["bytes"]), "rt", encoding="utf-8") as f:
        content = f.read()

    assert content == test_csv_data.decode("utf-8")


@mock.patch("google.cloud.bigquery_storage.BigQueryReadClient")
@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
@mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_credentials")
@mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_client")
def test_load_from_bigquery_to_s3(mock_get_client, mock_get_credentials, mock_load_file, mock_read_client):
    """Test loading data from BigQuery to S3 as CSV.

    Verifies that Arrow record batches are streamed to gzipped CSV correctly.
    """
    import pyarrow as pa

    # Results stream back as Arrow record batches via the Storage Read API.
    batch = pa.RecordBatch.from_pydict(
        {"col1": ["value1", "value2"], "col2": [123, 456], "col3": [None, "value3"]}
    )
    mock_result = mock.MagicMock()
    mock_result.total_rows = 2
    mock_result.to_arrow_iterable.return_value = iter([batch])

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_result

    mock_client = mock.MagicMock()
    mock_client.query.return_value = mock_query_job
    mock_get_client.return_value = mock_client

    # Capture the file content when load_file is called
    captured_content = {}
    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured_content["bytes"] = f.read()
    mock_load_file.side_effect = capture_file

    load_from_bigquery_to_s3(
        aws_conn_id="aws_default",
        gcp_conn_id="gcp_conn_default",
        bigquery_sql="SELECT * FROM test_table",
        s3_bucket="test-bucket",
        s3_key="test-key.csv"
    )

    # Parse the gzipped CSV to verify structure
    decompressed = gzip.decompress(captured_content["bytes"]).decode("utf-8")
    rows = list(csv.DictReader(io.StringIO(decompressed)))
    assert len(rows) == 2
    assert rows[0]["col1"] == "value1"
    assert rows[0]["col2"] == "123"
    assert rows[1]["col2"] == "456"


def _capture_upload(mock_load_file):
    captured = {}

    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured["bytes"] = f.read()

    mock_load_file.side_effect = capture_file
    return captured


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
@mock.patch("dags.common.core.http_retry.requests.request")
def test_load_from_http_to_s3(mock_request, mock_load_file):
    """Data is streamed through to S3 without modification."""
    test_data = b"col1,col2\nvalue1,value2\nvalue3,value4"
    mock_response = mock.Mock()
    mock_response.iter_content = mock.Mock(return_value=[test_data[i : i + 10] for i in range(0, len(test_data), 10)])
    mock_request.return_value = mock_response
    captured = _capture_upload(mock_load_file)

    load_from_http_to_s3(
        aws_conn_id="aws_default",
        url="https://example.com/data/test.csv",
        s3_bucket="test-bucket",
        s3_key="test-key.csv",
    )

    assert captured["bytes"] == test_data


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
@mock.patch("dags.common.core.http_retry.requests.request")
def test_load_from_http_to_s3_gzipped(mock_request, mock_load_file):
    test_data = b"col1,col2\nvalue1,value2\nvalue3,value4"
    mock_response = mock.Mock()
    mock_response.iter_content = mock.Mock(return_value=[test_data])
    mock_request.return_value = mock_response
    captured = _capture_upload(mock_load_file)

    load_from_http_to_s3(
        aws_conn_id="aws_default",
        url="https://example.com/data/test.csv",
        s3_bucket="test-bucket",
        s3_key="test-key.csv.gz",
        gzip_content=True,
    )

    assert gzip.decompress(captured["bytes"]) == test_data


@mock.patch("dags.common.core.http_retry.requests.request")
def test_load_from_http_to_s3_404_fails_dag(mock_request):
    """A non-transient HTTP error fails the DAG instead of being retried."""
    mock_response = mock.Mock()
    mock_response.status_code = 404
    mock_response.raise_for_status.side_effect = requests.HTTPError(response=mock_response)
    mock_request.return_value = mock_response

    with pytest.raises(AirflowFailException):
        load_from_http_to_s3(
            aws_conn_id="aws_default",
            url="https://example.com/data/test.csv",
            s3_bucket="test-bucket",
            s3_key="test-key.csv",
        )
    mock_request.assert_called_once()


@mock.patch("dags.common.pipeline.hooks.postgres_hook_delphi.PostgresHookDelphi.write_csv_file_to_postgres")
@mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn")
def test_load_from_sftp_to_postgres(mock_get_conn, mock_write_csv):
    """Test loading CSV from SFTP to Postgres.

    Verifies that file is downloaded from SFTP and loaded to Postgres.
    """
    # Mock SFTP client
    test_csv_content = b"col1,col2\nvalue1,value2\nvalue3,value4"

    mock_sftp = mock.Mock()
    def mock_sftp_get(remote_file, local_file):
        # Write test content to the local temp file
        with open(local_file, "wb") as f:
            f.write(test_csv_content)
    mock_sftp.get = mock_sftp_get
    mock_sftp.chdir = mock.Mock()

    mock_paramiko_client = mock.Mock()
    mock_paramiko_client.open_sftp.return_value = mock_sftp
    mock_get_conn.return_value = mock_paramiko_client

    load_from_sftp_to_postgres(
        sftp_conn_id="sftp_default",
        postgres_conn_id="postgres_default",
        remote_rootdir="/data",
        remote_filename="test.csv",
        postgres_table_name="test_table",
        mode="append",
    )

    # Verify the postgres write was called with correct table name
    call_args = mock_write_csv.call_args
    assert call_args[1]["postgres_table_name"] == "test_table"
    assert call_args[1]["mode"] == "append"


@mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file")
@mock.patch("airflow.providers.ssh.hooks.ssh.SSHHook.get_conn")
def test_load_from_sftp_to_s3(mock_get_conn, mock_load_file):
    """Test loading CSV from SFTP to S3.

    Verifies that file is downloaded from SFTP and uploaded to S3.
    """
    # Mock SFTP client
    test_csv_content = b"col1,col2\nvalue1,value2\nvalue3,value4"
    mock_sftp = mock.Mock()
    def mock_sftp_get(remote_file, local_file):
        # Write test content to the local temp file
        with open(local_file, "wb") as f:
            f.write(test_csv_content)
    mock_sftp.get = mock_sftp_get
    mock_sftp.chdir = mock.Mock()

    mock_paramiko_client = mock.Mock()
    mock_paramiko_client.open_sftp.return_value = mock_sftp
    mock_get_conn.return_value = mock_paramiko_client

    # Capture the file content when load_file is called
    captured_content = {}
    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured_content["bytes"] = f.read()
    mock_load_file.side_effect = capture_file

    load_from_sftp_to_s3(
        sftp_conn_id="sftp_default",
        aws_conn_id="aws_default",
        remote_rootdir="/data",
        remote_filename="test.csv",
        s3_bucket="test-bucket",
        s3_key="test-key.csv"
    )

    # Verify the file content
    assert captured_content["bytes"] == test_csv_content


@mock.patch("airflow.providers.google.cloud.hooks.bigquery.BigQueryHook.get_client")
def test_load_from_bigquery_to_s3_empty_result(mock_get_client):
    """Test that loading empty result from BigQuery raises an error.

    Verifies that the function fails fast when no data is available.
    """
    from airflow.sdk.exceptions import AirflowFailException

    # Mock empty row iterator
    mock_row_iterator = mock.MagicMock()
    mock_row_iterator.total_rows = 0

    mock_query_job = mock.MagicMock()
    mock_query_job.result.return_value = mock_row_iterator

    mock_client = mock.MagicMock()
    mock_client.query.return_value = mock_query_job
    mock_get_client.return_value = mock_client

    # Should raise AirflowFailException for empty data
    try:
        load_from_bigquery_to_s3(
            aws_conn_id="aws_default",
            gcp_conn_id="gcp_conn_default",
            bigquery_sql="SELECT * FROM empty_table",
            s3_bucket="test-bucket",
            s3_key="test-key.csv"
        )
        assert False, "Expected AirflowFailException"
    except AirflowFailException as e:
        assert "zero rows" in str(e).lower()


def _http_error(status_code):
    import requests

    response = mock.Mock()
    response.status_code = status_code
    response.headers = {}
    return requests.exceptions.HTTPError(f"{status_code} error", response=response)


@mock.patch("dags.common.asset.hooks.socrata_hook.SocrataHook.get_data")
def test_load_from_socrata_to_s3_4xx_error(mock_get_data):
    """Test that a 4xx from Socrata raises AirflowFailException (no retry)."""
    import pytest
    from airflow.sdk.exceptions import AirflowFailException

    mock_get_data.side_effect = _http_error(404)

    with pytest.raises(AirflowFailException, match="404"):
        load_from_socrata_to_s3(
            aws_conn_id="aws_default",
            socrata_conn_id="socrata_default",
            dataset_id="nonexistent-dataset",
            s3_bucket="test-bucket",
            s3_key="test-key.csv.gz",
        )


@mock.patch("dags.common.asset.hooks.socrata_hook.SocrataHook.get_data")
def test_load_from_socrata_to_s3_5xx_error(mock_get_data):
    """Test that a transient 5xx re-raises as-is so Airflow task retries apply."""
    import pytest
    import requests

    mock_get_data.side_effect = _http_error(503)

    with pytest.raises(requests.exceptions.HTTPError):
        load_from_socrata_to_s3(
            aws_conn_id="aws_default",
            socrata_conn_id="socrata_default",
            dataset_id="some-dataset",
            s3_bucket="test-bucket",
            s3_key="test-key.csv.gz",
        )


def _run_concat(objects: dict[str, bytes], keys: list[str]) -> bytes:
    """Run concat_csvs_from_s3_to_s3 against in-memory objects and return the uncompressed upload."""
    def download_file(bucket, key, filename):
        with open(filename, "wb") as f:
            f.write(objects[key])

    captured = {}

    def capture_file(filename, **kwargs):
        with open(filename, "rb") as f:
            captured["bytes"] = f.read()

    with (
        mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_conn") as mock_get_conn,
        mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file", side_effect=capture_file),
    ):
        mock_get_conn.return_value.download_file.side_effect = download_file
        concat_csvs_from_s3_to_s3(
            source_aws_conn_id="stash",
            dest_aws_conn_id="lake",
            source_bucket="stash-bucket",
            source_keys=keys,
            dest_bucket="lake-bucket",
            dest_key="out.csv.gz",
            gzip_content=True,
        )
    return gzip.decompress(captured["bytes"])


def test_concat_csvs_from_s3_to_s3_keeps_one_header():
    objects = {
        "a.csv": b"\xef\xbb\xbfid,value\r\n1,x\r\n2,y",
        "b.csv": b"\xef\xbb\xbfid,value\r\n3,z\r\n",
    }

    body = _run_concat(objects, ["a.csv", "b.csv"])

    assert body == b"\xef\xbb\xbfid,value\r\n1,x\r\n2,y\n3,z\r\n"


def test_concat_csvs_from_s3_to_s3_single_object_is_unchanged():
    objects = {"a.csv": b"\xef\xbb\xbfid,value\r\n1,x\r\n"}

    assert _run_concat(objects, ["a.csv"]) == objects["a.csv"]


def test_concat_csvs_from_s3_to_s3_header_only_object_adds_no_rows():
    objects = {"a.csv": b"id,value\n1,x\n", "b.csv": b"id,value"}

    assert _run_concat(objects, ["a.csv", "b.csv"]) == b"id,value\n1,x\n"


def test_concat_csvs_from_s3_to_s3_rejects_different_headers():
    objects = {"a.csv": b"id,value\n1,x\n", "b.csv": b",id,value\n0,3,z\n"}

    with pytest.raises(ValueError, match="does not match"):
        _run_concat(objects, ["a.csv", "b.csv"])
