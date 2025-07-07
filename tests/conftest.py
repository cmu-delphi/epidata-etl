import copy
import importlib
import io
import json
import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import boto3
import psycopg2
import pytest
from airflow.models import Connection, DagBag
from botocore.exceptions import ClientError

PROJ_DIR = Path(__file__).resolve().parent.parent
TEST_ROOT_DIR = Path(__file__).resolve().parent
DAGS_PATH = Path(PROJ_DIR / "dags").glob("delphi*/*.py")

DAG_IDS = [file.stem for file in DAGS_PATH if file.stem != "__init__"]
INDICATOR_DAGS = [id for id in DAG_IDS if "init" not in id]

SOCRATA_DATA_FILEPATH = list(Path(f"{TEST_ROOT_DIR}/data/sample/socrata").glob("*page.json"))

SOCRATA_METADATA_FILEPATH = list(Path(f"{TEST_ROOT_DIR}/data/sample/socrata").glob("*metadata.json"))

CENSUS_DATA_ROOT = TEST_ROOT_DIR / "data" / "sample" / "census"

@pytest.fixture
def dagbag():
    """Fixture to load the DAGs from the dags folder."""
    return DagBag(dag_folder=f"{PROJ_DIR}/dags/", include_examples=False)


@pytest.fixture
def mock_context():
    """Mock Airflow context if needed"""
    return copy.deepcopy(
        {
            "dag": MagicMock(),
            "task": MagicMock(),
            "ts": "2024-01-01T00:00:00",
            "execution_date": "2024-01-01T00:00:00",
            "ds_nodash": "20240101",
            # add any other context vars you might need
        }
    )


@pytest.fixture
def source_to_column_dicts():
    """
    mapping of source to column dicts.
    All source has a column dict, but not rename_column_dict
    ie)
    {
        "nssp":{
            "column_dict": {...},
            "rename_dict": {...}
        },
        ...
    }
    """
    source_columns = dict()
    for filepath in SOCRATA_DATA_FILEPATH:
        source = [s for s in INDICATOR_DAGS if s in filepath.stem][0]
        column_dict_name = "ALL_SOCRATA_COLUMNS"
        entry_dict = dict()
        if source == "nwss_wastewater":
            dataset = filepath.stem.split(source)[1].split("_")[1].upper()
            column_dict_name = f"{dataset}_{column_dict_name}"
        column_dict = getattr(
            importlib.import_module(f"delphi_{source}.utils.constants"),
            column_dict_name,
        )
        entry_dict["column_dict"] = column_dict
        source_columns[filepath.stem] = entry_dict
    return source_columns


@pytest.fixture
def mock_s3_conn(mocker):
    mock_connection = Connection(
        conn_type="aws",
        login="user",
        password="secret",
        host="localhost",
        extra=json.dumps(
            {
                "region_name": "us-east-1",
                "aws_access_key_id": "test_access_key",
                "aws_secret_access_key": "test_secret_key",
            }
        ),
    )
    mock_connection_uri = mock_connection.get_uri()
    mocker.patch.dict(os.environ, {"AIRFLOW_CONN_AWS_DEFAULT": mock_connection_uri})
    return mock_connection



@pytest.fixture
def mock_socrata_conn(mocker):
    mock_connection = Connection(
        conn_type="http",
        login="user",
        host="localhost",
        password="fake_app_token",  # This will be used as the app token
    )
    mock_connection_uri = mock_connection.get_uri()
    mocker.patch.dict(os.environ, {"AIRFLOW_CONN_SOCRATA_CONN_ID": mock_connection_uri})
    return mock_connection


@pytest.fixture
def postgres_conn():
    """Create a Postgres connection for testing or skip if not available.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    try:
        conn = psycopg2.connect(
            host="localhost",
            port=5432,
            user="postgres",
            password="postgres",
            dbname="postgres",
            connect_timeout=1,  # Timeout after 1 second to keep tests fast
        )
        yield conn
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")
    finally:
        if "conn" in locals():
            conn.close()


@pytest.fixture
def minio_client():
    """Create a MinIO client for testing or skip if not available.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    try:
        client = boto3.client(
            "s3",
            endpoint_url="http://localhost:9000",
            aws_access_key_id="localdev",
            aws_secret_access_key="localdev4321!",
            region_name="us-east-1",
        )
        # Test connection
        client.list_buckets()
        yield client
    except (ClientError, Exception) as e:
        pytest.skip(f"Could not connect to MinIO service: {e}")


@pytest.fixture
def schema_types():
    """Sample schema for testing"""
    return {"id": "int4", "name": "text", "age": "int4", "score": "float8"}


@pytest.fixture
def sample_schema_types():
    """Sample schema for testing (alias for schema_types)"""
    return {"id": "int4", "name": "text", "age": "int4", "score": "float8"}


@pytest.fixture
def sample_csv_data():
    """Sample CSV data for testing"""
    return """id,name,age,score
1,Alice,25,95.5
2,Bob,30,87.2
3,Charlie,35,92.1"""


@pytest.fixture
def wrong_order_csv_data():
    """CSV data with columns in different order than schema"""
    return """score,name,id,age
95.5,Alice,1,25
87.2,Bob,2,30
92.1,Charlie,3,35"""


@pytest.fixture
def sample_json_data():
    """JSON data for testing"""
    return [
        {"id": 1, "name": "Alice", "age": 25, "score": 95.5},
        {"id": 2, "name": "Bob", "age": 30, "score": 87.2},
        {"id": 3, "name": "Charlie", "age": 35, "score": 92.1},
    ]


@pytest.fixture
def mock_aws_creds():
    """Mock AWS credentials"""
    with patch("dags.common.operators.s3_postgres_operator.get_aws_creds_for_polars") as mock_creds:
        mock_creds.return_value = {"access_key": "test", "secret_key": "test"}
        yield mock_creds


def create_postgres_table(postgres_conn, schema_types, schema_name, table_name):
    """Create a schema and table in Postgres for testing"""
    if postgres_conn is None:
        pytest.skip("Could not connect to Postgres database")

    with postgres_conn.cursor() as cursor:
        column_defs = [f"{k} {v}" for k, v in schema_types.items()]
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")
        cursor.execute(f"CREATE TABLE {schema_name}.{table_name} ({', '.join(column_defs)});")
        postgres_conn.commit()


def get_table_data(postgres_conn, table_name):
    """Helper to get all data from a table as list of tuples"""
    with postgres_conn.cursor() as cursor:
        cursor.execute(f"SELECT * FROM {table_name}")
        result = cursor.fetchall()
    return result


def create_minio_bucket(minio_client, bucket_name):
    """Create a bucket in MinIO for testing"""
    if minio_client is None:
        pytest.skip("Could not connect to MinIO service")

    try:
        minio_client.create_bucket(Bucket=bucket_name)
    except ClientError as e:
        if e.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
            raise


def add_minio_files(minio_client, bucket_name, files):
    """
    Add files to a MinIO bucket for testing.

    Parameters
    ----------
    minio_client : boto3.client
        MinIO client instance
    bucket_name : str
        Name of the bucket to upload files to
    files : dict
        Dictionary mapping file keys to file contents.
        Contents can be:
        - str: text data
        - bytes: binary data
        - dict/list: JSON data (will be serialized)
    """
    if minio_client is None:
        pytest.skip("Could not connect to MinIO service")

    for key, content in files.items():
        if isinstance(content, (dict, list)):
            # Handle JSON data
            body = json.dumps(content, default=str).encode("utf-8")
        elif isinstance(content, str):
            # Handle text data
            body = content.encode("utf-8")
        elif isinstance(content, bytes) or isinstance(content, io.BytesIO):
            # Handle binary data
            body = content
        else:
            raise ValueError(f"Unsupported file content type: {type(content)}")

        minio_client.put_object(Bucket=bucket_name, Key=key, Body=body)
