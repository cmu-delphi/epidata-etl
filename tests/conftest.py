import importlib
import io
import json
from typing import Literal
from pathlib import Path
from unittest.mock import MagicMock, patch

import boto3
import psycopg2
import pytest
from airflow.providers.postgres.hooks.postgres import PostgresHook
from botocore.exceptions import ClientError
from dags.common.hooks.postgres_hook_delphi import PostgresHookDelphi

PROJ_DIR = Path(__file__).resolve().parent.parent
TEST_ROOT_DIR = Path(__file__).resolve().parent
# List all DAGs to test.
DAG_IDS = [
    "geomap",
    "nhsn_prelim",
    "nhsn_regular",
    "nndss",
    "nssp",
    "nwss_wastewater",
    "pipeline_init",
    "population",
    "quartz",
]
INDICATOR_DAGS = [id for id in DAG_IDS if "init" not in id]
SAMPLE_DATA_FILEPATH =  f"{TEST_ROOT_DIR}/data/sample"
SOCRATA_DATA_FILEPATH = list(Path(f"{SAMPLE_DATA_FILEPATH}/socrata").glob("*page.json"))
SOCRATA_METADATA_FILEPATH = list(Path(f"{SAMPLE_DATA_FILEPATH}/socrata").glob("*metadata.json"))
CENSUS_DATA_ROOT = f"{SAMPLE_DATA_FILEPATH}/census"


@pytest.fixture(autouse=True)
def mock_airflow_connections():
    """Mock Airflow connections for testing."""
    from airflow.models import Connection
    def mock_get_connection(conn_id):
        if conn_id == "postgres_default":
            mock_conn = Connection(
                conn_id="postgres_default",
                conn_type="postgres",
                host="localhost",
                port=5432,
                login="postgres",
                password="postgres",
                extra=json.dumps({"connect_timeout": 1}),
            )
        elif conn_id == "aws_default":
            mock_conn = Connection(
                conn_id="aws_default",
                conn_type="aws",
                login="test_user",
                password="test_pass",
                host="localhost",
                port=9000,
                extra={
                    "region_name": "us-east-1",
                    "aws_access_key_id": "test_access_key",
                    "aws_secret_access_key": "test_secret_key",
                    "bucket_name": "test-bucket",
                    "endpoint_url": "http://localhost:9000",
                }
            )
        elif conn_id == "socrata_conn_id":
            mock_conn = Connection(
                conn_id="socrata_conn_id",
                conn_type="http",
                host="localhost",
                password="fake_app_token",
            )
        elif conn_id == "census_default":
            mock_conn = Connection(
                conn_id="census_default",
                conn_type="generic",
                password="testing123",
            )
        elif conn_id == "gcp_conn_default":
            mock_conn = Connection(
                conn_id="gcp_conn_default",
                conn_type="gcp"
            )
        else:
            raise ValueError(f"Unknown connection ID: {conn_id}")
        return mock_conn

    with (
        # Patch every hook's get_connection method. This is a hack, since you
        # have to patch where the connection is used, but I don't know a better
        # way. See:
        # https://nedbatchelder.com/blog/201908/why_your_mock_doesnt_work.html
        # Built-in hooks:
        patch('airflow.hooks.base.BaseHook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.amazon.aws.hooks.s3.S3Hook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.postgres.hooks.postgres.PostgresHook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.common.sql.hooks.sql.DbApiHook.get_connection', side_effect=mock_get_connection),
        # Custom hooks:
        patch('common.hooks.postgres_hook_delphi.PostgresHookDelphi.get_connection', side_effect=mock_get_connection),
        patch('common.hooks.s3_hook_delphi.S3HookDelphi.get_connection', side_effect=mock_get_connection),
        patch('common.hooks.socrata_hook.SocrataHook.get_connection', side_effect=mock_get_connection),
        patch('common.hooks.census_hook.CensusHook.get_connection', side_effect=mock_get_connection),
    ):
        yield


@pytest.fixture
def dagbag():
    """Fixture to load the DAGs from the dags folder."""
    try:
        # Test if database is available.
        conn = psycopg2.connect(
            host="localhost",
            port=5432,
            user="postgres",
            password="postgres",
            dbname="postgres",
            connect_timeout=1,
        )

        # Check if Airflow tables exist (specifically the dag table)
        with conn.cursor() as cursor:
            cursor.execute("SELECT * FROM dag LIMIT 1")
            dag_table_exists = cursor.fetchone() is not None
            print(dag_table_exists)
        conn.close()

        if dag_table_exists:
            # Import DagBag, now that we know the real database is available
            from airflow.models import DagBag
            yield DagBag(dag_folder=f"{PROJ_DIR}/dags/", include_examples=False)
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")


@pytest.fixture
def mock_context():
    """Mock Airflow context if needed"""
    return {
        "dag": MagicMock(),
        "task": MagicMock(),
        "ts": "2024-01-01T00:00:00",
        "execution_date": "2024-01-01T00:00:00",
        "ds_nodash": "20240101",
        # add any other context vars you might need
    }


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
def postgres_conn(mock_airflow_connections):
    """Create a Postgres connection for testing or skip if not available.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    from airflow.models import Connection
    conn = Connection.get_connection("postgres_default")
    try:
        # TODO: Make this read .envrc or whatever local config we settle on.
        # Test if database is available.
        conn = psycopg2.connect(
            host=conn.host,
            port=conn.port,
            user=conn.login,
            password=conn.password,
            dbname=conn.schema,
            connect_timeout=conn.extra_dejson["connect_timeout"],
        )
        yield conn
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")
    finally:
        if "conn" in locals():
            conn.close()


@pytest.fixture
def pg_hook(mock_airflow_connections):
    """Create a Postgres hook that connects to the default local testing Postgres database.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    try:
        pg_hook = PostgresHook()
        pg_hook.get_conn() # Test the connection.
        pg_hook.run("CREATE SCHEMA IF NOT EXISTS test_schema;")
        yield pg_hook
        pg_hook.run("DROP SCHEMA IF EXISTS test_schema CASCADE;")
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")


@pytest.fixture
def pg_hook_delphi(mock_airflow_connections):
    """Create a Postgres hook for testing or skip if not available."""
    try:
        pg_hook = PostgresHookDelphi()
        pg_hook.run("CREATE SCHEMA IF NOT EXISTS test_schema;")
        yield pg_hook
        pg_hook.run("DROP SCHEMA IF EXISTS test_schema CASCADE;")
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")


@pytest.fixture
def minio_client(mock_airflow_connections):
    """Create a MinIO client for testing or skip if not available.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    from airflow.models import Connection
    conn = Connection.get_connection("aws_default")
    try:
        # This should match our local dev Minio settings.
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{conn.host}:{conn.port}",
            aws_access_key_id=conn.login,
            aws_secret_access_key=conn.password,
            region_name=conn.extra_dejson["region_name"],
        )
        client.list_buckets() # Test the connection.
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
def date_schema_types():
    """Sample date schema for testing. See csv_screwy_dates."""
    return {"normal": "date", "slashes":"date", "slashes_extra":"date","datetime_treat_as_date":"date","datetime_treat_as":"timestamp"}

@pytest.fixture
def csv_screwy_dates():
    """CSV data with dates and datetimes, each row being the same."""
    return """normal,slashes,slashes_extra,datetime_treat_as_date,datetime_treat_as
2025-05-01,2025/05/01,2025/05/01,2025-05-01T00:00:00.000,2025-05-01T00:00:00.000
2008-02-29,2008/02/29,2008/02/29,2008-02-29T00:00:00.000,2008-02-29T00:00:00.000
2007-02-28,2007/02/28,2007/02/28,2007-02-28T00:00:00.000,2007-02-28T00:00:00.000"""



@pytest.fixture
def sample_json_data():
    """JSON data for testing"""
    return [
        {"id": 1, "name": "Alice", "age": 25, "score": 95.5},
        {"id": 2, "name": "Bob", "age": 30, "score": 87.2},
        {"id": 3, "name": "Charlie", "age": 35, "score": 92.1},
    ]


@pytest.fixture
def sample_parquet_data():
    """Sample Parquet data for testing as bytes"""
    import polars as pl
    import io

    # Create sample data as Polars DataFrame
    df = pl.DataFrame([
        {"id": 1, "name": "Alice", "age": 25, "score": 95.5},
        {"id": 2, "name": "Bob", "age": 30, "score": 87.2},
        {"id": 3, "name": "Charlie", "age": 35, "score": 92.1},
    ])

    # Convert to parquet bytes
    buffer = io.BytesIO()
    df.write_parquet(buffer)
    return buffer.getvalue()


def create_postgres_table(pg_hook, schema_types, table_name):
    """Create a schema and table in Postgres for testing"""
    column_defs = [f"{k} {v}" for k, v in schema_types.items()]
    pg_hook.run(f"CREATE TABLE {table_name} ({', '.join(column_defs)});")


def get_table_data(pg_hook, table_name, type: Literal["records", "pandas", "polars"]):
    """Helper to get all data from a table as a Polars DataFrame"""
    if type == "records":
        return pg_hook.get_records(f"SELECT * FROM {table_name}")
    elif type == "pandas":
        return pg_hook.get_df(f"SELECT * FROM {table_name}", df_type="pandas")
    elif type == "polars":
        return pg_hook.get_df(f"SELECT * FROM {table_name}", df_type="polars")
    else:
        raise ValueError(f"Invalid type: {type}")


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
