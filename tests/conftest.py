import importlib
import io
import os
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast
from unittest.mock import MagicMock, patch

# Default to the repo root when direnv hasn't set it. Must run before any Airflow
# or DAG import, or Airflow falls back to ~/airflow.
os.environ.setdefault("AIRFLOW_HOME", str(Path(__file__).resolve().parents[1]))

import boto3
import jinja2
import polars as pl
import psycopg2
import pytest
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
from botocore.exceptions import ClientError
from dags.common.pipeline.hooks.postgres_hook_delphi import PostgresHookDelphi
from airflow.sdk import DAG


@dataclass
class TestCommonConstants:
    DEFAULT_DATE = datetime(2024,1,2,0,0,0)
    DEFAULT_DS_NODASH = DEFAULT_DATE.strftime("%Y%m%d")
    DEFAULT_TS_NODASH = DEFAULT_DATE.strftime("%Y%m%dT%H%M%S")
    DEFAULT_DS = DEFAULT_DATE.strftime("%Y-%m-%d")
    DEFAULT_TS = DEFAULT_DATE.strftime("%Y-%m-%dT%H:%M:%S")
    TEST_ROOT_DIR = Path(__file__).resolve().parent
    PROJ_DIR = TEST_ROOT_DIR.parent
    SQL_ROOT = PROJ_DIR / "include" / "sql"
    DATA_PATH_FULL = TEST_ROOT_DIR / "data" / "full"
    DATA_PATH_SAMPLE = TEST_ROOT_DIR / "data" / "sample"

CONSTS = TestCommonConstants()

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
SOCRATA_DATA_FILEPATH = list(Path(f"{CONSTS.TEST_ROOT_DIR}/data/sample/socrata").glob("*page.json"))
SOCRATA_METADATA_FILEPATH = list(Path(f"{CONSTS.TEST_ROOT_DIR}/data/sample/socrata").glob("*metadata.json"))
CENSUS_DATA_ROOT = f"{CONSTS.TEST_ROOT_DIR}/data/sample/census"


@pytest.fixture(autouse=True, scope="session")
def mock_airflow_connections():
    """Mock Airflow connections for testing."""
    from airflow.models import Connection
    def mock_get_connection(conn_id):
        if conn_id == "postgres_default":
            mock_conn = Connection(
                conn_id="postgres_default",
                conn_type="postgres",
                host="localhost",
                port=int(os.getenv("POSTGRES_PORT", 5432)),
                login="postgres",
                password="postgres",
                schema="postgres",
                extra=json.dumps({"connect_timeout": 5}),
            )
        elif conn_id == "aws_default":
            mock_conn = Connection(
                conn_id="aws_default",
                conn_type="aws",
                host="localhost",
                port=9000,
                extra={
                    "region_name": "us-east-1",
                    "aws_access_key_id": "localdev",
                    "aws_secret_access_key": "localdev4321!",
                    "bucket_name": "test-bucket",
                    "endpoint_url": "http://localhost:9000",
                }
            )
        elif conn_id == "socrata_default":
            mock_conn = Connection(
                conn_id="socrata_default",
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
        elif conn_id == "sftp_default":
            mock_conn = Connection(
                conn_id="sftp_default",
                conn_type="sftp",
                host="localhost",
                login="test_user",
                password="test_pass",
                port=2222,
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
        patch('airflow.sdk.bases.hook.BaseHook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.amazon.aws.hooks.s3.S3Hook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.postgres.hooks.postgres.PostgresHook.get_connection', side_effect=mock_get_connection),
        patch('airflow.providers.common.sql.hooks.sql.DbApiHook.get_connection', side_effect=mock_get_connection),
        # Custom hooks:
        patch('common.pipeline.hooks.postgres_hook_delphi.PostgresHookDelphi.get_connection', side_effect=mock_get_connection),
        patch('common.asset.hooks.socrata_hook.SocrataHook.get_connection', side_effect=mock_get_connection),
        patch('common.asset.hooks.census_hook.CensusHook.get_connection', side_effect=mock_get_connection),
    ):
        yield

@pytest.fixture
def test_dag():
    test_dag = DAG(
        "test_dag",
        schedule=None,
        start_date=datetime(2017,1,1),
    )
    yield test_dag
    test_dag.clear()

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
            connect_timeout=5,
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
            yield DagBag(dag_folder=f"{CONSTS.PROJ_DIR}/dags/", include_examples=False)
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")


@pytest.fixture
def mock_context():
    """Mock Airflow context if needed"""
    mock_ti = MagicMock()
    mock_ti.task.render_template.side_effect = lambda value, ctx: value
    return {
        "dag": MagicMock(),
        "task": MagicMock(),
        "ti": mock_ti,
        "ts": CONSTS.DEFAULT_TS,
        "execution_date": CONSTS.DEFAULT_TS,
        "ds_nodash": CONSTS.DEFAULT_DS_NODASH,
        "ts_nodash": CONSTS.DEFAULT_TS_NODASH,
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


class _UnclosableConnection:
    """Proxy that prevents Airflow's DbHook run()/get_records()/etc. from closing the connection.

    This allows us to reuse the same connection across multiple calls in a test,
    which speeds up our test suite (especially the versioning tests).
    """

    def __init__(self, conn):
        object.__setattr__(self, "_conn", conn)

    def close(self):
        # Rollback instead and leave a clean state.
        self._conn.rollback()

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def __setattr__(self, name, value):
        # Rollback before changing autocommit.
        if name == "autocommit":
            self._conn.rollback()
        setattr(self._conn, name, value)


@pytest.fixture(scope="session")
def pg_hook_delphi(mock_airflow_connections):
    """Create a Postgres hook for testing or skip if not available."""
    try:
        pg_hook = PostgresHookDelphi()
        real_conn = pg_hook.get_conn()
        pg_hook.get_conn = lambda: _UnclosableConnection(real_conn)

        pg_hook.run("CREATE SCHEMA IF NOT EXISTS test_schema;")
        yield pg_hook
        pg_hook.run("DROP SCHEMA IF EXISTS test_schema CASCADE;")
    except psycopg2.OperationalError as e:
        pytest.skip(f"Could not connect to Postgres database: {e}")
    finally:
        if "real_conn" in locals():
            real_conn.close()


@pytest.fixture
def minio_client(mock_airflow_connections):
    """Create a MinIO client for testing or skip if not available.

    See the tests in tests/common/test_data_loading.py e.g. `test_s3_to_postgres_csv`
    for examples of how to use this fixture.
    """
    from airflow.sdk.bases.hook import BaseHook

    conn = BaseHook.get_connection("aws_default")
    try:
        # This should match our local dev Minio settings.
        client = boto3.client(
            "s3",
            endpoint_url=f"http://{conn.host}:{conn.port}",
            aws_access_key_id=conn.extra_dejson["aws_access_key_id"],
            aws_secret_access_key=conn.extra_dejson["aws_secret_access_key"],
            region_name=conn.extra_dejson["region_name"],
        )
        client.list_buckets()  # Test the connection.
        yield client
    except (ClientError, Exception) as e:
        pytest.skip(f"Could not connect to MinIO service: {e}")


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
def sample_ragged_csv_data():
    """Sample dirty CSV data for testing"""
    return """id,name,age,score
1,Alice,25,95.5
2,Bob,30,87.2,Test
3,Charlie,35,92.1,
5,Manny,34,2,Test,0,0.3"""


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
    pg_hook.run(f"DROP TABLE IF EXISTS {table_name}; CREATE TABLE {table_name} ({', '.join(column_defs)});")


def get_table_data(pg_hook, table_name, output_type: Literal["records", "polars"]):
    """Helper to get all data from a table as a Polars DataFrame"""
    return get_table_data_query(pg_hook, f"SELECT * FROM {table_name}", output_type)


def get_table_data_query(pg_hook, query, output_type: Literal["records", "polars"]):
    """Helper to get all data from a table as a Polars DataFrame"""
    if output_type == "records":
        return cast(list[tuple], pg_hook.get_records(query))
    elif output_type == "polars":
        return cast(pl.DataFrame, pg_hook.get_df(query, df_type="polars"))
    else:
        raise ValueError(f"Invalid type: {output_type}")


# Template an SQL file.
def template_sql_file(sql_file: Path, params: dict):
    with open(sql_file, "r") as f:
        sql = f.read()
    return jinja2.Template(sql).render(**params)


# Template and run an SQL file.
def run_sql_file(pg_hook, sql_file: Path, params: dict):
    pg_hook.run(template_sql_file(sql_file, params))


# Load raw CSV file into a Postgres table.
def load_csv_to_postgres(pg_hook, file_name: Path, source_table_name: str):
    pg_hook.write_csv_file_to_postgres(file_name.as_posix(), source_table_name, mode="create")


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


def get_callable_from_task(task_obj):
    """
    Extract the underlying Python callable from an Airflow SDK task decorator.

    When a function is decorated with @task from airflow.sdk, it returns a Task object
    rather than the function itself. This helper extracts the original function so it
    can be tested directly without Airflow's task execution framework.

    Parameters
    ----------
    task_obj : Any
        The task object (may be a function or a Task wrapper)

    Returns
    -------
    callable
        The underlying Python callable function
    """
    import inspect

    if inspect.isfunction(task_obj):
        return task_obj

    # Common attribute names that may hold the wrapped function
    for attr in ("__wrapped__", "function", "python_callable", "callable", "_func", "fn"):
        candidate = getattr(task_obj, attr, None)
        if candidate is not None and inspect.isfunction(candidate):
            return candidate

    # Fall back to the object itself (may still be callable)
    return task_obj
