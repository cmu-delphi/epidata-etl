import copy
import importlib
import os
from pathlib import Path
from unittest.mock import MagicMock
import json

import pytest
from airflow.models import Connection, DagBag

PROJ_DIR = Path(__file__).resolve().parent.parent
TEST_ROOT_DIR = Path(__file__).resolve().parent
VAR_PATH = Path(TEST_ROOT_DIR / "data/test_variables.json")
DAGS_PATH = Path(PROJ_DIR / "dags").glob("delphi*/*.py")

DAG_IDS = [file.stem for file in DAGS_PATH if file.stem != "__init__"]
INDICATOR_DAGS = [id for id in DAG_IDS if "init" not in id]

SOCRATA_DATA_FILEPATH = list(Path(f"{TEST_ROOT_DIR}/test_data/socrata").glob("*.json"))


@pytest.fixture
def dagbag():
    """Fixture to load the DAGs from the dags folder."""
    return DagBag(dag_folder=f"{PROJ_DIR}/dags/", include_examples=False)


@pytest.fixture
def mock_context():
    """Mock Airflow context if needed"""
    return copy.deepcopy({
        "dag": MagicMock(),
        "task": MagicMock(),
        "ts": "2024-01-01T00:00:00",
        "execution_date": "2024-01-01T00:00:00",
        "ds_nodash": "20240101",
        # add any other context vars you might need
    })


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
        column_dict = getattr(importlib.import_module(f"delphi_{source}.utils.constants"), column_dict_name)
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
        extra=json.dumps({
            "region_name": "us-east-1",
            "aws_access_key_id": "test_access_key",
            "aws_secret_access_key": "test_secret_key"
        })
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