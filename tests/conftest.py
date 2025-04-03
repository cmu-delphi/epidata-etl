import copy
import importlib
import os
from pathlib import Path
from unittest.mock import MagicMock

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
def source_to_column_dict():
    source_columns = dict()
    for filepath in SOCRATA_DATA_FILEPATH:
        source = [s for s in INDICATOR_DAGS if s in filepath.stem][0]
        constant_name = "ALL_COLUMNS_PANDAS"
        if source == "nwss_wastewater":
            dataset = filepath.stem.split(source)[1].split("_")[1].upper()
            constant_name = f"{dataset}_{constant_name}"
        column_dict = getattr(importlib.import_module(f"delphi_{source}.utils.constants"), constant_name)
        source_columns[filepath.stem] = column_dict
    return source_columns


@pytest.fixture
def mock_s3_hook(mocker):
    mock_connection = Connection(
        conn_type="aws",
        login="user",
        host="localhost",
    )
    mock_connection_uri = mock_connection.get_uri()
    mocker.patch.dict(os.environ, {"AIRFLOW_CONN_AWS_DEFAULT": mock_connection_uri})
