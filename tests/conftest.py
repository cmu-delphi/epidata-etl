import json
import pytest
from pathlib import Path
from unittest.mock import MagicMock

from airflow.models import DagBag, Connection
from airflow.models.variable import Variable

PROJ_DIR = Path(__file__).resolve().parent.parent
TEST_ROOT_DIR = Path(__file__).resolve().parent
VAR_PATH = Path(TEST_ROOT_DIR / 'data/test_variables.json')
DAGS_PATH = Path(PROJ_DIR / 'dags').glob('delphi*/*.py')

DAG_IDS = [file.stem for file in DAGS_PATH if file.stem != '__init__']

@pytest.fixture
def dagbag():
    """Fixture to load the DAGs from the dags folder."""
    add_variables_to_db()
    return DagBag(dag_folder=f'{PROJ_DIR}/dags/', include_examples=False)

@pytest.fixture
def mock_context():
    """Mock Airflow context if needed"""
    return {
        'dag': MagicMock(),
        'task': MagicMock(),
        'ts': '2024-01-01T00:00:00',
        'execution_date': '2024-01-01T00:00:00',
        "ds_nodash": '20240101'
        # add any other context vars you might need
    }


def add_variables_to_db():
    with open(VAR_PATH, 'r') as f:
        json_data = json.load(f)
        for key, value in json_data.items():
            value["raw_backup_path"] = f"{TEST_ROOT_DIR}/test_data/raw_data_backups"
            value["export_dir"] = f"{TEST_ROOT_DIR}/test_data/receiving"
            Variable.set(key=key, value=json.dumps(value))