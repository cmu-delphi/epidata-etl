import json
import os

import pytest
from pathlib import Path
from dotenv import load_dotenv

from airflow.models import DagBag
from airflow.models.variable import Variable

PROJ_DIR = Path(__file__).resolve().parent.parent
TEST_ROOT_DIR = Path(__file__).resolve().parent
VAR_PATH = Path(TEST_ROOT_DIR / 'data/test_variables.json')
DAGS_PATH = Path(PROJ_DIR / 'dags').glob('delphi*/*.py')

DAG_IDS = [file.stem for file in DAGS_PATH if file.stem != '__init__']

@pytest.fixture
def dagbag():
    """Fixture to load the DAGs from the dags folder."""
    set_db()
    return DagBag(dag_folder=f'{PROJ_DIR}/dags/', include_examples=False)

def set_db():
    with open(VAR_PATH, 'r') as f:
        json_data = json.load(f)
        for key, value in json_data.items():
            value["raw_backup_path"] = f"{TEST_ROOT_DIR}/test_data/raw_data_backups"
            value["export_dir"] = f"{TEST_ROOT_DIR}/test_data/receiving"
            Variable.set(key=key, value=json.dumps(value))