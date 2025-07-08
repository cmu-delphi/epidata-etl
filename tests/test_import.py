import os

import pytest

from .conftest import DAG_IDS, PROJ_DIR

APPROVED_TAGS = {"dev_env_init", "indicator", "dev", "tests", "sensor", "geo", "crosswalk", "data-management"}



@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_tags(dagbag, dag_id):
    """Test if a DAG is tagged and if those TAGs are in the approved list"""
    dag = dagbag.get_dag(dag_id)
    relative_path = os.path.relpath(dag.fileloc, PROJ_DIR)
    assert dag.tags, f"{dag_id} in {relative_path} has no tags"
    if APPROVED_TAGS:
        assert not set(dag.tags) - APPROVED_TAGS


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_import(dagbag, dag_id):
    """Test if the DAG is imported successfully and does not contain errors."""
    dag = dagbag.get_dag(dag_id)
    assert dag is not None, f"DAG '{dag_id}' should be present in the DagBag"
