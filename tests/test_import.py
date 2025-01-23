import pytest

from .conftest import DAG_IDS


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_import(dagbag, dag_id):
    """Test if the DAG is imported successfully and does not contain errors."""
    dag = dagbag.get_dag(dag_id)
    assert dag is not None, "DAG 'sample_dag' should be present in the DagBag"
