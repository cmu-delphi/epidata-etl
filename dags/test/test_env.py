"""
AB Test creating tables given different overwrite params This is to verify that
the conditional logic in create_and_overwrite_tables.sql works as intended i.e.
When the same table is created twice, setting overwrite to False should fail
while setting it to True should succeed

The two flows (no_overwrite and overwrite) are for seeing what
"create_and_overwrite_tables.sql" does with overwrite=True vs overwrite=False.
We expect the overwrite one to work every time, while the no_overwrite one
should fail for duplicate table error. Re-running the DAG with no interference
means the no_overwrite job will fail.
"""

import os
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag

from dags.common.pipeline.utils.helper_functions import make_create_schema_task

AIRFLOW_HOME = os.environ["AIRFLOW_HOME"]
BASE_SQL_PATH = f"{AIRFLOW_HOME}/include/sql"


@dag(
    start_date=datetime(2025, 2, 13),
    schedule=None,
    catchup=False,
    tags=["dev", "tests"],
    template_searchpath=[f"{BASE_SQL_PATH}/common"],
)
def test_env():
    create_schemas = make_create_schema_task("test", versioning_schema=None)

    no_overwrite_1 = SQLExecuteQueryOperator(
        task_id="no_overwrite_1",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_no_overwrite",
            "columns": {"col1": "text"},
            "source": "test",
            "overwrite": False,
        },
    )

    no_overwrite_2 = SQLExecuteQueryOperator(
        task_id="no_overwrite_2",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_no_overwrite",
            "columns": {"col1": "text"},
            "source": "test",
            "overwrite": False,
        },
    )

    overwrite_1 = SQLExecuteQueryOperator(
        task_id="overwrite_1",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_overwrite",
            "columns": {"col1": "text"},
            "source": "test",
            "overwrite": True,
        },
    )

    overwrite_2 = SQLExecuteQueryOperator(
        task_id="overwrite_2",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_overwrite",
            "columns": {"col1": "text"},
            "source": "test",
            "overwrite": True,
        },
    )

    create_schemas >> [overwrite_1, no_overwrite_1]

    # This works
    overwrite_1 >> overwrite_2

    # This fails as expected
    no_overwrite_1 >> no_overwrite_2


test_env()

if __name__ == "__main__":
    test_env().test()
