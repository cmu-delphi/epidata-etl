"""
AB Test creating tables given different environment params
This is to verify that the conditional logic in create_and_overwrite_tables.sql works as intended
i.e. When the same table is created twice, setting environment to 'staging' or 'production' should fail
while setting it to 'development' or 'local' or any other value should succeed

The two flows (staging_create_and_overwrite_tables and development_create_and_overwrite_tables)
are for seeing what "create_and_overwrite_tables.sql" does under development and staging.
We expect the dev one to work every time, while the staging one should fail for duplicate table error.
Re-running the DAG with no interference means both the staging job will fail.
"""

import os
from datetime import datetime, timedelta
from airflow.decorators import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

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
    staging_create_and_overwrite_tables_1 = SQLExecuteQueryOperator(
        task_id="staging_create_and_overwrite_tables_1",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_staging",
            "columns": {"col1": "text"},
            "source": "test",
            "environment": "staging",  # Staging environment
        },
    )

    staging_create_and_overwrite_tables_2 = SQLExecuteQueryOperator(
        task_id="staging_create_and_overwrite_tables_2",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_staging",
            "columns": {"col1": "text"},
            "source": "test",
            "environment": "staging",  # Staging environment
        },
    )

    development_create_and_overwrite_tables_1 = SQLExecuteQueryOperator(
        task_id="development_create_and_overwrite_tables_1",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_development",
            "columns": {"col1": "text"},
            "source": "test",
            "environment": "development",  # Development environment
        },
    )

    development_create_and_overwrite_tables_2 = SQLExecuteQueryOperator(
        task_id="development_create_and_overwrite_tables_2",
        conn_id="postgres_default",
        sql="create_and_overwrite_tables.sql",
        params={
            "table_name": "test_env_development",
            "columns": {"col1": "text"},
            "source": "test",
            "environment": "development",  # Development environment
        },
    )

    # This works
    development_create_and_overwrite_tables_1 >> development_create_and_overwrite_tables_2

    # This fails as expected
    staging_create_and_overwrite_tables_1 >> staging_create_and_overwrite_tables_2


test_env()

if __name__ == "__main__":
    test_env().test()
