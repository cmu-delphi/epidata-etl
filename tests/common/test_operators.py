from pathlib import Path
from unittest import mock
import pytest
from jinja2 import Template

from airflow.providers.sqlite.hooks.sqlite import SqliteHook
from common.operators.export_operator import ExportOperator

from ..conftest import TEST_ROOT_DIR

@mock.patch("common.operators.export_operator.PostgresHook")
def test_export_operator(mock_postgres_hook, mock_context):
    hook = SqliteHook(conn_id="airflow_db")
    mock_postgres_hook.return_value = hook
    setup_sqls = [
        Path(f"{TEST_ROOT_DIR}/test_data/sql/test_export_operator_ddl.sql"),
        Path(f"{TEST_ROOT_DIR}/test_data/sql/test_export_operator_sample.sql"),
    ]
    sql = Path(f"{TEST_ROOT_DIR}/test_data/sql/export_signal.sql")

    source_table_name = "test"
    # setup
    for setup_sql in setup_sqls:
        with open(setup_sql) as f:
            sql_str = f.read()
            template = Template(sql_str)
            rendered_sql = template.render({
                "ds_nodash": mock_context['ds_nodash'],
                "params": {
                    "source_table_name":source_table_name
                }
            })
            hook.run(rendered_sql)

    export_operator = ExportOperator(task_id="test",
                                     conn_id="test",
                                     sql=sql,
                                     partial_file_name="geo_signal",
                                     export_path=f"{TEST_ROOT_DIR}/test_data/receiving",
                                     signal_col="signal",
                                     source_table_name=source_table_name)
    export_operator.execute(mock_context)

def test_socrata_operator():
    pass