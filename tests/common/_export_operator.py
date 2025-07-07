import os
from pathlib import Path
from unittest import mock

import psycopg2
from jinja2 import Template

from common.operators.export_operator import ExportOperator

from ..conftest import DB_CONFIG, PG_VOLUME_PATH, PROJ_DIR, TEST_ROOT_DIR


class TestExportOperator:
    def setup(self, source_table_name, mock_context, database):
        setup_sqls = [
            Path(f"{TEST_ROOT_DIR}/sql/test_export_operator_ddl.sql"),
            Path(f"{TEST_ROOT_DIR}/sql/test_export_operator_sample.sql"),
        ]

        cursor = database.cursor()
        # setup
        for setup_sql in setup_sqls:
            with open(setup_sql) as f:
                sql_str = f.read()
                template = Template(sql_str)
                rendered_sql = template.render({
                    "ds_nodash": mock_context["ds_nodash"],
                    "params": {"source_table_name": source_table_name},
                })
                cursor.execute(rendered_sql)

    @mock.patch("airflow.providers.postgres.hooks.postgres.PostgresHook.get_conn")
    def test_export_operator(self, mock_postgres_hook, mock_context, database):
        mock_postgres_hook.side_effect = lambda: psycopg2.connect(**DB_CONFIG)
        source_table_name = "test"
        sql = Path(f"{PROJ_DIR}/include/sql/common/export_signal.sql")

        self.setup(source_table_name, mock_context, database)

        export_operator = ExportOperator(
            task_id="test",
            conn_id="test",
            sql=sql,
            partial_file_name="geo_signal",
            export_path=PG_VOLUME_PATH,
            signal_col="signal",
            source_table_name=source_table_name,
        )

        export_operator.execute(mock_context)
        for dates in ["20240101", "20240103"]:
            assert Path(f"{TEST_ROOT_DIR}/data/sample/receiving/{dates}_geo_signal.csv").is_file()
        for dates in ["20240101", "20240103"]:
            os.remove(f"{TEST_ROOT_DIR}/data/sample/receiving/{dates}_geo_signal.csv")
