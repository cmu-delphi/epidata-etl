from datetime import datetime

import dags.common.core.constants as GLOBAL_CONST
from dags.common.asset.utils.helper_functions import enqueue_and_wait_for_capacity
from dags.delphi_utility_dags import clear_run_queue

TEST_DAG_ID = "test_clear_run_queue"


def test_clear_deletes_only_the_listed_rows(pg_hook_delphi):
    for source, queue_key, report_ts_nominal in [
        ("outpatient_ov", "outpatient_ov__2020_05_29t07_51", datetime(2020, 5, 29, 7, 51)),
        ("outpatient_ov", "outpatient_ov__2020_05_29t19_52", datetime(2020, 5, 29, 19, 52)),
        ("inpatient_adm", "inpatient_adm__2020_05_29t07_51", datetime(2020, 5, 29, 7, 51)),
    ]:
        enqueue_and_wait_for_capacity(
            GLOBAL_CONST.PG_CONN_ID, TEST_DAG_ID, [source], queue_key, report_ts_nominal, max_concurrent=100
        )
    clear = clear_run_queue().get_task("clear").python_callable
    try:
        clear(params={"dag_id": TEST_DAG_ID, "version_table_name": "outpatient_ov", "earliest_n": 1, "dry_run": False})

        remaining = pg_hook_delphi.get_records(
            "SELECT queue_key FROM versioning.run_queue WHERE dag_id = %s ORDER BY queue_key", parameters=(TEST_DAG_ID,)
        )
        assert [row[0] for row in remaining] == ["inpatient_adm__2020_05_29t07_51", "outpatient_ov__2020_05_29t19_52"]
    finally:
        pg_hook_delphi.run("DELETE FROM versioning.run_queue WHERE dag_id = %s", parameters=(TEST_DAG_ID,))
