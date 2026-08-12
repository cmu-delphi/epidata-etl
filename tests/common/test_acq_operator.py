from unittest import mock
import tempfile

from airflow.sdk.exceptions import AirflowSkipException
from dags.common.pipeline.operators.acq_operator import AcquisitionOperator
import dags.common.pipeline.operators.acq_operator as acq_op_module
import psycopg2
import pytest
import scp


def test_AcquisitionOperator():
    try:
        with tempfile.TemporaryDirectory() as tmpdirname:
            op = AcquisitionOperator(postgres_conn_id="postgres_default", ssh_conn_id="def", cronicle_conn_id="ghi", csv_dir=tmpdirname)
        op.execute(context=mock.MagicMock())
    except AirflowSkipException as e:
        pytest.skip(f"Acquisition task skipped (SKIP_ACQUISITION_TASK set): {e}")
    except psycopg2.DatabaseError as e:
        pytest.skip(f"Probbly couldn't connect to a database???  {e}")

def test_collate_load_table():
    with mock.patch("dags.common.pipeline.operators.acq_operator.PostgresHook") as pgh:
        op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
        pg_conn = pgh(op.postgres_conn_id).get_conn()
        cursor = pg_conn.cursor()
        op._collate_load_table("source", cursor)

def test__create_local_csv_files():
    with mock.patch("dags.common.pipeline.operators.acq_operator.PostgresHook") as pgh:
        with tempfile.TemporaryDirectory() as tmpdirname:
            op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
        pg_conn = pgh(op.postgres_conn_id).get_conn()
        cursor = pg_conn.cursor()
        op._create_local_csv_files("csv_dir", cursor)

def test__send_csv_files():
    debug = acq_op_module.DEBUG
    acq_op_module.DEBUG = False
    try:
        with mock.patch("dags.common.pipeline.operators.acq_operator.SSHHook") as sshh:
            op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
            dest_dir = op._send_csv_files("base_dir")
    except scp.SCPException as e:
        pytest.skip(f"Probbly can't open an SSH session???  {e}")
    finally:
        acq_op_module.DEBUG = debug

def test__trigger_cronicle_job():
    with mock.patch("dags.common.pipeline.operators.acq_operator.HttpHook") as hh:
        op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
        op._trigger_cronicle_job("dest_dir")
