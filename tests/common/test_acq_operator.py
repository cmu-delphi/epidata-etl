from unittest import mock

from dags.common.operators.acq_operator import AcquisitionOperator
import dags.common.operators.acq_operator as acq_op_module
import psycopg2
import pytest
import scp


def test_AcquisitionOperator():
    try:
        op = AcquisitionOperator(postgres_conn_id="postgres_default", ssh_conn_id="def", cronicle_conn_id="ghi")
        op.execute(context=mock.MagicMock())
    except psycopg2.OperationalError as e:
        pytest.skip(f"Probbly couldn't connect to a database???  {e}")

def test__create_local_csv_files():
    with mock.patch("dags.common.operators.acq_operator.PostgresHook") as pgh:
        op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
        op._create_local_csv_files("source", "issue_date", "csv_dir", "nonce")

def test__send_csv_files():
    debug = acq_op_module.DEBUG
    acq_op_module.DEBUG = False
    try:
        with mock.patch("dags.common.operators.acq_operator.SSHHook") as sshh:
            op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
            dest_dir = op._send_csv_files("base_dir")
    except scp.SCPException as e:
        pytest.skip(f"Probbly can't open an SSH session???  {e}")
    finally:
        acq_op_module.DEBUG = debug

def test__trigger_cronicle_job():
    with mock.patch("dags.common.operators.acq_operator.HttpHook") as hh:
        op = AcquisitionOperator(postgres_conn_id="abc", ssh_conn_id="def", cronicle_conn_id="ghi")
        op._trigger_cronicle_job("dest_dir")
