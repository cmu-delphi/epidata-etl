

"""Starter code for future dags."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.operators.python import BranchPythonOperator
from dotenv import load_dotenv

from airflow.decorators import dag
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.slack.notifications.slack_notifier import SlackNotifier
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from common.operators.socrata_operator import SocrataOperator
from common.operators.stash_pull_operator import StashPullOperator
from delphi_nwss_wastewater.utils.constants import METRIC_ALL_COLUMNS, CONCENTRATION_ALL_COLUMNS

load_dotenv()

AIRFLOW_HOME = os.environ['AIRFLOW_HOME']
sql_path = f"{AIRFLOW_HOME}/include/sql/nwss_wastewater/"
params = Variable.get('delphi_nwss_wastewater', deserialize_json=True)
ALL_COLUMNS = []

def determine_pull_source(nwss_type, key, bucket, run_type):
    """
    Determine pulling source data from api or file stash.

    Parameters:
    nwss_type: type of NWSS source - metric or concentration.
    key, bucket: credentials needed to pull from file stash
    run_type: type of run - backfill, manual or scheduled.
    """
    s3_hook = S3Hook(aws_conn_id="aws_default")
    try:
        good_key = s3_hook.head_object(key=key, bucket_name=bucket)
    except Exception:
        good_key = False

    if run_type == 'backfill':
        # Pull from file if possible, else stop backfill for that nwss type
        return f"pull_{nwss_type}_from_file" if good_key else None
    else:
        # Pull from file if possible, else pull from API
        return f"pull_{nwss_type}_from_file" if good_key else f"pull_{nwss_type}_from_api"


def check_run_type(metric_key, conc_key, bucket, **context):
    """
    Checks if the current DAG run is a backfill or not.
    Handle pull data accordingly.
    """
    dag_run = context['dag_run']
    run_type = dag_run.run_type
    conc_pull_type = determine_pull_source("concentration", conc_key, bucket, run_type)
    metric_pull_type = determine_pull_source("metric", metric_key, bucket, run_type)
    return metric_pull_type, conc_pull_type

@dag(
    dag_id="nwss_wastewater",
    schedule_interval=params["schedule_interval"],
    start_date=datetime.strptime(params["start_date"], "%Y-%m-%d"),
    catchup=False,
    tags=["indicator"],
    dagrun_timeout=timedelta(minutes=120),
    template_searchpath=sql_path,
    on_success_callback=SlackNotifier(
            slack_conn_id="slack_conn",
            text=Variable.get("SLACK_DAG_COMPLETE_MSG"),
            channel=Variable.get("SLACK_CHANNEL"),
        ),
    on_failure_callback=SlackNotifier(
            slack_conn_id="slack_conn",
            text=Variable.get("SLACK_DAG_COMPLETE_MSG"),
            channel=Variable.get("SLACK_CHANNEL"),
        )
)
def nwss_wastewater():
    determine_pull_method = BranchPythonOperator(
        task_id='determine_pull_method',
        python_callable=check_run_type,
        op_kwargs={
            "bucket": "localdev",
            "metric_key": f"nwss_wastewater/metric_{params['start_date']}.parquet",
            "conc_key": f"nwss_wastewater/concentration_{params['start_date']}.parquet"
        }
    )

    create_concentration_table = SQLExecuteQueryOperator(
        task_id="create_concentration_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "concentration",
            "columns": CONCENTRATION_ALL_COLUMNS,
            "source": "nwss_wastewater"
        }
    )

    create_metric_table = SQLExecuteQueryOperator(
        task_id="create_metric_table",
        conn_id="postgres_default",
        sql="create_source_tables.sql",
        params={
            "table_name": "metric",
            "columns": METRIC_ALL_COLUMNS,
            "source": "nwss_wastewater"
        }
    )

    pull_metric_from_api = SocrataOperator(
        task_id="pull_metric_from_api",
        conn_id="postgres_default",
        table_name="nwss_wastewater.metric",
        dataset_id=params["dataset_id"]["metric"],
        socrata_token=params["socrata_token"],
    )

    pull_concentration_from_api = SocrataOperator(
        task_id="pull_concentration_from_api",
        conn_id="postgres_default",
        table_name="nwss_wastewater.concentration",
        socrata_token=params["socrata_token"],
        dataset_id = params["dataset_id"]["concentration"],
    )

    pull_metric_from_file = StashPullOperator(
        task_id="pull_metric_from_file",
        conn_id="postgres_default",
        table_name="nwss_wastewater.metric"
    )

    pull_concentration_from_file = StashPullOperator(
        task_id="pull_concentration_from_file",
        conn_id="postgres_default",
        table_name="nwss_wastewater.concentration"
    )

    nwss_sql_pipeline = SQLExecuteQueryOperator(
        task_id="nwss_sql_pipeline",
        conn_id="postgres_default",
        trigger_rule="all_done",
        sql="pipeline_run.sql",
        params={
            "source": "nwss_wastewater"
        }
    )

    [create_concentration_table, create_metric_table] >> determine_pull_method >> [pull_metric_from_api, pull_concentration_from_api,
                                                     pull_concentration_from_file, pull_metric_from_file] >> nwss_sql_pipeline

nwss_wastewater()
