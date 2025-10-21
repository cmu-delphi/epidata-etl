import os
from datetime import timedelta
import json
import pendulum
from airflow.decorators import dag
from airflow.providers.ssh.operators.ssh import SSHOperator


@dag(
    dag_id="acquisition_cleanup",
    schedule="0 6 * * 0",
    start_date=pendulum.datetime(2025, 10, 17),
    catchup=False,
    tags=["sysops"],
    dagrun_timeout=timedelta(minutes=60),
    max_active_runs=1,
)
def acquisition_cleanup():
    list_files_in_acq_dir = SSHOperator(
        task_id="list_files_in_acq_dir",
        ssh_conn_id="acquisition_ssh_default",
        command="find {{ conn.acquisition_ssh_default.extra_dejson.acq_dir_prefix }} -maxdepth 3",
    )

    # Acquisition turns csv files that got ingested properly into csv.gz files.
    # Therefore, we should not have any leftover .csv files in the acquisition directory when this cleanup runs.
    # If there are any csv files, it indicates acquisition is running or there is an issue in the acquisition
    # process that needs to be addressed.
    # Cleanup will not proceed in this scenario.
    check_leftover_csv = SSHOperator(
        task_id="check_leftover_csv",
        ssh_conn_id="acquisition_ssh_default",
        command="""
            acq_dir="{{ conn.acquisition_ssh_default.extra_dejson.acq_dir_prefix }}"
            csv_files=$(find "$acq_dir" -type f -name '*.csv')
            csv_count=$(find "$acq_dir" -type f -name '*.csv' | wc -l)
            echo "Number of leftover CSV files: $csv_count"
            if [ "$csv_count" -ne 0 ]; then
                echo "Found CSV files:"
                echo "$csv_files"
                exit 1
            fi
        """,
    )

    delete_data = SSHOperator(
        task_id="delete_data",
        ssh_conn_id="acquisition_ssh_default",
        command="rm -rf {{ conn.acquisition_ssh_default.extra_dejson.acq_dir_prefix }}/acquisition_operator*",
    )

    list_files_in_acq_dir >> check_leftover_csv >> delete_data


acquisition_cleanup()

if __name__ == "__main__":
    acquisition_cleanup().test()
