from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
}

with DAG(
    'test-update-sensor-wiki',
    default_args=default_args,
    description='Test run for updating sensor wiki',
    schedule_interval=None,
    tags=['test-old-school-stuff'],
) as dag:

    run_docker_task = DockerOperator(
        task_id='test-update-sensor-wiki',
        image='localhost:5002/wiki-update:airflow-demo',
        #command="/bin/bash -c 'pwd && ls -l'",
        api_version='auto',
        auto_remove="success",
        docker_url='unix://var/run/docker.sock',
        network_mode='bridge'
    )

    run_docker_task
