"""sample dag to test minios functionality."""

import os
from datetime import datetime

import boto3
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
}

# Define the DAG
dag = DAG(
    "test_minio_bucket",
    default_args=default_args,
    tags=["dev", "tests"],
    description="curl an external API endpoint and store the response in localdev bucket.",
    catchup=False,
)


# Define the Python function to curl the API and save the response to S3
def curl_api_to_s3(**kwargs):
    response = requests.get("https://api.delphi.cmu.edu/epidata/covidcast/meta")
    response_text = response.text

    # Save the response to a local file
    local_file_path = "/tmp/api_response.txt"
    with open(local_file_path, "w") as file:
        file.write(response_text)

    # Upload the file to S3
    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
    )
    bucket_name = os.getenv("AWS_S3_BUCKET", "localdev")
    s3_file_path = "test-minio-bucket/api_response_{}.txt".format(datetime.now().strftime("%Y-%m-%d-%H%MZ"))
    s3.upload_file(local_file_path, bucket_name, s3_file_path)

    # Clean up the local file
    os.remove(local_file_path)

    # Push the S3 file path to XCom
    s3_url = f"s3://{bucket_name}/{s3_file_path}"
    kwargs["ti"].xcom_push(key="s3_url", value=s3_url)


## Define the Python function to process the API response from S3
# def process_response_from_s3(**kwargs):
#    # Pull the S3 URL from XCom
#    s3_url = kwargs['ti'].xcom_pull(key='s3_url', task_ids='curl_api_to_s3')
#    print("Processing response from:", s3_url)


# Define the tasks
curl_task = PythonOperator(
    task_id="curl_api_to_s3",
    python_callable=curl_api_to_s3,
    provide_context=True,
    dag=dag,
)

# process_task = PythonOperator(
#    task_id='process_response_from_s3',
#    python_callable=process_response_from_s3,
#    provide_context=True,
#    dag=dag,
# )

# Set the task dependencies
curl_task
