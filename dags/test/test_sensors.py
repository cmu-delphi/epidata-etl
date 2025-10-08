"""
### Create a custom sensor using the PythonSensor

This DAG showcases how to create a custom sensor using the PythonSensor
to check the availability of an API.
"""

import os
from pprint import pprint

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.providers.standard.sensors.python import PythonSensor
from pendulum import datetime


def check_dog_availability_func(**context):
    r = requests.get("https://random.dog/woof.json")
    print(r.status_code)

    # set the condition to True if the API response was 200
    if r.status_code == 200:
        operator_return_value = r.json()
        # pushing the link to the Dog picture to XCom
        context["ti"].xcom_push(key="return_value", value=operator_return_value)
        return True
    else:
        operator_return_value = None
        print(f"Woof URL returned the status code {r.status_code}")
        return False


def check_github_file_update_func(owner, repo, path):
    """
    hits github api for checking latest file update
    """
    endpoint = f"repos/{owner}/{repo}/commits?path={path}&per_page=1"
    r = requests.get(f"https://api.github.com/{endpoint}")
    print(r.status_code)
    # set the condition to True if the API response was 200
    if r.status_code == 200:
        data = r.json()[0]
        pprint(data)
        commiter_update_str = data["commit"]["author"]["date"]
        updated_ts = pendulum.parse(commiter_update_str)
        return updated_ts.diff(pendulum.now()).in_hours() < 24
    else:
        return False


@dag(
    start_date=datetime(2022, 12, 1),
    schedule=os.environ.get("SENSOR_SCHEDULE"),
    catchup=False,
    tags=["sensor"],
)
def pythonsensor_example():
    # turn any Python function into a sensor
    check_dog_availability = PythonSensor(
        task_id="check_dog_availability",
        poke_interval=10,
        timeout=3600,
        mode="reschedule",
        python_callable=check_dog_availability_func,
    )

    check_file_update = PythonSensor(
        task_id="check_file_update",
        poke_interval=10,
        timeout=3600,
        mode="reschedule",
        python_callable=check_github_file_update_func,
        op_kwargs={
            "owner": "CDCgov",
            "repo": "covid19-forecast-hub",
            "path": "README.md",
        },
    )

    # check_socrata_availability = PythonSensor(
    #     task_id="check_socrata_availability",
    #     timeout=3600,
    #     mode="reschedule",
    #     python_callable=check_updates_socrata,
    #     # NWSS concentration
    #     op_kwargs={
    #         "owner": "cmu-delphi",
    #         "repo": "covid19-forecast-hub",
    #         "path": "README.md",
    #     },
    # )

    # click the link in the logs for a cute picture :)
    @task
    def print_dog_picture_url(url):
        print(url)

    # print_dog_picture_url(check_dog_availability.output)
    # check_socrata_availability
    check_file_update


pythonsensor_example()
