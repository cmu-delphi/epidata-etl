"""
Based on https://registry.astronomer.io/dags/notifier_slack/versions/1.0.0
### Simple DAG using the SlackNotifier

Example showing how to use the SlackNotifier. Needs a Slack connection set
up with Slack API Token for a Slack bot (starts with 'xoxb-...')
"""

from airflow.decorators import dag, task
from pendulum import datetime
from common.utils.slackbot import Slackbot
from pendulum import datetime, duration
import time


@dag(
    start_date=datetime(2023, 4, 18),
    schedule=None,
    catchup=False,
    tags=["Notifier", "Slack"],
    default_args={
        "retries": 1,
        "retry_delay": duration(seconds=5),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(hours=2),
        "sla": duration(seconds=2),
    },
    on_success_callback=Slackbot().notify_success,
    on_failure_callback=Slackbot().notify_failure,
    sla_miss_callback=Slackbot().notify_sla_miss,
)
def test_slackbot():
    @task(
        on_retry_callback=Slackbot().notify_retry,
    )
    def post_to_slack():
        time.sleep(3)

        # Comment/uncomment the next lines to toggle success/failure behavior
        raise Exception("Intentional failure")
        # return 1

    post_to_slack()


test_slackbot()
