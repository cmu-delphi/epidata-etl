"""
Example showing how to use the SlackNotifier. Needs a Slack connection set
up with Slack API Token (starts with 'xoxb-...')
"""

import time

from airflow.decorators import dag, task
from pendulum import datetime, duration

from common.notifiers.slack_notifier import SlackNotifier


@dag(
    start_date=datetime(2023, 4, 18),
    schedule=None,
    catchup=False,
    tags=["dev", "tests"],
    default_args={
        "retries": 1,
        "retry_delay": duration(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": duration(hours=2),
        "sla": duration(seconds=2),
    },
    on_success_callback=SlackNotifier("on_success_callback"),
    on_failure_callback=SlackNotifier("on_failure_callback"),
    sla_miss_callback=SlackNotifier("sla_miss_callback"),
)
def test_slackbot():
    @task(
        on_retry_callback=SlackNotifier("on_retry_callback"),
    )
    def post_to_slack():
        time.sleep(3)

        # Comment/uncomment the next lines to toggle success/failure behavior
        # raise Exception("Intentional failure")
        return 1

    post_to_slack()


test_slackbot()
