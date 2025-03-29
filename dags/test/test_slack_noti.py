"""
Based on https://registry.astronomer.io/dags/notifier_slack/versions/1.0.0
### Simple DAG using the SlackNotifier

Example showing how to use the SlackNotifier. Needs a Slack connection set
up with Slack API Token for a Slack bot (starts with 'xoxb-...')
"""

from airflow.decorators import dag, task
from pendulum import datetime
from common.operators.slack_operator import SlackOperator

@dag(
    start_date=datetime(2023, 4, 18),
    schedule=None,
    catchup=False,
    tags=["Notifier", "Slack"],
    on_success_callback=[SlackOperator(task_id="slack_notify_success")],
    on_failure_callback=[SlackOperator(task_id="slack_notify_failure")]
)
def notifier_slack():
    @task(
    )
    def post_to_slack():
        # raise Exception("Intentional failure")
        return 10

    post_to_slack()


notifier_slack()
