from airflow.notifications.basenotifier import BaseNotifier
from airflow.providers.slack.hooks.slack import SlackHook

class SlackNotifier(BaseNotifier):

    ON_SUCCESS_MSG = """
    :tada: {{ dag.dag_id }} *{{ ti.state }}*.
    Last task: {{ ti.task_id }} ({{ ti.state }})
    log: {{ ti.log_url }}
    """

    ON_FAILURE_MSG = """
    :no_entry: {{ dag.dag_id }} *{{ ti.state }}*.
    Last task: {{ ti.task_id }} ({{ ti.state }})
    log: {{ ti.log_url }}
    """

    ON_EXECUTE_MSG = """
    :rocket: {{ dag.dag_id }} is being executed.
    Task {{ ti.task_id }} is starting execution.
    log: {{ ti.log_url }}
    """

    ON_RETRY_MSG = """
    :repeat: {{ dag.dag_id }} is retrying.
    Task {{ ti.task_id }} is retrying.
    log: {{ ti.log_url }}
    """

    SLA_MISS_MSG = """
    :warning: {{ dag.dag_id }} has missed its SLA.
    log: {{ ti.log_url }}
    """

    MESSAGES = {
        "on_success_callback": ON_SUCCESS_MSG,
        "on_failure_callback": ON_FAILURE_MSG,
        "sla_miss_callback": SLA_MISS_MSG,
        "on_retry_callback": ON_RETRY_MSG,
        "on_execute_callback": ON_EXECUTE_MSG,
    }

    template_fields = ("text",)

    def __init__(
        self,
        type=None,
        text=None,
        slack_conn_id="slack_conn",
        channel="#test-airflow-noti",
    ):
        if type not in list(self.MESSAGES.keys()) and text is None:
            raise ValueError(f"Invalid type or text message. Type must be one of {list(self.MESSAGES.keys())} or text must be provided.")

        if type in self.MESSAGES and text is None:
            self.text = self.MESSAGES[type]
        else:
            self.text = text

        self.slack_conn_id = slack_conn_id
        self.channel = channel

    def notify(self, context):
        slack_hook = SlackHook(slack_conn_id=self.slack_conn_id)
        slack_hook.call(
            "chat.postMessage",
            json={
                "channel": self.channel,
                "text": self.text})