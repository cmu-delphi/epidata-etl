from airflow.notifications.basenotifier import BaseNotifier
from airflow.providers.slack.hooks.slack import SlackHook

"""
Send notification messages to Slack.
This current version focuses on various callbacks, but
the class could be extended to support other types of notifications.
"""


class SlackNotifier(BaseNotifier):
    """
    A class to represent a Slack message notifier.

    Attributes
    ----------
    ON_SUCCESS_MSG : str
        The message template for successful task execution.
    ON_FAILURE_MSG : str
        The message template for failed task execution.
    ON_EXECUTE_MSG : str
        The message template for task execution start.
    ON_RETRY_MSG : str
        The message template for task retry.
    SLA_MISS_MSG : str
        The message template for SLA miss.
    MESSAGES : dict
        A dictionary mapping message types to their respective message templates.
    template_fields : tuple
        Defines which fields can use Jinja template. Currently only "text" can be templated.

    Methods
    -------
    __init__(msg_type, text, slack_conn_id, channel)
        Initializes a SlackNotifier instance.
        msg_type: str, optional
            The type of message to send. Can be empty or one of 5 callback types:
            - on_success_callback
            - on_failure_callback
            - sla_miss_callback
            - on_retry_callback
            - on_execute_callback
        text: str, optional
            The custom text message to send.
            If text not provided but one of 5 msg_type above was provided,
            use the default message for the specified msg_type.
        slack_conn_id: str, optional
            The connection ID for the Slack connection to use. Default is "slack_conn".
        channel: str, optional
            The Slack channel to send the message to. Default is "#test-airflow-noti".

    notify(context)
        Sends a notification to Slack based on the instance and context provided.
    """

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

    template_fields = ("text",)  # defines which fields are templateable

    def __init__(
        self,
        msg_type=None,
        text=None,
        slack_conn_id="slack_conn",
        channel="#test-airflow-noti",
    ):
        if msg_type not in list(self.MESSAGES.keys()) and text is None:
            raise ValueError(
                f"Invalid msg_type or text message. Type must be one of {list(self.MESSAGES.keys())} or text must be provided."
            )

        if msg_type in self.MESSAGES and text is None:
            self.text = self.MESSAGES[msg_type]
        else:
            self.text = text

        self.slack_conn_id = slack_conn_id
        self.channel = channel

    def notify(self, context):
        slack_hook = SlackHook(slack_conn_id=self.slack_conn_id)
        slack_hook.call("chat.postMessage", json={"channel": self.channel, "text": self.text})
