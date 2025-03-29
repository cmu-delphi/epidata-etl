from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.slack.notifications.slack_notifier import SlackNotifier
from airflow.models import Variable

class SlackOperator(BaseOperator):
    """
    Operator to send a Slack notification depending on various DAG callback types.

    type: The type of notification to send. Can be one of the following:
                    - "on_success_or_failure_callback"
                    - "sla_miss_callback"
                    - "on_retry_callback"
                    - "on_execute_callback"
                    - "custom"
                    Default is "on_success_failure_callback".
    """

    DEFAULT_CONN_ID = "slack_conn"

    # DEFAULT_CHANNEL = Variable.get("SLACK_DEFAULT_CHANNEL", default_var="test-airflow-noti")
    DEFAULT_CHANNEL = "test-airflow-noti"

    ON_SUCCESS_OR_FAILURE_MSG = '''
    {{ dag.dag_id }} *{{ ti.state }}*.
    Last task: {{ ti.task_id }} ({{ ti.state }})
    run_id: {{ dag.run_id }}
    log: {{ ti.log_url }}
    '''

    ON_EXECUTE_MSG = '''
    {{ dag.dag_id }} is being executed.
    Task {{ ti.task_id }} is starting execution.
    run_id: {{ dag.run_id }}
    log: {{ ti.log_url }}
    '''

    ON_RETRY_MSG = '''
    {{ dag.dag_id }} is retrying.
    Task {{ ti.task_id }} is retrying.
    run_id: {{ dag.run_id }}
    log: {{ ti.log_url }}
    '''

    SLA_MISS_MSG = '''
    {{ dag.dag_id }} has missed its SLA.
    run_id: {{ dag.run_id }}
    log: {{ ti.log_url }}
    '''

    @apply_defaults
    def __init__(self, type = "on_success_or_failure_callback", text= None, slack_conn_id = None, channel = None, *args, **kwargs):
        super(SlackOperator, self).__init__(*args, **kwargs)
        self.type = type
        self.slack_conn_id = slack_conn_id
        self.text = text
        self.channel = channel

    def send_notification(self, callback_default_text):
        text = self.text if self.text else callback_default_text
        SlackNotifier(
            slack_conn_id=self.slack_conn_id if self.slack_conn_id else self.DEFAULT_CONN_ID,
            text=text,
            channel=self.channel if self.channel else self.DEFAULT_CHANNEL,
        )
        self.log.info(f"Slack notification sent: {text}")

    def execute(self, context):
        SlackNotifier(
            slack_conn_id="slack_conn",
            text="test12345",
            channel="test-airflow-noti"
        )
        
        """
        self.log.info(f"Sending Slack notification for {self.type} callback.")
        messages = {
            "on_success_or_failure_callback": self.ON_SUCCESS_OR_FAILURE_MSG,
            "sla_miss_callback": self.SLA_MISS_MSG,
            "on_retry_callback": self.ON_RETRY_MSG,
            "on_execute_callback": self.ON_EXECUTE_MSG,
        }

        if self.type == "custom":
            if self.text is None:
                raise ValueError("Custom notification requires a text message.")
            self.send_notification(self.text)
        elif self.type in messages:
            self.send_notification(messages[self.type])
        else:
            raise ValueError(f"Unknown notification type: {self.type}. Supported types are: 'on_success_or_failure_callback', 'sla_miss_callback', 'on_retry_callback', 'on_execute_callback', and 'custom'.")
        """