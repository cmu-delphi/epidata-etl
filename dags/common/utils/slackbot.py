from airflow.providers.slack.notifications.slack_notifier import SlackNotifier
from airflow.models import Variable

class Slackbot():
    """
    Send notifications to Slack in various circumstances.
    This current version focuses on various callbacks, but
    the class could be extended to support other types of notifications.
    """

    DEFAULT_CONN_ID = "slack_conn"

    DEFAULT_CHANNEL = "#test-airflow-noti"

    ON_SUCCESS_MSG = '''
    :tada: {{ dag.dag_id }} *{{ ti.state }}*.
    Last task: {{ ti.task_id }} ({{ ti.state }})
    log: {{ ti.log_url }}
    '''

    ON_FAILURE_MSG = '''
    :no_entry: {{ dag.dag_id }} *{{ ti.state }}*.
    Last task: {{ ti.task_id }} ({{ ti.state }})
    log: {{ ti.log_url }}
    '''

    ON_EXECUTE_MSG = '''
    :rocket: {{ dag.dag_id }} is being executed.
    Task {{ ti.task_id }} is starting execution.
    log: {{ ti.log_url }}
    '''

    ON_RETRY_MSG = '''
    :repeat: {{ dag.dag_id }} is retrying.
    Task {{ ti.task_id }} is retrying.
    log: {{ ti.log_url }}
    '''

    ON_RETRY_MSG = '''
    {{ ti.task_id }} is retrying.
    '''

    SLA_MISS_MSG = '''
    :warning: {{ dag.dag_id }} has missed its SLA.
    log: {{ ti.log_url }}
    '''

    MESSAGES = {
            "on_success_callback": ON_SUCCESS_MSG,
            "on_failure_callback": ON_FAILURE_MSG,
            "sla_miss_callback": SLA_MISS_MSG,
            "on_retry_callback": ON_RETRY_MSG,
            "on_execute_callback": ON_EXECUTE_MSG,
    }

    def __init__(
        self,
        text=None,
        type=None,
        slack_conn_id=None,
        channel=None,
    ):
        '''
        Initialize the Slackbot class.

        Parameters
        ----------
        context: The context dictionary in an Airflow DAG. This is typically passed in from the callback function.
        text: The message to send.
        type: The type of notification to send.
            Read notify_on_callbacks method docstring for more info.
        slack_conn_id: The connection ID for Slack connection.
            If not provided, it defaults to DEFAULT_CONN_ID.
        channel: The Slack channel to send the notification to. We assume that the slack_conn_id has access to this channel.
            If not provided, it defaults to DEFAULT_CHANNEL.
        '''
        self.text = text
        self.type = type
        self.slack_conn_id = slack_conn_id if slack_conn_id else self.DEFAULT_CONN_ID
        self.channel = channel if channel else self.DEFAULT_CHANNEL

    def send_to_slack(self, context, text=None):
        '''
        Send Slack notification.
        '''

        # override text attribute if text param is provided
        if text:
            self.text = text

        # if both text attribute and text param are None or empty, raise an error
        if self.text is None or self.text.strip() == "":
            raise ValueError("Text message cannot be empty")
        
        print("text", self.text)

        notifier = SlackNotifier(
            slack_conn_id=self.slack_conn_id,
            text=self.text,
            channel=self.channel,
        )
        notifier(context)

    @staticmethod
    def notify_failure(context):
        print("log_notify_failure")
        bot = Slackbot()
        return bot.notify_on_callbacks(context)
    
    @staticmethod
    def notify_success(context):
        bot = Slackbot(type="on_success_callback")
        return bot.notify_on_callbacks(context)

    @staticmethod
    def notify_sla_miss(context):
        bot = Slackbot(type="sla_miss_callback")
        return bot.notify_on_callbacks(context)

    @staticmethod
    def notify_retry(context):
        bot = Slackbot(type="on_retry_callback")
        print("log_notify_retry")
        return bot.notify_on_callbacks(context)
    
    @staticmethod
    def notify_execute(context):
        bot = Slackbot(type="on_execute_callback")
        return bot.notify_on_callbacks(context)

    def notify_on_callbacks(self, context=None):
        '''
        Send a Slack notification depending on various DAG callback types.
        This method checks the type of callback and sends a notification to Slack accordingly.

        Parameters
        ---------
        context: The context dictionary in an Airflow dag
        type: The type of notification to send.
            Can be one of the following:
                - "on_failure_callback"
                - "on_success_callback"
                - "sla_miss_callback"
                - "on_retry_callback"
                - "on_execute_callback"
            Default to "on_success_or_failure_callback" if not provided.
            If any other string is provided for type, we assume it's a custom notification type and requires a non empty text message value.
        text: The message to send.
            If this is empty and type is one of the four predefined types above, the text will default to the predefined messages in the MESSAGES dictionary.
            If type is not one of the four above, non-empty text must be provided.
        slack_conn_id: The connection ID for Slack.
        channel: The Slack channel to send the notification to. We assume that the slack_conn_id has access to this channel.
        '''
        print("notify_on_callbacks", self.type)
        if self.type is None:
            self.type = "on_failure_callback"

        if self.type in self.MESSAGES:
            self.text = self.text if self.text else self.MESSAGES[self.type]
            notifier = self.send_to_slack(context)
        else:
            if self.text is None or self.text.strip() == "":
                raise ValueError("Custom notification requires a text message.")
            notifier = self.send_to_slack(context)

        return notifier
