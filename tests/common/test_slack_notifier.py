from unittest import mock
import pytest
from dags.common.notifiers.slack_notifier import SlackNotifier

@pytest.mark.parametrize(
    "msg_type, text, expected_text",
    [
        ("on_success_callback", None, SlackNotifier.MESSAGES["on_success_callback"]),
        (None, "Custom message", "Custom message"),
        ("bad_msg_type", "Custom message", "Custom message"),
    ]
)
@mock.patch("dags.common.notifiers.slack_notifier.SlackHook")
def test_slack_notifier_happy_path(mock_slack_hook, msg_type, text, expected_text):
    notifier = SlackNotifier(msg_type=msg_type, text=text)
    notifier.notify({})
    assert notifier.text == expected_text
    mock_slack_hook.assert_called_once()

@pytest.mark.parametrize(
    "msg_type, text",
    [
        (None, None),
        ("bad_msg_type", None),
    ]
)
def test_slack_notifier_sad_path(msg_type, text):
    with pytest.raises(ValueError):
        SlackNotifier(msg_type=msg_type, text=text)