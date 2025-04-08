from unittest import mock

import pytest

from dags.common.notifiers.slack_notifier import SlackNotifier

@pytest.mark.parametrize(
        "msg_type, text, expected_text, should_raise",
        [
            ("on_success_callback", None, SlackNotifier.MESSAGES["on_success_callback"], False),
            (None, "Custom message", "Custom message", False),
            (None, None, None, True),
            ("bad_msg_type", None, None, True),
            ("bad_msg_type", "Custom message", "Custom message", False),
        ]
)
@mock.patch("dags.common.notifiers.slack_notifier.SlackHook")
def test_slack_notifier_init(mock_slack_hook, msg_type, text, expected_text, should_raise):
    if should_raise:
        with pytest.raises(ValueError):
            SlackNotifier(msg_type=msg_type, text=text)
    else:
        notifier = SlackNotifier(msg_type=msg_type, text=text)
        notifier.notify({})
        assert notifier.text == expected_text
        mock_slack_hook.assert_called_once()