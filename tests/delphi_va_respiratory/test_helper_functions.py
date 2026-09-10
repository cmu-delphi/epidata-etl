from unittest import mock

from dags.delphi_va_respiratory.utils.helper_functions import is_csv_response


def _resp(content_type):
    return mock.Mock(headers={"Content-Type": content_type})


def test_is_csv_response():
    assert is_csv_response(_resp("application/octet-stream"))
    assert is_csv_response(_resp("text/csv"))
    assert not is_csv_response(_resp("text/html"))
