import json
from unittest import mock

from dags.common.asset.hooks.grasp_hook import GRASP_BASE_URL, GraspHook


def _mock_response(json_body, content_type="application/json;charset=UTF-8"):
    resp = mock.MagicMock()
    resp.headers = {"Content-Type": content_type}
    resp.json.return_value = json_body
    resp.raise_for_status.return_value = None
    return resp


@mock.patch("dags.common.asset.hooks.grasp_hook.requests.post")
def test_get_metadata_posts_expected_payload(mock_post):
    mock_post.return_value = _mock_response({"loaddatetime": "Aug 26, 2023"})

    result = GraspHook().get_metadata()

    assert result == {"loaddatetime": "Aug 26, 2023"}
    mock_post.assert_called_once()
    called_url = mock_post.call_args.args[0]
    assert called_url == f"{GRASP_BASE_URL}PostPhase03DataTool"
    sent_payload = json.loads(mock_post.call_args.kwargs["data"])
    assert sent_payload == {"appversion": "Public", "key": "", "injson": []}


@mock.patch("dags.common.asset.hooks.grasp_hook.requests.post")
def test_get_location_data_posts_expected_payload(mock_post):
    mock_post.return_value = _mock_response({"default_data": []})

    GraspHook().get_location_data(network_id=2, catchment_id=1, season_ids=[49, 51])

    sent_payload = json.loads(mock_post.call_args.kwargs["data"])
    assert sent_payload == {
        "appversion": "Public",
        "key": "getdata",
        "injson": [
            {"networkid": 2, "catchmentid": 1, "seasonid": 49},
            {"networkid": 2, "catchmentid": 1, "seasonid": 51},
        ],
    }


@mock.patch("dags.common.asset.hooks.grasp_hook.requests.post")
def test_non_json_response_raises(mock_post):
    mock_post.return_value = _mock_response({}, content_type="text/html")

    try:
        GraspHook().get_metadata()
        assert False, "expected ValueError"
    except ValueError as e:
        assert "not JSON" in str(e)


@mock.patch("dags.common.asset.hooks.grasp_hook.requests.post")
def test_uses_corrected_base_url_by_default(mock_post):
    """CDC dropped the `/GRASP/` path segment; make sure we don't regress to it."""
    mock_post.return_value = _mock_response({})

    GraspHook().get_metadata()

    called_url = mock_post.call_args.args[0]
    assert "/GRASP/" not in called_url
    assert called_url.startswith("https://gis.cdc.gov/Flu3/")
