from datetime import datetime, timezone


class TestFixtures:
    def test_mock_context(self, mock_context):
        assert mock_context["dag"] is not None
        assert mock_context["task"] is not None
        assert mock_context["ts"] is not None
        assert mock_context["execution_date"] is not None
        assert mock_context["ds_nodash"] is not None
        # Modify mock_context and make sure it doesn't change in the next test.
        mock_context["dag"] = "modified"

    def test_mock_context_modification(self, mock_context):
        # Make sure the mock context is fresh every time.
        assert mock_context["dag"] != "modified"

    def test_pg_hook(self, pg_hook_delphi):
        assert pg_hook_delphi.get_conn() is not None
        assert pg_hook_delphi.get_records("SELECT 1") == [(1,)]
        assert pg_hook_delphi.get_first("SELECT 1") == (1,)
        assert pg_hook_delphi.run("SELECT 1") is None
