from fiftystate.registry import list_pipeline_ids


def test_no_underscore_dirs_discovered():
    assert "/_" not in "".join(list_pipeline_ids())
