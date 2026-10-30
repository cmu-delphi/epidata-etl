"""Tests for the upload-sync planner in tools/etlkit/s3_sync.py (plan_sync_up)."""

from pathlib import Path

from tools.etlkit.s3_sync import local_md5, plan_sync_up


def _write(path: Path, content: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def _remote_entry(path: Path) -> dict:
    """A remote object summary that matches PATH exactly (-> skip)."""
    return {"Size": path.stat().st_size, "ETag": f'"{local_md5(path)}"'}


def test_add_update_skip_delete(tmp_path):
    base = tmp_path  # the source dir (e.g. .../nhsn); files are <date>/<file>, prefix adds nhsn/
    a = _write(base / "20240101/a.csv", b"aaa")  # new -> add
    b = _write(base / "20240101/b.csv", b"bbb")  # matches remote -> skip
    c = _write(base / "20240102/c.csv", b"ccc")  # differs from remote -> update

    remote = {
        "nhsn/20240101/b.csv": _remote_entry(b),
        "nhsn/20240102/c.csv": {"Size": 999, "ETag": '"deadbeef"'},  # size mismatch
        "nhsn/20231231/old.csv": {"Size": 1, "ETag": '"x"'},  # remote-only -> delete
    }

    plan = plan_sync_up([a, b, c], base, "nhsn/", remote, delete=True)
    actions = {key: action for key, action, _ in plan}
    assert actions == {
        "nhsn/20240101/a.csv": "add",
        "nhsn/20240101/b.csv": "skip",
        "nhsn/20240102/c.csv": "update",
        "nhsn/20231231/old.csv": "delete",
    }
    # delete entries carry no local path; transfers do.
    paths = {key: local for key, _, local in plan}
    assert paths["nhsn/20231231/old.csv"] is None
    assert paths["nhsn/20240101/a.csv"] == a


def test_no_delete_omits_remote_only(tmp_path):
    base = tmp_path
    a = _write(base / "20240101/a.csv", b"aaa")
    remote = {"nhsn/20231231/old.csv": {"Size": 1, "ETag": '"x"'}}
    plan = plan_sync_up([a], base, "nhsn/", remote, delete=False)
    assert [action for _, action, _ in plan] == ["add"]
