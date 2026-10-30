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


def test_multipart_etag_detects_same_size_change(tmp_path):
    """A multipart object is skipped only if its 8 MiB-part ETag matches, so a same-size edit is transferred."""
    import hashlib
    import os

    from tools.etlkit.s3_sync import _differs

    data = os.urandom(17 * (1 << 20) + 123)
    parts = [data[i : i + (8 << 20)] for i in range(0, len(data), 8 << 20)]
    etag = hashlib.md5(b"".join(hashlib.md5(p).digest() for p in parts)).hexdigest() + f"-{len(parts)}"
    remote = {"Key": "x.parquet", "Size": len(data), "ETag": f'"{etag}"'}

    same = _write(tmp_path / "same.parquet", data)
    edited = _write(tmp_path / "edited.parquet", data[:100] + bytes([data[100] ^ 0xFF]) + data[101:])
    assert not _differs(same, remote)
    assert _differs(edited, remote)


def test_manifest_refuses_multipart_etag():
    """A multipart ETag can't confirm the manifest md5, so the row is refused rather than trusted on size."""
    from tools.etlkit.s3 import _plan_manifest

    row = {"action": "delete", "key": "a/x.csv", "new_key": "", "size": "5", "md5": "abc"}
    (status, _), = _plan_manifest([row], {"a/x.csv": (5, "deadbeef-2")}, allow_missing=False)
    assert status.startswith("error")
    (status, _), = _plan_manifest([row], {"a/x.csv": (5, "abc")}, allow_missing=False)
    assert status == "do"


def test_listing_prefix_keeps_top_level_keys():
    from tools.etlkit.s3 import _listing_prefix

    assert _listing_prefix("nhsn/2024/x.csv") == "nhsn/"
    assert _listing_prefix("snapshot.csv") == "snapshot.csv"
