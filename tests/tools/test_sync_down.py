"""sync_down --delete must not remove a file the same run just downloaded."""

import contextlib
from contextlib import contextmanager

from tools.etlkit import s3_sync
from tools.etlkit.profiles import Profile


class _FakeS3:
    def __init__(self, objects: dict[str, bytes]):
        self.objects = objects

    def get_paginator(self, _name):
        outer = self

        class _P:
            def paginate(self, Bucket, Prefix):
                yield {"Contents": [{"Key": k, "Size": len(v), "ETag": '"x"'} for k, v in outer.objects.items()]}

        return _P()

    def download_file(self, _bucket, key, path):
        open(path, "wb").write(self.objects[key])


def _run(monkeypatch, tmp_path, objects):
    @contextmanager
    def fake_session(_profile):
        yield None, _FakeS3(objects), "bucket"

    monkeypatch.setattr(s3_sync, "aws_session", fake_session)
    s3_sync.sync_down(Profile.dev, "p/", tmp_path / "dest", delete=True, dry_run=False)


def test_delete_keeps_file_whose_key_has_dotdot(monkeypatch, tmp_path):
    (tmp_path / "dest").mkdir()
    (tmp_path / "dest" / "stale.txt").write_text("old")
    _run(monkeypatch, tmp_path, {"p/a/../kept.txt": b"new"})
    assert (tmp_path / "dest" / "kept.txt").read_bytes() == b"new"
    assert not (tmp_path / "dest" / "stale.txt").exists()
