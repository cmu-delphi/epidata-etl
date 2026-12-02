"""Regression tests for Pipeline.run()'s raw/dedup/archive semantics.

Synthetic pipeline + monkeypatched data dirs (same pattern as
tests/test_backfill.py), no network. Covers the 5 bugs fixed in
common/raw.py + common/pipeline.py:

1. digest recorded before parse masks failures -> a crashed parse/load must
   not advance the dedup baseline (`_last_success.sha256`).
2. as_of=None used to archive under `unknown/` -> run() now defaults it to
   today, so every run archives under a dated dir.
3. persist() used to leave stale parts from a previous persist of the same
   as_of lying around.
4. skip-if-unchanged used to key off "any processed output exists anywhere",
   not "output exists for *this* as_of" -> broke per-as_of idempotency.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import polars as pl
import pytest

from fiftystate.common import paths as paths_module
from fiftystate.common import raw as raw_module
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact, read_last_success_digest


@dataclass
class _CountingPipeline(Pipeline):
    """pull_raw returns whatever `contents` currently points at; parse can be
    made to raise via `fail_parse`, and every parse/transform/load call is
    counted so tests can assert skip vs. re-parse."""

    state: str = "zz"
    source: str = "dedup_source"
    output_name: str = "data"
    validate_on_run: bool = False
    contents: list[bytes] = field(default_factory=lambda: [b"value\n1\n"])
    fail_parse: bool = False
    parse_calls: int = field(default=0, compare=False)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        return RawArtifact(parts={"data.csv": self.contents[-1]})

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        self.parse_calls += 1
        if self.fail_parse:
            raise RuntimeError("boom: upstream sent garbage")
        return pl.read_csv(raw.parts["data.csv"])

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw


@pytest.fixture
def data_env(tmp_path, monkeypatch):
    raw_dir = tmp_path / "raw"
    processed_dir = tmp_path / "processed"
    staging_dir = tmp_path / "staging"
    monkeypatch.setattr(paths_module, "RAW_DIR", raw_dir)
    monkeypatch.setattr(paths_module, "PROCESSED_DIR", processed_dir)
    monkeypatch.setattr(paths_module, "STAGING_DIR", staging_dir)
    monkeypatch.setattr(raw_module, "RAW_DIR", raw_dir)
    return tmp_path


class TestFailedParseDoesNotAdvanceBaseline:
    def test_crashed_parse_leaves_no_last_success_marker(self, data_env):
        pipe = _CountingPipeline(fail_parse=True)
        as_of = date(2026, 7, 18)

        with pytest.raises(RuntimeError, match="boom"):
            pipe.run(as_of=as_of)

        assert read_last_success_digest("zz", "dedup_source") is None

    def test_retry_after_fix_reparses_and_succeeds(self, data_env):
        pipe = _CountingPipeline(fail_parse=True)
        as_of = date(2026, 7, 18)
        with pytest.raises(RuntimeError):
            pipe.run(as_of=as_of)

        pipe.fail_parse = False
        path = pipe.run(as_of=as_of)

        assert pipe.parse_calls == 2  # retried, not skipped
        digest = RawArtifact(parts={"data.csv": pipe.contents[-1]}).checksum()
        assert read_last_success_digest("zz", "dedup_source") == digest
        assert path


class _FailingCanonicalPipeline(_CountingPipeline):
    def to_canonical(self, frames, as_of=None):
        raise RuntimeError("boom: canonical conversion bug")


class TestFailedCanonicalDoesNotAdvanceBaseline:
    def test_retry_after_canonical_failure_reparses(self, data_env, monkeypatch):
        monkeypatch.setattr(paths_module, "CANONICAL_DIR", data_env / "canonical")
        pipe = _FailingCanonicalPipeline()
        as_of = date(2026, 7, 18)
        with pytest.raises(RuntimeError, match="canonical"):
            pipe.run(as_of=as_of)
        assert read_last_success_digest("zz", "dedup_source") is None

        with pytest.raises(RuntimeError, match="canonical"):
            pipe.run(as_of=as_of)
        assert pipe.parse_calls == 2  # retried, not skipped


class TestAsOfDefaulting:
    def test_as_of_none_archives_under_todays_date_not_unknown(self, data_env):
        pipe = _CountingPipeline()
        pipe.run(as_of=None)

        expected_dir = paths_module.RAW_DIR / "zz" / "dedup_source" / date.today().isoformat()
        assert expected_dir.is_dir()
        assert not (paths_module.RAW_DIR / "zz" / "dedup_source" / "unknown").exists()


class TestPersistClearsStaleParts:
    def test_second_persist_removes_parts_dropped_from_first(self, data_env):
        as_of = date(2026, 7, 18)
        RawArtifact(parts={"a.csv": b"1", "b.csv": b"2"}).persist("zz", "dedup_source", as_of)
        directory = paths_module.RAW_DIR / "zz" / "dedup_source" / as_of.isoformat()
        assert (directory / "a.csv").exists()
        assert (directory / "b.csv").exists()

        RawArtifact(parts={"b.csv": b"3"}).persist("zz", "dedup_source", as_of)

        assert not (directory / "a.csv").exists()
        assert (directory / "b.csv").read_bytes() == b"3"


class TestSkipOnlyWhenThisAsOfOutputExists:
    def test_reparses_when_digest_matches_but_this_as_ofs_output_missing(self, data_env, caplog):
        pipe = _CountingPipeline()
        as_of = date(2026, 7, 18)
        pipe.run(as_of=as_of)
        assert pipe.parse_calls == 1

        out_path = pipe.output_path(as_of)
        import os

        os.remove(out_path)

        with caplog.at_level("INFO"):
            pipe.run(as_of=as_of)

        assert pipe.parse_calls == 2
        assert any("no output for as_of" in r.message for r in caplog.records)

    def test_second_same_day_run_skips(self, data_env, caplog):
        pipe = _CountingPipeline()
        as_of = date(2026, 7, 18)
        pipe.run(as_of=as_of)
        assert pipe.parse_calls == 1

        with caplog.at_level("INFO"):
            pipe.run(as_of=as_of)

        assert pipe.parse_calls == 1  # not called again
        assert any("skipping" in r.message and "output exists" in r.message for r in caplog.records)

    def test_changed_digest_reparses_even_with_output_present(self, data_env):
        pipe = _CountingPipeline()
        as_of = date(2026, 7, 18)
        pipe.run(as_of=as_of)
        assert pipe.parse_calls == 1

        pipe.contents.append(b"value\n2\n")
        pipe.run(as_of=as_of)

        assert pipe.parse_calls == 2
