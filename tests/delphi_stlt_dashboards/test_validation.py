"""Unit tests for the deterministic validation layer (fiftystate.validation).

Synthetic data only, no network. History frames are built either directly
against history.HISTORY_SCHEMA or via metrics helpers stamped with run
identity, matching how checks.py/core.py actually produce them.
"""

from __future__ import annotations

import json
import statistics
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import polars as pl
import pytest

from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.validation import checks, core, history, metrics, model
from fiftystate.validation.model import CheckResult, Status, Verdict

EMPTY_HISTORY = pl.DataFrame(schema=history.HISTORY_SCHEMA)


def _hist_row(**overrides) -> dict:
    """One full HISTORY_SCHEMA row, defaults overridden per-test."""
    base = {
        "run_ts": datetime(2024, 1, 1, tzinfo=timezone.utc),
        "run_key": "2024-01-01",
        "raw_digest": "d0",
        "scope": "raw",
        "name": "",
        "bytes": None,
        "n_parts": None,
        "rows": None,
        "schema_fp": None,
        "max_date": None,
        "dtype": None,
        "null_frac": None,
        "num_min": None,
        "num_max": None,
        "n_unique": None,
        "domain": None,
    }
    base.update(overrides)
    return base


def _warm_history(name: str, frame: pl.DataFrame, n: int = 5) -> pl.DataFrame:
    """n distinct runs of the same frame, via metrics.collect_metric_rows."""
    rows: list[dict] = []
    for i in range(n):
        rows.extend(
            metrics.collect_metric_rows(
                None,
                {name: frame},
                raw_digest=None,
                run_ts=datetime(2024, 1, i + 1, tzinfo=timezone.utc),
                as_of=date(2024, 1, i + 1),
            )
        )
    return pl.DataFrame(rows, schema=history.HISTORY_SCHEMA)


# --------------------------------------------------------------------- band


class TestBand:
    def test_zero_mad_uses_rel_floor(self):
        assert checks.band([100.0] * 10) == (75.0, 125.0)

    def test_varied_values_width_formula(self):
        values = [10.0, 12.0, 11.0, 13.0, 9.0, 50.0]
        lo, hi = checks.band(values)
        med = statistics.median(values)
        mad = statistics.median(abs(v - med) for v in values)
        width = max(6.0 * 1.4826 * mad, 0.25 * abs(med), 1.0)
        assert lo == pytest.approx(med - width)
        assert hi == pytest.approx(med + width)


# --------------------------------------------------------------- sniff_part


class TestSniffPart:
    def test_pdf_magic(self):
        assert checks.sniff_part("x.pdf", b"not a pdf").status == Status.RED
        assert checks.sniff_part("x.pdf", b"%PDF-1.4 rest of file") is None

    def test_xlsx_zip_magic(self):
        assert checks.sniff_part("x.xlsx", b"garbage").status == Status.RED
        assert checks.sniff_part("x.xlsx", b"PK\x03\x04restofzip") is None

    def test_csv_html_sniff(self):
        assert checks.sniff_part("data.csv", b"<!DOCTYPE html><html></html>").status == Status.RED
        assert checks.sniff_part("data.csv", b"a,b\n1,2\n") is None

    def test_json_sniff(self):
        assert checks.sniff_part("data.json", b"<html>").status == Status.RED
        assert checks.sniff_part("data.json", b"not json").status == Status.RED
        assert checks.sniff_part("data.json", b'{"a":1}') is None

    def test_html_maintenance_phrase_is_yellow(self):
        result = checks.sniff_part("report.html", b"<html>scheduled maintenance</html>")
        assert result is not None
        assert result.status == Status.YELLOW

    def test_extensionless_plain_text_is_none(self):
        assert checks.sniff_part("noext", b"just plain text") is None

    def test_utf16_maintenance_phrase_is_yellow(self):
        content = b"\xff\xfe" + "service unavailable".encode("utf-16-le")
        result = checks.sniff_part("status.html", content)
        assert result is not None
        assert result.status == Status.YELLOW


# ------------------------------------------------------------- ingest_checks


class TestIngestChecks:
    def test_raw_none_is_single_red(self):
        results = checks.ingest_checks(None, EMPTY_HISTORY)
        assert len(results) == 1
        assert results[0].check == "raw_artifact_present"
        assert results[0].status == Status.RED

    def test_zero_byte_part_is_red(self):
        raw = RawArtifact(parts={"empty.csv": b"", "ok.csv": b"a,b\n1,2\n"})
        results = checks.ingest_checks(raw, EMPTY_HISTORY)
        matches = [r for r in results if r.check == "raw_empty_part" and r.name == "empty.csv"]
        assert len(matches) == 1
        assert matches[0].status == Status.RED

    def test_cold_start_raw_size_band_is_green(self):
        raw = RawArtifact(parts={"a.csv": b"x" * 500})
        results = checks.ingest_checks(raw, EMPTY_HISTORY)
        band = next(r for r in results if r.check == "raw_size_band")
        assert band.status == Status.GREEN
        assert "cold start" in band.note

    def test_warm_raw_size_band(self):
        rows = [
            _hist_row(
                scope="raw",
                name="",
                bytes=1000,
                n_parts=1,
                run_key=f"2024-01-0{i + 1}",
                raw_digest=f"d{i}",
                run_ts=datetime(2024, 1, i + 1, tzinfo=timezone.utc),
            )
            for i in range(5)
        ]
        hist_df = pl.DataFrame(rows, schema=history.HISTORY_SCHEMA)

        ok_results = checks.ingest_checks(RawArtifact(parts={"a.csv": b"x" * 1000}), hist_df)
        ok_band = next(r for r in ok_results if r.check == "raw_size_band")
        assert ok_band.status == Status.GREEN

        small_results = checks.ingest_checks(RawArtifact(parts={"a.csv": b"y" * 10}), hist_df)
        small_band = next(r for r in small_results if r.check == "raw_size_band")
        assert small_band.status == Status.YELLOW

    def test_raw_part_count_change_is_yellow(self):
        rows = [_hist_row(scope="raw", name="", n_parts=3, bytes=100)]
        hist_df = pl.DataFrame(rows, schema=history.HISTORY_SCHEMA)
        results = checks.ingest_checks(RawArtifact(parts={"a.csv": b"1234"}), hist_df)
        part_count = next(r for r in results if r.check == "raw_part_count")
        assert part_count.status == Status.YELLOW


# ------------------------------------------------------------- output_checks


class TestOutputChecks:
    def test_frames_none_is_single_red(self):
        results = checks.output_checks(
            frames=None, history=EMPTY_HISTORY, cadence_days=7, staleness_days=None, date_column=None
        )
        assert len(results) == 1
        assert results[0].check == "output_present"
        assert results[0].status == Status.RED

    def test_zero_row_frame_is_red(self):
        empty_frame = pl.DataFrame(schema={"a": pl.Int64})
        results = checks.output_checks(
            frames={"data": empty_frame},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
        )
        rc = next(r for r in results if r.check == "row_count")
        assert rc.status == Status.RED

    def test_row_count_band_warm(self):
        frame100 = pl.DataFrame({"a": list(range(100))})
        warm = _warm_history("data", frame100, n=5)

        green = checks.output_checks(
            frames={"data": frame100},
            history=warm,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 2, 1),
        )
        gband = next(r for r in green if r.check == "row_count_band")
        assert gband.status == Status.GREEN

        yellow = checks.output_checks(
            frames={"data": frame100.head(5)},
            history=warm,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 2, 1),
        )
        yband = next(r for r in yellow if r.check == "row_count_band")
        assert yband.status == Status.YELLOW

    def test_schema_change_reports_added_removed(self):
        prev_frame = pl.DataFrame({"a": [1, 2], "b": [3, 4]})
        rows = metrics.frame_metric_rows("data", prev_frame)
        for r in rows:
            r.update(run_ts=datetime(2024, 1, 1, tzinfo=timezone.utc), run_key="2024-01-01", raw_digest="d0")
        hist_df = pl.DataFrame(rows, schema=history.HISTORY_SCHEMA)

        current = pl.DataFrame({"a": [1], "c": [2]})
        results = checks.output_checks(
            frames={"data": current},
            history=hist_df,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 1, 2),
        )
        sf = next(r for r in results if r.check == "schema_fingerprint")
        assert sf.status == Status.YELLOW
        assert "added=['c']" in sf.note
        assert "removed=['b']" in sf.note

    def test_staleness_yellow_then_green(self):
        stale_frame = pl.DataFrame({"Week Ending Date": ["01/01/2024"], "value": [1]})

        stale_results = checks.output_checks(
            frames={"data": stale_frame},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 1, 1) + timedelta(days=60),
        )
        stale = next(r for r in stale_results if r.check == "data_staleness")
        assert stale.status == Status.YELLOW

        fresh_results = checks.output_checks(
            frames={"data": stale_frame},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 1, 1) + timedelta(days=3),
        )
        fresh = next(r for r in fresh_results if r.check == "data_staleness")
        assert fresh.status == Status.GREEN

    def test_staleness_no_date_column_is_green(self):
        frame_no_date = pl.DataFrame({"value": [1, 2, 3]})
        results = checks.output_checks(
            frames={"data": frame_no_date},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 1, 1),
        )
        stale = next(r for r in results if r.check == "data_staleness")
        assert stale.status == Status.GREEN
        assert "no date column" in stale.note

    def test_date_continuity_regular_is_green(self):
        regular_dates = [date(2024, 1, 1) + timedelta(weeks=i) for i in range(7)]
        regular_frame = pl.DataFrame(
            {
                "Week Ending Date": [d.strftime("%m/%d/%Y") for d in regular_dates],
                "value": list(range(7)),
            }
        )
        results = checks.output_checks(
            frames={"data": regular_frame},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=regular_dates[-1],
        )
        cont = next(r for r in results if r.check == "date_continuity")
        assert cont.status == Status.GREEN

    def test_date_continuity_gap_is_yellow(self):
        regular_dates = [date(2024, 1, 1) + timedelta(weeks=i) for i in range(7)]
        gap_dates = regular_dates[:-1] + [regular_dates[-2] + timedelta(days=28)]
        gap_frame = pl.DataFrame(
            {
                "Week Ending Date": [d.strftime("%m/%d/%Y") for d in gap_dates],
                "value": list(range(7)),
            }
        )
        results = checks.output_checks(
            frames={"data": gap_frame},
            history=EMPTY_HISTORY,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=gap_dates[-1],
        )
        cont = next(r for r in results if r.check == "date_continuity")
        assert cont.status == Status.YELLOW

    def test_output_frame_missing_is_red(self):
        data_frame = pl.DataFrame({"a": [1, 2]})
        gone_frame = pl.DataFrame({"a": [3, 4]})
        rows = metrics.frame_metric_rows("data", data_frame) + metrics.frame_metric_rows("gone", gone_frame)
        for r in rows:
            r.update(run_ts=datetime(2024, 1, 1, tzinfo=timezone.utc), run_key="2024-01-01", raw_digest="d0")
        hist_df = pl.DataFrame(rows, schema=history.HISTORY_SCHEMA)

        results = checks.output_checks(
            frames={"data": data_frame},
            history=hist_df,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
            today=date(2024, 1, 2),
        )
        missing = next(r for r in results if r.check == "output_frame_missing")
        assert missing.status == Status.RED
        assert missing.name == "gone"

    # -- column checks (warm: >=5 runs of a shared baseline frame) --

    @staticmethod
    def _baseline():
        return pl.DataFrame(
            {
                "num": [10, 20, 30, 40],
                "cat": ["a", "b", "a", "b"],
                "always": [1, 2, 3, 4],
            }
        )

    def test_column_range_out_of_envelope(self):
        warm = _warm_history("data", self._baseline(), n=5)
        current = pl.DataFrame({"num": [10, 20, 30, 400], "cat": ["a", "b", "a", "b"], "always": [1, 2, 3, 4]})
        results = checks.output_checks(
            frames={"data": current}, history=warm, cadence_days=7, staleness_days=None, date_column=None
        )
        cr = next(r for r in results if r.check == "column_range")
        assert cr.status == Status.YELLOW
        assert cr.name == "data/num"

    def test_column_null_jump(self):
        warm = _warm_history("data", self._baseline(), n=5)
        current = pl.DataFrame(
            {
                "num": [10, 20, 30, 40],
                "cat": ["a", "b", "a", "b"],
                "always": pl.Series([None, None, None, None], dtype=pl.Int64),
            }
        )
        results = checks.output_checks(
            frames={"data": current}, history=warm, cadence_days=7, staleness_days=None, date_column=None
        )
        nj = next(r for r in results if r.check == "column_null_jump")
        assert nj.status == Status.YELLOW
        assert nj.name == "data/always"

    def test_categorical_domain_loses_value(self):
        warm = _warm_history("data", self._baseline(), n=5)
        current = pl.DataFrame({"num": [10, 20, 30, 40], "cat": ["a", "a", "a", "a"], "always": [1, 2, 3, 4]})
        results = checks.output_checks(
            frames={"data": current}, history=warm, cadence_days=7, staleness_days=None, date_column=None
        )
        cd = next(r for r in results if r.check == "categorical_domain")
        assert cd.status == Status.YELLOW
        assert "disappeared" in cd.note

    def test_categorical_domain_gains_value_only(self):
        warm = _warm_history("data", self._baseline(), n=5)
        current = pl.DataFrame({"num": [10, 20, 30, 40], "cat": ["a", "b", "c", "a"], "always": [1, 2, 3, 4]})
        results = checks.output_checks(
            frames={"data": current}, history=warm, cadence_days=7, staleness_days=None, date_column=None
        )
        cd = next(r for r in results if r.check == "categorical_domain")
        assert cd.status == Status.GREEN
        assert "new categorical values" in cd.note

    def test_column_checks_skipped_when_cold(self):
        warm3 = _warm_history("data", self._baseline(), n=3)
        results = checks.output_checks(
            frames={"data": self._baseline()},
            history=warm3,
            cadence_days=7,
            staleness_days=None,
            date_column=None,
        )
        assert not any(r.check.startswith("column_") for r in results)


# ------------------------------------------------------- metrics: date/schema


class TestDetectDateSeries:
    def test_override_wins(self):
        df = pl.DataFrame(
            {
                "x": pl.Series(["2024-01-01", "2024-01-02"]).str.strptime(pl.Date, "%Y-%m-%d"),
                "y": ["2024-02-01", "2024-02-02"],
            }
        )
        result = metrics.detect_date_series(df, override="y")
        assert result is not None
        assert result[0] == "y"

    def test_native_date_column_detected_regardless_of_name(self):
        df = pl.DataFrame(
            {
                "foo": pl.Series(["2024-01-01", "2024-01-02"]).str.strptime(pl.Date, "%Y-%m-%d"),
                "bar": [1, 2],
            }
        )
        result = metrics.detect_date_series(df)
        assert result is not None
        assert result[0] == "foo"

    def test_string_ymd_detected_via_name(self):
        df = pl.DataFrame({"report_date": ["2024-01-01", "2024-01-02"], "other": [1, 2]})
        result = metrics.detect_date_series(df)
        assert result is not None
        assert result[0] == "report_date"

    def test_string_mdy_detected_via_name(self):
        df = pl.DataFrame({"week_ending": ["01/01/2024", "01/02/2024"]})
        result = metrics.detect_date_series(df)
        assert result is not None
        assert result[0] == "week_ending"

    def test_mmwr_week_not_detected(self):
        df = pl.DataFrame({"mmwr_week": ["2026-40", "2026-41", "2026-42"]})
        assert metrics.detect_date_series(df) is None

    def test_no_date_ish_columns(self):
        df = pl.DataFrame({"value": [1, 2, 3], "name": ["a", "b", "c"]})
        assert metrics.detect_date_series(df) is None


class TestSchemaFingerprint:
    def test_order_insensitive(self):
        df_a = pl.DataFrame({"a": [1], "b": ["x"]})
        df_b = pl.DataFrame({"b": ["x"], "a": [1]})
        assert metrics.schema_fingerprint(df_a) == metrics.schema_fingerprint(df_b)

    def test_dtype_change_differs(self):
        df_a = pl.DataFrame({"a": [1], "b": ["x"]})
        df_c = pl.DataFrame({"a": [1.0], "b": ["x"]})
        assert metrics.schema_fingerprint(df_a) != metrics.schema_fingerprint(df_c)


# --------------------------------------------------------------------- history


class TestHistory:
    @pytest.fixture
    def history_env(self, tmp_path, monkeypatch):
        monkeypatch.setattr(model, "VALIDATION_DIR", tmp_path / "validation")
        return tmp_path

    def test_append_then_load_round_trips(self, history_env):
        rows = [_hist_row(scope="raw", name="", bytes=123, n_parts=1)]
        history.append_history("zz", "test", rows)
        loaded = history.load_history("zz", "test")
        assert loaded.height == 1
        assert loaded["bytes"][0] == 123

    def test_same_run_key_and_digest_replaces(self, history_env):
        history.append_history(
            "zz", "test", [_hist_row(scope="raw", name="", bytes=100, run_key="2024-01-01", raw_digest="d1")]
        )
        history.append_history(
            "zz", "test", [_hist_row(scope="raw", name="", bytes=999, run_key="2024-01-01", raw_digest="d1")]
        )
        loaded = history.load_history("zz", "test")
        assert loaded.height == 1
        assert history.n_history_runs(loaded) == 1
        assert loaded["bytes"][0] == 999

    def test_trailing_filters_scope_name_and_tails(self, history_env):
        rows = [
            _hist_row(
                scope="frame",
                name="data",
                rows=100 + i,
                run_key=f"2024-01-{i + 1:02d}",
                raw_digest=f"d{i}",
                run_ts=datetime(2024, 1, i + 1, tzinfo=timezone.utc),
            )
            for i in range(10)
        ]
        rows.append(_hist_row(scope="raw", name="", bytes=1, run_key="2024-02-01", raw_digest="dx"))
        history.append_history("zz", "test", rows)
        loaded = history.load_history("zz", "test")

        trail = history.trailing(loaded, "frame", "data", window=3)
        assert trail.height == 3
        assert trail["rows"].to_list() == [107, 108, 109]

    def test_null_raw_digest_replaces_not_duplicates(self, history_env):
        """Rows with raw_digest=None (e.g. validate_pipeline called with raw=None)
        must still be replaced by a re-run with the same run_key, not appended --
        Polars anti-joins don't equate nulls by default, so this regresses if
        append_history() ever drops nulls_equal=True from the join."""
        history.append_history(
            "zz", "test", [_hist_row(scope="raw", name="", bytes=100, run_key="2024-01-01", raw_digest=None)]
        )
        history.append_history(
            "zz", "test", [_hist_row(scope="raw", name="", bytes=999, run_key="2024-01-01", raw_digest=None)]
        )
        loaded = history.load_history("zz", "test")
        assert loaded.height == 1
        assert history.n_history_runs(loaded) == 1
        assert loaded["bytes"][0] == 999


# ----------------------------------------------------------------------- model


class TestModel:
    def test_worst_empty_is_green(self):
        assert model.worst([]) == Status.GREEN

    def test_worst_mixed_is_red(self):
        assert model.worst([Status.YELLOW, Status.RED, Status.GREEN]) == Status.RED

    def test_verdict_from_checks_overall_reflects_worst(self):
        v = Verdict.from_checks(
            pipeline_id="zz/test",
            state="zz",
            source="test",
            as_of=None,
            checks=[CheckResult("c1", "output", Status.GREEN), CheckResult("c2", "output", Status.YELLOW)],
        )
        assert v.overall == Status.YELLOW

    def test_verdict_to_dict_json_roundtrip(self):
        v = Verdict.from_checks(
            pipeline_id="zz/test",
            state="zz",
            source="test",
            as_of=date(2024, 1, 1),
            checks=[CheckResult("c1", "output", Status.RED, name="data", note="bad", observed=5, expected=[1, 2])],
            run_ts=datetime(2024, 1, 1, tzinfo=timezone.utc),
        )
        parsed = json.loads(json.dumps(v.to_dict()))
        assert parsed["pipeline_id"] == "zz/test"
        assert parsed["overall"] == "red"
        assert parsed["checks"][0]["observed"] == 5

    def test_append_verdict_writes_per_run_file(self, tmp_path, monkeypatch):
        monkeypatch.setattr(model, "VALIDATION_DIR", tmp_path / "validation")
        v = Verdict.from_checks(pipeline_id="zz/test", state="zz", source="test", as_of=None, checks=[])
        path = model.append_verdict(v)
        # Per-run file under the family/date partition, one JSON line inside.
        assert path.is_relative_to(tmp_path / "validation" / "verdicts" / "structural")
        lines = path.read_text().splitlines()
        assert len(lines) == 1
        assert json.loads(lines[0])["pipeline_id"] == "zz/test"

    def test_semantic_family_is_capped_at_yellow(self):
        v = Verdict.from_checks(
            pipeline_id="zz/test",
            state="zz",
            source="test",
            as_of=None,
            checks=[
                CheckResult("pair_divergence", "output", Status.RED, family="semantic"),
                CheckResult("row_count", "output", Status.GREEN),
            ],
        )
        assert v.checks[0].status == Status.YELLOW  # capped on assembly
        assert v.overall == Status.YELLOW
        assert v.checks[0].to_dict()["family"] == "semantic"


# ------------------------------------------------------------------------ core


@dataclass
class DummyPipeline(Pipeline):
    """Minimal concrete Pipeline for exercising validate_pipeline end-to-end."""

    def transform(self, raw, as_of=None):
        return raw


class TestValidatePipeline:
    @pytest.fixture
    def core_env(self, tmp_path, monkeypatch):
        monkeypatch.setattr(model, "VALIDATION_DIR", tmp_path / "validation")
        monkeypatch.setattr(core, "RAW_DIR", tmp_path / "raw")
        processed_dir = tmp_path / "processed"
        processed_dir.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(core, "pipeline_output_dir", lambda state, source, layer="processed": processed_dir)
        return tmp_path

    def test_end_to_end_persists_verdict_and_history(self, core_env):
        pipeline = DummyPipeline(state="zz", source="test")
        raw = RawArtifact(parts={"data.csv": b"a,b\n1,2\n"})
        frame = pl.DataFrame({"a": [1, 2], "b": [3, 4]})
        as_of = date(2024, 1, 1)

        verdict = core.validate_pipeline(pipeline, raw=raw, frames={"data": frame}, as_of=as_of, persist=True)
        assert verdict.overall == Status.GREEN

        verdict_files = list(model.verdicts_dir().rglob("*.jsonl"))
        assert len(verdict_files) == 1

        hist_path = history.history_path("zz", "test")
        assert hist_path.exists()
        loaded = history.load_history("zz", "test")
        assert set(loaded["scope"].unique().to_list()) == {"raw", "frame", "column"}

        # Re-running with the same as_of/raw replaces history rows, not duplicates.
        core.validate_pipeline(pipeline, raw=raw, frames={"data": frame}, as_of=as_of, persist=True)
        loaded2 = history.load_history("zz", "test")
        assert loaded2.height == loaded.height
        assert history.n_history_runs(loaded2) == 1
        # Verdicts, unlike history, are append-only: a second per-run file.
        assert len(list(model.verdicts_dir().rglob("*.jsonl"))) == 2

    def test_fresh_undated_output_not_shadowed_by_stale_dated(self, core_env):
        """A fresh undated data.parquet (mtime "now") must beat a stale dated
        file from an older as_of -- a naive "any dated file beats undated"
        rule would permanently shadow the fresh output with the stale one."""
        processed_dir = core.pipeline_output_dir("zz", "test4", layer="processed")
        old_dated = processed_dir / "data_2020-01-01.parquet"
        pl.DataFrame({"a": [1]}).write_parquet(old_dated)
        fresh_undated = processed_dir / "data.parquet"
        pl.DataFrame({"a": [2]}).write_parquet(fresh_undated)

        frames = core.load_latest_frames("zz", "test4")
        assert frames is not None
        assert frames["data"]["a"].to_list() == [2]

    def test_dated_beats_undated_when_dated_is_newer(self, core_env):
        processed_dir = core.pipeline_output_dir("zz", "test5", layer="processed")
        undated = processed_dir / "data.parquet"
        pl.DataFrame({"a": [1]}).write_parquet(undated)
        new_dated = processed_dir / "data_2099-01-01.parquet"
        pl.DataFrame({"a": [2]}).write_parquet(new_dated)

        frames = core.load_latest_frames("zz", "test5")
        assert frames is not None
        assert frames["data"]["a"].to_list() == [2]

    def test_missing_raw_and_frames_is_red(self, core_env):
        pipeline = DummyPipeline(state="zz", source="test2")
        verdict = core.validate_pipeline(pipeline, raw=None, frames=None, as_of=date(2024, 1, 1), persist=False)
        assert verdict.overall == Status.RED

    def test_row_count_band_trips_end_to_end(self, core_env):
        pipeline = DummyPipeline(state="zz", source="test3")
        rows = [
            _hist_row(
                scope="frame",
                name="data",
                rows=1000,
                run_key=f"2024-01-{i + 1:02d}",
                raw_digest=f"d{i}",
                run_ts=datetime(2024, 1, i + 1, tzinfo=timezone.utc),
            )
            for i in range(6)
        ]
        history.append_history("zz", "test3", rows)

        small_frame = pl.DataFrame({"x": list(range(10))})
        verdict = core.validate_pipeline(
            pipeline, raw=None, frames={"data": small_frame}, as_of=date(2024, 2, 1), persist=False
        )
        band_checks = [c for c in verdict.checks if c.check == "row_count_band"]
        assert band_checks
        assert band_checks[0].status == Status.YELLOW


def test_all_null_column_flagged_at_cold_start() -> None:
    """A dead column must be caught on run 1, before any history exists.

    Regression guard for in/flu_virologic, whose measure column was wholly
    unusable yet validated green because the null-jump check needs a trailing
    window to compare against.
    """
    import polars as pl

    from fiftystate.validation.checks import _all_null_column_checks

    df = pl.DataFrame({"week": ["2026-01-10", "2026-01-17"], "count": [None, None]})
    results = _all_null_column_checks("frame", df)
    assert [r.name for r in results] == ["frame/count"]
    assert results[0].check == "column_all_null"
    assert results[0].status.value != "green"

    # A partially-null column is not this failure; leave it to the history checks.
    ok = pl.DataFrame({"week": ["2026-01-10", "2026-01-17"], "count": [None, 5]})
    assert _all_null_column_checks("frame", ok) == []

    # An empty frame is already RED via row_count; don't double-report.
    empty = pl.DataFrame({"week": [], "count": []})
    assert _all_null_column_checks("frame", empty) == []


def test_series_drift_flags_split_strata() -> None:
    """An age group split (0-17 -> 0-4 + 5-17) ends one series and starts two."""
    prev = pl.DataFrame({"measure": ["flu_case_count"] * 2, "stratum": [None, "age=0-17"]})
    curr = pl.DataFrame({"measure": ["flu_case_count"] * 3, "stratum": [None, "age=0-4", "age=5-17"]})
    result = checks.series_drift_check(prev, curr)
    assert result.status is Status.YELLOW
    assert result.observed == {
        "ended": ["flu_case_count [age=0-17]"],
        "started": ["flu_case_count [age=0-4]", "flu_case_count [age=5-17]"],
    }
    assert checks.series_drift_check(curr, curr).status is Status.GREEN
    assert checks.series_drift_check(None, curr) is None


def test_series_drift_ignores_sparse_crosstab_cells() -> None:
    """A cross-tab cell coming and going is ignored while its values persist; a value vanishing is not."""
    prev = pl.DataFrame(
        {
            "measure": ["flu_case_count"] * 3,
            "stratum": ["age=0-4;sex=F", "age=5-17;sex=M", "age=5-17;sex=U"],
        }
    )
    churn = prev.with_columns(pl.Series("stratum", ["age=0-4;sex=F", "age=5-17;sex=M", "age=0-4;sex=U"]))
    assert checks.series_drift_check(prev, churn).status is Status.GREEN

    split = prev.with_columns(pl.Series("stratum", ["age=0-4;sex=F", "age=5-11;sex=M", "age=12-17;sex=U"]))
    assert checks.series_drift_check(prev, split).observed == {
        "ended": ["flu_case_count [age=5-17]"],
        "started": ["flu_case_count [age=12-17]", "flu_case_count [age=5-11]"],
    }

    # Dropping the sex dimension is drift even though every age value persists.
    no_sex = prev.with_columns(pl.Series("stratum", ["age=0-4", "age=5-17", "age=5-17"]))
    assert checks.series_drift_check(prev, no_sex).observed["started"] == ["flu_case_count [age]"]


def test_two_digit_year_dates_are_not_read_as_year_26() -> None:
    parsed = metrics._try_parse_dates(pl.Series(["Aug 29, 26", "Sep 5, 26"]))
    assert parsed.to_list() == [date(2026, 8, 29), date(2026, 9, 5)]
