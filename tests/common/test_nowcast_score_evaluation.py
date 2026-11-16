"""Tests for nowcast scoring logic.

Pure tests cover ``compute_horizon_bounds``.
Integration tests (skip if postgres unavailable) cover ``score_nowcast_evaluation``
end-to-end against a real database using minimal synthetic data.
"""

from pathlib import Path

import pytest

from dags.common.pipeline.nowcast.evaluation_dag import fill_method_filter
from dags.common.pipeline.nowcast.score_evaluation import (
    compute_horizon_bounds,
    score_nowcast_evaluation,
    value_filter,
)

# ---------------------------------------------------------------------------
# compute_horizon_bounds — pure
# ---------------------------------------------------------------------------

_VSCHEMA = "test_score_eval_versioned"
_NSCHEMA = "test_score_eval_nowcasts"
_VTABLE = "main"
_DOW = 3  # Wednesday


class TestComputeHorizonBounds:
    def test_empty_returns_defaults(self):
        assert compute_horizon_bounds([]) == (-12, 0)

    def test_custom_defaults(self):
        assert compute_horizon_bounds([], default_min=-8, default_max=2) == (-8, 2)

    def test_single_model_negative_only(self):
        # max is clamped to at least 0
        assert compute_horizon_bounds([(-4, -1)]) == (-4, 0)

    def test_single_model_spans_zero(self):
        assert compute_horizon_bounds([(-4, 2)]) == (-4, 2)

    def test_multiple_models_merged(self):
        assert compute_horizon_bounds([(-4, 2), (-6, 1)]) == (-6, 2)

    def test_none_entries_filtered(self):
        # Row where no predictions existed in the window → (None, None)
        assert compute_horizon_bounds([(None, None)]) == (-12, 0)

    def test_mixed_none_and_valid(self):
        assert compute_horizon_bounds([(None, None), (-3, 1)]) == (-3, 1)

    def test_max_clamped_to_default_max(self):
        # All-negative horizons should still produce max=0.
        assert compute_horizon_bounds([(-10, -2), (-5, -1)])[1] == 0

    def test_max_not_clamped_when_positive(self):
        assert compute_horizon_bounds([(-10, 4)])[1] == 4


# ---------------------------------------------------------------------------
# score_nowcast_evaluation — integration (requires local postgres)
# ---------------------------------------------------------------------------


@pytest.fixture
def score_eval_db(pg_hook_delphi):
    """Set up minimal versioned + prediction tables, tear them down after.

    Data layout (DOW=3 = Wednesday):
    - Signal "flu_hosp", geo (state, ca)
    - Signal "flu_hosp", geo (county, 06001): versioned data only, no model
      predictions, so the null nowcast must not score it.

    ca versioned rows:
        time_value=2024-01-03: initial 95.0 (available 2024-01-05, superseded 2024-01-12)
        time_value=2024-01-03: revised 100.0 (available 2024-01-12, final)
        time_value=2024-01-10: value 105.0 (available 2024-01-05, final, no revision)

    Origin date: 2024-01-10 (Wednesday)
    As-of values at 2024-01-10:
        ca, reference_time=2024-01-03 → 95.0
        ca, reference_time=2024-01-10 → 105.0

    Expected null_wis:
        ca, horizon=-1: |95 - 100| = 5.0
        ca, horizon=0:  |105 - 105| = 0.0

    Model predictions:
        ca, horizon=-1: q05=80, q50=95, q95=110  → WIS=8/3
        ca, horizon=0:  q05=100, q50=108, q95=115
    """
    hook = pg_hook_delphi
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_VSCHEMA}")
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_NSCHEMA}")

    hook.run(f"""
        CREATE TABLE IF NOT EXISTS {_VSCHEMA}.{_VTABLE} (
            signal                   TEXT,
            time_value               DATE,
            geo_type                 TEXT,
            geo_value                TEXT,
            value                    DOUBLE PRECISION,
            is_deleted               BOOLEAN,
            report_ts_nominal_start  TIMESTAMPTZ,
            report_ts_nominal_end    TIMESTAMPTZ
        )
    """)
    hook.run(f"""
        CREATE TABLE IF NOT EXISTS {_VSCHEMA}.metadata_{_VTABLE}_all_versions (
            report_ts_nominal_start TIMESTAMPTZ
        )
    """)

    hook.run(f"""
        INSERT INTO {_VSCHEMA}.{_VTABLE} VALUES
            ('flu_hosp', '2024-01-03', 'state', 'ca', 95.0,  FALSE, '2024-01-05', '2024-01-12'),
            ('flu_hosp', '2024-01-03', 'state', 'ca', 100.0, FALSE, '2024-01-12', NULL),
            ('flu_hosp', '2024-01-10', 'state', 'ca', 105.0, FALSE, '2024-01-05', NULL),
            ('flu_hosp', '2024-01-10', 'county', '06001', 7.0, FALSE, '2024-01-05', NULL)
    """)
    hook.run(f"""
        INSERT INTO {_VSCHEMA}.metadata_{_VTABLE}_all_versions VALUES
            ('2024-01-10'), ('2024-01-17')
    """)

    hook.run(f"""
        CREATE TABLE IF NOT EXISTS {_NSCHEMA}.mymodel_abcd1234efgh5678 (
            report_time      DATE,
            reference_time  DATE,
            horizon          INTEGER,
            geo_type         TEXT,
            geo_value        TEXT,
            signal           TEXT,
            output_type      TEXT,
            output_type_id   TEXT,
            value            DOUBLE PRECISION
        )
    """)
    hook.run(f"""
        INSERT INTO {_NSCHEMA}.mymodel_abcd1234efgh5678 VALUES
            ('2024-01-10', '2024-01-03', -1, 'state', 'ca', 'flu_hosp', 'quantile', '0.05',  80.0),
            ('2024-01-10', '2024-01-03', -1, 'state', 'ca', 'flu_hosp', 'quantile', '0.50',  95.0),
            ('2024-01-10', '2024-01-03', -1, 'state', 'ca', 'flu_hosp', 'quantile', '0.95', 110.0),
            ('2024-01-10', '2024-01-10',  0, 'state', 'ca', 'flu_hosp', 'quantile', '0.05', 100.0),
            ('2024-01-10', '2024-01-10',  0, 'state', 'ca', 'flu_hosp', 'quantile', '0.50', 108.0),
            ('2024-01-10', '2024-01-10',  0, 'state', 'ca', 'flu_hosp', 'quantile', '0.95', 115.0)
    """)

    yield hook

    hook.run(f"DROP SCHEMA IF EXISTS {_VSCHEMA} CASCADE")
    hook.run(f"DROP SCHEMA IF EXISTS {_NSCHEMA} CASCADE")


def _truth_query():
    return (
        Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(versioned_schema=_VSCHEMA, versioned_table=_VTABLE, dow=_DOW, fill_method_filter="")
    )


def _run_score(hook, **kwargs):
    score_nowcast_evaluation(
        hook,
        nowcasts_schema=_NSCHEMA,
        versioned_schema=_VSCHEMA,
        versioned_table=_VTABLE,
        dow=_DOW,
        start_date="2024-01-10",
        end_date="2024-01-10",
        lookback_days=70,
        artifacts=[("mymodel", "abcd1234efgh5678")],
        truth_query=_truth_query(),
        **kwargs,
    )


def _count(hook, table):
    return hook.get_first(f"SELECT COUNT(*) FROM {_NSCHEMA}.{table}")[0]


class TestScoreNowcastEvaluation:
    def test_rescore_keeps_null_rows_outside_window(self, score_eval_db):
        _run_score(score_eval_db)
        score_eval_db.run(f"""
            INSERT INTO {_NSCHEMA}.null_scores
                (signal, report_time, reference_time, horizon, geo_type, geo_value, null_wis)
            VALUES ('flu_hosp', '2023-06-07', '2023-06-07', 0, 'state', 'ca', 1.0)
        """)
        _run_score(score_eval_db)
        rows = score_eval_db.get_records(f"SELECT report_time::text FROM {_NSCHEMA}.null_scores ORDER BY 1")
        assert rows == [("2023-06-07",), ("2024-01-10",), ("2024-01-10",)]

    def test_skip_null_keeps_null_tables(self, score_eval_db):
        _run_score(score_eval_db)
        score_eval_db.run(f"UPDATE {_NSCHEMA}.null_scores SET null_wis = -1")
        _run_score(score_eval_db, score_null=False)
        assert score_eval_db.get_records(f"SELECT DISTINCT null_wis FROM {_NSCHEMA}.null_scores") == [(-1.0,)]
        assert _count(score_eval_db, "mymodel_abcd1234efgh5678_scores") == 2

    def test_skip_models_keeps_model_scores(self, score_eval_db):
        _run_score(score_eval_db)
        score_eval_db.run(f"UPDATE {_NSCHEMA}.mymodel_abcd1234efgh5678_scores SET wis = -1")
        score_eval_db.run(f"DELETE FROM {_NSCHEMA}.null_scores")
        _run_score(score_eval_db, score_models=False)
        assert score_eval_db.get_records(
            f"SELECT DISTINCT wis FROM {_NSCHEMA}.mymodel_abcd1234efgh5678_scores"
        ) == [(-1.0,)]
        assert _count(score_eval_db, "null_scores") == 2

    def test_model_score_table_has_two_rows(self, score_eval_db):
        # ca@h=-1, ca@h=0
        _run_score(score_eval_db)
        rows = score_eval_db.get_records(
            f"SELECT COUNT(*) FROM {_NSCHEMA}.mymodel_abcd1234efgh5678_scores"
        )
        assert rows[0][0] == 2

    def test_null_scores_table_has_two_rows(self, score_eval_db):
        # ca@h=-1, ca@h=0
        _run_score(score_eval_db)
        rows = score_eval_db.get_records(
            f"SELECT COUNT(*) FROM {_NSCHEMA}.null_scores"
        )
        assert rows[0][0] == 2

    def test_null_fill_forward_scores_table_has_two_rows(self, score_eval_db):
        _run_score(score_eval_db)
        rows = score_eval_db.get_records(
            f"SELECT COUNT(*) FROM {_NSCHEMA}.null_fill_forward_scores"
        )
        assert rows[0][0] == 2

    def test_truth_skips_geo_types_without_predictions(self, score_eval_db):
        _run_score(score_eval_db)
        rows = score_eval_db.get_records(f"SELECT DISTINCT geo_type FROM {_NSCHEMA}.truth_tmp")
        assert rows == [("state",)]

    def test_null_skips_geo_types_without_predictions(self, score_eval_db):
        _run_score(score_eval_db)
        for table in ("null_scores", "null_fill_forward_scores"):
            rows = score_eval_db.get_records(f"SELECT DISTINCT geo_type FROM {_NSCHEMA}.{table}")
            assert rows == [("state",)]

    def test_null_wis_at_horizon_minus_one(self, score_eval_db):
        # as-of value 95.0 vs final truth 100.0 → |95 - 100| = 5.0
        _run_score(score_eval_db)
        row = score_eval_db.get_first(
            f"SELECT null_wis, null_data_available FROM {_NSCHEMA}.null_scores"
            f" WHERE horizon = -1"
        )
        assert row is not None
        assert pytest.approx(row[0]) == 5.0
        assert row[1] is True

    def test_null_wis_at_horizon_zero(self, score_eval_db):
        # as-of value 105.0 equals final truth 105.0 → null_wis = 0.0
        _run_score(score_eval_db)
        row = score_eval_db.get_first(
            f"SELECT null_wis, null_data_available FROM {_NSCHEMA}.null_scores"
            f" WHERE horizon = 0"
        )
        assert row is not None
        assert pytest.approx(row[0]) == 0.0
        assert row[1] is True

    def test_fill_forward_skips_values_that_are_null(self, score_eval_db):
        # At 2024-01-10, reference time 2024-01-10 has a row without a value;
        # a later version has 110. The fill-forward null uses 95 (2024-01-03).
        score_eval_db.run(f"""
            UPDATE {_VSCHEMA}.{_VTABLE} SET value = NULL, report_ts_nominal_end = '2024-01-12'
            WHERE time_value = '2024-01-10' AND geo_value = 'ca'
        """)
        score_eval_db.run(
            f"INSERT INTO {_VSCHEMA}.{_VTABLE} VALUES"
            " ('flu_hosp', '2024-01-10', 'state', 'ca', 110.0, FALSE, '2024-01-12', NULL)"
        )
        _run_score(score_eval_db)
        fill_forward = score_eval_db.get_first(
            f"SELECT null_wis FROM {_NSCHEMA}.null_fill_forward_scores WHERE horizon = 0"
        )
        zero = score_eval_db.get_first(f"SELECT null_wis FROM {_NSCHEMA}.null_scores WHERE horizon = 0")
        assert pytest.approx(fill_forward[0]) == 15.0
        assert pytest.approx(zero[0]) == 110.0
        latency = score_eval_db.get_records(
            f"SELECT dow, signal, report_time::text, geo_value, latest_reference_time::text"
            f" FROM {_NSCHEMA}.data_latency"
        )
        assert latency == [(_DOW, "flu_hosp", "2024-01-10", "ca", "2024-01-03")]

    def test_data_latency_is_null_without_values(self, score_eval_db):
        score_eval_db.run(f"UPDATE {_VSCHEMA}.{_VTABLE} SET value = NULL WHERE geo_value = 'ca'")
        _run_score(score_eval_db)
        latency = score_eval_db.get_records(f"SELECT latest_reference_time FROM {_NSCHEMA}.data_latency")
        assert latency == [(None,)]
        assert _count(score_eval_db, "null_fill_forward_scores") == 0

    def test_null_skips_signals_without_predictions(self, score_eval_db):
        score_eval_db.run(
            f"INSERT INTO {_VSCHEMA}.{_VTABLE} VALUES"
            " ('other', '2024-01-10', 'state', 'ca', 3.0, FALSE, '2024-01-05', NULL)"
        )
        _run_score(score_eval_db)
        for table in ("null_scores", "null_fill_forward_scores", "data_latency"):
            rows = score_eval_db.get_records(f"SELECT DISTINCT signal FROM {_NSCHEMA}.{table}")
            assert rows == [("flu_hosp",)]

    def test_model_wis_at_horizon_minus_one(self, score_eval_db):
        # Predictions q05=80 q50=95 q95=110, truth=100.
        # pinball losses: 0.05*(100-80)=1.0, 0.50*(100-95)=2.5, (1-0.95)*(110-100)=0.5
        # WIS = mean(2 * [1.0, 2.5, 0.5]) = mean([2.0, 5.0, 1.0]) = 8/3 ≈ 2.667
        _run_score(score_eval_db)
        row = score_eval_db.get_first(
            f"SELECT wis, ae_median FROM {_NSCHEMA}.mymodel_abcd1234efgh5678_scores"
            f" WHERE horizon = -1"
        )
        assert row is not None
        assert pytest.approx(row[0], rel=1e-3) == 8.0 / 3.0
        assert pytest.approx(row[1]) == 5.0  # |100 - 95|

    def test_missing_prediction_table_skipped_gracefully(self, score_eval_db):
        # Passing a non-existent artifact should not crash; null scores still run.
        score_nowcast_evaluation(
            score_eval_db,
            nowcasts_schema=_NSCHEMA,
            versioned_schema=_VSCHEMA,
            versioned_table=_VTABLE,
            dow=_DOW,
            start_date="2024-01-10",
            end_date="2024-01-10",
            lookback_days=70,
            artifacts=[("ghost", "0000000000000000")],
            truth_query=_truth_query(),
        )
        rows = score_eval_db.get_records(
            f"SELECT COUNT(*) FROM {_NSCHEMA}.null_scores"
        )
        # No predictions, so no geo types to score the null nowcast for.
        assert rows[0][0] == 0


# ---------------------------------------------------------------------------
# fill_method_filter — integration (requires local postgres)
# ---------------------------------------------------------------------------

_FILL_VSCHEMA = "test_score_eval_fill_versioned"
_FILL_NSCHEMA = "test_score_eval_fill_nowcasts"


@pytest.fixture
def fill_method_db(pg_hook_delphi):
    """Set up a versioned table where one geo has both 'ave' and 'zero' rows.

    hhs 1, time_value=2024-01-03:
        ave:  95.0 (available 2024-01-05, superseded 2024-01-12), then 100.0 (final)
        zero: 200.0 (available 2024-01-05, final)

    Without a filter, MAX(value) picks the 'zero' row for both as-of and truth.
    """
    hook = pg_hook_delphi
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_FILL_VSCHEMA}")
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {_FILL_NSCHEMA}")
    hook.run(f"""
        CREATE TABLE {_FILL_VSCHEMA}.{_VTABLE} (
            signal                   TEXT,
            time_value               DATE,
            geo_type                 TEXT,
            geo_value                TEXT,
            fill_method              TEXT,
            value                    DOUBLE PRECISION,
            is_deleted               BOOLEAN,
            report_ts_nominal_start  TIMESTAMPTZ,
            report_ts_nominal_end    TIMESTAMPTZ
        )
    """)
    hook.run(f"CREATE TABLE {_FILL_VSCHEMA}.metadata_{_VTABLE}_all_versions (report_ts_nominal_start TIMESTAMPTZ)")
    hook.run(f"""
        INSERT INTO {_FILL_VSCHEMA}.{_VTABLE} VALUES
            ('pct', '2024-01-03', 'hhs', '1', 'ave',  95.0,  FALSE, '2024-01-05', '2024-01-12'),
            ('pct', '2024-01-03', 'hhs', '1', 'ave',  100.0, FALSE, '2024-01-12', NULL),
            ('pct', '2024-01-03', 'hhs', '1', 'zero', 200.0, FALSE, '2024-01-05', NULL)
    """)
    hook.run(f"INSERT INTO {_FILL_VSCHEMA}.metadata_{_VTABLE}_all_versions VALUES ('2024-01-10')")
    # The null nowcast only scores geo types that a model predicts.
    hook.run(f"""
        CREATE TABLE {_FILL_NSCHEMA}.mymodel_abcd1234efgh5678 (
            report_time DATE, reference_time DATE, horizon INTEGER, geo_type TEXT, geo_value TEXT,
            signal TEXT, output_type TEXT, output_type_id TEXT, value DOUBLE PRECISION
        )
    """)
    hook.run(f"""
        INSERT INTO {_FILL_NSCHEMA}.mymodel_abcd1234efgh5678 VALUES
            ('2024-01-10', '2024-01-03', -1, 'hhs', '1', 'pct', 'quantile', '0.50', 100.0)
    """)

    yield hook

    hook.run(f"DROP SCHEMA IF EXISTS {_FILL_VSCHEMA} CASCADE")
    hook.run(f"DROP SCHEMA IF EXISTS {_FILL_NSCHEMA} CASCADE")


def test_fill_method_filter_scores_only_the_selected_fill(fill_method_db):
    clause = fill_method_filter(["source", "ave"])
    score_nowcast_evaluation(
        fill_method_db,
        nowcasts_schema=_FILL_NSCHEMA,
        versioned_schema=_FILL_VSCHEMA,
        versioned_table=_VTABLE,
        dow=_DOW,
        start_date="2024-01-10",
        end_date="2024-01-10",
        lookback_days=70,
        artifacts=[("mymodel", "abcd1234efgh5678")],
        truth_query=Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(versioned_schema=_FILL_VSCHEMA, versioned_table=_VTABLE, dow=_DOW, fill_method_filter=clause),
        fill_method_filter=clause,
    )
    # ave as-of 95.0 vs ave truth 100.0; the zero row (200.0) would give 0.0.
    row = fill_method_db.get_first(f"SELECT null_wis FROM {_FILL_NSCHEMA}.null_scores WHERE horizon = -1")
    assert row is not None
    assert pytest.approx(row[0]) == 5.0


def test_value_filter_clause():
    assert value_filter("geo_type", set()) == "AND FALSE"
    assert value_filter("geo_type", {"state", "nation"}) == "AND v.geo_type IN ('nation', 'state')"
    assert value_filter("signal", {"flu"}) == "AND v.signal IN ('flu')"


def test_fill_method_filter_clause():
    assert fill_method_filter(None) == ""
    assert fill_method_filter([]) == ""
    assert fill_method_filter(["source", "ave"]) == "AND fill_method IN ('source', 'ave')"
