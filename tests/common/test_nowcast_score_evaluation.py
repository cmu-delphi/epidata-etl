"""Tests for nowcast scoring logic.

Pure tests cover ``compute_horizon_bounds``.
Integration tests (skip if postgres unavailable) cover ``score_nowcast_evaluation``
end-to-end against a real database using minimal synthetic data.
"""

from pathlib import Path

import pytest

from dags.common.pipeline.nowcast.score_evaluation import (
    compute_horizon_bounds,
    score_nowcast_evaluation,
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

    ca versioned rows:
        time_value=2024-01-03: initial 95.0 (available 2024-01-05, superseded 2024-01-12)
        time_value=2024-01-03: revised 100.0 (available 2024-01-12, final)
        time_value=2024-01-10: value 105.0 (available 2024-01-05, final, no revision)

    Origin date: 2024-01-10 (Wednesday)
    As-of values at 2024-01-10:
        ca, target_end_date=2024-01-03 → 95.0
        ca, target_end_date=2024-01-10 → 105.0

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
            ('flu_hosp', '2024-01-10', 'state', 'ca', 105.0, FALSE, '2024-01-05', NULL)
    """)
    hook.run(f"""
        INSERT INTO {_VSCHEMA}.metadata_{_VTABLE}_all_versions VALUES
            ('2024-01-10'), ('2024-01-17')
    """)

    hook.run(f"""
        CREATE TABLE IF NOT EXISTS {_NSCHEMA}.mymodel_abcd1234efgh5678 (
            origin_date      DATE,
            target_end_date  DATE,
            horizon          INTEGER,
            geo_type         TEXT,
            geo_value        TEXT,
            target           TEXT,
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
    _target_end_date_expr = (
        f"time_value::date - mod(EXTRACT(DOW FROM time_value::date)::int - {_DOW} + 7, 7)"
    )
    return (
        Path("include/sql/nowcasting/truth_query.sql")
        .read_text()
        .format(
            versioned_schema=_VSCHEMA,
            versioned_table=_VTABLE,
            dow=_DOW,
            target_end_date_expr=_target_end_date_expr,
        )
    )


def _run_score(hook):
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
    )


class TestScoreNowcastEvaluation:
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
        # When all prediction tables are missing the function must not crash; it returns early.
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
        # null_scores is not created when no valid prediction tables exist; verify
        # the function exited cleanly by checking no model score table was created.
        row = score_eval_db.get_first("SELECT to_regclass(%s)", parameters=(f"{_NSCHEMA}.ghost_0000000000000000_scores",))
        assert row[0] is None
