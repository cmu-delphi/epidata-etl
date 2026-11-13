from datetime import datetime, timedelta
import numpy as np
import pytest

from dags.delphi_nrevss.utils.deconvolve import (
    estimate_all_runs,
    fill_suppressed,
    solve_interior_run,
    solve_terminal_run,
)


def test_solve_terminal_run_exact_reconstruction():
    """Verify terminal run inversion recovers exact values (including pre-boundary)."""
    x = [5.0, 5.0, 8.0, 3.0, 10.0, 7.0]
    m = [
        (x[0] + x[1] + x[2]) / 3.0,
        (x[1] + x[2] + x[3]) / 3.0,
        (x[2] + x[3] + x[4]) / 3.0,
        (x[3] + x[4] + x[5]) / 3.0,
        (x[4] + x[5]) / 2.0,
    ]
    recovered = solve_terminal_run(m)
    assert len(recovered) == len(m) + 1
    assert np.allclose(recovered, x)


def test_solve_interior_run_exact_reconstruction():
    """Verify interior run inversion recovers exact values, including both boundaries."""
    x = [5.0, 8.0, 12.0, 15.0, 20.0, 20.0, 20.0]  # x_0..x_6 where x_4 == x_5 == x_6
    m = [(x[i] + x[i + 1] + x[i + 2]) / 3.0 for i in range(5)]

    recovered = solve_interior_run(m)
    assert len(recovered) == len(m) + 2
    assert np.allclose(recovered, x)


@pytest.mark.parametrize("short", [1, 2, 3, 4])
def test_estimate_all_runs_short_interior_run_solved(short):
    """Short interior runs are solved too: there is no run-length floor."""
    t0 = datetime(2024, 1, 6)
    times = [t0 + timedelta(days=7 * i) for i in range(short + 3)]
    vals = [10.0] * short + [None, None] + [20.0]

    out = estimate_all_runs(times, vals)

    assert np.allclose(out[0:short], [10.0] * short)
    assert out[short + 2] == pytest.approx(20.0)


def test_estimate_all_runs_date_gaps():
    """Time gaps greater than 7 days should split chunks and keep missing dates as None."""
    times = [
        datetime(2024, 1, 6),
        datetime(2024, 1, 13),
        datetime(2024, 1, 27),  # 14-day gap
        datetime(2024, 2, 3),
    ]
    vals = [10.0, 10.0, 20.0, 20.0]
    out = estimate_all_runs(times, vals)
    assert len(out) == 4
    # First chunk is interior and only 2 weeks long, but still solved.
    assert np.allclose(out[0:2], [10.0, 10.0])
    assert np.allclose(out[2:4], [20.0, 20.0])


@pytest.mark.parametrize("gap, expect_filled", [(2, True), (1, False)])
def test_estimate_all_runs_boundary_fill_avoids_collision(gap, expect_filled):
    """A >=2-week gap lets each neighboring run fill its own adjacent slot with no collision;
    a 1-week gap is left alone since both runs would otherwise want the same slot."""
    t0 = datetime(2024, 1, 6)
    n_total = 7 + gap + 3
    times = [t0 + timedelta(days=7 * i) for i in range(n_total)]
    vals = [10.0] * 7 + [None] * gap + [20.0] * 3

    out = estimate_all_runs(times, vals)

    gap_slots = out[7 : 7 + gap]
    if expect_filled:
        assert gap_slots[0] == pytest.approx(10.0)  # chunk 1's post-boundary
        assert gap_slots[-1] == pytest.approx(20.0)  # chunk 2's pre-boundary
    else:
        assert gap_slots == [None] * gap


def _weeks(n):
    return [datetime(2024, 1, 6) + timedelta(days=7 * i) for i in range(n)]


def test_fill_suppressed_interpolates_log_linearly_between_reported_weeks():
    vals = [99.0, None, 9999.0]  # log1p midpoint of 100 and 10000 is 1000
    out = fill_suppressed(_weeks(3), vals, [False, True, False])
    assert out[1] == pytest.approx(999.0)
    assert out[0] == 99.0 and out[2] == 9999.0


def test_fill_suppressed_leaves_edges_unfilled():
    out = fill_suppressed(_weeks(4), [None, 10.0, 20.0, None], [True, False, False, True])
    assert out == [None, 10.0, 20.0, None]


def test_fill_suppressed_leaves_missing_and_date_gaps_alone():
    # '.' (missing, not suppressed) stays None, and a suppressed span is not bridged across it.
    out = fill_suppressed(_weeks(4), [10.0, None, None, 20.0], [False, False, True, False])
    assert out[1] is None
    assert out[2] is None  # only one reported neighbour, so not filled
    # A suppressed week next to a date gap doesn't borrow across the gap.
    times = [datetime(2024, 1, 6), datetime(2024, 1, 27), datetime(2024, 2, 3)]
    assert fill_suppressed(times, [10.0, None, 30.0], [False, True, False]) == [10.0, None, 30.0]


def test_fill_suppressed_joins_runs_for_estimation():
    """Filling a censored week turns two runs into one, so every week gets an estimate."""
    times = _weeks(9)
    vals = [10.0] * 4 + [None] + [10.0] * 4
    assert estimate_all_runs(times, vals)[4] is None  # gap of 1: left unestimated
    filled = fill_suppressed(times, vals, [v is None for v in vals])
    assert np.allclose(estimate_all_runs(times, filled), [10.0] * 9)
