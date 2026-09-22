from datetime import datetime, timedelta
import numpy as np
import pytest

from dags.delphi_nrevss.utils.deconvolve import (
    MIN_INTERIOR_RUN,
    recover_all_runs,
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


def test_solve_terminal_run_constant_series():
    """Constant series should invert to identical constants including pre-boundary."""
    assert np.allclose(solve_terminal_run([4.0, 4.0, 4.0]), [4.0, 4.0, 4.0, 4.0])


def test_solve_interior_run_exact_reconstruction():
    """Verify interior run inversion recovers exact values, including both boundaries."""
    x = [5.0, 8.0, 12.0, 15.0, 20.0, 20.0, 20.0]  # x_0..x_6 where x_4 == x_5 == x_6
    m = [(x[i] + x[i + 1] + x[i + 2]) / 3.0 for i in range(5)]

    recovered = solve_interior_run(m)
    assert len(recovered) == len(m) + 2
    assert np.allclose(recovered, x)


@pytest.mark.parametrize("k", [1, 2, 3, 4, 5, 6, 7, 8, 9, 12])
def test_solve_interior_run_constant_series(k):
    """Interior run deconvolution should preserve constant values across all lengths."""
    m = [25.0] * k
    recovered = solve_interior_run(m)
    assert len(recovered) == k + 2
    assert np.allclose(recovered, [25.0] * (k + 2), atol=1e-5)


def test_recover_all_runs_short_interior_run_left_unsolved():
    """Interior runs shorter than MIN_INTERIOR_RUN weeks are too underdetermined to solve."""
    short = MIN_INTERIOR_RUN - 1
    t0 = datetime(2024, 1, 6)
    times = [t0 + timedelta(days=7 * i) for i in range(short + 3)]
    vals = [10.0] * short + [None, None] + [20.0]

    out = recover_all_runs(times, vals)

    # Chunk 1 (interior, below the length floor): left as None, not solved.
    assert out[0:short] == [None] * short
    # Terminal chunk has no length floor and is always solved.
    assert out[short + 2] == pytest.approx(20.0)


def test_recover_all_runs_multi_chunk():
    """Verify series segmentation with interior and terminal chunks separated by NULLs."""
    t0 = datetime(2024, 1, 6)
    times = [t0 + timedelta(days=7 * i) for i in range(14)]
    vals = [10.0] * 7 + [None, None] + [20.0] * 5

    out = recover_all_runs(times, vals)

    # Chunk 1 (interior, 7 weeks): meets the length floor, gets solved.
    assert np.allclose(out[0:7], [10.0] * 7)
    # Gap (7..8): missing slots remain strictly None, aside from boundary fills below.
    # Chunk 2 (terminal: 9..13)
    assert np.allclose(out[9:14], [20.0] * 5)


def test_recover_all_runs_date_gaps():
    """Time gaps greater than 7 days should split chunks and keep missing dates as None."""
    times = [
        datetime(2024, 1, 6),
        datetime(2024, 1, 13),
        datetime(2024, 1, 27),  # 14-day gap
        datetime(2024, 2, 3),
    ]
    vals = [10.0, 10.0, 20.0, 20.0]
    out = recover_all_runs(times, vals)
    assert len(out) == 4
    # First chunk is interior (not the last) and only 2 weeks long: left unsolved.
    assert out[0:2] == [None, None]
    assert np.allclose(out[2:4], [20.0, 20.0])


@pytest.mark.parametrize("gap, expect_filled", [(2, True), (1, False)])
def test_recover_all_runs_boundary_fill_avoids_collision(gap, expect_filled):
    """A >=2-week gap lets each neighboring run fill its own adjacent slot with no collision;
    a 1-week gap is left alone since both runs would otherwise want the same slot."""
    t0 = datetime(2024, 1, 6)
    n_total = 7 + gap + 3
    times = [t0 + timedelta(days=7 * i) for i in range(n_total)]
    vals = [10.0] * 7 + [None] * gap + [20.0] * 3

    out = recover_all_runs(times, vals)

    gap_slots = out[7 : 7 + gap]
    if expect_filled:
        assert gap_slots[0] == pytest.approx(10.0)  # chunk 1's post-boundary
        assert gap_slots[-1] == pytest.approx(20.0)  # chunk 2's pre-boundary
    else:
        assert gap_slots == [None] * gap


def test_recover_all_runs_empty_and_all_none():
    """Empty or all-None lists return matching None structures."""
    assert recover_all_runs([], []) == []
    t = [datetime(2024, 1, 6) + timedelta(days=7 * i) for i in range(3)]
    assert recover_all_runs(t, [None, None, None]) == [None, None, None]
