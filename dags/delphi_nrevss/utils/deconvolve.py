"""Estimate weekly values from NREVSS 3-week *centered* moving averages.

State-level NREVSS only publishes 3-week centered moving averages.
Because the average for the latest week has no following week to
include, the source computes it from just two weeks (current + previous).
That 2-value endpoint lets the terminal series invertible.

For interior runs bounded by missing or suppressed weeks ('*' -> NULL),
all reported values are full 3-week centered averages. We solve these
by assuming the last three values of the padded run are equal
(x_{k-1} = x_k = x_{k+1}), forming a square, well-conditioned (k+2) x (k+2)
banded linear system (scipy.linalg.solve_banded).
"""

from __future__ import annotations

from datetime import datetime

import numpy as np
from scipy.linalg import solve_banded


def _solve(A: np.ndarray, b: np.ndarray, lower: int, upper: int) -> list[float]:
    """Solve the banded system A u = b without going through multithreaded BLAS."""
    n = A.shape[0]
    ab = np.zeros((lower + upper + 1, n))
    for i in range(n):
        for j in range(max(0, i - lower), min(n, i + upper + 1)):
            ab[upper + i - j, j] = A[i, j]
    return solve_banded((lower, upper), ab, b).tolist()


def solve_terminal_run(m: list[float]) -> list[float]:
    """Estimate weekly values for a terminal contiguous run ending at the latest week.

    ``m`` are the reported averages for consecutive weeks r_1..r_k, where the
    last element m[k-1] is the 2-value endpoint average for the latest week.
    Returns k+1 estimated weekly values (x at weeks r_1 - 1, r_1, ..., r_k),
    including the pre-boundary week.
    """
    k = len(m)
    n = k + 1  # unknowns u[0..k] = weekly x at weeks (r_1 - 1, r_1, ..., r_k)
    A = np.zeros((n, n))
    b = np.zeros(n)
    # Left boundary: assume the two earliest weekly values are equal.
    A[0, 0], A[0, 1] = 1.0, -1.0
    # Interior weeks: full 3-value centered average.
    for i in range(1, k):
        A[i, i - 1] = A[i, i] = A[i, i + 1] = 1.0
        b[i] = 3.0 * m[i - 1]
    # Endpoint: 2-value average (no following week).
    A[k, k - 1] = A[k, k] = 1.0
    b[k] = 2.0 * m[k - 1]
    return _solve(A, b, lower=1, upper=1)


def solve_interior_run(m: list[float]) -> list[float]:
    """Estimate weekly values for an interior contiguous run of centered 3-week averages.

    All elements of ``m`` are 3-value centered averages. Assuming the last three
    values of the padded run are equal (x_{k-1} = x_k = x_{k+1}), the banded system
    is solved directly.
    Returns k+2 estimated weekly values (x at weeks r_1 - 1, r_1, ..., r_k, r_k + 1),
    including the pre- and post-boundary weeks.
    """
    k = len(m)
    if k == 1:
        val = float(m[0])
        return [val, val, val]
    if k == 2:
        val = float(m[1])
        pre_val = 3.0 * float(m[0]) - 2.0 * val
        return [pre_val, val, val, val]

    n = k + 2  # unknowns u[0..k+1] = weekly x at (r_1 - 1, r_1, ..., r_k, r_k + 1)
    A = np.zeros((n, n))
    b = np.zeros(n)

    # 1. Moving average equations: (x_{i-1} + x_i + x_{i+1}) / 3 = m[i]
    for i in range(k):
        A[i, i] = A[i, i + 1] = A[i, i + 2] = 1.0
        b[i] = 3.0 * float(m[i])

    # 2. Boundary conditions: assume last three values are equal (x_{k-1} = x_k = x_{k+1})
    A[k, k - 1], A[k, k] = 1.0, -1.0
    A[k + 1, k], A[k + 1, k + 1] = 1.0, -1.0

    return _solve(A, b, lower=1, upper=2)


def estimate_all_runs(times: list[datetime], values: list[float | None]) -> list[float | None]:
    """Estimate weekly values for all contiguous runs in the series, aligned to ``times``.

    Identifies contiguous runs of non-None values where consecutive dates are
    exactly 7 days apart (each full run is solved as a single chunk, not split
    into smaller pieces, since more chunks means more boundary assumptions and
    more error). Runs also fill the single gap week immediately adjacent to
    them (pre-boundary before, post-boundary after) when that gap is at least
    2 weeks wide, so it can't collide with a neighboring run's own boundary fill.
    """
    out: list[float | None] = [None] * len(values)
    n = len(values)
    if n == 0:
        return out

    runs = []
    i = 0
    while i < n:
        if values[i] is None:
            i += 1
            continue
        start = i
        while i + 1 < n and values[i + 1] is not None and (times[i + 1] - times[i]).days == 7:
            i += 1
        runs.append((start, i + 1))
        i += 1

    for idx, (start, end) in enumerate(runs):
        chunk = [float(v) for v in values[start:end]]
        if end == n:
            est = solve_terminal_run(chunk)  # [pre-boundary, x_start, ..., x_{end-1}]
            out[start:end] = est[1:]
        else:
            est = solve_interior_run(chunk)  # [pre-boundary, x_start, ..., x_{end-1}, post-boundary]
            out[start:end] = est[1:-1]
            gap_after = (runs[idx + 1][0] if idx + 1 < len(runs) else n) - end
            if gap_after >= 2:
                out[end] = est[-1]

        gap_before = start - (runs[idx - 1][1] if idx > 0 else 0)
        if gap_before >= 2:
            out[start - 1] = est[0]

    return out


def fill_suppressed(times: list[datetime], values: list[float | None], suppressed: list[bool]) -> list[float | None]:
    """Fill suppressed ('*') weeks so they don't split runs; truly missing ('.') weeks stay None.

    Each suppressed span is interpolated log-linearly (in log1p, so zeros are fine) between the
    nearest reported weeks on either side. Spans are not bridged across missing weeks or date gaps.
    The filled values are only an input to ``estimate_all_runs``. They are never published.
    """
    out = list(values)
    n = len(values)
    i = 0
    while i < n:
        if not suppressed[i] or values[i] is not None:
            i += 1
            continue
        j = i
        while j + 1 < n and suppressed[j + 1] and values[j + 1] is None and (times[j + 1] - times[j]).days == 7:
            j += 1

        def neighbour(k: int, step: int) -> float | None:
            ok = 0 <= k < n and values[k] is not None and abs((times[k] - times[k - step]).days) == 7
            return values[k] if ok else None

        left, right = neighbour(i - 1, -1), neighbour(j + 1, 1)
        if left is not None and right is not None:
            for k in range(i, j + 1):
                frac = (k - i + 1) / (j - i + 2)
                out[k] = float(np.expm1(np.log1p(left) + frac * (np.log1p(right) - np.log1p(left))))
        i = j + 1
    return out
