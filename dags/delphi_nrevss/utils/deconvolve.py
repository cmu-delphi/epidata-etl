"""Back out weekly values from NREVSS 3-week *centered* moving averages.

State-level NREVSS only publishes 3-week centered moving averages.
Because the average for the latest week has no following week to
include, the source computes it from just two weeks (current + previous).
That 2-value endpoint makes the terminal series invertible.

For interior runs bounded by missing or suppressed weeks ('*' -> NULL),
all reported values are full 3-week centered averages. We solve these
by assuming the last three values of the padded run are equal
(x_{k-1} = x_k = x_{k+1}), forming a square, well-conditioned (k+2) x (k+2)
linear system solved via matrix inversion (np.linalg.solve).
"""

from __future__ import annotations

from datetime import datetime

import numpy as np

MIN_INTERIOR_RUN = 5  # interior runs shorter than this rest on too few real weeks


def solve_terminal_run(m: list[float]) -> list[float]:
    """Recover weekly values for a terminal contiguous run ending at the latest week.

    ``m`` are the reported averages for consecutive weeks r_1..r_k, where the
    last element m[k-1] is the 2-value endpoint average for the latest week.
    Returns k+1 recovered weekly values (x at weeks r_1 - 1, r_1, ..., r_k),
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
    u = np.linalg.solve(A, b)
    return u.tolist()


def solve_interior_run(m: list[float]) -> list[float]:
    """Recover weekly values for an interior contiguous run of centered 3-week averages.

    All elements of ``m`` are 3-value centered averages. Assuming the last three
    values of the padded run are equal (x_{k-1} = x_k = x_{k+1}), the system is
    solved via matrix inversion (np.linalg.solve).
    Returns k+2 recovered weekly values (x at weeks r_1 - 1, r_1, ..., r_k, r_k + 1),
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

    u = np.linalg.solve(A, b)
    return u.tolist()


def recover_all_runs(times: list[datetime], values: list[float | None]) -> list[float | None]:
    """Recover weekly values for all contiguous runs in the series, aligned to ``times``.

    Identifies contiguous runs of non-None values where consecutive dates are
    exactly 7 days apart (each full run is solved as a single chunk, not split
    into smaller pieces, since more chunks means more boundary assumptions and
    more error). Interior runs shorter than MIN_INTERIOR_RUN weeks are left
    unsolved. Solved runs also fill the single gap week immediately adjacent to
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
        is_terminal = end == n
        if not is_terminal and len(chunk) < MIN_INTERIOR_RUN:
            continue

        if is_terminal:
            recovered = solve_terminal_run(chunk)  # [pre-boundary, x_start, ..., x_{end-1}]
            out[start:end] = recovered[1:]
        else:
            recovered = solve_interior_run(chunk)  # [pre-boundary, x_start, ..., x_{end-1}, post-boundary]
            out[start:end] = recovered[1:-1]
            gap_after = (runs[idx + 1][0] if idx + 1 < len(runs) else n) - end
            if gap_after >= 2:
                out[end] = recovered[-1]

        gap_before = start - (runs[idx - 1][1] if idx > 0 else 0)
        if gap_before >= 2:
            out[start - 1] = recovered[0]

    return out
