"""Wilson score interval for binomial proportions."""

import math


def wilson_interval(k, n, z=1.645):
    """90% Wilson score interval (z=1.645) for k successes in n trials, as proportions.

    Caller guarantees n > 0 and k present; k/n is clamped into [0, 1] so a revised
    count above the enrollee denominator can't push p out of range (and keeps the
    sqrt non-negative). Multiply the returned (lower, upper) by 100_000 for per-100k.
    """
    p = min(max(k / n, 0.0), 1.0)
    denom = 1 + z * z / n
    center = (p + z * z / (2 * n)) / denom
    margin = (z / denom) * math.sqrt(p * (1.0 - p) / n + z * z / (4 * n * n))
    return (center - margin, center + margin)
