"""Tests for the Wilson score interval helper."""

from dags.common.pipeline.utils.wilson import wilson_interval


def test_wilson_known_value():
    lo, hi = wilson_interval(k=10, n=1000, z=1.645)
    assert 0 < lo < 0.01 < hi < 0.02
    assert lo < 10 / 1000 < hi  # brackets the point estimate


def test_wilson_k_greater_than_n():
    # Revised count above the denominator: p clamps to 1, bounds stay in [0, 1].
    lo, hi = wilson_interval(k=500, n=10)
    assert -1e-9 <= lo <= hi <= 1 + 1e-9


def test_wilson_k_negative():
    # p clamps to 0, bounds stay in [0, 1].
    lo, hi = wilson_interval(k=-5, n=100)
    assert -1e-9 <= lo <= hi <= 1 + 1e-9

