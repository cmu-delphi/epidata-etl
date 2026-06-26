"""Tests for the sleepcycle DP noise core.

These pin the two invariants from DP.md that make PRF-keyed noise safe to
release (schema-drift stability, revision reuse), plus the canonical-key
injectivity guard. The pipeline runs in count space, so `value` is a numerator
count and the noise is added to it directly. Pure functions -- no Airflow, no
postgres.
"""

import numpy as np
import polars as pl
import pytest

from dags.delphi_sleepcycle.utils.dp_noise import (
    canonical_key,
    noise_counts_prf,
    noise_long_table,
)

_KEY = b"demo-not-a-real-secret"
_KW = dict(secret_key=_KEY, measure="pct_cough_2_plus", epsilon_ref=4.0)


def _base() -> pl.DataFrame:
    # value is the numerator count (e.g. # users with >=2 coughs), not a proportion.
    return pl.DataFrame(
        {
            "geo_value": ["06001", "06003", "36061"],
            "time_value": ["2025-07-01"] * 3,
            "value": [34.0, 1.5, 2500.0],
        }
    )


def test_deterministic_same_inputs_same_output():
    """Same (key, data) -> bit-identical u and noised value."""
    r1 = noise_counts_prf(_base(), **_KW)
    r2 = noise_counts_prf(_base(), **_KW)
    assert (r1["u"] == r2["u"]).all()
    assert (r1["value"] == r2["value"]).all()


def test_schema_drift_leaves_existing_keys_untouched():
    """Inserting a new geo must not change existing u / noise, and the new geo
    gets its own independent draw (canonical under schema drift)."""
    r1 = noise_counts_prf(_base(), **_KW)
    drifted = pl.concat(
        [
            _base(),
            pl.DataFrame({"geo_value": ["48201"], "time_value": ["2025-07-01"], "value": [120.0]}),
        ]
    )
    r2 = noise_counts_prf(drifted, **_KW)
    assert (r1["u"] == r2.head(3)["u"]).all()
    assert (r1["value"] == r2.head(3)["value"]).all()
    # new key is independent of the existing three
    assert r2["u"][3] not in set(r1["u"].to_list())


def test_revision_reuses_quantile_same_noise():
    """Revising the count reuses u and adds the *identical* noise -- in count
    space the spread b=Δ/ε is independent of the data, so revisions are
    bit-stable (blocking the averaging attack). The shrink-with-n effect now
    lives in the final divide, not here."""
    base = _base()
    r1 = noise_counts_prf(base, **_KW)
    revised = base.with_columns(value=pl.col("value") + 5.0)
    r2 = noise_counts_prf(revised, **_KW)
    assert (r1["u"] == r2["u"]).all()
    assert (r1["scale"] == r2["scale"]).all()  # b_count = Δ/ε, data-independent
    noise1 = (r1["value"] - base["value"]).to_numpy()
    noise2 = (r2["value"] - revised["value"]).to_numpy()
    assert np.array_equal(noise1, noise2)


def test_different_measure_gives_independent_noise():
    """measure is in the canonical key, so two measures get independent u."""
    a = noise_counts_prf(_base(), **{**_KW, "measure": "avg_cough"})
    b = noise_counts_prf(_base(), **{**_KW, "measure": "pct_cough_2_plus"})
    assert not (a["u"] == b["u"]).any()


def test_canonical_key_rejects_separator():
    with pytest.raises(ValueError):
        canonical_key("06|01", "2025-07-01", "avg_cough")


def test_noise_long_table_only_noises_configured_measures():
    """Measures absent from measure_params pass through unchanged -- this is how
    the denominator measure rides through the DP step unperturbed."""
    df = pl.DataFrame(
        {
            "geo_value": ["06001", "06001"],
            "time_value": ["2025-07-01", "2025-07-01"],
            "measure": ["pct_cough_2_plus", "user_count"],
            "value": [34.0, 1700.0],
        }
    )
    out = noise_long_table(
        df,
        secret_key=_KEY,
        measure_params={"pct_cough_2_plus": {"epsilon_ref": 4.0}},
    )
    by_measure = {m: v for m, v in zip(out["measure"], out["value"])}
    # numerator was noised (moved off 34.0); the denominator passed through.
    assert by_measure["pct_cough_2_plus"] != 34.0
    assert by_measure["user_count"] == 1700.0
