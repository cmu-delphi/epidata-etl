from pathlib import Path

import pytest

from fiftystate.semval.mapping import MappingError, load_signal_map


def _write(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "signal_map.toml"
    path.write_text(body)
    return path


VALID = """
version = 1

[[pair]]
id = "xx/src:sig--fed:sig"
status = "candidate"

[pair.state]
state = "xx"
source = "src"
signal = "sig"

[pair.federal]
data_source = "fed"
signal = "sig"
"""


def test_checked_in_map_loads():
    m = load_signal_map()
    assert m.version == 1
    # no_federal_match pairs are excluded from comparisons and federal fetch list
    assert all(p.federal_signal is not None for p in m.comparable_pairs)


def test_valid_minimal_pair(tmp_path):
    m = load_signal_map(_write(tmp_path, VALID))
    pair = m.by_id("xx/src:sig--fed:sig")
    assert pair.comparable
    assert pair.compare.lag_band_days == (-14, 7)
    assert m.federal_signals[0].data_source == "fed"


def test_no_federal_match_must_not_have_federal(tmp_path):
    body = VALID.replace('status = "candidate"', 'status = "no_federal_match"')
    with pytest.raises(MappingError, match="must not carry"):
        load_signal_map(_write(tmp_path, body))


def test_candidate_requires_federal(tmp_path):
    body = VALID.split("[pair.federal]")[0]
    with pytest.raises(MappingError, match="requires"):
        load_signal_map(_write(tmp_path, body))


def test_unknown_key_rejected(tmp_path):
    body = VALID + 'bogus = "x"\n'
    with pytest.raises(MappingError, match="unknown keys"):
        load_signal_map(_write(tmp_path, body))


def test_duplicate_ids_rejected(tmp_path):
    body = VALID + VALID.replace("version = 1", "")
    with pytest.raises(MappingError, match="duplicate"):
        load_signal_map(_write(tmp_path, body))


def test_county_requires_geo_col(tmp_path):
    body = VALID.replace('signal = "sig"\n\n[pair.federal]', 'signal = "sig"\ngeo_level = "county"\n\n[pair.federal]')
    with pytest.raises(MappingError, match="geo_col"):
        load_signal_map(_write(tmp_path, body))


def test_bad_lag_band(tmp_path):
    body = VALID + "\n[pair.compare]\nlag_band_days = [7, -14]\n"
    with pytest.raises(MappingError, match="lag_band_days"):
        load_signal_map(_write(tmp_path, body))
