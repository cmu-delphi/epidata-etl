"""California CDPH wastewater (Cal-SuWers): the per-sample PMMoV ratio and the datastore pages.

The file publishes the target and PMMoV concentrations of each sample; the pipeline divides them, keeps the
N-gene SARS-CoV-2 assay only, converts the 2020-22 log10 rows, loads below-LOD samples as 0 and averages a
lab's repeat samples of one day. Pages must add up to the total the datastore reports.
"""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from projects.ca.cdph_wastewater.pipeline import FIELDS, SITE_FIELDS, _sites_url, decode_pages, decode_sites, sample_ratios

AS_OF = date(2026, 12, 14)
SITE = "06085-001-01-00-00"


def _row(**over: str | None) -> dict[str, str | None]:
    row: dict[str, str | None] = {
        "site_id": SITE,
        "sample_collect_date": "2026-12-01T00:00:00",
        "data_source": "Sewage Coronavirus Alert Network (SCAN)",
        "pcr_target": "sars-cov-2",
        "pcr_gene_target": "n",
        "pcr_target_units": "copies/g dry sludge",
        "pcr_target_avg_conc": "50000",
        "pcr_target_below_lod": "no",
        "hum_frac_mic_conc": "250000000",
        "hum_frac_mic_unit": "copies/g dry sludge",
        "quality_flag": None,
    }
    row.update(over)
    return row


def _frame(*rows: dict[str, str | None]) -> pl.DataFrame:
    return pl.DataFrame(list(rows), schema={column: pl.String for column in FIELDS})


def _ratios(*rows: dict[str, str | None]) -> dict[tuple[str, str], float]:
    out = sample_ratios(_frame(*rows), as_of=AS_OF)
    return {(r["pcr_target"], r["day"].isoformat()): r["ratio"] for r in out.to_dicts()}


def test_ratio_is_target_over_pmmov_and_the_s_gene_is_not_mixed_in():
    ratios = _ratios(_row(), _row(pcr_gene_target="s", pcr_target_avg_conc="900000"))
    assert ratios == {("sars-cov-2", "2026-12-01"): pytest.approx(2e-4)}


def test_below_lod_is_zero_and_repeat_samples_are_averaged():
    ratios = _ratios(
        _row(pcr_target="rsv", pcr_gene_target="rsv-a and rsv-b combined", pcr_target_avg_conc="0", pcr_target_below_lod="yes"),
        _row(pcr_target="rsv", pcr_gene_target="rsv-a and rsv-b combined", pcr_target_avg_conc="100000"),
    )
    assert ratios == {("rsv", "2026-12-01"): pytest.approx(2e-4)}  # mean of 0 and 4e-4


def test_log10_units_are_converted_before_dividing():
    ratios = _ratios(
        _row(
            data_source="CDPH NWSS analyzed by UCB/Covid-WEB",
            pcr_gene_target="n1",
            pcr_target_units="log10 copies/L wastewater",
            hum_frac_mic_unit="log10 copies/L wastewater",
            pcr_target_avg_conc="5",
            hum_frac_mic_conc="9",
        )
    )
    assert ratios == {("sars-cov-2", "2026-12-01"): pytest.approx(1e-4)}


def test_rows_without_pmmov_flagged_or_future_are_dropped():
    ratios = _ratios(
        _row(hum_frac_mic_conc=None, hum_frac_mic_unit=None),
        _row(sample_collect_date="2026-12-02T00:00:00", quality_flag="yes"),
        _row(sample_collect_date="2026-12-15T00:00:00"),
    )
    assert ratios == {}


def test_target_and_pmmov_in_different_units_fail():
    with pytest.raises(RuntimeError, match="different units"):
        _ratios(_row(hum_frac_mic_unit="copies/L wastewater"))


def _page(rows: list[list[str]], total: int) -> bytes:
    records = "\n".join(",".join(row) for row in rows) + "\n"
    return json.dumps(
        {"success": True, "result": {"total": total, "fields": [{"id": f} for f in FIELDS], "records": records}}
    ).encode()


def test_pages_must_add_up_to_the_reported_total():
    row = [SITE, "2026-12-01T00:00:00", "WastewaterSCAN", "rsv", "x", "u", "1", "no", "2", "u", ""]
    assert decode_pages({"page_000.json": _page([row, row], 3), "page_001.json": _page([row], 3)}).height == 3
    with pytest.raises(RuntimeError, match="different totals"):
        decode_pages({"page_000.json": _page([row, row], 3), "page_001.json": _page([row], 4)})
    with pytest.raises(RuntimeError, match="reports 3"):
        decode_pages({"page_000.json": _page([row, row], 3)})


def _sites(rows: list[list[str]], fields: tuple[str, ...] = SITE_FIELDS) -> bytes:
    records = "\n".join(",".join(row) for row in rows) + "\n"
    return json.dumps(
        {"success": True, "result": {"total": len(rows), "fields": [{"id": f} for f in fields], "records": records}}
    ).encode()


def test_site_table_is_one_distinct_request_over_the_loaded_targets():
    url = _sites_url()
    assert "distinct=true" in url and "label_name" in url and "county_names" in url and "pcr_target" in url


def test_site_table_keeps_county_lists_and_blank_counties_and_rejects_bad_codes():
    rows = [
        ["06057-001-01-00-00", '"Nevada (Tahoe-Truckee)"', "06017 06057 06061", "06057", '"CDPH Drinking Water and Radiation Lab"', "50000"],
        ["06085-005-01-00-00", '"Santa Clara (Stanford Campus)"', "", "06085", "WastewaterSCAN", "10000"],
    ]
    sites = decode_sites(_sites(rows))
    assert sites["county_names"].to_list() == ["06017 06057 06061", None]
    with pytest.raises(RuntimeError, match="not FIPS"):
        decode_sites(_sites([[*rows[0][:2], "Nevada", *rows[0][3:]]]))
    with pytest.raises(RuntimeError, match="lacks columns"):
        decode_sites(_sites([rows[0][:5]], SITE_FIELDS[:5]))
