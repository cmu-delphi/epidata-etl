"""San Diego County: the Public Health Laboratory's wastewater tabs.

Each tab shows one treatment plant at a time behind a single-value site filter, whose field name holds the
datasource id, so the pipeline reads the field from the tab's first response and checks every response's chart
title names the plant it asked for. The rows are per sample day and plant, beside the county's weekly rows.
"""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from fiftystate.common.schema import validate_canonical
from projects.ca.san_diego_respiratory.pipeline import _site_filters, _ww_site_shown, pipeline

_FIELD = "[federated.1jr0sd70f385ww1eukhkj1c12oua].[none:Site:nk]"


def test_site_filters_use_the_field_the_dashboard_names() -> None:
    layout = f'..."param":"{_FIELD}"... "fn=\\"{_FIELD}\\"" ...'.encode()
    commands = _site_filters("Influenza A", "FLU-A")(layout)
    assert list(commands) == ["encina", "point_loma", "south_bay"]
    command, fields = commands["south_bay"]
    assert command == "tabdoc/categorical-filter"
    assert fields["globalFieldName"] == _FIELD
    assert json.loads(fields["filterValues"]) == ["South Bay"]
    assert json.loads(fields["visualIdPresModel"]) == {"worksheet": "FLU-A", "dashboard": "Influenza A"}


@pytest.mark.parametrize(
    "layout",
    [b"no filter here", f"{_FIELD} [federated.0other].[none:Site:nk]".encode()],
    ids=["none", "two"],
)
def test_site_filters_fail_without_exactly_one_site_filter(layout: bytes) -> None:
    with pytest.raises(RuntimeError, match="site filters"):
        _site_filters("RSV", "RSVsource")(layout)


def test_site_shown_comes_from_the_chart_title() -> None:
    assert _ww_site_shown(b'{"caption": "Respiratory Syncytial Virus (RSV) at South Bay","html": ""}') == "South Bay"
    assert _ww_site_shown(b'"caption":"SARS-CoV-2 at Point Loma"') == "Point Loma"
    assert _ww_site_shown(b'"caption": "Data Source"') is None


def test_wastewater_rows_are_daily_per_plant() -> None:
    weekly = pl.DataFrame({"measure": ["flu_case_count"], "week_end": ["11/28/2026"], "value": [10.0]})
    wastewater = pl.DataFrame(
        {
            "measure": ["covid_wastewater_index", "covid_wastewater_index", "flu_b_wastewater_index", "rsv_wastewater_index"],
            "site": ["Encina", "Encina", "South Bay", "Point Loma"],
            "sample_date": ["12/3/2026", "12/4/2026", "12/6/2026", "12/16/2026"],
            "value": [189.5, 203.1, 0.0, 1.0],
        }
    )
    out = pipeline.to_canonical({"weekly": weekly, "wastewater": wastewater}, as_of=date(2026, 12, 14))
    validate_canonical(out, name="sd")
    ww = out.filter(pl.col("geo_level") == "wastewater_site").sort("geo", "reference_time")
    assert ww.select("geo", "reference_time", "value").rows() == [
        ("Encina", date(2026, 12, 3), 189.5),
        ("Encina", date(2026, 12, 4), 203.1),
        ("South Bay", date(2026, 12, 6), 0.0),  # not detected: kept as the dashboard plots it
    ]  # a sample dated after the pull is dropped
    assert set(ww["time_type"]) == {"day"}
    county = out.filter(pl.col("geo_level") == "county")
    assert county.select("geo", "time_type", "reference_time").rows() == [("06073", "week", date(2026, 11, 28))]
