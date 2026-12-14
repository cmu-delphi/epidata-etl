"""CA canonical conversion — regression tests for the two upstream defects.

The CDPH rv-dashboard.csv publishes (a) rows labelled with an MMWR week that
does not exist and (b) a duplicated week that disagrees with itself. Both are
handled by dropping data, so a silent change in either behaviour would silently
change what we publish — hence tests on synthetic rows reproducing each.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from fiftystate.common.schema import validate_canonical
from projects.ca.respiratory_dashboard.pipeline import (
    _MEASURES,
    _SEASON_MEASURES,
    _VAX_COVERAGE,
    _VAX_MEASURES,
    HISTORY_FILE,
    pipeline,
    with_history,
)

REPORT = date(2026, 8, 4)

_DIMENSIONS = ["SEASON", "AGE_GRP", "RPHO_REGION", "WEEKENDING", "MMWR_WEEK", "MMWR_YEAR"]
# The conversion requires every mapped column to be present (a vanished
# upstream column must fail loudly, not silently drop a measure), so the
# fixture carries the full column set and populates only what each test needs.
_COLUMNS = [*_DIMENSIONS, *_MEASURES, *_SEASON_MEASURES]

_POPULATED = {
    "COV_POSITIVES": "7570",
    "COV_TP": "2.55",
    "COV_TP_LEVEL": "Low",
    "COV_ED_VISITS": "0.5",
}


def _row(**overrides: str | None) -> dict[str, str | None]:
    base: dict[str, str | None] = {column: None for column in _COLUMNS}
    base.update(
        {
            "SEASON": "2024/2025",
            "AGE_GRP": "All Ages",
            "RPHO_REGION": "California",
            "WEEKENDING": "12/28/2024",  # 2024 MMWR week 52
            "MMWR_WEEK": "52",
            "MMWR_YEAR": "2024",
            **_POPULATED,
        }
    )
    return {**base, **overrides}


def _frame(rows: list[dict[str, str | None]]) -> dict[str, pl.DataFrame]:
    df = pl.DataFrame(rows, schema={column: pl.String for column in _COLUMNS})
    return {pipeline.output_name: df}


def _convert(rows: list[dict[str, str | None]]) -> pl.DataFrame:
    return pipeline.to_canonical(_frame(rows), as_of=REPORT)


def test_clean_row_converts_and_validates() -> None:
    out = _convert([_row()])
    validate_canonical(out)
    assert out.height == 4  # positives, positivity, level, ed_visits
    assert out["geo"].unique().to_list() == ["ca"]
    assert out["geo_level"].unique().to_list() == ["state"]
    assert out["reference_time"].unique().to_list() == [date(2024, 12, 28)]


def test_statewide_row_maps_to_state_level_regions_to_state_region() -> None:
    out = _convert([_row(), _row(RPHO_REGION="Bay Area")])
    levels = dict(zip(out["geo"].to_list(), out["geo_level"].to_list()))
    assert levels["ca"] == "state"
    assert levels["Bay Area"] == "state_region"


def test_age_group_becomes_stratum_and_all_ages_is_null() -> None:
    out = _convert([_row(), _row(AGE_GRP="0-17 yrs")])
    assert set(out["stratum"].to_list()) == {None, "age=0-17 yrs"}


def test_activity_level_lands_in_value_text_not_value() -> None:
    out = _convert([_row()]).filter(pl.col("measure") == "covid_test_positivity_level")
    assert out["value_text"].to_list() == ["Low"]
    assert out["value"].to_list() == [None]


def test_percent_measure_is_numeric() -> None:
    out = _convert([_row()]).filter(pl.col("measure") == "covid_test_positivity_pct")
    assert out["value"].to_list() == [2.55]


def test_season_measure_gets_season_time_type() -> None:
    out = _convert([_row(SEASON_COV_PED_DEATHS="3")])
    seasonal = out.filter(pl.col("measure") == "covid_pediatric_season_death_count")
    assert seasonal["time_type"].to_list() == ["season"]
    assert seasonal["value"].to_list() == [3.0]
    assert seasonal["reference_time"].to_list() == [date(2025, 6, 28)]  # Saturday ending 2025 MMWR week 26
    # Weekly measures on the same source row keep time_type="week".
    assert out.filter(pl.col("measure") == "covid_positive_test_count")["time_type"].to_list() == ["week"]


def test_nonexistent_mmwr_week_53_of_2024_is_dropped() -> None:
    """2024 had 52 MMWR weeks; a row labelled week 53 disagrees with its date."""
    out = _convert([_row(MMWR_WEEK="53", COV_POSITIVES="999")])
    assert out.height == 0


def test_real_mmwr_week_53_of_2025_is_kept() -> None:
    """The check must not reject legitimate 53-week years (2025 is one)."""
    out = _convert([_row(SEASON="2025/2026", WEEKENDING="01/03/2026", MMWR_WEEK="53", MMWR_YEAR="2025")])
    validate_canonical(out)
    assert out["reference_time"].unique().to_list() == [date(2026, 1, 3)]


def test_mislabeled_row_does_not_shadow_the_correctly_labeled_week() -> None:
    """The good week-52 row survives while its mislabeled twin is dropped."""
    out = _convert([_row(), _row(MMWR_WEEK="53", COV_POSITIVES="999")])
    validate_canonical(out)
    positives = out.filter(pl.col("measure") == "covid_positive_test_count")
    assert positives["value"].to_list() == [7570.0]


def test_exact_duplicate_rows_are_deduped_not_dropped() -> None:
    out = _convert([_row(), _row()])
    validate_canonical(out)
    assert out.filter(pl.col("measure") == "covid_positive_test_count")["value"].to_list() == [7570.0]


def test_conflicting_duplicate_drops_only_the_conflicting_measure() -> None:
    """Two rows agreeing everywhere but COV_ED_VISITS: that measure is dropped,
    the measures they agree on survive."""
    out = _convert([_row(), _row(COV_ED_VISITS="0.6")])
    validate_canonical(out)
    measures = set(out["measure"].to_list())
    assert "covid_ed_visits_pct" not in measures
    assert "covid_positive_test_count" in measures


def test_null_measures_produce_no_rows() -> None:
    out = _convert([_row(COV_POSITIVES=None, COV_TP=None, COV_TP_LEVEL=None, COV_ED_VISITS=None)])
    assert out.height == 0


def test_unparseable_weekending_is_dropped_rather_than_nulled() -> None:
    out = _convert([_row(WEEKENDING="not a date")])
    validate_canonical(out)  # would raise on a null key column
    assert out.height == 0


@pytest.mark.parametrize("region", ["California", "Bay Area", "Rural North"])
def test_output_always_satisfies_the_contract(region: str) -> None:
    validate_canonical(_convert([_row(RPHO_REGION=region), _row(RPHO_REGION=region, AGE_GRP="0-17 yrs")]))


def test_season_total_is_one_row_per_season_at_the_season_end() -> None:
    out = _convert(
        [
            _row(WEEKENDING="12/28/2024", SEASON_COV_PED_DEATHS="2"),
            _row(WEEKENDING="01/04/2025", MMWR_WEEK="1", MMWR_YEAR="2025", SEASON_COV_PED_DEATHS="3"),
            # A week that reports no total must not replace the latest reported one.
            _row(WEEKENDING="01/11/2025", MMWR_WEEK="2", MMWR_YEAR="2025", SEASON_COV_PED_DEATHS=None),
            _row(SEASON="2025/2026", WEEKENDING="10/18/2025", MMWR_WEEK="42", MMWR_YEAR="2025", SEASON_COV_PED_DEATHS="1"),
        ]
    )
    seasonal = out.filter(pl.col("measure") == "covid_pediatric_season_death_count").sort("reference_time")
    assert seasonal["reference_time"].to_list() == [date(2025, 6, 28), date(2026, 7, 4)]
    assert seasonal["value"].to_list() == [3.0, 1.0]


def test_report_time_is_the_utc_pull_time(monkeypatch, tmp_path) -> None:
    from datetime import datetime

    import fiftystate.common.pipeline as base

    written = {}
    monkeypatch.setattr(base, "parquet_path", lambda *a, **k: tmp_path / "canonical.parquet")
    monkeypatch.setattr(base, "write_parquet", lambda df, path: written.update(df=df))
    pulled = datetime(2026, 10, 23, 14, 5, 9)
    pipeline._write_canonical(_frame([_row()]), REPORT, pulled)
    assert written["df"]["report_time"].unique().to_list() == [pulled]


# --- the 2023/24 season from the older copy kept beside the pipeline ---------
#
# The live file starts 2024-07-06. The weeks before it come from a frozen 2025-10-31 version of the file
# (no vaccine columns). They must come out under the live file's geo, measure and stratum names, stop
# where the live file starts (the live file wins even where it is blank), leave out the older copy's
# Greater Sierra-Sacramento death counts, and move its season pediatric deaths from 0-17 yrs to <18 yrs.

_LIVE_COLUMNS = [*_COLUMNS, "POP", *_VAX_MEASURES, *_VAX_COVERAGE]
_FIRST_LIVE = "07/06/2024"  # 2024 MMWR week 27


def _history() -> pl.DataFrame:
    return pipeline._parse(HISTORY_FILE.read_bytes())


def _live(**overrides: str | None) -> pl.DataFrame:
    first = {"SEASON": "2024/2025", "WEEKENDING": _FIRST_LIVE, "MMWR_WEEK": "27", "MMWR_YEAR": "2024"}
    rows = [_row(**{**first, "RPHO_REGION": region, **overrides}) for region in ("California", "Greater Sierra-Sacramento")]
    return pl.DataFrame([{c: r.get(c) for c in _LIVE_COLUMNS} for r in rows], schema={c: pl.String for c in _LIVE_COLUMNS})


def _joined(live: pl.DataFrame | None = None) -> pl.DataFrame:
    frame = with_history(_live() if live is None else live, _history())
    return pipeline.to_canonical({pipeline.output_name: frame}, as_of=REPORT)


def _value(out: pl.DataFrame, week: date, geo: str, measure: str, stratum: str | None = None) -> float | None:
    hit = out.filter(
        (pl.col("reference_time") == week)
        & (pl.col("geo") == geo)
        & (pl.col("measure") == measure)
        & (pl.col("stratum").is_null() if stratum is None else pl.col("stratum") == stratum)
    )
    return hit["value"].item() if hit.height else None


def test_history_is_the_2023_24_season_and_validates() -> None:
    out = _joined()
    validate_canonical(out)
    weeks = out.filter((pl.col("time_type") == "week") & (pl.col("reference_time") < date(2024, 7, 6)))["reference_time"]
    assert (weeks.min(), weeks.max(), weeks.n_unique()) == (date(2023, 7, 8), date(2024, 6, 29), 52)


def test_history_joins_the_live_names() -> None:
    out = _joined()
    history = out.filter(pl.col("reference_time") < date(2024, 7, 6))
    assert set(zip(history["geo"], history["geo_level"])) == {("ca", "state")} | {
        (region, "state_region")
        for region in ("Bay Area", "Central California", "Greater Sierra-Sacramento", "Los Angeles", "Rural North", "Southern California")
    }
    # 0-17 yrs has no live equivalent (the live file splits it into 0-4 and 5-17) and keeps its own name.
    assert set(history["stratum"]) == {None, "age=0-17 yrs", "age=18-64 yrs", "age=>64 yrs", "age=<18 yrs"}
    assert set(history["measure"]) <= set(_MEASURES.values()) | set(_SEASON_MEASURES.values())


def test_history_values_survive_the_parse() -> None:
    out = _joined()
    # Cells of the older copy.
    assert _value(out, date(2024, 6, 29), "ca", "covid_positive_test_count") == 9695
    assert _value(out, date(2024, 6, 29), "ca", "covid_hosp_admission_count") == 1488
    assert _value(out, date(2024, 6, 29), "Bay Area", "flu_test_count") == 15968
    assert _value(out, date(2024, 6, 29), "Los Angeles", "all_cause_death_count") == 1251
    assert _value(out, date(2023, 7, 8), "ca", "all_cause_death_count") == 5129


def test_live_file_wins_from_its_first_week_even_where_blank() -> None:
    out = _joined(_live(COV_POSITIVES=None))
    # The older copy has 2024-07-06 (statewide COVID positives 10,896 there too), but it must not fill in.
    assert _value(out, date(2024, 7, 6), "ca", "covid_positive_test_count") is None
    assert _value(out, date(2024, 7, 6), "ca", "covid_test_positivity_pct") == 2.55  # the live row
    assert out.filter(pl.col("reference_time") == date(2024, 7, 6))["geo"].n_unique() == 2  # only the live rows


def test_history_leaves_out_greater_sierra_sacramento_death_counts() -> None:
    out = _joined()
    gss = out.filter((pl.col("geo") == "Greater Sierra-Sacramento") & (pl.col("reference_time") < date(2024, 7, 6)))
    assert not set(gss["measure"]) & {"all_cause_death_count", "covid_death_count", "flu_death_count", "rsv_death_count"}
    assert {"covid_death_pct", "flu_death_pct", "rsv_death_pct", "covid_test_count"} <= set(gss["measure"])
    # Other regions keep theirs.
    assert _value(out, date(2024, 6, 29), "Bay Area", "all_cause_death_count") == 1102


def test_history_leaves_out_statewide_ed_visits() -> None:
    out = _joined(_live(COV_ED_VISITS="2.2"))
    ed = out.filter(pl.col("measure").str.ends_with("_ed_visits_pct"))
    assert ed["reference_time"].unique().to_list() == [date(2024, 7, 6)]  # the live row only
    assert _value(out, date(2024, 7, 6), "ca", "covid_ed_visits_pct") == 2.2


def test_history_pediatric_season_deaths_move_to_under_18() -> None:
    out = _joined()
    seasonal = out.filter((pl.col("time_type") == "season") & (pl.col("reference_time") == date(2024, 6, 29)))
    assert set(seasonal["stratum"]) == {"age=<18 yrs"}
    assert dict(zip(seasonal["measure"], seasonal["value"])) == {
        "covid_pediatric_season_death_count": 11.0,
        "flu_pediatric_season_death_count": 19.0,
        "rsv_pediatric_season_death_count": 7.0,
    }


def test_a_live_file_reaching_into_the_history_fails() -> None:
    early = _live(SEASON="2023/2024", WEEKENDING="06/29/2024", MMWR_WEEK="26", MMWR_YEAR="2024")
    with pytest.raises(RuntimeError, match="inside the kept weeks"):
        with_history(early, _history())


def test_history_columns_that_stop_matching_fail() -> None:
    with pytest.raises(RuntimeError, match="columns no longer match"):
        with_history(_live().with_columns(pl.lit(None, dtype=pl.String).alias("NEW_COLUMN")), _history())
    with pytest.raises(RuntimeError, match="columns no longer match"):
        with_history(_live(), _history().drop("POP"))


def test_live_file_without_vaccine_columns_still_joins() -> None:
    """Raw pulls from before the vaccine columns (2026-08-04) must still replay."""
    frame = with_history(_live().drop(*_VAX_MEASURES, *_VAX_COVERAGE), _history())
    assert frame.height == 2 + 52 * 7 * 4 + 52  # live rows, the season's region/age rows, the <18 rows
