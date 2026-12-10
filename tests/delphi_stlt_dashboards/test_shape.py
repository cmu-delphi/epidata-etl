"""A pull that succeeds but comes back smaller is flagged; ordinary churn is not."""

from dags.delphi_stlt_dashboards.utils.shape import describe, shrink
from tools.stlt_scheduled import problems

BEFORE = {"flu_ed_visits_pct": 400, "covid_ed_visits_pct": 400, "rsv_ed_visits_pct": 200}


def test_first_pull_growth_and_small_churn_are_not_flagged():
    assert shrink(None, BEFORE) is None
    assert shrink({}, BEFORE) is None
    assert shrink(BEFORE, {**BEFORE, "rsv_ed_visits_pct": 210, "new_one_count": 5}) is None
    assert shrink(BEFORE, {**BEFORE, "flu_ed_visits_pct": 300}) is None  # 10% fewer rows


def test_a_lost_indicator_is_flagged_even_when_rows_hold_up():
    found = shrink(BEFORE, {"flu_ed_visits_pct": 500, "covid_ed_visits_pct": 500})
    assert found == {"lost": ["rsv_ed_visits_pct"], "measures_before": 3, "rows_before": 1000, "rows_after": 1000}
    assert describe(found) == "lost 1 of 3 indicators (rsv_ed_visits_pct)"


def test_a_large_fall_in_rows_is_flagged():
    found = shrink(BEFORE, {"flu_ed_visits_pct": 100, "covid_ed_visits_pct": 100, "rsv_ed_visits_pct": 100})
    assert found["lost"] == [] and describe(found) == "rows fell from 1,000 to 300"


def test_problems_lists_what_someone_should_be_told():
    look = {"pipeline": "ca/x", "outcome": "unchanged", "shrunk": None}
    assert problems({"error": None, "backup": {"ok": True, "error": None}, "sources": [look]}) == []
    assert problems({"error": "another run is in progress; this one did nothing", "sources": []}) == []
    record = {
        "error": None,
        "backup": {"ok": False, "error": "push rejected"},
        "sources": [
            {"pipeline": "ca/x", "outcome": "failed", "shrunk": None},
            {"pipeline": "tx/y", "outcome": "new_data", "shrunk": shrink(BEFORE, {"flu_ed_visits_pct": 500})},
        ],
    }
    assert problems(record) == [
        "1 pull failed: ca/x",
        "tx/y shrank: lost 2 of 3 indicators (covid_ed_visits_pct, rsv_ed_visits_pct); rows fell from 1,000 to 500",
    ] + ["backup failed: push rejected"]
