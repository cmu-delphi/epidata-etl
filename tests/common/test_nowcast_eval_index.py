"""Tests for the evaluation index page in dags/common/pipeline/nowcast/eval_index.py."""

from dags.common.pipeline.nowcast.eval_index import generate_eval_index_html, parse_eval_filename


def test_parse_keeps_underscores_in_signal_and_geo_type():
    assert parse_eval_filename("pct_ed_visits_covid_2025-01-09_2025-01-17_Wed_census_division.html") == {
        "signal": "pct_ed_visits_covid",
        "start_date": "2025-01-09",
        "end_date": "2025-01-17",
        "dow": "Wed",
        "geo_type": "census_division",
    }


def test_parse_rejects_other_files():
    assert parse_eval_filename("index.html") is None
    assert parse_eval_filename("pct_ed_visits_covid_2025-01-09_2025-01-17_census_division.html") is None


def test_index_lists_newest_first_with_links():
    entries = [
        {**parse_eval_filename(name), "updated": updated, "filename": name}
        for name, updated in [
            ("sig_a_2025-01-01_2025-02-01_Wed_state.html", "2026-11-01 10:00 UTC"),
            ("sig_b_2025-01-01_2025-02-01_Wed_hhs.html", "2026-11-03 10:00 UTC"),
        ]
    ]
    html = generate_eval_index_html(entries, pipeline="nssp", generated_at="2026-11-04 00:00 UTC")
    assert html.index("sig_b_") < html.index("sig_a_")
    assert '<a href="sig_a_2025-01-01_2025-02-01_Wed_state.html">' in html
