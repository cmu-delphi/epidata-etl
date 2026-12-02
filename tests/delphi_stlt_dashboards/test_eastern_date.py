from datetime import date, datetime, timezone

from dags.delphi_stlt_dashboards.utils.eastern import eastern_date


def test_eastern_date_follows_daylight_saving_and_the_evening_before_utc_midnight():
    # EST (UTC-5): 02:30 UTC on Dec 2 is still the evening of Dec 1.
    assert eastern_date(datetime(2026, 12, 2, 2, 30, tzinfo=timezone.utc)) == date(2026, 12, 1)
    # EDT (UTC-4): 03:30 UTC on Jul 1 is Jun 30; the daily 14:00 UTC run is the same day in both seasons.
    assert eastern_date(datetime(2026, 7, 1, 3, 30, tzinfo=timezone.utc)) == date(2026, 6, 30)
    assert eastern_date(datetime(2026, 7, 1, 14, 0, tzinfo=timezone.utc)) == date(2026, 7, 1)
    assert eastern_date(datetime(2026, 12, 2, 14, 0)) == date(2026, 12, 2)  # naive means UTC
