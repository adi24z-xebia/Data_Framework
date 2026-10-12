from datetime import datetime, time, timezone

import pytest

from mdif_app.schedule import (
    LAST_DAY,
    Schedule,
    describe,
    describe_cron,
    from_quartz,
    is_valid_timezone,
    next_runs,
    timezones,
    to_quartz,
)


@pytest.mark.parametrize("s, cron", [
    (Schedule("hourly", time(0, 15), every_hours=1), "0 15 * * * ?"),
    (Schedule("hourly", time(0, 0), every_hours=4), "0 0 0/4 * * ?"),
    (Schedule("daily", time(6, 30)), "0 30 6 * * ?"),
    (Schedule("weekly", time(6, 30), weekdays=["WED", "MON"]), "0 30 6 ? * MON,WED"),
    (Schedule("monthly", time(23, 0), month_day="15"), "0 0 23 15 * ?"),
    (Schedule("monthly", time(23, 0), month_day=LAST_DAY), "0 0 23 L * ?"),
])
def test_round_trip(s, cron):
    assert to_quartz(s) == cron
    back = from_quartz(cron)
    assert back.frequency == s.frequency and to_quartz(back) == cron


def test_none_and_custom_are_kept():
    assert to_quartz(Schedule("none")) is None and from_quartz(None).frequency == "none"
    for cron in ("0 0/15 * * * ?", "0 0 6 ? * MON-FRI", "0 0 12 1W * ?"):
        s = from_quartz(cron)
        assert s.frequency == "custom" and to_quartz(s) == cron
    assert from_quartz("0 0 0/5 * * ?").frequency == "custom"   # 5 is not an offered step: keep it verbatim


def test_invalid_picks():
    with pytest.raises(ValueError):
        to_quartz(Schedule("weekly", time(6), weekdays=[]))


def test_describe():
    assert describe(Schedule("weekly", time(6, 30), weekdays=["MON", "WED"]), "Asia/Dubai") == \
        "Every Mon, Wed at 06:30 (Asia/Dubai)"
    assert describe_cron("0 30 6 ? * MON,TUE,WED,THU,FRI") == "Every weekday at 06:30 (UTC)"
    assert describe_cron("0 0 23 L * ?") == "Monthly on the last day at 23:00 (UTC)"
    assert describe_cron(None) == "No schedule"


def test_next_runs_daily_in_dubai():
    after = datetime(2026, 10, 9, 3, 0, tzinfo=timezone.utc)          # 07:00 in Dubai (UTC+4)
    runs = next_runs(Schedule("daily", time(6, 30)), "Asia/Dubai", 3, after=after)
    assert [r.strftime("%Y-%m-%d %H:%M") for r in runs] == ["2026-10-10 06:30", "2026-10-11 06:30", "2026-10-12 06:30"]
    assert runs[0].astimezone(timezone.utc).hour == 2


def test_next_runs_follow_dst_in_london():
    after = datetime(2026, 10, 23, 12, 0, tzinfo=timezone.utc)        # BST ends Sun 25 Oct 2026
    runs = next_runs(Schedule("daily", time(6, 0)), "Europe/London", 3, after=after)
    # 24 Oct is still BST (UTC+1); from 25 Oct 01:00 it is GMT: same wall clock, the UTC hour shifts
    assert [r.astimezone(timezone.utc).hour for r in runs] == [5, 6, 6]


def test_next_runs_weekly_monthly_hourly():
    after = datetime(2026, 10, 9, 12, 0, tzinfo=timezone.utc)          # a Friday
    weekly = next_runs(Schedule("weekly", time(6, 30), weekdays=["MON", "WED"]), "UTC", 3, after=after)
    assert [r.strftime("%a %d") for r in weekly] == ["Mon 12", "Wed 14", "Mon 19"]
    last = next_runs(Schedule("monthly", time(23, 0), month_day=LAST_DAY), "UTC", 3, after=after)
    assert [r.strftime("%m-%d") for r in last] == ["10-31", "11-30", "12-31"]
    day31 = next_runs(Schedule("monthly", time(1, 0), month_day="31"), "UTC", 2, after=after)
    assert [r.strftime("%m-%d") for r in day31] == ["10-31", "12-31"]       # November has no 31st
    hourly = next_runs(Schedule("hourly", time(0, 15), every_hours=6), "UTC", 3, after=after)
    assert [r.strftime("%H:%M") for r in hourly] == ["12:15", "18:15", "00:15"]
    assert next_runs(Schedule("custom", custom_cron="0 0 6 ? * MON-FRI")) == []


def test_timezones():
    zones = timezones()
    assert zones[0] == "UTC" and "Asia/Dubai" in zones[:5] and "Europe/Paris" in zones
    assert len(zones) == len(set(zones))
    assert is_valid_timezone("Asia/Kolkata") and not is_valid_timezone("Mars/Olympus")
