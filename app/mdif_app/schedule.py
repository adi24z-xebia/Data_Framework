"""Load group schedules: the picks the Load groups page offers <-> the Quartz cron Lakeflow Jobs expects.

Supported shapes (anything else is kept verbatim as a custom cron):
    hourly   0 {m} 0/{n} * * ?        every n hours at minute m (n = 1 -> 0 {m} * * * ?)
    daily    0 {m} {h} * * ?
    weekly   0 {m} {h} ? * MON,WED
    monthly  0 {m} {h} {d|L} * ?      d = 1..31, L = last day of the month
"""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass, field
from datetime import datetime, time, timedelta, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones

FREQUENCIES = ("none", "hourly", "daily", "weekly", "monthly", "custom")
FREQUENCY_LABELS = {"none": "No schedule", "hourly": "Hourly", "daily": "Daily", "weekly": "Weekly",
                    "monthly": "Monthly", "custom": "Custom cron"}
WEEKDAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
WEEKDAY_LABELS = {"MON": "Mon", "TUE": "Tue", "WED": "Wed", "THU": "Thu", "FRI": "Fri", "SAT": "Sat", "SUN": "Sun"}
HOUR_STEPS = (1, 2, 3, 4, 6, 8, 12)
LAST_DAY = "L"
COMMON_TIMEZONES = ("UTC", "Asia/Dubai", "Europe/London", "Europe/Amsterdam", "Europe/Berlin", "Asia/Kolkata",
                    "Asia/Singapore", "America/New_York", "America/Chicago", "America/Los_Angeles",
                    "Australia/Sydney")

_NUM = r"(\d{1,2})"
_HOURLY = re.compile(rf"^0 {_NUM} (?:\*|0/{_NUM}|\*/{_NUM}) \* \* \?$")
_DAILY = re.compile(rf"^0 {_NUM} {_NUM} \* \* \?$")
_WEEKLY = re.compile(rf"^0 {_NUM} {_NUM} \? \* ([A-Z]{{3}}(?:,[A-Z]{{3}})*)$")
_MONTHLY = re.compile(rf"^0 {_NUM} {_NUM} (\d{{1,2}}|L) \* \?$")


@dataclass
class Schedule:
    frequency: str = "none"
    at: time = field(default_factory=lambda: time(6, 0))   # hour + minute (hourly uses the minute only)
    every_hours: int = 1
    weekdays: list[str] = field(default_factory=lambda: ["MON"])
    month_day: str = "1"                                   # "1".."31" or "L"
    custom_cron: str = ""


def to_quartz(s: Schedule) -> str | None:
    m, h = s.at.minute, s.at.hour
    if s.frequency == "none":
        return None
    if s.frequency == "hourly":
        return f"0 {m} * * * ?" if s.every_hours == 1 else f"0 {m} 0/{int(s.every_hours)} * * ?"
    if s.frequency == "daily":
        return f"0 {m} {h} * * ?"
    if s.frequency == "weekly":
        days = [d for d in WEEKDAYS if d in s.weekdays]
        if not days:
            raise ValueError("pick at least one day of the week")
        return f"0 {m} {h} ? * {','.join(days)}"
    if s.frequency == "monthly":
        if s.month_day != LAST_DAY and not 1 <= int(s.month_day) <= 31:
            raise ValueError("day of month must be 1-31 or last day")
        return f"0 {m} {h} {s.month_day} * ?"
    if s.frequency == "custom":
        return " ".join((s.custom_cron or "").split()) or None
    raise ValueError(f"unknown frequency '{s.frequency}'")


def from_quartz(cron: str | None) -> Schedule:
    text = " ".join((cron or "").split()).upper()
    if not text:
        return Schedule()
    if mt := _HOURLY.match(text):
        minute, n = int(mt.group(1)), int(mt.group(2) or mt.group(3) or 1)
        if minute < 60 and n in HOUR_STEPS:
            return Schedule("hourly", time(0, minute), every_hours=n)
    if mt := _DAILY.match(text):
        minute, hour = int(mt.group(1)), int(mt.group(2))
        if minute < 60 and hour < 24:
            return Schedule("daily", time(hour, minute))
    if mt := _WEEKLY.match(text):
        minute, hour, days = int(mt.group(1)), int(mt.group(2)), mt.group(3).split(",")
        if minute < 60 and hour < 24 and all(d in WEEKDAYS for d in days):
            return Schedule("weekly", time(hour, minute), weekdays=[d for d in WEEKDAYS if d in days])
    if mt := _MONTHLY.match(text):
        minute, hour, day = int(mt.group(1)), int(mt.group(2)), mt.group(3)
        if minute < 60 and hour < 24 and (day == LAST_DAY or 1 <= int(day) <= 31):
            return Schedule("monthly", time(hour, minute), month_day=day)
    return Schedule("custom", custom_cron=" ".join((cron or "").split()))


def _day_name(d: str) -> str:
    return WEEKDAY_LABELS.get(d, d)


def describe(s: Schedule, tz: str = "UTC") -> str:
    hm = s.at.strftime("%H:%M")
    if s.frequency == "none":
        return "No schedule (run on demand)"
    if s.frequency == "hourly":
        every = "Every hour" if s.every_hours == 1 else f"Every {s.every_hours} hours"
        return f"{every} at minute {s.at.minute:02d} ({tz})"
    if s.frequency == "daily":
        return f"Every day at {hm} ({tz})"
    if s.frequency == "weekly":
        days = [d for d in WEEKDAYS if d in s.weekdays]
        names = "weekday" if days == list(WEEKDAYS[:5]) else ", ".join(_day_name(d) for d in days)
        return f"Every {names} at {hm} ({tz})"
    if s.frequency == "monthly":
        day = "the last day" if s.month_day == LAST_DAY else f"day {int(s.month_day)}"
        return f"Monthly on {day} at {hm} ({tz})"
    return f"Custom cron {s.custom_cron} ({tz})"


def describe_cron(cron: str | None, tz: str = "UTC") -> str:
    return describe(from_quartz(cron), tz) if cron else "No schedule"


def _matches(s: Schedule, local: datetime) -> bool:
    if s.frequency == "hourly":
        return local.minute == s.at.minute and local.hour % s.every_hours == 0
    if (local.hour, local.minute) != (s.at.hour, s.at.minute):
        return False
    if s.frequency == "daily":
        return True
    if s.frequency == "weekly":
        return WEEKDAYS[local.weekday()] in s.weekdays
    if s.frequency == "monthly":
        last = calendar.monthrange(local.year, local.month)[1]
        return local.day == (last if s.month_day == LAST_DAY else int(s.month_day))
    return False


def next_runs(s: Schedule, tz: str = "UTC", n: int = 5, after: datetime | None = None) -> list[datetime]:
    """The next n fire times (aware, in tz). Empty for none / custom. Walks wall-clock minutes in tz, so a
    time skipped by a DST jump does not fire and a repeated hour fires once (as Quartz does)."""
    if s.frequency in ("none", "custom"):
        return []
    zone = ZoneInfo(tz)
    start = (after or datetime.now(timezone.utc)).astimezone(zone).replace(second=0, microsecond=0, tzinfo=None)
    out: list[datetime] = []
    step = timedelta(hours=1) if s.frequency == "hourly" else timedelta(days=1)
    # first candidate on or after start + 1 minute, aligned to the schedule's minute (and hour)
    cur = start + timedelta(minutes=1)
    cur = cur.replace(minute=s.at.minute) if s.frequency == "hourly" else cur.replace(hour=s.at.hour,
                                                                                  minute=s.at.minute)
    if cur <= start:
        cur += step
    limit = 24 * 400 if s.frequency == "hourly" else 400 * 2
    for _ in range(limit):
        if _matches(s, cur):
            aware = cur.replace(tzinfo=zone)
            # skip wall-clock times that do not exist (spring-forward gap)
            if aware.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None) == cur:
                out.append(aware)
                if len(out) >= n:
                    break
        cur += step
    return out


@lru_cache(maxsize=1)
def timezones() -> list[str]:
    """Common zones first, then every other IANA zone alphabetically."""
    try:
        every = available_timezones()
    except Exception:  # noqa: BLE001 - no tz database: still offer the common list
        every = set()
    common = [z for z in COMMON_TIMEZONES if z == "UTC" or z in every]
    rest = sorted(z for z in every if z not in common and "/" in z and not z.startswith(("Etc/", "SystemV/")))
    return common + rest


def is_valid_timezone(tz: str) -> bool:
    try:
        ZoneInfo(tz)
        return True
    except (ZoneInfoNotFoundError, ValueError):
        return False
