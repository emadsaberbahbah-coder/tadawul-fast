"""scripts/us_sessions.py and its readers: the exchange's closed days and half days, one table for every page (E3, 23 Dec 2026)."""
import datetime as dt
import sys
from pathlib import Path

import pytest

from scripts import consistency_check as cc
from scripts import daily_plan as dp
from scripts import exit_plan as ep
from scripts import today_action_plan as tap
from scripts import us_sessions as us

ROOT = Path(__file__).resolve().parents[1]
UTC, D = dt.timezone.utc, dt.date


def _utc(day, hour, minute=0):
    return dt.datetime(2026, 12, day, hour, minute, tzinfo=UTC)


def test_e1_the_table_is_the_captures_table_and_every_day_is_a_weekday():
    sys.path.insert(0, str(ROOT / "scripts"))
    import capture_safety as cs
    assert us.CLOSED == cs.NYSE_CLOSURES and (us.TABLE_FROM, us.TABLE_TO) == (cs.NYSE_TABLE_FROM, cs.NYSE_TABLE_TO)
    for day in us.CLOSED | us.HALF_DAYS:
        assert D.fromisoformat(day).weekday() < 5 and us.TABLE_FROM <= day <= us.TABLE_TO
    assert not us.CLOSED & us.HALF_DAYS
    assert {x for x in us.HALF_DAYS if x >= "2026"} == {"2026-11-27", "2026-12-24", "2027-11-26"}


@pytest.mark.parametrize("day,want", [("2026-12-23", ((9, 30), (16, 0))), ("2026-12-24", ((9, 30), (13, 0))), ("2026-12-25", None),
                                      ("2026-12-26", None), ("2026-12-28", ((9, 30), (16, 0))), ("2027-01-01", None), ("2030-12-25", ((9, 30), (16, 0)))])
def test_e2_hours(day, want):
    assert us.hours(D.fromisoformat(day)) == want and us.is_session(D.fromisoformat(day)) is bool(want)


def test_e3_a_plan_of_a_closed_day_is_for_the_next_session():
    assert [dp.session_offset(D(2026, 12, d)) for d in (23, 24, 25, 26, 27, 28)] == [0, 0, 3, 2, 1, 0]
    assert dp.session_offset(D(2027, 1, 1)) == 3
    assert [dp.session_offset(D(2026, 12, d), "SA") for d in (23, 24, 25, 26, 27)] == [0, 0, 2, 1, 0]      # Tadawul by its weekdays


def test_e4_a_closed_day_is_no_session_of_the_confirmation():
    book = {"2026-12-25": ["QQB.US"], "2026-12-24": [], "2026-12-23": ["QQB.US"]}
    assert dp.confirm_read("QQB.US", "USD", book, D(2026, 12, 28), 1) == (0, 1)                            # the 24th, not the 25th
    assert dp.confirm_read("QQB.US", "USD", {"2026-12-25": ["QQB.US"]}, D(2026, 12, 28), 1) == (0, 0)


def test_e5_hours_open_count_the_half_day_and_not_the_holiday():
    tadawul = cc.open_hours(_utc(24, 0), _utc(24, 13))                                                     # 10:00-15:00 Riyadh
    assert tadawul == 5.0
    assert cc.open_hours(_utc(24, 14), _utc(26, 0)) == 3.5                                                 # 09:30-13:00 New York, once
    assert cc.open_hours(_utc(23, 14), _utc(24, 0)) == 6.5 and cc.open_hours(_utc(25, 0), _utc(27, 0)) == 0.0


@pytest.mark.parametrize("now,want", [(_utc(23, 20), True), (_utc(24, 17, 59), True), (_utc(24, 18), False), (_utc(24, 20), False), (_utc(25, 16), False)])
def test_e6_the_exit_plans_session(now, want):
    assert ep.us_session_open(now) is want


def test_e6b_the_exact_opening_and_both_clock_changes():
    for day, utc_hour in ((D(2026, 3, 6), 14), (D(2026, 3, 9), 13), (D(2026, 10, 30), 13), (D(2026, 11, 2), 14)):      # winter, summer, summer, winter
        at = dt.datetime(day.year, day.month, day.day, utc_hour, 30, tzinfo=UTC)
        assert ep.us_session_open(at) and not ep.us_session_open(at - dt.timedelta(seconds=1)) and dp.session_open_utc(day) == at


def test_e6c_the_action_pages_close_and_trading_time():
    close, traded = tap.us_close_between, tap.us_traded_between
    assert close(_utc(24, 17, 59), _utc(24, 18)) and not close(_utc(24, 18), _utc(28, 20, 59)) and close(_utc(24, 18), _utc(28, 21))
    assert traded(_utc(24, 14), _utc(24, 14, 31)) and not traded(_utc(24, 18, 1), _utc(24, 20)) and not traded(_utc(24, 18, 1), _utc(27, 23))
    assert traded(_utc(24, 18, 1), _utc(28, 14, 31))


def test_e7_pins_and_lane():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for name, module in (("daily_plan", dp), ("exit_plan", ep), ("consistency_check", cc), ("today_action_plan", tap)):
        assert '("%s", "%s"' % (name, module.__version__) in pins and "[US-CALENDAR]" in module.__doc__
    assert "tests/test_us_sessions.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
