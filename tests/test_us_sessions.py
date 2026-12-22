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


@pytest.mark.parametrize("symbol,is_us", [("QQA", True), ("QQB-B", True), ("QQC-PA", True), ("qqa", True), ("5555.SR", False), ("QQA.L", False), ("^QQV", False),
                                          ("QQ=F", False), ("QQX-USD", False), ("QQXY-EUR", False), ("", False), (None, False)])
def test_e8_which_symbols_are_us_stocks(symbol, is_us):
    assert us.us_stock(symbol) is is_us


def _payload(symbol, closes, period=None, off=-18000):
    """Daily bars {day: close}, each stamped at 09:30 New York; `period` = the provider's own (start, end) or None."""
    stamps = [int(dt.datetime.fromisoformat(d + "T14:30:00+00:00").timestamp()) for d in closes]
    q = {k: list(closes.values()) for k in ("open", "high", "low", "close")}
    meta = {"symbol": symbol, "gmtoffset": off}
    if period:
        meta["currentTradingPeriod"] = {"regular": {"start": int(period[0].timestamp()), "end": int(period[1].timestamp())}}
    return {"chart": {"result": [{"meta": meta, "timestamp": stamps, "indicators": {"quote": [q]}}]}}


DAYS = {"2026-12-22": 101.0, "2026-12-23": 100.0, "2026-12-24": 80.0}
SAID = {"missing": None, "right": (_utc(24, 14, 30), _utc(24, 18)), "16:00": (_utc(24, 14, 30), _utc(24, 21)), "yesterday's": (_utc(23, 14, 30), _utc(23, 21))}


@pytest.mark.parametrize("said", sorted(SAID))
def test_e9_a_half_days_bar_is_a_close_from_13_00_whatever_the_provider_says(said):
    """ChatGPT P1 on 233c7bc3: at noon without the provider's times the day's price was a close; at 13:02 with a 16:00 end it was not."""
    p = _payload("QQA", DAYS, SAID[said])
    bars = ep.parse_chart(p)
    for ysym in ("QQA", None):                                            # named by the caller, or by the payload itself
        for now, n, live in ((_utc(24, 14, 29), 2, None), (_utc(24, 14, 30), 2, 80.0), (_utc(24, 17), 2, 80.0), (_utc(24, 17, 59), 2, 80.0),
                             (_utc(24, 18), 3, None), (_utc(24, 18, 2), 3, None), (_utc(25, 17), 3, None)):
            done, got = ep.split_open_session(p, bars, now.timestamp(), ysym)
            assert (len(done), got) == (n, live), (said, now)


def test_e9_a_bar_of_a_closed_day_is_no_session_and_other_markets_keep_their_hours():
    p = _payload("QQA", dict(DAYS, **{"2026-12-25": 60.0, "2026-12-26": 61.0}))
    assert [b[0].day for b in ep.split_open_session(p, ep.parse_chart(p), _utc(28, 12).timestamp(), "QQA")[0]] == [22, 23, 24]
    for name in ("5555.SR", "%5EQQV", "QQX-USD"):
        for said, (n, live) in {"missing": (3, None), "16:00": (2, 80.0), "right": (2, 80.0)}.items():
            p = _payload(name, DAYS, SAID[said])
            done, got = ep.split_open_session(p, ep.parse_chart(p), _utc(24, 17).timestamp(), name)
            assert (len(done), got) == (n, live), (name, said)


def _opener(payload):
    import io
    import json

    class Answer(io.BytesIO):
        pass
    return lambda _req, _timeout: Answer(json.dumps(payload).encode())


@pytest.mark.parametrize("said", sorted(SAID))
def test_e10_every_reader_of_the_bars_takes_the_same_close(said):
    from core import market_condition as mc
    from scripts import holding_read as hr
    from scripts import market_regime as mr
    p = _payload("SPY", DAYS, SAID[said])
    for now, n in ((_utc(24, 17), 2), (_utc(24, 18, 2), 3)):
        ts = now.timestamp()
        assert len(ep.fetch_bars("SPY", _opener(p), ts)[0]) == n
        assert len(mr._bars("SPY", _opener(p), ts)) == n and len(hr.fetch_history("SPY", _opener(p), "1y", ts)) == n
        assert len(mc._fetch(mc.DAILY_PATH.format(sym="SPY"), ts, _opener(p), lambda _s: None, None, "SPY")) == n
        assert len(mc.series("SPY", ts, _opener(p), lambda _s: None)) == n
    v = _payload("^VIX", DAYS, SAID["16:00"])                               # an index keeps the provider's times
    assert len(mc.series("^VIX", _utc(24, 18, 2).timestamp(), _opener(v), lambda _s: None)) == 2


def test_e10_without_the_calendar_file_the_market_condition_reads_as_before(monkeypatch):
    from core import market_condition as mc
    monkeypatch.setitem(sys.modules, "scripts.us_sessions", None)
    monkeypatch.delattr(sys.modules["scripts"], "us_sessions", raising=False)
    p = _payload("SPY", DAYS, SAID["right"])
    assert mc._us_state("SPY") is None and len(mc._bars(p, _utc(24, 17).timestamp(), "SPY")) == 2


def test_e12_news_after_a_half_days_close_did_not_cause_the_move():
    """ChatGPT P1-1 on 1df0efb0: a fall that ended at 13:00 was put on a headline of 14:00 New York."""
    from scripts import holding_read as hr
    assert hr.close_utc("QQA.US", D(2026, 12, 24)) == _utc(24, 18) and hr.close_utc("QQA.US", D(2026, 12, 23)) == _utc(23, 21)
    assert hr.close_utc("QQA.L", D(2026, 12, 24)) == _utc(24, 16, 30) and hr.close_utc("5555.SR", D(2026, 12, 24)) == _utc(24, 12)
    days = [D(2026, 6, 1) + dt.timedelta(days=n) for n in range(220)]
    days = [d for d in days if us.is_session(d) and d <= D(2026, 12, 28)]

    def bars(fall):
        out, px = [], 100.0
        for n, d in enumerate(days):
            px = px * (0.8 if d == fall else 1.001 if n % 2 else 0.999)
            out.append((d, px, px, px, px, 1.0))
        return out
    k = dict(hr.knobs())
    item = {"dir": -1, "sev": "H", "noise": False, "headline": "QQA cuts its outlook", "source": "x"}

    def read(fall, pub):
        got = [b for b in bars(fall) if b[0] <= fall]
        flat = [(b[0], 100.0, 100.0, 100.0, 100.0, 1.0) for b in got]
        return hr.read_holding("QQA.US", "QQA", got, flat, flat, [dict(item, pub=pub)], {}, {"drivers": ""}, "Technology", "XLK", "S&P 500", k)
    during, after = read(D(2026, 12, 24), _utc(24, 17)), read(D(2026, 12, 24), _utc(24, 19))
    assert during["driver"] == "COMPANY NEWS" and not during["after"]
    assert after["driver"] != "COMPANY NEWS" and after["after"].startswith("negative")
    assert read(D(2026, 12, 28), _utc(24, 19))["driver"] == "COMPANY NEWS"            # the next session's window begins at 13:00


def _hourly(points):
    return {"chart": {"result": [{"meta": {"symbol": "SPY", "gmtoffset": -18000}, "timestamp": [int(a.timestamp()) for a, _c in points],
                                  "indicators": {"quote": [{"close": [c for _a, c in points]}]}}]}}


def test_e13_an_hourly_close_is_the_last_regular_hour_and_never_a_later_print():
    """ChatGPT P1-2 on 1df0efb0: a print of 14:30 New York on the half day became its close, before it had even happened."""
    from core import market_condition as mc
    whole = [(_utc(23, h, 30), 100.0 + h / 100) for h in range(14, 21)] + [(_utc(24, h, 30), 100.0) for h in range(14, 18)]
    read = lambda pts, now: mc._bars(_hourly(pts), now.timestamp(), "SPY", True)  # noqa: E731
    for now in (_utc(24, 18, 1), _utc(24, 19, 40), _utc(25, 12)):
        assert read(whole + [(_utc(24, 19, 30), 80.0)], now) == [(D(2026, 12, 23), 100.2), (D(2026, 12, 24), 100.0)]
    assert read(whole, _utc(24, 17, 59)) == [(D(2026, 12, 23), 100.2)]
    assert read(whole[:-1], _utc(24, 20)) == [(D(2026, 12, 23), 100.2)]                 # the last hour is missing: no close
    assert read(whole[:6] + whole[7:], _utc(24, 20)) == [(D(2026, 12, 24), 100.0)]      # of an earlier day too
    assert read([(_utc(23, 13, 30), 70.0)] + whole + [(_utc(23, 21), 90.0)], _utc(24, 20))[0] == (D(2026, 12, 23), 100.2)      # before the open, at the close
    assert read(list(reversed(whole)), _utc(24, 20)) == read(whole, _utc(24, 20))
    v = _hourly(whole)
    assert len(mc._bars(v, _utc(24, 20).timestamp(), "^VIX", True)) == 2                # another reading keeps its own way


def test_e11_the_opening_minute_belongs_to_the_session():
    """ChatGPT P1 on 233c7bc3: at exactly 09:30 the capture of the last session still counted as untouched by the market."""
    cap = {"ok": True, "age_h": 92.0, "as_of": _utc(24, 18, 1)}
    for sec, shut in ((-1, True), (0, False), (1, False)):
        now = _utc(28, 14, 30) + dt.timedelta(seconds=sec)
        assert tap.us_shut_since(cap["as_of"], now) is shut and tap.us_traded_between(cap["as_of"], now) is not shut
        assert ep.us_session_open(now) is not shut
        assert tap.apply_capture([], {"picks": [], "is_today": False}, cap, 30.0, now)["quiet"] is shut
    assert tap.us_traded_between(_utc(28, 14, 30), _utc(28, 14, 30)) is False


def test_e7_pins_and_lane():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    for name, module in (("daily_plan", dp), ("exit_plan", ep), ("consistency_check", cc), ("today_action_plan", tap)):
        assert '("%s", "%s"' % (name, module.__version__) in pins and "[US-CALENDAR]" in module.__doc__
    assert "tests/test_us_sessions.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
