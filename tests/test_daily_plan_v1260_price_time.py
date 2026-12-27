"""daily_plan 1.26.0 [QUOTE-FUTURE] [TICKET]: no OPEN pick on a price from the future or on a ticket that is not whole.

Owner, Fri 4 Dec 2026 19:37 Riyadh, passing on an outside audit of the decision path: a quote time 24 hours after the
run passed the age test as a negative age and the pick read OPEN; "16:00 +03:00" was read as 16:00 UTC; a blank stop
or lower limit became 0.0 and the pick could read OPEN.
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import NOW, ROOT, _env, book  # noqa: F401  (_env: the autouse fixture)

UTC = dt.timezone.utc
ROW = {"symbol": "X.US", "stop": 90.0, "zone_low": 96.0, "zone_high": 103.0}
RUN = dt.datetime(2026, 12, 4, 15, 0, tzinfo=UTC)


def _status(quote_at, future_min=5.0, **kw):
    return dp.pick_status(ROW, 100.0, {}, RUN.date(), None, 3, "VERIFIED", quote_at, RUN, 96.0, True,
                          future_min=future_min, **kw)


# ----------------------------------------------------------------------------- P1 parse_utc
@pytest.mark.parametrize("raw, want", [
    ("2026-12-04 16:00", (16, 0)),
    ("2026-12-04 16:00:30", (16, 0)),
    ("2026-12-04T16:00:00Z", (16, 0)),
    ("2026-12-04 16:00 +03:00", (13, 0)),
    ("2026-12-04T16:00:00+03:00", (13, 0)),
    ("2026-12-04 16:00:00.250+0300", (13, 0)),
    ("2026-12-04 08:30-05:00", (13, 30)),
    ("2026-12-04 16:00+05:30", (10, 30)),
    ("2026-12-04 23:30 -05:00", (4, 30)),
])
def test_p1_a_time_with_an_offset_is_read_in_utc(raw, want):
    at = dp.parse_utc(raw)
    assert at.tzinfo is not None and (at.hour, at.minute) == want
    assert at.date() == (dt.date(2026, 12, 5) if raw.endswith("23:30 -05:00") else dt.date(2026, 12, 4))


def test_p1_what_is_not_a_time_stays_none():
    assert dp.parse_utc("") is None and dp.parse_utc("n/a") is None and dp.parse_utc("2026-13-40 10:00") is None
    naive = dt.datetime(2026, 12, 4, 16, 0)
    assert dp.parse_utc(naive) == naive.replace(tzinfo=UTC)
    aware = dt.datetime(2026, 12, 4, 16, 0, tzinfo=dt.timezone(dt.timedelta(hours=3)))
    assert dp.parse_utc(aware) is aware
    assert dp.parse_utc("2026-12-04 16:00 Riyadh") == dt.datetime(2026, 12, 4, 16, 0, tzinfo=UTC)   # no offset: UTC


# ----------------------------------------------------------------------------- P2 a price from the future
def test_p2_a_price_dated_a_day_after_the_run_is_not_a_known_quote():
    assert _status(RUN + dt.timedelta(hours=24)) == (
        "CHECK", "the price 100.00 is dated 24 h after this run (clock tolerance 5 min): not a known quote")
    assert _status(RUN + dt.timedelta(minutes=6)) == (
        "CHECK", "the price 100.00 is dated 6 min after this run (clock tolerance 5 min): not a known quote")
    assert _status(RUN + dt.timedelta(minutes=5, seconds=30))[1].startswith("the price 100.00 is dated 5 min after")
    assert _status(RUN + dt.timedelta(minutes=150))[1].startswith("the price 100.00 is dated 2 h after")
    assert _status(RUN + dt.timedelta(minutes=119))[1].startswith("the price 100.00 is dated 119 min after")


def test_p2_within_the_clock_tolerance_and_in_the_past_it_reads_as_1_25_0():
    for q in (RUN + dt.timedelta(minutes=5), RUN + dt.timedelta(minutes=4), RUN, RUN - dt.timedelta(hours=2)):
        assert _status(q) == ("OPEN", "price 100.00 is inside the entry zone")
    assert _status(RUN - dt.timedelta(hours=97))[0] == "CHECK"                          # the age limit still holds
    assert _status(RUN + dt.timedelta(hours=24), future_min=0.0) == ("OPEN", "price 100.00 is inside the entry zone")


def test_p2_the_future_check_does_not_need_the_age_limit():
    st = dp.pick_status(ROW, 100.0, {}, RUN.date(), None, 3, "VERIFIED", RUN + dt.timedelta(hours=1), RUN, 0.0, False,
                        future_min=5.0)
    assert st[0] == "CHECK" and "after this run" in st[1]


def test_p2_a_future_price_neither_opens_nor_invalidates():
    low = dp.pick_status(ROW, 80.0, {}, RUN.date(), None, 3, "VERIFIED", RUN + dt.timedelta(hours=3), RUN, 96.0, True,
                         future_min=5.0)
    assert low[0] == "CHECK"                                                           # not INVALIDATED on it


# ----------------------------------------------------------------------------- P3 the ticket
def test_p3_a_whole_ticket_has_no_fault():
    assert dp.ticket_fault(24, 84.5, 88.01, 80.17) == ""
    assert dp.ticket_fault("24", "84.5", "84.5", "84.49") == ""


@pytest.mark.parametrize("args, words", [
    ((-2, 96, 103, 90), "the share count -2 is not a positive number"),
    ((0, 96, 103, 90), "the share count 0 is not a positive number"),
    (("", 96, 103, 90), "the share count (blank) is not a positive number"),
    ((24, 96, 103, ""), "the stop is missing or not above zero"),
    ((24, 96, "", ""), "the upper limit and the stop are missing or not above zero"),
    ((24, 0, None, -1), "the lower limit, the upper limit and the stop are missing or not above zero"),
    ((24, 98, 95, 90), "the buy range is inverted (lower limit 98.00 above the upper limit 95.00)"),
    ((24, 96, 103, 96), "the stop 96.00 is not under the buy range (lower limit 96.00)"),
    ((-2, 98, 95, 110), "the share count -2 is not a positive number; the buy range is inverted (lower limit 98.00 above "
                        "the upper limit 95.00); the stop 110.00 is not under the buy range (lower limit 98.00)"),
])
def test_p3_each_fault_is_named(args, words):
    assert dp.ticket_fault(*args) == words


def test_p3_a_fault_reads_check_after_a_buy_and_an_earnings_date():
    f = "the stop is missing or not above zero"
    assert _status(RUN, fault=f) == ("CHECK", "the ticket is not whole: " + f)
    bought = dp.pick_status(ROW, 100.0, {"X.US": RUN.date()}, RUN.date(), None, 3, "VERIFIED", RUN, RUN, 96.0, True, f)
    assert bought[0] == "EXECUTED"
    earn = dp.pick_status(ROW, 100.0, {}, RUN.date(), 2, 3, "VERIFIED", RUN, RUN, 96.0, True, f)
    assert earn == ("INVALIDATED", "earnings in 2 day(s)")
    nopx = dp.pick_status(ROW, None, {}, RUN.date(), None, 3, "VERIFIED", RUN, RUN, 96.0, True, f)
    assert nopx[1].startswith("the ticket is not whole")


def _day(**over):
    d = {"Kind": "PICK", "Symbol": "X.US", "Status": "OPEN", "Stop": 90, "Zone Low": 96, "Zone High": 103, "Qty": 24,
         "Labels": "", "Ccy": "USD", "Cut Quality": "VERIFIED", "Status Reason": "", "Status At (Riyadh)": ""}
    d.update(over)
    return d


def _refresh(rows, **kw):
    src = {"X.US": {"price": 100.0, "quote_at": RUN - dt.timedelta(minutes=10)}}
    dp.refresh_status(rows, src, {}, {}, RUN.date(), 3, "2026-12-04 18:00", None, now=RUN, max_age_h=96.0,
                      need_time=True, **kw)
    return [(d["Status"], d["Status Reason"]) for d in rows]


def test_p4_the_status_refresh_reads_the_ledger_row():
    assert _refresh([_day(Stop="")], ticket=True) == [
        ("CHECK", "the ticket is not whole: the stop is missing or not above zero")]
    assert _refresh([_day(**{"Zone Low": ""})], ticket=True)[0][1] == (
        "the ticket is not whole: the lower limit is missing or not above zero")
    assert _refresh([_day(Qty=-2)], ticket=True)[0][0] == "CHECK"
    assert _refresh([_day()], ticket=True) == [("OPEN", "price 100.00 is inside the entry zone")]
    assert _refresh([_day(Stop="")], ticket=False) == [("OPEN", "price 100.00 is inside the entry zone")]   # 1.25.0
    assert _refresh([_day(Status="EXECUTED", Stop="")], ticket=True) == [("EXECUTED", "")]                  # terminal


def test_p4_the_status_refresh_passes_the_tolerance():
    src = {"X.US": {"price": 100.0, "quote_at": RUN + dt.timedelta(hours=24)}}
    rows = [_day()]
    dp.refresh_status(rows, src, {}, {}, RUN.date(), 3, "s", None, now=RUN, max_age_h=96.0, need_time=True,
                      future_min=5.0)
    assert rows[0]["Status"] == "CHECK" and "after this run" in rows[0]["Status Reason"]
    rows = [_day()]
    dp.refresh_status(rows, src, {}, {}, RUN.date(), 3, "s", None, now=RUN, max_age_h=96.0, need_time=True)
    assert rows[0]["Status"] == "OPEN"                                                   # the direct default: 1.25.0


# ----------------------------------------------------------------------------- P5 the whole run
def test_p5_a_live_quote_from_the_future_reads_check(monkeypatch):
    import scripts.exit_plan as ep
    b = book()
    assert dp.main([], book=b, now=NOW) == 0                                       # the cut
    run = NOW + dt.timedelta(hours=1)
    monkeypatch.setattr(ep, "live_quote", lambda sym: (60.0, run + dt.timedelta(hours=24)))
    monkeypatch.setenv("TFB_PLAN_LIVE_PRICE", "on")
    assert dp.main([], book=b, now=run) == 0
    st = {r[6]: (r[24], r[25]) for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"}
    assert st and all(s == "CHECK" and "after this run (clock tolerance 5 min)" in why for s, why in st.values())
    monkeypatch.setenv("TFB_PLAN_QUOTE_FUTURE_MIN", "0")                            # the rollback
    assert dp.main([], book=b, now=run + dt.timedelta(minutes=1)) == 0
    why = [r[25] for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"]
    assert why and not any("after this run" in w for w in why)                       # 1.25.0 read it as current


# ----------------------------------------------------------------------------- P6 knobs, workflow, pin
def test_p6_knobs_workflow_pin_lane_version(monkeypatch):
    assert dp.__version__ in ("1.26.0", "1.27.0", "1.28.0", "1.29.0", "1.30.0", "1.31.0", "1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4")
    monkeypatch.delenv("TFB_PLAN_TICKET", raising=False)
    monkeypatch.delenv("TFB_PLAN_QUOTE_FUTURE_MIN", raising=False)
    k = dp.knobs()
    assert k["ticket"] is True and k["quote_future_min"] == 5
    for word, want in (("off", False), ("0", False), ("no", False), ("on", True), ("", True)):
        monkeypatch.setenv("TFB_PLAN_TICKET", word)
        assert dp.knobs()["ticket"] is want, word
    for raw, want in (("0", 0), ("15", 15), ("60", 60), ("999", 5), ("-3", 5), ("x", 5)):
        monkeypatch.setenv("TFB_PLAN_QUOTE_FUTURE_MIN", raw)
        assert dp.knobs()["quote_future_min"] == want, raw
    wf = yaml.safe_load(open(ROOT / ".github" / "workflows" / "daily_plan.yml", encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_TICKET"] == "${{ vars.TFB_PLAN_TICKET || 'on' }}"
    assert env["TFB_PLAN_QUOTE_FUTURE_MIN"] == "${{ vars.TFB_PLAN_QUOTE_FUTURE_MIN || '5' }}"
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in open(ROOT / "scripts" / "verify_deployment.py", encoding="utf-8").read()
    assert "tests/test_daily_plan_v1260_price_time.py" in open(ROOT / ".github" / "workflows" / "ci.yml",
                                                               encoding="utf-8").read()
