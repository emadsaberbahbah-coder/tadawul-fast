"""daily_plan 1.15.0 [EXDIV-SHIFT]: a pick's levels follow its ex-dividend date.

Full review of Mon 30 Nov 2026 09:12 Riyadh: the 07:45 cut picked a name on its ex-dividend day; its entry, zone and
stop were set on Friday's close, before the dividend.
"""
from __future__ import annotations

import datetime as dt

import pytest

from scripts import daily_plan as dp
from tests.test_daily_plan import K, ROOT, SRC, _env, board, lots, qrow  # noqa: F401  (_env: the autouse env fixture)

UTC = dt.timezone.utc
MON, SAT, SUN, FRI = dt.date(2026, 11, 30), dt.date(2026, 11, 28), dt.date(2026, 11, 29), dt.date(2026, 11, 27)


def _decide(div, k, cal=None):
    q = [qrow(1, "X.US", "Real Estate", 30, ""), qrow(2, "Y.US", "Industrials", 30, "")]
    src = [SRC[0], ["X.US", "", "USD", "", "11.55", ""], ["Y.US", "", "USD", "", "40.00", ""]]
    return dp.decide(dp.read_qualified(board(qual=q)), dp.read_sources([src]), dp.read_calendar(cal or [], div), lots(),
                     33125.0, 5, k)


DIV = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], ["X.US", "", 0, 0.13, "USD"]]


# ----------------------------------------------------------------------------- X1 pure
def test_x1_session_offset_and_the_shift():
    assert [dp.session_offset(d) for d in (MON, FRI, SAT, SUN)] == [0, 0, 2, 1] and dp.session_offset(None) == 0
    amt, word = dp.exdiv_shift({"exdiv_days": 0, "div_amount": 0.13}, 11.55, 0)
    assert amt == 0.13 and word == "ex-dividend on the plan's session: levels set on 11.55 less the 0.13 dividend"
    assert dp.exdiv_shift({"exdiv_days": 1, "div_amount": 0.13}, 11.55, 1)[0] == 0.13          # Sunday for Monday
    assert dp.exdiv_shift({"exdiv_days": 1, "div_amount": 0.13}, 11.55, 0) == (None, "")       # after the session
    assert dp.exdiv_shift({"exdiv_days": -1, "div_amount": 0.13}, 11.55, 0) == (None, "")      # already past
    assert dp.exdiv_shift({"exdiv_days": None, "div_amount": 0.13}, 11.55, 0) == (None, "")
    none, word = dp.exdiv_shift({"exdiv_days": 0, "div_amount": None}, 11.55, 0)
    assert none is None and word.startswith("[check] ex-dividend on the plan's session: the amount is not on the calendar")
    assert dp.exdiv_shift({"exdiv_days": 0, "div_amount": 12.0}, 11.55, 0)[0] is None          # not a dividend
    assert dp.exdiv_shift({"exdiv_days": 0, "div_amount": 0.13}, 0, 0) == (None, "")


# ----------------------------------------------------------------------------- X2 the cut
def test_x2_the_cut_lowers_entry_zone_stop_and_sizes_on_the_lowered_price():
    k = K(picks=2, session_offset=0)
    plan = _decide(DIV, k)
    p = {c["symbol"]: c for c in plan["picks"]}
    want, before = int(plan["per_pick"] // (11.42 * 3.75)), int(plan["per_pick"] // (11.55 * 3.75))
    assert p["X.US"]["qty"] == want and want > before                                 # sized on the lowered price
    x = p["X.US"]
    assert x["entry"] == pytest.approx(11.42)
    assert x["zone_low"] == pytest.approx(round(11.42 * 0.97, 4)) and x["zone_high"] == pytest.approx(round(11.42 * 1.01, 4))
    assert x["stop"] == pytest.approx(round(11.42 * 0.92, 4))
    assert x["alloc_sar"] == pytest.approx(round(x["qty"] * 11.42 * 3.75, 2)) and x["qty"] > 0
    assert "ex-dividend on the plan's session: levels set on 11.55 less the 0.13 dividend" in x["labels"]
    assert p["Y.US"]["entry"] == 40.0 and not [w for w in p["Y.US"]["labels"] if "ex-dividend on" in w]
    off = _decide(DIV, K(picks=2, session_offset=0, exdiv_shift=False))       # 1.14.0: held as "before" the ex-date
    assert {c["symbol"]: c["waiting"] for c in off["pipeline"]}["X.US"].endswith("buy after the ex-date")


def test_x2_an_ex_date_on_the_session_is_not_held_by_the_dividend_gates():
    big = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], ["X.US", "", 0, 0.40, "USD"]]   # 3.5%
    on = {c["symbol"]: c for c in _decide(big, K(picks=2, session_offset=0))["picks"]}
    assert on["X.US"]["entry"] == pytest.approx(11.15)
    off = _decide(big, K(picks=2, session_offset=0, exdiv_shift=False))
    assert "X.US" in [c["symbol"] for c in off["pipeline"]]                          # 1.14.0: held by the 3-day gate
    ahead = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], ["X.US", "", 2, 0.40, "USD"]]
    assert "X.US" in [c["symbol"] for c in _decide(ahead, K(picks=2, session_offset=0))["pipeline"]]   # still before


def test_x2_an_unknown_amount_keeps_the_levels_and_asks_for_a_check():
    cal = [["Symbol", "Next Earnings Date", "Days To Earnings", "Next Ex-Div Date", "Days To ExDiv"],
           ["X.US", "2027-02-24", 87, "", 0], ["Y.US", "2027-03-04", 95, "", ""]]
    p = {c["symbol"]: c for c in _decide([], K(picks=2, session_offset=0), cal=cal)["picks"]}
    assert p["X.US"]["entry"] == 11.55
    assert any(w.startswith("[check] ex-dividend on the plan's session") for w in p["X.US"]["labels"])


# ----------------------------------------------------------------------------- X3 the status before the open
def test_x3_a_quote_from_before_the_session_is_read_less_the_dividend():
    lab = "kept · ex-dividend on the plan's session: levels set on 11.55 less the 0.13 dividend"
    before = dt.datetime(2026, 11, 27, 21, 0, tzinfo=UTC)                  # Friday's close
    after = dt.datetime(2026, 11, 30, 14, 45, tzinfo=UTC)                  # Monday, the session open
    assert dp.pre_exdiv_amount(lab, before, MON) == 0.13 and dp.pre_exdiv_amount(lab, None, MON) == 0.13
    assert dp.pre_exdiv_amount(lab, after, MON) is None
    assert dp.pre_exdiv_amount("no label", before, MON) is None and dp.pre_exdiv_amount(lab, before, None) is None
    assert dp.pre_exdiv_amount(lab, dt.datetime(2026, 11, 29, 20, 0, tzinfo=UTC), SUN) == 0.13   # Sunday's cut
    assert dp.pre_exdiv_amount(lab.replace("11.55", "1,155.00"), before, MON) == 0.13
    zone_high = round(11.42 * 1.01, 4)                                     # 11.5342: Friday's 11.55 is above it
    rows = [{"Kind": "PICK", "Symbol": "X.US", "Status": "OPEN", "Stop": round(11.42 * 0.92, 4),
             "Zone Low": round(11.42 * 0.97, 4), "Zone High": zone_high, "Cut Quality": "VERIFIED", "Labels": lab}]
    dp.refresh_status(rows, {"X.US": {"price": 11.55, "quote_at": before}}, {}, {}, MON, 7, "2026-11-30 09:00")
    assert rows[0]["Status"] == "OPEN" and rows[0]["Last Price"] == 11.55
    assert rows[0]["Status Reason"] == "price 11.42 is inside the entry zone (11.55 before the 0.13 dividend)"
    rows[0]["Status"] = "OPEN"
    dp.refresh_status(rows, {"X.US": {"price": 11.60, "quote_at": after}}, {}, {}, MON, 7, "2026-11-30 17:45")
    assert rows[0]["Status"] == "WAIT" and "before the" not in rows[0]["Status Reason"]   # a live price: as it is


def test_x4_switch_and_pin(monkeypatch):
    assert dp.knobs()["exdiv_shift"] is True
    for value, want in (("off", False), ("no", False), ("on", True)):
        monkeypatch.setenv("TFB_PLAN_EXDIV_SHIFT", value)
        assert dp.knobs()["exdiv_shift"] is want
    assert dp.__version__ >= "1.16.0"
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_EXDIV_SHIFT: ${{ vars.TFB_PLAN_EXDIV_SHIFT || 'on' }}" in raw


# ----------------------------------------------------------------------------- X5 each listing's own session (Codex P2)
def test_x5_a_tadawul_listing_uses_tadawul_s_week():
    assert dp.market_of("2222.SR", {"SR": "Tadawul"}) == "Tadawul"                    # the record's helper is untouched
    assert dp.session_market("2222.SR") == "SA" and dp.session_market("X", "SAR") == "SA" and dp.session_market("X.US", "USD") == "US"
    assert [dp.session_offset(d, "SA") for d in (SUN, MON, FRI, SAT)] == [0, 0, 2, 1]
    assert [dp.session_offset(d, "US") for d in (SUN, MON, FRI, SAT)] == [1, 0, 0, 2]
    k = K(plan_date=SUN)
    assert dp.listing_offset(k, "2222.SR", "SAR") == 0 and dp.listing_offset(k, "X.US", "USD") == 1
    assert dp.listing_offset(K(session_offset=2), "2222.SR", "SAR") == 2               # no plan day: the fixed offset


def test_x5_a_sunday_saudi_pick_with_a_monday_ex_date_is_still_bought_before_it():
    q = [qrow(1, "1111.SR", "Real Estate", 30, ""), qrow(2, "X.US", "Industrials", 30, "")]
    src = [SRC[0], ["1111.SR", "", "SAR", "", "100.00", ""], ["X.US", "", "USD", "", "11.55", ""]]
    div = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"],
           ["1111.SR", "", 1, 3.0, "SAR"], ["X.US", "", 1, 0.13, "USD"]]
    k = K(picks=2, plan_date=SUN, cut_at=dt.datetime(2026, 11, 29, 4, 20, tzinfo=UTC))
    plan = dp.decide(dp.read_qualified(board(qual=q)), dp.read_sources([src]), dp.read_calendar([], div), lots(),
                     33125.0, 5, k)
    held = {c["symbol"]: c["waiting"] for c in plan["pipeline"]}
    assert "1111.SR" in held and "ex-dividend" in held["1111.SR"]                 # Tadawul trades Sunday: before it
    picks = {c["symbol"]: c for c in plan["picks"]}
    assert "1111.SR" not in picks
    assert picks["X.US"]["entry"] == pytest.approx(11.42)                          # the US session is Monday: after it


# ----------------------------------------------------------------------------- X6 a price already ex-dividend (Codex P2)
def test_x6_the_open_of_each_session_in_utc():
    assert dp.session_open_utc(MON, "US") == dt.datetime(2026, 11, 30, 14, 30, tzinfo=UTC)       # winter time
    assert dp.session_open_utc(dt.date(2026, 6, 1), "US") == dt.datetime(2026, 6, 1, 13, 30, tzinfo=UTC)
    assert dp.session_open_utc(SUN, "SA") == dt.datetime(2026, 11, 29, 7, 0, tzinfo=UTC)
    fri = dt.datetime(2026, 11, 27, 21, 0, tzinfo=UTC)
    assert dp.before_session(fri, MON, 0) and dp.before_session(None, MON, 0) and dp.before_session(fri, None, 0)
    assert dp.before_session(dt.datetime(2026, 11, 30, 14, 29, tzinfo=UTC), MON, 0)
    assert not dp.before_session(dt.datetime(2026, 11, 30, 14, 30, tzinfo=UTC), MON, 0)
    assert dp.before_session(dt.datetime(2026, 11, 30, 3, 0, tzinfo=UTC), SUN, 1)               # Sunday for Monday


def test_x6_a_late_cut_on_a_price_from_after_the_open_does_not_take_the_dividend_off_again():
    late = dt.datetime(2026, 11, 30, 15, 10, tzinfo=UTC)                   # Monday, 18:10 Riyadh, after the US open
    p = {c["symbol"]: c for c in _decide(DIV, K(picks=2, plan_date=MON, cut_at=late))["picks"]}
    assert p["X.US"]["entry"] == 11.55 and dp.EXDIV_AFTER_OPEN in p["X.US"]["labels"]
    assert not dp.pre_exdiv_amount(" · ".join(p["X.US"]["labels"]), None, MON)    # the refresh does not lower it
    early = dt.datetime(2026, 11, 30, 4, 20, tzinfo=UTC)                   # 07:20 Riyadh
    assert {c["symbol"]: c for c in _decide(DIV, K(picks=2, plan_date=MON, cut_at=early))["picks"]}["X.US"]["entry"] == \
        pytest.approx(11.42)
    q = [qrow(1, "X.US", "Real Estate", 30, ""), qrow(2, "Y.US", "Industrials", 30, "")]
    hdr = SRC[0] + ["Last Updated (UTC)"]
    src = [hdr, ["X.US", "", "USD", "", "11.55", "", "2026-11-27 21:00"], ["Y.US", "", "USD", "", "40.00", "", ""]]
    stale = dp.decide(dp.read_qualified(board(qual=q)), dp.read_sources([src]), dp.read_calendar([], DIV), lots(),
                      33125.0, 5, K(picks=2, plan_date=MON, cut_at=late))
    assert {c["symbol"]: c for c in stale["picks"]}["X.US"]["entry"] == pytest.approx(11.42)   # Friday's price: lower it


def test_x6_the_saudi_refresh_reads_tadawul_s_open():
    lab = "ex-dividend on the plan's session: levels set on 100.00 less the 3.00 dividend"
    assert dp.pre_exdiv_amount(lab, dt.datetime(2026, 11, 29, 6, 59, tzinfo=UTC), SUN, "SA") == 3.0
    assert dp.pre_exdiv_amount(lab, dt.datetime(2026, 11, 29, 7, 0, tzinfo=UTC), SUN, "SA") is None
    assert dp.pre_exdiv_amount(lab, dt.datetime(2026, 11, 29, 7, 0, tzinfo=UTC), SUN) == 3.0      # US: Monday's open
    rows = [{"Kind": "PICK", "Symbol": "1111.SR", "Ccy": "SAR", "Status": "OPEN", "Stop": 89.24, "Zone Low": 94.09,
             "Zone High": 97.97, "Cut Quality": "VERIFIED", "Labels": lab}]
    live = dt.datetime(2026, 11, 29, 7, 30, tzinfo=UTC)                    # 10:30 Riyadh: Tadawul is trading
    dp.refresh_status(rows, {"1111.SR": {"price": 97.5, "quote_at": live}}, {}, {}, SUN, 7, "2026-11-29 10:30")
    assert rows[0]["Status Reason"] == "price 97.50 is inside the entry zone"       # read as it is, not less 3.00


# ----------------------------------------------------------------------------- X6 (1.40.4 [WHOLE-TICKET]): the minimum is asked of what is published
def _ticket(price, off, room, least=2000.0, session=0):
    """One name at `price` dollars that goes ex-dividend by `off` on the plan's session, `room` SAR for it, a minimum of `least`."""
    src = [SRC[0], ["X.US", "", "USD", "", str(price), ""]]
    div = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], ["X.US", "", session, off, "USD"]] if off else []
    q, cal = dp.read_qualified(board(qual=[qrow(1, "X.US", "Real Estate", 30, "")])), dp.read_calendar([], div)
    nav = dp.decide(q, dp.read_sources([src]), cal, lots(), room, 5, K(picks=1, session_offset=0))["nav"]
    got = dp.decide(dp.read_qualified(board(qual=[qrow(1, "X.US", "Real Estate", 30, "")])), dp.read_sources([src]), cal, lots(), room, 5,
                    K(picks=1, session_offset=0, floor_pct=0.0, weight_pct=100.0, risk_pct=100.0, min_ticket=least, exdiv_pct=50.0, div_tax=False))
    assert nav > room
    return [(c["qty"], c["entry"], c["alloc_sar"]) for c in got["picks"]], {c["symbol"]: c["waiting"] for c in got["pipeline"]}


def test_x6_the_minimum_ticket_is_asked_of_the_entry_that_is_published():
    """The reviewer's case on ef1a6536: 2,250 SAR, 108 dollars less 2 on the session: five shares are 1,987.50 and not 2,025."""
    picks, waits = _ticket(108, 2, 2250.0)
    assert not picks and waits["X.US"].endswith("is below the minimum ticket in whole shares")
    assert _ticket(108, 0, 2250.0)[0] == [(5, 108.0, 2025.0)]                              # without the dividend it passes
    assert _ticket(106, 0, 2250.0)[0] == [] and _ticket(108, 2, 2250.0, least=1987.5)[0] == [(5, 106.0, 1987.5)]


def test_x6_a_lower_entry_that_brings_the_ticket_to_the_minimum_passes():
    """2,050 SAR at 140: three shares are 1,575; at 136, less the dividend of 4, four are 2,040 - and four at 136 is what is published."""
    assert _ticket(140, 0, 2050.0)[0] == [] and _ticket(140, 4, 2050.0)[0] == [(4, 136.0, 2040.0)]


@pytest.mark.parametrize("price,off,shares", [(80, 0, 10), (81.5, 1.5, 10), (40, 0, 20), (3.2, 0, 250), (33.6, 0.27, 24)])
def test_x6_the_boundary_is_the_published_amount_to_the_cent(price, off, shares):
    entry = round(price - off, 4)
    worth = shares * entry * 3.75
    room = worth + entry * 3.75 / 2
    assert _ticket(price, off, room, least=worth)[0] == [(shares, pytest.approx(entry), pytest.approx(worth, abs=0.006))]
    assert _ticket(price, off, room, least=worth + 0.01)[0] == []


def test_x6_two_thousand_riyals_exactly_is_a_ticket():
    """The setting's own number, in a currency in which it is a whole ticket: 20 shares at 100 riyals."""
    src = [SRC[0], ["2222.SR", "", "SAR", "", "100.00", ""]]
    for room, want in ((2000.0, [20]), (1999.99, [])):
        got = dp.decide(dp.read_qualified(board(qual=[qrow(1, "2222.SR", "Energy", 30, "")])), dp.read_sources([src]), {}, lots(), room, 5,
                        K(picks=1, ccy=["SAR"], floor_pct=0.0, weight_pct=100.0, risk_pct=100.0, min_ticket=2000.0))
        assert [c["qty"] for c in got["picks"]] == want, room


def test_x6_without_a_dividend_on_the_session_nothing_is_judged_otherwise():
    for price in (11.55, 53.4, 108, 399.99):
        for room in (1999.0, 2000.0, 2250.0, 9000.0):
            a = _ticket(price, 0, room)[0]
            whole = int(room // (price * 3.75)) * price * 3.75
            assert bool(a) is (whole >= 2000.0 and room >= 2000.0)
            assert _ticket(price, 1, room, session=5)[0] == a                              # one five days off leaves the entry alone
