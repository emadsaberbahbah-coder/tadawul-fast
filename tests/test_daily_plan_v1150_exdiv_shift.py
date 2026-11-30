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
    assert dp.__version__ == "1.15.0"
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_EXDIV_SHIFT: ${{ vars.TFB_PLAN_EXDIV_SHIFT || 'on' }}" in raw
