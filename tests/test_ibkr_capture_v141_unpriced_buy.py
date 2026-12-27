"""scripts/ibkr_capture.py 1.4.1 [UNPRICED-BUY]: a buy order without a usable price leaves the cash unknown.

Outside review by ChatGPT, 5 Dec 2026, finding 1 (critical): reserved_usd() added price x shares for every working
buy and called itself complete whenever a price was present, so a buy priced at 0 or below held nothing, or less
than nothing, and the plan pages showed that cash as free to spend. Synthetic names and figures only.
"""
from __future__ import annotations

import pytest

from scripts import daily_plan as dp
from scripts import ibkr_capture as ic
from scripts import today_action_plan as tap
from tests.test_ibkr_capture import CREATED, NOW, ROOT, capture, order

USD = {"balances": [{"currency": "USD", "cash_balance": 1000.0, "settled_cash": 1000.0}]}
GOOD = order("BUY 10 DEMO LMT 50.00", "LMT", "BUY", "Limit 50.00, GTC", total="10", limit="50")


def _cap(*orders):
    return ic.parse(capture(balances=USD, orders={"orders": list(orders)}), CREATED, NOW)


def _buy(limit, sym="OTHR", total="10", desc=None):
    return order(desc or "BUY %s %s MKT" % (total, sym), "MKT", "BUY", "Day", total=total, limit=limit)


# ----------------------------------------------------------------------------- B1 the read buys
@pytest.mark.parametrize("limit", ["0", "0.00", "-5", "-0.01"])
def test_b1_a_buy_priced_at_zero_or_below_holds_an_unknown_amount(limit):
    cap = _cap(_buy(limit))
    assert cap["buys"] == {"OTHR.US": [(float(limit), 10.0)]}       # the reader keeps the order as it came
    assert ic.reserved_usd(cap) == (0.0, False)                      # it holds nothing known, never less
    assert ic.reserved_usd(_cap(GOOD, _buy(limit))) == (500.0, False)   # the good one still counts


def test_b1_a_negative_price_never_lowers_what_is_held():
    good, both = ic.reserved_usd(_cap(GOOD)), ic.reserved_usd(_cap(GOOD, _buy("-50")))
    assert good == (500.0, True) and both[0] == good[0] and both[1] is False
    # before 1.4.1: 500 + (-50 x 10) = 0 held, "complete" - the whole cash shown as free
    assert 1000.0 - both[0] == 500.0


def test_b1_a_usable_buy_is_unchanged():
    assert ic.reserved_usd(_cap(GOOD)) == (500.0, True)
    small = order("BUY 4 OTHR", "LMT", "BUY", "Limit 12.50, Day", total="4", limit="12.5")
    assert ic.reserved_usd(_cap(GOOD, small)) == (550.0, True)
    assert ic.reserved_usd(_cap(GOOD, _buy("12.5", total="4"))) == (500.0, False)      # 1.6.0: a market order pays what it finds, whatever limit stands beside it
    assert ic.reserved_usd(_cap(_buy(None))) == (0.0, False)          # no price at all: as before


# ----------------------------------------------------------------------------- B2 the unread orders
@pytest.mark.parametrize("limit, side, complete", [
    ("0", "BUY", False), ("-3", "BUY", False), ("0", "", False),      # a buy, or perhaps one: unknown
    ("-3", "SELL", True), ("0", "SELL", True),                        # a sell holds no cash
    ("7", "BUY", True),
])
def test_b2_an_unread_buy_needs_a_usable_price_too(limit, side, complete):
    cap = _cap(order("odd text", "LMT", side, "", total="3", limit=limit))
    held, ok = ic.reserved_usd(cap)
    assert ok is complete and held == (21.0 if (side, limit) == ("BUY", "7") else 0.0)


def test_b2_a_share_count_that_cannot_hold_cash():
    cap = {"buys": {"AAA.US": [(10.0, 0.0)], "BBB.US": [(10.0, -2.0)]}, "unread": []}
    assert ic.reserved_usd(cap) == (0.0, False)
    cap = {"buys": {}, "unread": [{"side": "BUY", "qty": 0.0, "limit": 5.0}]}
    assert ic.reserved_usd(cap) == (0.0, False)
    cap = {"buys": {"AAA.US": [(10.0, 3.0)]}, "unread": [{"side": "BUY", "qty": 2.0, "limit": 5.0}]}
    assert ic.reserved_usd(cap) == (40.0, True)


def test_b2_skip_leaves_a_skipped_symbols_orders_out():
    cap = _cap(GOOD, _buy("0"))
    assert ic.reserved_usd(cap, skip={"OTHR.US"}) == (500.0, True)  # the plan's own pick: shown on its own
    assert ic.reserved_usd(cap, skip={"DEMO.US"}) == (0.0, False)


@pytest.mark.parametrize("x, ok", [(1, True), (0.01, True), (1e9, True), (0, False), (-1, False), (0.0, False),
                                   (None, False), (True, False), (False, False), ("5", False),
                                   (float("nan"), False), (float("inf"), False), (-float("inf"), False)])
def test_b2_what_counts_as_usable(x, ok):
    assert ic._usable(x) is ok


# ----------------------------------------------------------------------------- B3 the two plan pages
def test_b3_the_daily_plan_does_not_fund_from_a_cash_nobody_knows():
    assert dp.capture_cash(_cap(GOOD, _buy("0")), 30.0) == (
        None, "a working buy order has no limit price, so the cash it holds is not known")
    assert dp.capture_cash(_cap(GOOD, _buy("-50")), 30.0)[0] is None   # before 1.4.1: the whole 1000 x 3.75
    assert dp.capture_cash(_cap(GOOD), 30.0) == (pytest.approx(1875.0), "")


def test_b3_the_action_plan_falls_back_and_says_why():
    plan = {"is_today": True, "picks": []}
    out = tap.apply_capture([], plan, _cap(GOOD, _buy("-1")), 30.0)
    assert out["used"] and out["complete"] is False and out["cash"] is None and out["reserved"] == pytest.approx(1875.0)
    ok = tap.apply_capture([], plan, _cap(GOOD), 30.0)
    assert ok["complete"] and ok["cash"] == pytest.approx(1875.0)


# ----------------------------------------------------------------------------- B4 version, pin, lane
def test_b4_version_pin_lane():
    assert ic.__version__ in ("1.4.1", "1.5.0", "1.5.1", "1.6.0")                     # moved: 1.5.0 [COVER-CONFIRMED], 1.5.1
    assert "1.4.1 [UNPRICED-BUY]" in (ic.__doc__ or "")
    assert '("ibkr_capture", "%s", "ibkr capture")' % ic.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_ibkr_capture_v140_unread.py \\\n            tests/test_ibkr_capture_v141_unpriced_buy.py \\\n" in ci
