"""scripts/ibkr_capture.py 1.4.0 [UNREAD]: an order whose description cannot be read still holds cash.

Owner, Fri 4 Dec 2026 20:07 Riyadh, passing on an outside audit (item E01): with 1,000 USD of cash, a working buy of
10 shares at 50 left 1,875 SAR when its text read "BUY 10 DEMO ..." and 3,750 SAR when the same order read
"DEMO - 10 shares". Synthetic names only.
"""
from __future__ import annotations

import pytest

from scripts import daily_plan as dp
from scripts import ibkr_capture as ic
from tests.test_ibkr_capture import CREATED, NOW, ROOT, capture, order

USD = {"balances": [{"currency": "USD", "cash_balance": 1000.0, "settled_cash": 1000.0}]}


def _cap(*orders):
    return ic.parse(capture(balances=USD, orders={"orders": list(orders)}), CREATED, NOW)


DEMO_READ = order("BUY 10 DEMO LMT 50.00", "LMT", "BUY", "Limit 50.00, GTC", total="10", limit="50")
DEMO_TEXT = order("DEMO - 10 shares", "LMT", "BUY", "Limit 50.00, GTC", total="10", limit="50")


# ----------------------------------------------------------------------------- U1 the reader
def test_u1_an_order_whose_text_cannot_be_read_is_kept_from_its_fields():
    p = _cap(DEMO_TEXT, order("x", "STP", "SELL", "GTC", total="9"), order("?", "LMT", "", "", total="3", limit="7"),
             order("gone", "LMT", "BUY", "", status="FILLED", total="10", limit="50"),
             order("done", "LMT", "BUY", "", total="10", rem="0", limit="50"))
    assert p["ok"] and p["buys"] == {} and p["n_orders"] == 0
    assert p["unread"] == [{"side": "BUY", "type": "LMT", "qty": 10.0, "limit": 50.0},
                           {"side": "SELL", "type": "STP", "qty": 9.0, "limit": None},
                           {"side": "", "type": "LMT", "qty": 3.0, "limit": 7.0}]
    assert p["n_unread"] == 3
    read = _cap(DEMO_READ)
    assert read["buys"] == {"DEMO.US": [(50.0, 10.0)]} and read["unread"] == [] and read["n_unread"] == 0
    assert ic.parse({"schema": "x"}, CREATED, NOW)["unread"] == []


# ----------------------------------------------------------------------------- U2 the reservation
def test_u2_the_same_order_holds_the_same_cash_whatever_its_text():
    a, b = ic.reserved_usd(_cap(DEMO_READ)), ic.reserved_usd(_cap(DEMO_TEXT))
    assert a == b == (500.0, True)
    assert (1000.0 - b[0]) * 3.75 == 1875.0
    assert ic.reserved_usd(_cap(DEMO_TEXT), skip={"DEMO.US"}) == (500.0, True)      # its symbol is not known
    assert ic.reserved_usd(_cap(DEMO_READ), skip={"DEMO.US"}) == (0.0, True)        # a read one is skipped as before


def test_u2_an_unread_buy_without_a_limit_leaves_the_cash_unknown():
    no_px = order("odd text", "MKT", "BUY", "Day", total="10")
    assert ic.reserved_usd(_cap(no_px)) == (0.0, False)
    assert ic.reserved_usd(_cap(order("?", "LMT", "", "", total="3", limit="7"))) == (21.0, True)   # no side: may buy
    assert ic.reserved_usd(_cap(order("x", "STP", "SELL", "GTC", total="9"))) == (0.0, True)       # a sell holds none
    lower = order("odd text", "LMT", "buy", "", total="10", limit="50")                    # IBKR's side, any case
    assert _cap(lower)["unread"][0]["side"] == "BUY" and ic.reserved_usd(_cap(lower)) == (500.0, True)
    assert ic.reserved_usd({"buys": {}, "unread": [{"side": "BUY", "qty": None, "limit": 5.0}]}) == (0.0, False)


def test_u3_the_daily_plan_reads_the_same_cash_for_both_texts():
    a = dp.capture_cash(_cap(DEMO_READ), 30.0)
    b = dp.capture_cash(_cap(DEMO_TEXT), 30.0)
    assert a == b == (1875.0, "")
    none, why = dp.capture_cash(_cap(order("odd text", "MKT", "BUY", "Day", total="10")), 30.0)
    assert none is None and why == "a working buy order has no limit price, so the cash it holds is not known"


def test_u3_the_today_action_plan_reads_the_same_cash_for_both_texts():
    from scripts import today_action_plan as tap
    plan = {"is_today": True, "picks": []}
    a = tap.apply_capture([], plan, _cap(DEMO_READ), 30.0)
    b = tap.apply_capture([], plan, _cap(DEMO_TEXT), 30.0)
    assert a["cash"] == b["cash"] == pytest.approx(1875.0) and a["complete"] and b["complete"]


def test_u4_version_pin_lane():
    assert tuple(int(x) for x in ic.__version__.split(".")) >= (1, 4, 0)
    assert "1.4.0: AN ORDER WHOSE DESCRIPTION CANNOT BE READ STILL HOLDS CASH" in (ic.__doc__ or "")
    assert '("ibkr_capture", "%s", "ibkr capture")' % ic.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    assert "tests/test_ibkr_capture_v140_unread.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
