"""today_action_plan 1.10.1 [DUPLICATE]: two working buys for one pick read "Cancel the duplicate".

Owner, Mon 30 Nov 2026 13:13 Riyadh: that day one instruction was submitted twice, 9 seconds apart, on two occasions;
1.10.0 added the two orders up and asked to "reduce" one order from twice the plan's size.
"""
from __future__ import annotations

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    NOW, _env, _final, _final_book, aligned_book, cards, ib_capture, ib_order, tiles_of,
)

OTHER = [ib_order("Buy 10 OTHER", "LIMIT", "BUY", "Limit 50.00, GTC", 10, limit=50)]


def _capture(*shares):
    return ib_capture(orders=OTHER + [ib_order("Buy %d NMM" % n, "LIMIT", "BUY", "Limit 87.90, Day", n, limit=87.9)
                                      for n in shares])


# ----------------------------------------------------------------------------- D1 pure
def test_d1_a_duplicate_is_two_or_more_orders_over_the_plan():
    assert tap.order_duplicate([(11.43, 166.0), (11.43, 166.0)], 166) == (2, "keep")
    assert tap.order_duplicate([(11.43, 166.0), (11.43, 166.0), (11.43, 166.0)], 166) == (3, "keep")
    assert tap.order_duplicate([(29.17, 99.0), (28.88, 66.0)], 66) == (2, "keep")      # an old size beside the plan's
    assert tap.order_duplicate([(40.48, 71.0), (40.48, 71.0)], 47) == (2, "reduce")    # neither is the plan's size
    assert tap.order_duplicate([(40.48, 47.9), (40.48, 20.0)], 47) == (2, "keep")      # under one share off: the size
    assert tap.order_duplicate([(40.48, 48.0), (40.48, 20.0)], 47) == (2, "reduce")
    assert tap.order_duplicate([(87.9, 15.0), (87.9, 15.0)], 24) == (2, "raise")       # each is smaller (Codex P2)
    assert tap.order_duplicate([(87.9, 15.0), (87.9, 30.0)], 24) == (2, "reduce")      # one is bigger: keep that one
    assert tap.order_duplicate([(40.48, 71.0)], 47) is None                            # one order: 1.10.0's reduce
    assert tap.order_duplicate([(40.48, 30.0), (40.48, 17.0)], 47) is None             # a split order of the plan's size
    assert tap.order_duplicate([(40.48, 20.0), (40.48, 20.0)], 47) is None             # together under the plan
    assert tap.order_duplicate([], 47) is None and tap.order_duplicate([(1.0, 5.0), (1.0, 5.0)], 0) is None


def test_d1_the_words():
    two = tap.duplicate_text("X.US", [(11.43, 166.0), (11.43, 166.0)], 166.0)
    assert two == ("Cancel the duplicate: 2 buy orders for X.US are working at IBKR (332 shares in all); the plan sizes "
                   "166. Keep one order of 166 shares and cancel the other.")
    three = tap.duplicate_text("X.US", [(11.43, 166.0)] * 3, 166.0)
    assert three.endswith("(498 shares in all); the plan sizes 166. Keep one order of 166 shares and cancel the other 2.")
    odd = tap.duplicate_text("X.US", [(40.48, 71.0), (40.48, 71.0)], 47.0)
    assert odd.endswith("the plan sizes 47. Keep one order, reduce it to 47 shares, and cancel the other.")
    small = tap.duplicate_text("X.US", [(87.9, 15.0), (87.9, 15.0)], 24.0)
    assert small == ("Cancel the duplicate: 2 buy orders for X.US are working at IBKR (30 shares in all); the plan "
                     "sizes 24. Keep one order, raise it to 24 shares, and cancel the other.")


# ----------------------------------------------------------------------------- D2 the whole run
def test_d2_two_working_buys_are_one_step_that_asks_to_cancel_one(capsys):
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(24, 24)) == 0
    page = book.tabs["Today_Action_Plan"].values
    step = [c for c in cards(page) if c[1] == "NMM.US"]
    assert len(step) == 1
    assert step[0][2] == ("Cancel the duplicate: 2 buy orders for NMM.US are working at IBKR (48 shares in all); the "
                          "plan sizes 24. Keep one order of 24 shares and cancel the other. After it fills, place the "
                          "stop at 80.17.")
    assert step[0][4] == "plan: 24 shares · limit 84.50 - 88.01 · the order at IBKR: 48 shares at 87.90"
    assert step[0][5].startswith("The same buy is working more than once; filled together they would buy more than")
    t = tiles_of(page)                                    # the cash counts the plan's 24, not the 48 on order
    assert t["BUYS TODAY"] == ("1 of 1", "7,911 SAR · 1 placed") and t["CASH AFTER THE BUYS"][0] == "7,761 SAR"
    assert [r for r in page if r[0] == "NMM.US" and r[1] == "REDUCE ORDER"]
    out = capsys.readouterr().out
    assert "7,911" not in out and "332" not in out                                    # no amount in the run log


def test_d2_the_order_status_names_the_duplicate():
    book = _final_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(24, 24)) == 0
    _, rows = _final(book)
    assert rows["NMM.US"]["Decision"] == "BUY"
    assert rows["NMM.US"]["Do today"].startswith("Cancel the duplicate: 2 buy orders for NMM.US are working at IBKR")
    assert rows["NMM.US"]["Order status"] == "2 WORKING orders at IBKR: 48 share(s) at 87.90 - duplicate, keep 24"


def test_d2_one_bigger_order_is_still_1_10_0_and_a_split_order_is_unchanged():
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(40)) == 0
    step = [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"][0]
    assert step[2].startswith("Reduce the buy order for NMM.US at IBKR from 40 to 24 shares - today's plan size")
    assert step[5].startswith("The order was queued for an earlier plan")
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(14, 10)) == 0
    step = [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"][0]
    assert step[2].startswith("The buy order for NMM.US is working at IBKR: 24 shares at 87.90.")


def test_d2_off_is_1_9_0_and_the_version(monkeypatch):
    assert tuple(int(x) for x in tap.__version__.split(".")) >= (1, 10, 1)
    monkeypatch.setenv("TFB_TAP_ORDER_SIZE", "off")
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(24, 24)) == 0
    step = [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"][0]
    assert step[2].startswith("The buy order for NMM.US is working at IBKR: 48 shares at 87.90.")


def test_d2_two_orders_each_smaller_than_the_plan_ask_to_raise_the_one_that_is_kept():
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(15, 15)) == 0
    step = [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"][0]
    assert step[2].startswith("Cancel the duplicate: 2 buy orders for NMM.US are working at IBKR (30 shares in all); "
                              "the plan sizes 24. Keep one order, raise it to 24 shares, and cancel the other.")
