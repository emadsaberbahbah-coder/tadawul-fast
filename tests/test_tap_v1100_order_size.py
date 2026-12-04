"""today_action_plan 1.10.0: [ORDER-SIZE] a working buy bigger than today's plan reads REDUCE ORDER;
[PRE-CUT] before the morning cut, the last plan's OPEN picks read WAIT FOR TODAY'S CUT.

Owner's full review of Mon 30 Nov 2026 09:12 Riyadh: Sunday's two DAY buys were queued for Monday at Sunday's sizes;
Monday's cut split the same budget over three picks, and the page called the bigger orders "working" without asking
for them to be cut, counting them in the cash. Before the cut (00:42), the same picks read DO NOT BUY.
"""
from __future__ import annotations

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    HDR, NOW, ROOT, Sheet, _env, _final, _final_book, aligned_book, cards, ib_capture, ib_order, lrow, tiles_of,
)

STOPS = [ib_order("Buy 10 OTHER", "LIMIT", "BUY", "Limit 50.00, GTC", 10, limit=50)]   # holds 500 USD of the cash


def _capture(nmm_shares):
    return ib_capture(orders=STOPS + [ib_order("Buy %d NMM" % nmm_shares, "LIMIT", "BUY", "Limit 87.90, Day",
                                               nmm_shares, limit=87.9)])


def _row(page, sym):
    return [r for r in page if r[0] == sym and r[1] in ("REDUCE ORDER", "PLACED", "OPEN", "VERIFY", "NOT FUNDED")][0]


# ----------------------------------------------------------------------------- O1 pure
def test_o1_order_excess_is_one_share_or_more_over_the_plan():
    assert tap.order_excess([(40.48, 71.0)], 47) == (71.0, 47.0)
    assert tap.order_excess([(40.48, 30.0), (40.0, 41.0)], 47) == (71.0, 47.0)        # two orders on one name add up
    assert tap.order_excess([(40.48, 47.0)], 47) is None                              # the plan's size
    assert tap.order_excess([(40.48, 30.0)], 47) is None                              # smaller: covered, unchanged
    assert tap.order_excess([(40.48, 47.5)], 47) is None                              # under one share over
    assert tap.order_excess([(40.48, 48.0)], 47) == (48.0, 47.0)
    assert tap.order_excess([(40.48, 71.0)], 0) is None and tap.order_excess([(40.48, 71.0)], None) is None
    assert tap.order_excess([], 47) is None and tap.order_excess([(1.0, "x")], 47) is None


def test_o1_the_cash_counts_the_plans_shares_at_the_orders_limit():
    p = {"symbol": "A.US", "status": "OPEN", "qty": 47.0, "rank": 1, "alloc": 7000.0, "price": 40.17, "zone_high": 40.48,
         "ccy": "USD", "placed": [(40.48, 71.0)]}
    assert tap.commit_cost(p) == pytest.approx(71 * 40.48 * 3.75)                     # 1.9.0: the order's own shares
    p["order_excess"] = (71.0, 47.0)
    assert tap.commit_cost(p) == pytest.approx(47 * 40.48 * 3.75)
    mkt = dict(p, placed=[(None, 71.0)])
    assert tap.commit_cost(mkt) == pytest.approx(47 * 40.48 * 3.75)                   # a market order: the plan's top


# ----------------------------------------------------------------------------- O2 the whole run
def test_o2_a_bigger_working_order_is_one_reduce_step_and_the_cash_follows_the_plan(capsys):
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(40)) == 0
    page = book.tabs["Today_Action_Plan"].values
    step = [c for c in cards(page) if c[1] == "NMM.US"]
    assert len(step) == 1
    assert step[0][2] == ("Reduce the buy order for NMM.US at IBKR from 40 to 24 shares - today's plan size (the limit "
                          "87.90 stays). After it fills, place the stop at 80.17.")
    assert step[0][4] == "plan: 24 shares · limit 84.50 - 88.01 · the order at IBKR: 40 shares at 87.90"
    assert step[0][5].startswith("The order was queued for an earlier plan; today's plan splits the same budget")
    a = [i for i, r in enumerate(page) if r[0] == "A. DO TODAY - in this order"][0]
    labels = [page[i + 1][0] for i in range(a + 2, len(page) - 1, 2) if isinstance(page[i][0], int)]
    assert "REDUCE ORDER" in labels
    t = tiles_of(page)                                    # 24 x 87.90 x 3.75 = 7,911, not 40 x 87.90 x 3.75 = 13,185
    assert t["BUYS TODAY"] == ("1 of 1", "7,911 SAR · 1 placed") and t["CASH AFTER THE BUYS"][0] == "7,761 SAR"
    assert _row(page, "NMM.US")[1] == "REDUCE ORDER"
    out = capsys.readouterr().out
    assert "7,911" not in out and "13,185" not in out                                 # no amount in the run log


def test_o2_the_final_decision_and_its_order_status_say_the_same():
    book = _final_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(40)) == 0
    _, rows = _final(book)
    assert rows["NMM.US"]["Decision"] == "BUY"
    assert rows["NMM.US"]["Do today"].startswith("Reduce the buy order for NMM.US at IBKR from 40 to 24 shares")
    assert rows["NMM.US"]["Order status"] == "WORKING at IBKR: 40 share(s) at 87.90 - reduce it to the plan's 24"


def test_o2_an_order_of_the_plans_size_or_smaller_is_unchanged():
    for shares, word in ((24, "PLACED"), (10, "PLACED")):
        book = aligned_book()
        assert tap.run_once(False, book=book, now=NOW, capture=_capture(shares)) == 0
        page = book.tabs["Today_Action_Plan"].values
        step = [c for c in cards(page) if c[1] == "NMM.US"][0]
        assert step[2].startswith("The buy order for NMM.US is working at IBKR: %d shares at 87.90." % shares)
        assert _row(page, "NMM.US")[1] == word


def test_o2_off_is_1_9_0(monkeypatch):
    monkeypatch.setenv("TFB_TAP_ORDER_SIZE", "off")
    book = aligned_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(40)) == 0
    page = book.tabs["Today_Action_Plan"].values
    step = [c for c in cards(page) if c[1] == "NMM.US"][0]
    assert step[2] == "The buy order for NMM.US is working at IBKR: 40 shares at 87.90. After it fills, place the stop at 80.17."
    assert tiles_of(page)["BUYS TODAY"] == ("1 of 1", "13,185 SAR · 1 placed") and _row(page, "NMM.US")[1] == "PLACED"


# ----------------------------------------------------------------------------- O3 before the cut
PREV = [HDR, lrow("2026-11-11", "PICK", 1, "NMM.US", "OPEN"),
        lrow("2026-11-11", "PICK", 2, "TEN.US", "WAIT", reason="price is above the entry zone"),
        lrow("2026-11-11", "PIPELINE", 9, "ZTO.US", "", wait="next in line (rank 9)")]


def _precut_book():
    v2 = [["TOP 10 INVESTMENTS — DECISION v2", "", "EXECUTABLE", "run 1 · cockpit 2026-11-12 06:46:43 · page built 2026-11-12 08:16"],
          ["Feed: released"], [],
          ["#", "Symbol · name", "", "3-month close", "Seat status", "Price", "Alloc SAR", "Buy qty", "Flags"],
          ["2", "TEN.US · Tsakos Energy", "", "", "ACTIVE (day 3)", "47.04 USD", "5,117", "29", "engine ticket"],
          ["4", "NMM.US · Navios", "", "", "FINAL: BUY", "88.00 USD", "7,911", "24", "the plan's order"],
          [], ["next table"]]
    return aligned_book(_Daily_Plan=Sheet(PREV), Top_10_Investments_v2=Sheet(v2))


def test_o3_the_last_plans_open_pick_waits_for_the_cut_and_other_tickets_still_read_do_not_buy():
    book = _precut_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(24)) == 0
    page = book.tabs["Today_Action_Plan"].values
    syms = [c[1] for c in cards(page)]
    assert "NMM.US" not in syms                                       # no DO NOT BUY step for yesterday's OPEN pick
    skip = [c for c in cards(page) if c[1] in ("TEN.US", "ZTO.US")]
    assert any(c[1] == "TEN.US" and c[2].startswith("Do not buy TEN.US from Top_10_Investments_v2") for c in skip)
    row = [r for r in page if r[0] == "NMM.US" and "WAIT FOR TODAY'S CUT" in str(r)]
    assert row and any(str(c).startswith("WAIT FOR TODAY'S CUT: it was an OPEN pick of the plan of 2026-11-11") for c in row[0])
    assert any(str(c).startswith("OPEN pick of the plan of 2026-11-11; today's cut not made yet") for c in row[0])
    assert tiles_of(page)["PAGES"][0] == "DISAGREE"                   # TEN.US is still a ticket no plan holds


def test_o3_a_night_with_only_the_last_plans_picks_reads_waiting_for_the_cut():
    d = {"align": tap.align({"is_today": False, "date": "2026-11-11", "picks": [{"symbol": "NMM.US", "status": "OPEN"}]},
                            {"read": False}, {"read": True, "seats": {"NMM.US": {"ticket": 7911.0, "shares": 24.0, "seat": "x"}}},
                            precut=True),
         "align_hold": [], "news": {"read": False}}
    assert d["align"][0]["level"] == "soft" and d["align"][0]["precut"] is True
    tiles = dict((t[0], t[1:]) for t in tap.day_tiles(dict(d, cash=None, cash_at="", picks=[], steps=[]), 0, [], []))
    assert tiles["PAGES"][0] == "WAITING FOR THE CUT"
    assert tiles["PAGES"][1] == "today's plan is cut from 07:20 Riyadh: NMM.US"


def test_o3_off_is_1_9_0(monkeypatch):
    monkeypatch.setenv("TFB_TAP_PRECUT", "off")
    book = _precut_book()
    assert tap.run_once(False, book=book, now=NOW, capture=_capture(24)) == 0
    page = book.tabs["Today_Action_Plan"].values
    assert any(c[1] == "NMM.US" and c[2] == ("Do not buy NMM.US from Top_10_Investments_v2: no plan has been cut today.")
               for c in cards(page))
    rows = tap.align({"is_today": False, "date": "2026-11-11", "picks": [{"symbol": "NMM.US", "status": "OPEN"}]},
                     {"read": False}, {"read": True, "seats": {"NMM.US": {"ticket": 7911.0, "shares": 24.0, "seat": "x"}}})
    assert rows[0]["level"] == "hard" and rows[0]["precut"] is False                 # precut defaults to off in align()


# ----------------------------------------------------------------------------- O4 switches, workflow and pin
def test_o4_switches_workflow_and_pin(monkeypatch):
    for fn, var in ((tap.order_size_on, "TFB_TAP_ORDER_SIZE"), (tap.precut_on, "TFB_TAP_PRECUT")):
        monkeypatch.delenv(var, raising=False)
        assert fn() is True
        for value, want in (("off", False), ("0", False), ("no", False), ("on", True), ("", True)):
            monkeypatch.setenv(var, value)
            assert fn() is want, (var, value)
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_ORDER_SIZE: ${{ vars.TFB_TAP_ORDER_SIZE || 'on' }}" in raw
    assert "TFB_TAP_PRECUT: ${{ vars.TFB_TAP_PRECUT || 'on' }}" in raw
    assert tuple(int(x) for x in tap.__version__.split(".")) >= (1, 10, 1) and tap.CHIP["reduce"][1] == "REDUCE ORDER"
