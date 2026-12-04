"""today_action_plan 1.11.0 [TICKET] and [MIRROR].

[TICKET] Owner, Fri 4 Dec 2026 19:37 Riyadh, passing on an outside audit of the decision path: an OPEN pick of the
ledger with -2 shares, with no upper limit and no stop, or with an inverted range and a stop above it, each read BUY
with control OK. A ticket must be whole before it is published as a buy.

[MIRROR] With the final decisions on, Top_10_Investments_v2 fills 'Alloc SAR' / 'Buy qty' from this page's own
Final_Decisions; this page read that copy back as the v2 page's ticket, and its tile and its alignment row described
one name in two ways.
"""
from __future__ import annotations

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    HDR, LEDGER, NOW, ROOT, T10, V2, Sheet, _env, _final, _final_book, aligned_book, cards, ib_capture, ib_order,
    lrow, plan_capture, tiles_of,
)

GOOD = {"qty": 9, "zone_low": 82.99, "zone_high": 86.42, "stop": 78.72}


def _ledger(**nmm):
    """The test ledger with today's NMM.US pick changed."""
    rows = [list(r) for r in LEDGER]
    for i, r in enumerate(rows):
        if r[6] == "NMM.US" and r[0] == "2026-11-12":
            rows[i] = lrow("2026-11-12", "PICK", 2, "NMM.US", "OPEN", **nmm)
    return rows


def _run(capture=None, **nmm):
    book = _final_book(_Daily_Plan=Sheet(_ledger(**nmm)))
    assert tap.run_once(False, book=book, now=NOW, capture=capture or plan_capture()) == 0
    return book, _final(book)[1]["NMM.US"], [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"]


# ----------------------------------------------------------------------------- K1 the check (pure)
def test_k1_a_whole_ticket_has_no_fault():
    assert tap.ticket_problem(GOOD) == ""
    assert tap.ticket_problem(dict(GOOD, zone_low=86.42)) == ""                 # a one-price range is a range
    assert tap.ticket_problem(dict(GOOD, stop=82.98)) == ""                     # a cent under the lower limit
    assert tap.ticket_problem(dict(GOOD, qty="9")) == "" and tap.ticket_problem(dict(GOOD, qty=0.5)) == ""


@pytest.mark.parametrize("change, words", [
    ({"qty": -2}, "the share count -2 is not a positive number"),
    ({"qty": 0}, "the share count 0 is not a positive number"),
    ({"qty": None}, "the share count (blank) is not a positive number"),
    ({"qty": "abc"}, "the share count abc is not a positive number"),
    ({"qty": float("nan")}, "the share count nan is not a positive number"),
    ({"stop": None}, "the stop is missing or not above zero"),
    ({"stop": 0}, "the stop is missing or not above zero"),
    ({"zone_high": None, "stop": None}, "the upper limit and the stop are missing or not above zero"),
    ({"zone_low": "", "zone_high": None, "stop": -1}, "the lower limit, the upper limit and the stop are missing or not "
                                                      "above zero"),
    ({"zone_low": 90.0}, "the buy range is inverted (lower limit 90.00 above the upper limit 86.42)"),
    ({"stop": 82.99}, "the stop 82.99 is not under the buy range (lower limit 82.99)"),
    ({"zone_low": 98, "zone_high": 95, "stop": 110}, "the buy range is inverted (lower limit 98.00 above the upper limit "
                                                     "95.00); the stop 110.00 is not under the buy range (lower limit "
                                                     "98.00)"),
    ({"qty": -2, "stop": None}, "the share count -2 is not a positive number; the stop is missing or not above zero"),
])
def test_k1_each_fault_is_named(change, words):
    assert tap.ticket_problem(dict(GOOD, **change)) == words


def test_k1_the_decision_of_a_pick_with_a_fault():
    p = dict(GOOD, symbol="X.US", status="OPEN", qty=-2, ticket_problem="the share count -2 is not a positive number")
    assert tap._pick_decision(p) == ("WATCH", "Do not buy: the plan's ticket is not valid - the share count -2 is not a "
                                              "positive number.")
    p["placed"] = [(85.0, 9.0)]
    assert tap._pick_decision(p)[1].endswith(
        "positive number. A buy order for 9 shares was read at IBKR: confirm at IBKR what was ordered before any new buy.")
    assert tap._pick_decision(dict(p, ticket_problem="")) [0] == "BUY"         # no fault: 1.10.1


# ----------------------------------------------------------------------------- K2 the whole run
@pytest.mark.parametrize("nmm, fault", [
    ({"qty": -2}, "the share count -2 is not a positive number"),
    ({"zh": "", "stop": ""}, "the upper limit and the stop are missing or not above zero"),
    ({"zl": 98, "zh": 95, "stop": 110}, "the buy range is inverted (lower limit 98.00 above the upper limit 95.00); the "
                                        "stop 110.00 is not under the buy range (lower limit 98.00)"),
])
def test_k2_a_broken_ticket_is_never_published_as_a_buy(nmm, fault):
    book, row, steps = _run(**nmm)
    assert row["Decision"] == "WATCH"
    assert row["Control status"] == "VERIFY: the plan's ticket is not valid: " + fault
    assert row["Qty"] == "" and row["Limit"] == "" and row["Stop"] == "" and row["Cost SAR"] == ""
    assert row["Do today"] == "Verify NMM.US before any new buy or stop change: the plan's ticket is not valid: %s." % fault
    assert "Buy " not in row["Do today"] and row["Order status"] == ""
    assert len(steps) == 1 and steps[0][2] == row["Do today"]
    page = book.tabs["Today_Action_Plan"].values
    assert tiles_of(page)["BUYS TODAY"][0] == "0 of 1"
    assert not any("Buy -2" in str(c) for r in page for c in r)


def test_k2_a_whole_ticket_reads_as_1_10_1():
    _, row, steps = _run()
    assert row["Decision"] == "BUY" and row["Control status"] == "OK" and row["Qty"] == 24
    assert row["Do today"] == "Buy 24 NMM.US with a limit between 84.50 and 88.01; place the stop at 80.17."
    assert row["Limit"] == "84.50 - 88.01" and row["Stop"] == 80.17 and row["Order status"] == "NOT PLACED"


def test_k2_off_is_1_10_1(monkeypatch):
    monkeypatch.setenv("TFB_TAP_TICKET", "off")
    assert tap.ticket_on() is False
    _, row, _ = _run(qty=-2)
    assert row["Decision"] == "BUY" and row["Control status"] == "OK" and row["Do today"].startswith("Buy -2 NMM.US")
    for v, want in (("on", True), ("", True), ("OFF", False), ("0", False), ("no", False), ("false", False)):
        monkeypatch.setenv("TFB_TAP_TICKET", v)
        assert tap.ticket_on() is want, v


def test_k2_a_working_order_on_a_broken_ticket_is_named_and_still_counted_in_cash():
    cap = ib_capture(orders=[ib_order("Buy 24 NMM", "LIMIT", "BUY", "Limit 87.90, GTC", 24, limit=87.9)])
    book, row, steps = _run(capture=cap, qty=-2)
    assert row["Decision"] == "WATCH"                                   # the ticket is read before the working order
    assert row["Control status"] == "VERIFY: the plan's ticket is not valid: the share count -2 is not a positive number"
    assert steps[0][2].startswith("An order for 24 shares is already working at IBKR. Verify NMM.US before any new buy")
    assert row["Do today"] == steps[0][2]
    assert row["Order status"] == "WORKING at IBKR: 24 share(s) at 87.90 (the plan sized -2)"
    assert "REDUCE" not in str(book.tabs["Today_Action_Plan"].values)   # no order size is read from a broken ticket
    page = book.tabs["Today_Action_Plan"].values                        # the working order still holds its cash
    assert tiles_of(page)["CASH AFTER THE BUYS"][0] != tiles_of(_run()[0].tabs["Today_Action_Plan"].values)["CASH AFTER THE BUYS"][0]


def test_k2_a_bigger_working_order_on_a_broken_ticket_is_not_sized_from_it():
    cap = ib_capture(orders=[ib_order("Buy 30 NMM", "LIMIT", "BUY", "Limit 87.90, GTC", 30, limit=87.9)])
    _, row, _ = _run(capture=cap, stop="")
    assert row["Order status"] == "WORKING at IBKR: 30 share(s) at 87.90 (the plan sized 24)"   # no "reduce it to 24"


def test_k2_the_ticket_fault_is_named_before_any_other_reason():
    _, row, _ = _run(qty=-2, quality="UNVERIFIED")
    assert row["Control status"] == "VERIFY: the plan's ticket is not valid: the share count -2 is not a positive number"
    _, row, _ = _run(quality="UNVERIFIED")
    assert row["Control status"] == "VERIFY: source pages were unverified at the cut"


def test_k2_the_decision_waits_on_the_ticket_before_a_working_order():
    p = dict(GOOD, symbol="X.US", status="OPEN", qty=-2, placed=[(85.0, 9.0)],
             ticket_problem="the share count -2 is not a positive number")
    assert tap._pick_decision(p)[0] == "WATCH"


def test_k2_a_top10_ticket_on_a_broken_pick_reads_do_not_buy():
    both = aligned_book(Top_10_Investments=Sheet(T10[:6] + [["2", "NMM.US", "Navios", "88", "7,800 SAR", "24", "Cash", ""]]),
                        _Daily_Plan=Sheet(_ledger(stop="")))
    assert tap.run_once(False, book=both, now=NOW, capture=plan_capture()) == 0
    cs = [c for c in cards(both.tabs["Today_Action_Plan"].values) if c[1] == "NMM.US"]
    assert ("Do not buy NMM.US from Top_10_Investments: the plan's ticket is not valid: the stop is missing or not above "
            "zero.") in [c[2] for c in cs]


def test_k2_build_resets_the_fault_on_every_run():
    p = dict(GOOD, symbol="X.US", status="OPEN", rank=1, ccy="USD", price=85.0, alloc=3000, qty=-2)
    plan = {"is_today": True, "picks": [p], "pipeline": [], "quality": "VERIFIED"}
    k = {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}
    tap.build([], plan, {}, [], {}, k, extra={"broker": {"used": True, "cash": 50000.0}})
    assert p["ticket_problem"] == "the share count -2 is not a positive number"
    p["qty"] = 9
    tap.build([], plan, {}, [], {}, k, extra={"broker": {"used": True, "cash": 50000.0}})
    assert "ticket_problem" not in p and not (p.get("review_reason") or "").startswith("the plan's ticket")
    p["qty"] = -2
    tap.build([], plan, {}, [], {}, dict(k, ticket=False), extra={"broker": {"used": True, "cash": 50000.0}})
    assert "ticket_problem" not in p


def test_k3_workflow_pin_and_version():
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_TICKET: ${{ vars.TFB_TAP_TICKET || 'on' }}" in raw and "# VERSION 1.8.0 (2026-12-04)" in raw
    assert tap.__version__ == "1.11.0"
    assert '("today_action_plan", "1.11.0", "today action plan")' in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")


# ----------------------------------------------------------------------------- M1 the v2 page as a mirror
MIRROR_LINE = ["ONE DECISION PER STOCK: each seat's status starts with the Today Action Plan's final decision "
               "(Final_Decisions of 2026-11-12 08:40 Riyadh). Alloc SAR / Buy qty show the plan's order on a BUY only; "
               "the engine sizing is analysis (Flags)."]


def _v2(*seats, mirror=True):
    return V2[:2] + ([MIRROR_LINE] if mirror else [[]]) + [V2[3]] + [list(s) for s in seats] + [[], ["next table"]]


NMM_V2 = ["4", "NMM.US · Navios", "", "", "BUY · FAST-TRACK (day 2)", "88.00 USD", "7,921", "24", "research"]


def test_m1_the_reader_knows_a_mirror():
    v = tap.read_top10_v2(_v2(NMM_V2))
    assert v["mirror"] is True and v["seats"]["NMM.US"]["shares"] == 24.0
    assert tap._seat_text(v, "NMM.US") == ("a copy of this page's order: 24 shares, 7,921 SAR", True)
    plain = tap.read_top10_v2(_v2(NMM_V2, mirror=False))
    assert plain["mirror"] is False and tap._seat_text(plain, "NMM.US") == ("ticket: 24 shares, 7,921 SAR", True)
    assert tap.read_top10_v2(V2)["mirror"] is False
    assert tap.read_top10_v2(V2[:2] + [["One decision per stock: ..."]] + [V2[3], NMM_V2])["mirror"] is True


T10_QUIET = T10[:5] + [["1", "ZTO.US", "ZTO", "20.46", "0 SAR", "0", "Research — no allocation", "ACTIVE (day 3)"]] + T10[6:]


def _align_run(t10=None, v2=None, ledger=None):
    book = aligned_book(**dict({"Top_10_Investments": Sheet(t10 or T10_QUIET), "Top_10_Investments_v2": Sheet(v2 or _v2(NMM_V2))},
                               **({"_Daily_Plan": Sheet(ledger)} if ledger else {})))
    assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
    page = book.tabs["Today_Action_Plan"].values
    g = [i for i, r in enumerate(page) if str(r[0]).startswith("PAGE ALIGNMENT")][0]
    rows = {r[0]: r for r in page[g + 5:g + 12] if r and r[0]}
    return page, rows


def test_m2_the_4_dec_case_reads_the_same_in_the_row_and_the_tile():
    page, rows = _align_run()
    words = "neither Top 10 page sizes it on its own (Top_10_Investments_v2 shows this page's order)"
    assert rows["NMM.US"][5] == "a copy of this page's order: 24 shares, 7,921 SAR"
    assert rows["NMM.US"][8] == "FOLLOW THIS PAGE: the plan is the order of record; %s." % words
    assert tiles_of(page)["PAGES"][1].endswith("NMM.US: " + words)


def test_m2_the_main_page_and_a_copy_are_aligned():
    t10 = T10_QUIET[:6] + [["2", "NMM.US", "Navios", "88", "7,800 SAR", "24", "Cash", ""]]
    _, rows = _align_run(t10=t10)
    assert rows["NMM.US"][8] == ("ALIGNED: Top_10_Investments sizes it on its own; Top_10_Investments_v2 shows this "
                                 "page's order.")


def test_m2_a_copy_of_an_earlier_buy_still_reads_do_not_buy():
    _, rows = _align_run(ledger=_ledger(qty=-2))
    assert rows["NMM.US"][8] == ("DO NOT BUY from Top_10_Investments_v2: the plan's ticket is not valid: the share count "
                                 "-2 is not a positive number (Top_10_Investments_v2 shows an earlier order of this page).")


def test_m2_one_page_of_its_own_and_none_keep_their_words():
    page, rows = _align_run(v2=_v2(NMM_V2, mirror=False))
    assert rows["NMM.US"][8] == "FOLLOW THIS PAGE: the plan is the order of record; only Top_10_Investments_v2 sizes a ticket."
    assert tiles_of(page)["PAGES"][1].endswith("NMM.US: only Top_10_Investments_v2 sizes a ticket")
    page, rows = _align_run(v2=_v2(mirror=False))
    assert rows["NMM.US"][8] == "FOLLOW THIS PAGE: the plan is the order of record; the Top 10 pages show no ticket."
    assert "Top 10 pages size no ticket for NMM.US" in tiles_of(page)["PAGES"][1]


def test_m3_soft_note_pure():
    a = {"symbol": "A.US", "level": "soft", "sized": [], "note": "the Top 10 pages show no ticket"}
    b = {"symbol": "B.US", "level": "soft", "sized": ["Top_10_Investments"], "note": "only Top_10_Investments sizes a ticket"}
    w = {"symbol": "W.US", "level": "soft", "sized": ["Top_10_Investments"], "precut": True, "note": ""}
    assert tap.soft_note([a, w]) == "Top 10 pages size no ticket for A.US"
    assert tap.soft_note([a, b, w]) == ("A.US: the Top 10 pages show no ticket · B.US: only Top_10_Investments sizes a "
                                        "ticket")
