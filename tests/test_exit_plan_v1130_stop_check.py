"""exit_plan 1.13.0 [STOP-CHECK]: one word says whether the broker's stop matches the stop of record.

Outside review round 2 (8 Dec 2026), findings CG-46 and CG-47, and its five mandatory cases:
  T1  the page holds and a stop works at the broker at another level   -> a word that is not ALIGNED, both levels
  T2  a part fill                                                      -> the cover is judged on IBKR's own count
  T3  the broker's stop fills while the page holds under the state rule -> the sale is a fact
  T4  the capture is old or cannot be used                             -> NOT KNOWN: nothing is confirmed
  T5  an older record and a newer capture disagree                     -> the capture decides; the record is kept

C1   the mode and the knobs; off is the 1.12.0 page, value for value
C2   the price: ALIGNED within the tolerance, BROKER TIGHTER, BROKER LOOSER (T1)
C3   the cover: NO STOP, PART COVERED, OVER COVERED, PRICE NOT READ, SHARES DIFFER (T2)
C4   the facts: SOLD AT BROKER whatever the row reads (T3), NOT AT IBKR
C5   NOT KNOWN: no capture, an unusable one, an old one; an older tab's price is named and proves nothing (T4, CG-47)
C6   CONFLICT: the state rule's floor is a reading, a working stop is an order (CG-46)
C7   BY DECISION: a cash offer whose sale is the owner's own
C8   a row with no stop has no word; a class share is one share under both spellings
C9   the run: the column, the sentence, the counts, the ledger's word; the public log names nothing (T5)
C10  a provisional lot has its word, and its Why still opens with PROVISIONAL
C11  no sentence can be taken for another page's cue
C12  the workflow, the pins and the lean lane

Every symbol, price and share count here is invented.
"""
from __future__ import annotations

import datetime as dt
import re

import pytest
import yaml

from scripts import exit_plan as ep
from tests import test_exit_plan as base

NOW, TODAY, days, mk, Sheet, Book, ROOT = base.NOW, base.TODAY, base.days, base.mk, base.Sheet, base.Book, base.ROOT
AT = "2026-11-11 06:30"                                    # the capture below, in Riyadh


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EXIT_") or name == "TFB_CORPORATE_OFFERS_FILE":
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")           # 1.16.0: this suite's bars end weeks before its clock; the rule has its own suite
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)


def K(**over):
    k = ep.knobs()
    k["stop_check"] = "on"
    k.update(over)
    return k


def cap(positions=None, stops=None, closed=None, hours=1.0, **over):
    c = {"ok": True, "as_of": NOW - dt.timedelta(hours=hours), "positions": dict(positions or {}),
         "stops": dict(stops or {}), "closed_today": dict(closed or {})}
    c.update(over)
    return c


def ev(positions=None, stops=None, closed=None, **over):
    return ep.broker_evidence(cap(positions, stops, closed, **over), NOW, 30.0)


def row(stop=92.0, shares=10.0, **over):
    r = {"ok": True, "stop": stop, "shares": shares, "action": "HOLD", "why": []}
    r.update(over)
    return r


def check(stops, held=10.0, sym="QQA.US", k=None, **res):
    """The word and the sentence for one share IBKR holds `held` of, with `stops` working on it."""
    e = ev({sym: held} if held else {}, {sym: stops} if stops else {})
    return ep.stop_check(sym, row(**res), e, k or K())


# ----------------------------------------------------------------------------- C1
def test_c1_mode_knobs_and_off_is_the_1120_page(monkeypatch, capsys):
    k = ep.knobs()
    assert (k["stop_check"], k["stop_check_tol"]) == ("off", 1.0)
    for word, want in (("on", "on"), (" ON ", "on"), ("1", "on"), ("observe", "off"), ("", "off"), ("off", "off")):
        monkeypatch.setenv("TFB_EXIT_STOP_CHECK", word)
        assert ep.stop_check_mode() == want, word
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK_TOL_PCT", "0.5")
    assert ep.knobs()["stop_check_tol"] == 0.5
    monkeypatch.delenv("TFB_EXIT_STOP_CHECK")
    monkeypatch.delenv("TFB_EXIT_STOP_CHECK_TOL_PCT")
    assert ep.stop_check_rule(ep.knobs()) == "" and "Stop check" in ep.stop_check_rule(K())
    assert ep.PAGE_WIDTH == 17 and ep.STOP_CHECK_COLUMN == "Stop check" and len(set(ep.STOP_CHECK_WORDS)) == 13
    # off: no column, no sentence, no count - with a capture that would have much to say
    monkeypatch.setitem(base.SERIES, "QQA", [100.0] * 40)
    b = _book([("QQA.US", "10")])
    c = cap({"QQA.US": 10.0}, {"QQA.US": [(80.0, 4.0)]})
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, capture=c) == 0
    page = b.tabs["Exit_Plan"].values
    head = [r for r in page if r and r[0] == "Symbol"][0]
    assert head[:16][-1] == "Broker stop" and head[16:] == [""] and "Stop check" not in _text(b)   # a blank 17th
    assert "stop check" not in _text(b).lower() and "stop check" not in capsys.readouterr().out.lower()
    led = ep.parse_ledger(b.tabs["_Exit_Plan"].values)
    assert led[-1]["Symbol"] == "QQA.US" and led[-1]["Stop Check"] == ""            # the column is there, and blank


# ----------------------------------------------------------------------------- C2
def test_c2_the_price_aligned_tighter_looser():
    word, said = check([(92.0, 10.0)])
    assert word == "ALIGNED" and said == "at IBKR a stop at 92.00 on 10 share(s), at the stop of record 92.00 " \
                                         "(capture of %s Riyadh)" % AT
    assert check([(92.9, 6.0), (91.1, 4.0)])[0] == "ALIGNED"               # two orders, each inside 1 %
    assert check([(91.08, 10.0)])[0] == "ALIGNED" and check([(91.07, 10.0)])[0] == "BROKER LOOSER"   # 92 x 0.99
    assert check([(92.92, 10.0)])[0] == "ALIGNED" and check([(92.93, 10.0)])[0] == "BROKER TIGHTER"  # 92 x 1.01
    # T1: the page holds, a stop works at another level - the word says which way, the sentence gives both levels
    word, said = check([(88.0, 10.0)])
    assert word == "BROKER LOOSER"
    assert said == ("at IBKR a stop at 88.00 on 10 share(s), 4.3%% under the stop of record 92.00: between the two "
                    "levels only this page's close rule sells (capture of %s Riyadh)" % AT)
    word, said = check([(95.0, 10.0)])
    assert word == "BROKER TIGHTER"
    assert said == ("at IBKR a stop at 95.00 on 10 share(s), 3.3%% above the stop of record 92.00: the broker sells "
                    "first, during the session (capture of %s Riyadh)" % AT)
    # one order looser and one tighter: the weaker protection names the row
    word, said = check([(88.0, 5.0), (95.0, 5.0)])
    assert word == "BROKER LOOSER" and "stops from 88.00 to 95.00 on 10 share(s)" in said
    # the tolerance is the knob's
    assert check([(91.0, 10.0)], k=K(stop_check_tol=2.0))[0] == "ALIGNED"
    assert check([(91.9, 10.0)], k=K(stop_check_tol=0.0))[0] == "BROKER LOOSER"


# ----------------------------------------------------------------------------- C3
def test_c3_the_cover_is_judged_on_ibkrs_own_count():
    word, said = check([])
    assert word == "NO STOP" and said == ("no sell stop is working at IBKR on its 10 share(s) (capture of %s Riyadh); "
                                          "the stop of record is 92.00" % AT)
    word, said = check([(92.0, 6.0)])
    assert word == "PART COVERED" and said == (
        "at IBKR a stop at 92.00 on 6 share(s), of 10 held: 4 share(s) have no stop (capture of %s Riyadh); the stop "
        "of record is 92.00" % AT)
    word, said = check([(92.0, 10.0)], held=6.0, shares=6.0)
    assert word == "OVER COVERED" and "a stop that fills on the other 4 could open a short" in said
    word, said = check([(92.0, 6.0), (None, 4.0)])
    assert word == "PRICE NOT READ" and "the price not read on 4 of them" in said
    assert check([(None, 10.0)])[1].startswith("at IBKR a stop on 10 share(s), its price not read")
    # T2: a part fill. The ledger still lists 10, IBKR holds 6 and its stop now stands on 6: the stop matches the
    # shares that are left, and the word says the two counts differ
    word, said = check([(92.0, 6.0)], held=6.0)
    assert word == "SHARES DIFFER" and said.endswith(
        "; IBKR holds 6 share(s) and this page lists 10: a buy or a part sale the ledger does not carry yet")
    # ... and a stop left on all 10 after 4 were sold is the larger risk: it is named first, with the counts
    word, said = check([(92.0, 10.0)], held=6.0)
    assert word == "OVER COVERED" and said.endswith("; IBKR holds 6 share(s) and this page lists 10")
    # no stop on a position the ledger undercounts: NO STOP, on IBKR's 12
    word, said = check([], held=12.0)
    assert word == "NO STOP" and "on its 12 share(s)" in said and said.endswith("this page lists 10")
    # every other word carries the two counts as well
    assert check([(88.0, 6.0)], held=6.0)[0] == "BROKER LOOSER"
    assert check([(88.0, 6.0)], held=6.0)[1].endswith("; IBKR holds 6 share(s) and this page lists 10")


# ----------------------------------------------------------------------------- C4
def test_c4_a_sale_is_a_fact_and_a_share_held_elsewhere_is_not_read():
    # T3: the page holds under the state rule; IBKR shows the position closed today
    paused = row(state_pause=True, state_floor=85.0, action="HOLD")
    e = ev({}, {}, {"QQA.US": {"day_pnl_usd": -1.0, "price": 91.0}})
    word, said = ep.stop_check("QQA.US", paused, e, K())
    assert word == "SOLD AT BROKER" and said == (
        "IBKR shows the position closed today (0 shares, capture of %s Riyadh): the sale is a fact, whatever this "
        "row's action reads - record it in the ledger" % AT)
    # a stop left working on a closed position is said: with no shares it could open a short
    e2 = ev({}, {"QQA.US": [(92.0, 4.0)]}, {"QQA.US": {"day_pnl_usd": -1.0, "price": 91.0}})
    word, said = ep.stop_check("QQA.US", row(), e2, K())
    assert word == "SOLD AT BROKER" and said.endswith(
        "; a stop at 92.00 on 4 share(s) is still working on it, and with no shares left it could open a short")
    # a usable capture that holds none of it, and did not close it today
    word, said = ep.stop_check("1234.SR", row(), ev({"QQA.US": 10.0}), K())
    assert word == "NOT AT IBKR" and said == (
        "the IBKR capture of %s Riyadh holds none of it and shows no stop on it: a stop on it, if there is one, is "
        "at another broker and is not read here" % AT)
    # Codex P2 on #1220: no shares, no closing record of today (a sale at the entry price carries no profit or
    # loss for the day) - and a sell stop still working. It is at IBKR, and it is said with its shares
    word, said = ep.stop_check("QQA.US", row(), ev({}, {"QQA.US": [(92.0, 10.0)]}), K())
    assert word == "OVER COVERED" and said == (
        "at IBKR a stop at 92.00 on 10 share(s), and IBKR holds none of it (capture of %s Riyadh): with no shares "
        "under it the stop could open a short when it fills - if the position was sold, record the sale in the "
        "ledger" % AT)
    assert ep.stop_check("QQA.US", row(offer_held=True), ev({}, {"QQA.US": [(None, 4.0)]}), K())[0] == "OVER COVERED"


# ----------------------------------------------------------------------------- C5
def test_c5_without_a_usable_capture_nothing_is_confirmed():
    # T4: none, unreadable, old - the conditions under which capture_stops() gives None
    for c, why in ((None, "no IBKR capture was read"),
                   ({"ok": False, "reason": "capture time unreadable"},
                    "the IBKR capture could not be used (capture time unreadable)"),
                   ({"ok": True, "as_of": None}, "the IBKR capture could not be used (unreadable)"),
                   (cap({"QQA.US": 10.0}, {"QQA.US": [(92.0, 10.0)]}, ok=False, reason="capture has no orders list"),
                    "the IBKR capture could not be used (capture has no orders list)"),     # a time, and not usable
                   (cap({"QQA.US": 10.0}, {"QQA.US": [(92.0, 10.0)]}, hours=31.0),
                    "the newest IBKR capture is 31 h old (limit 30 h)")):
        e = ep.broker_evidence(c, NOW, 30.0)
        assert e == {"ok": False, "why": why} and (ep.capture_stops(c, NOW, 30.0) is None)
        assert ep.stop_check("QQA.US", row(), e, K()) == (
            "NOT KNOWN", "%s: no working order at the broker is confirmed" % why)
    assert ep.stop_check("QQA.US", row(), None, K())[0] == "NOT KNOWN"
    # the same capture inside the limit is evidence
    assert ep.broker_evidence(cap(hours=29.0), NOW, 30.0)["ok"] is True
    # CG-47: an older tab's price is a record, not a reading of today - it is named and the word stays NOT KNOWN
    word, said = ep.stop_check("QQA.US", row(), {"ok": False, "why": "no IBKR capture was read"}, K(), 92.0)
    assert word == "NOT KNOWN" and said == (
        "no IBKR capture was read: no working order at the broker is confirmed; the workbook's older broker tab "
        "shows 92.00, a record and not a reading of today")
    # ... and the evidence has no place for a fill: a capture's fills, or any other key, change nothing
    plain, with_fills = cap({"QQA.US": 10.0}), cap({"QQA.US": 10.0}, fills=[{"symbol": "QQA.US", "qty": 10.0}])
    assert ep.broker_evidence(plain, NOW) == ep.broker_evidence(with_fills, NOW)
    assert ep.stop_check("QQA.US", row(), ep.broker_evidence(with_fills, NOW), K())[0] == "NO STOP"


# ----------------------------------------------------------------------------- C6
def test_c6_a_floor_is_a_reading_and_a_working_stop_is_an_order():
    paused = dict(state_pause=True, state_floor=85.0)
    word, said = check([(88.0, 10.0)], **paused)
    assert word == "CONFLICT" and said == (
        "this page holds it under the state rule down to a close of 85.00 - a reading of this page, not an order - "
        "while at IBKR a stop at 88.00 on 10 share(s): the broker sells there, during the session, where this page "
        "would not; the stop of record is 92.00 (capture of %s Riyadh)" % AT)
    assert check([(92.0, 10.0)], **paused)[0] == "CONFLICT"        # at the stop of record: still above the floor
    assert check([(84.0, 5.0), (86.0, 5.0)], **paused)[0] == "CONFLICT"      # one order above the floor is enough
    # 1.13.1: on a held row the stops are set beside the floor - the close the page then sells on
    word, said = check([(85.0, 10.0)], **paused)
    assert word == "ALIGNED" and said == (
        "at IBKR a stop at 85.00 on 10 share(s), at the state rule's floor 85.00, the close this page sells on while "
        "the US market is in a shock and still falling; the stop of record 92.00 is held (capture of %s Riyadh)" % AT)
    assert check([(85.85, 10.0)], **paused)[0] == "ALIGNED" and check([(85.86, 10.0)], **paused)[0] == "CONFLICT"
    assert check([(84.15, 10.0)], **paused)[0] == "ALIGNED"                          # 85 x 0.99
    word, said = check([(84.14, 10.0)], **paused)
    assert word == "BROKER LOOSER" and said == (
        "at IBKR a stop at 84.14 on 10 share(s), 1.0%% under the state rule's floor 85.00, the close this page sells "
        "on while the US market is in a shock and still falling: between the two levels only this page's close rule "
        "sells (capture of %s Riyadh)" % AT)
    word, said = check([(85.0, 6.0)], held=6.0, **paused)
    assert word == "SHARES DIFFER" and said.startswith("at IBKR a stop at 85.00 on 6 share(s), at the state rule's "
                                                       "floor 85.00") and said.endswith("not carry yet")
    # a row the rule does not hold is set beside its stop of record, as in 1.13.0
    assert check([(85.0, 10.0)])[0] == "BROKER LOOSER" and check([(85.0, 10.0)], state_floor=85.0)[0] == "BROKER LOOSER"
    # the cover comes first: with no stop, or one on part of the shares, that is the word
    assert check([], **paused)[0] == "NO STOP" and check([(88.0, 6.0)], **paused)[0] == "PART COVERED"
    # the rule itself marks the row: a first stop reached on a falling shock day, above the floor
    k = ep.knobs()
    k["state_mode"] = "enforce"
    bars = mk([100.0] * 30 + [98.0, 96.0, 94.0, 91.5])
    falling = {"state": "shock", "rising": False, "deep": False, "label": "drawdown"}
    res = ep.exit_levels("QQA.US", 100.0, bars[29][0], bars, {"state_now": falling}, {}, k, TODAY)
    assert res["action"] == "HOLD" and res["state_pause"] is True and res["state_floor"] == 85.0
    sold = ep.exit_levels("QQA.US", 100.0, bars[29][0], bars, {}, {}, k, TODAY)
    assert sold["action"] == "SELL" and "state_floor" not in sold and "state_pause" not in sold


# ----------------------------------------------------------------------------- C7
def test_c7_a_cash_offer_whose_sale_is_the_owners_own():
    word, said = check([], offer_held=True)
    assert word == "BY DECISION" and said == (
        "the holding is under a cash offer and its sale is the owner's own: no stop is asked for; working at IBKR: "
        "no stop (capture of %s Riyadh)" % AT)
    word, said = check([(88.0, 10.0)], offer_held=True)
    assert word == "BY DECISION" and "working at IBKR: a stop at 88.00 on 10 share(s)" in said
    # the facts still come first
    e = ev({}, {}, {"QQA.US": {"day_pnl_usd": 2.0, "price": 16.0}})
    assert ep.stop_check("QQA.US", row(offer_held=True), e, K())[0] == "SOLD AT BROKER"


# ----------------------------------------------------------------------------- C8
def test_c8_no_stop_no_word_and_a_class_share_is_one_share():
    e = ev({"QQA.US": 10.0})
    assert ep.stop_check("QQA.US", {"ok": False, "action": "NO RULE", "why": []}, e, K()) == ("", "")
    assert ep.stop_check("QQA.US", {"ok": True, "stop": None}, e, K()) == ("", "")
    # the workbook's 'QQQ-B.US' and the broker's 'QQQ.B'
    e = ev({"QQQ.B": 10.0}, {"QQQ.B": [(92.0, 10.0)]})
    assert ep.stop_check("QQQ-B.US", row(), e, K())[0] == "ALIGNED"
    assert ep.stop_check("QQQ.B", row(), e, K())[0] == "ALIGNED"
    # an order with no shares left is no order: it neither covers a share nor leaves a price unread
    assert check([(92.0, 0.0)])[0] == "NO STOP"
    assert check([(92.0, 10.0), (None, 0.0), (80.0, None)])[0] == "ALIGNED"
    # the counts line: the words in the module's order, lower case, no symbol
    rows = [{"stop_check": w} for w in ("NO STOP", "ALIGNED", "ALIGNED", "BROKER LOOSER", "")] + [{}]
    assert ep.stop_check_counts(rows) == "2 aligned, 1 broker looser, 1 no stop"
    assert ep.stop_check_counts([{}, {"stop_check": ""}]) == ""


# ----------------------------------------------------------------------------- C9
def _book(lots, orders=None, account=None, port_extra=()):
    head = ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"]
    buy = days(30)[29].isoformat()
    tabs = {"_Portfolio_CostBasis": Sheet([head] + [[s, "Name " + s[:3], "USD", "Active", buy, "100", q]
                                                    for s, q in lots]),
            "My_Portfolio": Sheet([["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)",
                                    "Forecast Reliability Score"]]
                                  + [[s, "Name " + s[:3], "Equity", 100, "", ""] for s, _q in lots]
                                  + list(port_extra)),
            "_Daily_Plan": Sheet([["Plan Date", "Kind", "Symbol", "Entry", "Qty", "Stop", "Status", "Ccy"]])}
    if orders is not None:
        tabs["_IBKR_Orders"] = Sheet(orders)
        tabs["_IBKR_Account"] = Sheet(account)
    return Book(tabs)


def _text(b):
    return "\n".join(" | ".join(str(c) for c in r) for r in b.tabs["Exit_Plan"].values)


def _rows(b):
    page = b.tabs["Exit_Plan"].values
    hi = [i for i, r in enumerate(page) if r and r[0] == "Symbol" and "Why" in r][0]
    out = {}
    for r in page[hi + 1:]:
        if not r or not r[0] or " " in str(r[0]):
            break
        out[r[0]] = dict(zip(page[hi], list(r) + [""] * (len(page[hi]) - len(r))))
    return out


LOTS = [("QQA.US", "10"), ("QQB.US", "10"), ("QQC.US", "10"), ("QQD.US", "10")]


def test_c9_the_run_the_page_the_ledger_and_the_public_log(monkeypatch, capsys):
    for y in ("QQA", "QQB", "QQC", "QQD"):
        monkeypatch.setitem(base.SERIES, y, [100.0] * 40)       # flat, a 3 % ATR: the first stop is 91.00
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("GITHUB_ACTIONS", "true")                # the public log
    c = cap({"QQA.US": 10.0, "QQB.US": 10.0, "QQC.US": 10.0},
            {"QQA.US": [(91.0, 10.0)], "QQC.US": [(87.0, 10.0)]})
    b = _book(LOTS)
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, capture=c) == 0
    out = capsys.readouterr().out
    rows = _rows(b)
    assert [rows[s]["Stop check"] for s, _q in LOTS] == ["ALIGNED", "NO STOP", "BROKER LOOSER", "NOT AT IBKR"]
    head = [r for r in b.tabs["Exit_Plan"].values if r and r[0] == "Symbol" and "Why" in r][0]
    assert head[15:17] == ["Broker stop", "Stop check"] and len(head) == 17
    assert "stop check" not in rows["QQA.US"]["Why"]                               # ALIGNED: the word is enough
    assert "stop check NO STOP: no sell stop is working at IBKR on its 10 share(s)" in rows["QQB.US"]["Why"]
    assert ("stop check BROKER LOOSER: at IBKR a stop at 87.00 on 10 share(s), 4.4% under the stop of record 91.00"
            in rows["QQC.US"]["Why"])
    assert "is under the plan's" not in rows["QQC.US"]["Why"]                      # one sentence, not two
    assert ("stop check NOT AT IBKR: the IBKR capture of %s Riyadh holds none of it and shows no stop on it" % AT
            in rows["QQD.US"]["Why"])
    assert rows["QQC.US"]["Stop"] == "91.00" and rows["QQC.US"]["Broker stop"] == "87.00"   # no level has moved
    assert rows["QQC.US"]["Action"] == "HOLD"
    text = _text(b)
    assert "stop check: 1 aligned, 1 broker looser, 1 no stop, 1 not at ibkr" in text
    assert "Stop check: the stop orders working at IBKR (the hourly capture) against the stop of record" in text
    assert ("never an order; on a row that rule holds, the stops are set beside the floor, the close this page then "
            "sells on.") in text                                                       # 1.13.2
    # the public log: the counts, and no symbol, price or share count
    assert "stop check (1.13.0, on): 1 aligned, 1 broker looser, 1 no stop, 1 not at ibkr" in out
    assert not re.search(r"QQ[A-D]|91\.00|87\.00", out)
    # the ledger records the word of each booked lot
    led = {r["Symbol"]: r["Stop Check"] for r in ep.parse_ledger(b.tabs["_Exit_Plan"].values)}
    assert led == {"QQA.US": "ALIGNED", "QQB.US": "NO STOP", "QQC.US": "BROKER LOOSER", "QQD.US": "NOT AT IBKR"}
    # the levels and the actions are those of the rule off
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "off")
    b0 = _book(LOTS)
    assert ep.run(False, False, book=b0, now=NOW, opener=base.opener, capture=c) == 0
    plain = _rows(b0)
    for s, _q in LOTS:
        for name in ("Qty", "Entry", "Stop", "Was", "Target", "Action", "Broker stop"):
            assert rows[s][name] == plain[s][name], (s, name)
        assert rows[s]["Why"].split("; stop check ")[0] == plain[s]["Why"].replace(
            "; broker stop 87.00 is under the plan's 91.00", "")
    assert "broker stop 87.00 is under the plan's 91.00" in plain["QQC.US"]["Why"]   # the 1.0.0 note, with the rule off


def test_c9b_a_newer_capture_decides_and_the_older_record_is_kept(monkeypatch, capsys):
    """T5: the workbook's broker tab says one stop, a newer capture another. The capture decides the word and the
    broker stop; the tab is read and never written. With no usable capture the tab's price is shown as it was
    before - and the word says nothing is confirmed."""
    monkeypatch.setitem(base.SERIES, "QQA", [100.0] * 40)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    orders = [["symbol", "side", "type", "qty", "price", "status", "as_of"],         # 1.14.2: the orders' own time
              ["QQA", "SELL", "STOP", 10, 80.0, "Submitted", "2026-11-10 18:00"]]
    account = [["as_of", "2026-11-10 18:00"]]                   # 13.5 h before the run: inside the tab's own limit
    b = _book([("QQA.US", "10")], orders, account)
    c = cap({"QQA.US": 10.0}, {"QQA.US": [(91.0, 10.0)]})
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, capture=c) == 0
    r = _rows(b)["QQA.US"]
    assert (r["Broker stop"], r["Stop check"]) == ("91.00", "ALIGNED")
    assert "broker orders from the IBKR capture of %s Riyadh" % AT in _text(b)
    assert b.tabs["_IBKR_Orders"].updates == 0 and b.tabs["_IBKR_Account"].updates == 0
    assert b.tabs["_IBKR_Orders"].values == orders                                   # the older record stands
    # the capture cannot be used: the tab's price is on the page, as a record
    b2 = _book([("QQA.US", "10")], orders, account)
    assert ep.run(False, False, book=b2, now=NOW, opener=base.opener,
                  capture={"ok": False, "reason": "capture time unreadable"}) == 0
    r2 = _rows(b2)["QQA.US"]
    assert (r2["Broker stop"], r2["Stop check"]) == ("80.00", "NOT KNOWN")
    assert ("stop check NOT KNOWN: the IBKR capture could not be used (capture time unreadable): no working order at "
            "the broker is confirmed; the workbook's older broker tab shows 80.00, a record and not a reading of "
            "today") in r2["Why"]
    assert "stop check (1.13.0, on): 1 not known - the IBKR capture could not be used" in capsys.readouterr().out
    # no capture at all (a run on a book that is not the live one reads none)
    b3 = _book([("QQA.US", "10")])
    assert ep.run(False, False, book=b3, now=NOW, opener=base.opener) == 0
    assert _rows(b3)["QQA.US"]["Stop check"] == "NOT KNOWN"


def test_c9c_the_state_rule_holds_and_a_stop_works_above_its_floor(monkeypatch):
    """CG-46 on a whole run: the stop of record, the state rule's floor and the stop at IBKR are three levels."""
    slide = [100.0] * 30 + [100.0 * (1 - 0.09 * (i + 1) / 15) for i in range(15)]    # to 91: under the first stop
    monkeypatch.setitem(base.SERIES, "QQA", slide)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("TFB_EXIT_STATE", "enforce")
    monkeypatch.setenv("TFB_EXIT_BROKER_FLOOR", "off")          # the stop of record stays this page's own
    falling = {"state": "shock", "rising": False, "deep": False, "label": "drawdown"}
    states = {"ok": True, "by_day": {d: dict(falling) for d in days(45)}, "last": days(45)[-1]}
    mkt = {"us": {"label": "drawdown", "day": dt.date(2026, 11, 10), "text": "the US market in a drawdown"}}
    c = cap({"QQA.US": 10.0}, {"QQA.US": [(88.0, 10.0)]})
    b = _book([("QQA.US", "10")])
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, capture=c, states=states, market=mkt,
                  market_closes={"us": [(d, 100.0) for d in days(45)]}) == 0
    r = _rows(b)["QQA.US"]
    assert (r["Action"], r["Stop check"], r["Broker stop"]) == ("HOLD", "CONFLICT", "88.00")
    assert "the state rule does not sell it while the close stays above 85.00" in r["Why"]      # the rule's own words
    assert ("stop check CONFLICT: this page holds it under the state rule down to a close of 85.00 - a reading of "
            "this page, not an order - while at IBKR a stop at 88.00 on 10 share(s)") in r["Why"]
    assert ep.parse_ledger(b.tabs["_Exit_Plan"].values)[-1]["Stop Check"] == "CONFLICT"
    # 1.13.1: the owner moves the broker's stop to the floor - the row reads ALIGNED and its Why has no new sentence
    c2 = cap({"QQA.US": 10.0}, {"QQA.US": [(85.0, 10.0)]})
    b2 = _book([("QQA.US", "10")])
    assert ep.run(False, False, book=b2, now=NOW, opener=base.opener, capture=c2, states=states, market=mkt,
                  market_closes={"us": [(d, 100.0) for d in days(45)]}) == 0
    r2 = _rows(b2)["QQA.US"]
    assert (r2["Action"], r2["Stop check"], r2["Broker stop"]) == ("HOLD", "ALIGNED", "85.00")
    assert "stop check" not in r2["Why"]
    # 1.13.2: the row's own note sets the stop where its word does - at the floor, not "under the plan's"
    assert "broker stop 85.00 is at the state rule's floor 85.00 (the stop of record 91.00 is held)" in r2["Why"]
    assert "is under the plan's" not in r2["Why"] and "is under the plan's" not in r["Why"]
    assert r2["Why"].count("broker stop ") == 1                 # one note, in the place the 1.0.0 note had
    assert ep.held_stop_note({"broker_stop": 1234.5, "state_floor": 1230.0, "stop": 1400.0}) == (
        "broker stop 1,234.50 is at the state rule's floor 1,230.00 (the stop of record 1,400.00 is held)")
    # the page this run wrote is the one today_action_plan 1.15.0 reads: its floor sentence is unchanged
    assert "the state rule does not sell it while the close stays above 85.00" in r2["Why"]
    # a stop within the tolerance of the floor is the same stop: the note still names the floor
    c3 = cap({"QQA.US": 10.0}, {"QQA.US": [(84.50, 10.0)]})
    b3 = _book([("QQA.US", "10")])
    assert ep.run(False, False, book=b3, now=NOW, opener=base.opener, capture=c3, states=states, market=mkt,
                  market_closes={"us": [(d, 100.0) for d in days(45)]}) == 0
    r3 = _rows(b3)["QQA.US"]
    assert r3["Stop check"] == "ALIGNED" and (
        "broker stop 84.50 is at the state rule's floor 85.00 (the stop of record 91.00 is held)") in r3["Why"]
    # with the rule off the 1.12.0 page stands: no word, and the 1.0.0 note as it was
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "off")
    b4 = _book([("QQA.US", "10")])
    assert ep.run(False, False, book=b4, now=NOW, opener=base.opener, capture=c2, states=states, market=mkt,
                  market_closes={"us": [(d, 100.0) for d in days(45)]}) == 0
    r4 = _rows(b4)["QQA.US"]
    assert "broker stop 85.00 is under the plan's 91.00" in r4["Why"] and "at the state rule's floor" not in r4["Why"]


# ----------------------------------------------------------------------------- C10
def test_c10_a_provisional_lot_has_its_word(monkeypatch):
    monkeypatch.setitem(base.SERIES, "QQA", [100.0] * 40)
    monkeypatch.setitem(base.SERIES, "QQN", [100.0] * 40)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    monkeypatch.setenv("TFB_EXIT_CAPTURE_LOTS", "on")
    c = cap({"QQA.US": 10.0, "QQN.US": 5.0}, {"QQA.US": [(91.0, 10.0)]},
            lots={"QQA.US": {"qty": 10.0, "avg": 100.0, "ccy": "USD"},
                  "QQN.US": {"qty": 5.0, "avg": 100.0, "ccy": "USD"}})
    b = _book([("QQA.US", "10")], port_extra=[["QQN.US", "Name QQN", "Equity", 100, "", ""]])
    assert ep.run(False, False, book=b, now=NOW, opener=base.opener, capture=c) == 0
    rows = _rows(b)
    assert rows["QQA.US"]["Stop check"] == "ALIGNED" and rows["QQN.US"]["Stop check"] == "NO STOP"
    assert rows["QQN.US"]["Why"].startswith(ep.PROVISIONAL)
    assert "stop check NO STOP: no sell stop is working at IBKR on its 5 share(s)" in rows["QQN.US"]["Why"]
    # a provisional lot is never a ledger row, so its word is on the page only
    assert [r["Symbol"] for r in ep.parse_ledger(b.tabs["_Exit_Plan"].values)] == ["QQA.US"]


# ----------------------------------------------------------------------------- C11
def test_c11_no_sentence_can_be_taken_for_another_pages_cue():
    """The Today Action Plan reads a raise from an arrow in the Why and the state rule's floor from its own sentence;
    the risk watch reads a manual offer from its own. No stop-check sentence may carry any of them."""
    tap = (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8")
    assert 'STATE_PAUSE = re.compile(r"the state rule does not sell it while the close stays above' in tap
    assert '_RAISE_RE = re.compile(r"(?:' + chr(92) + 'u2192|->)' in tap
    assert "var RW_OFFER_RE_ = /the sale is the owner's manual decision/i;" in (
        ROOT / "apps_script/32_Risk_Watch.gs").read_text(encoding="utf-8")
    paused = dict(state_pause=True, state_floor=85.0)
    said = [check(s, **kw)[1] for s, kw in (
        ([(92.0, 10.0)], {}), ([(88.0, 10.0)], {}), ([(95.0, 10.0)], {}), ([], {}), ([(92.0, 6.0)], {}),
        ([(None, 10.0)], {}), ([(88.0, 10.0)], paused), ([], dict(offer_held=True)),
        ([(88.0, 10.0)], dict(offer_held=True)), ([(92.0, 6.0)], dict(held=6.0)), ([(92.0, 10.0)], dict(held=6.0)))]
    said += [ep.stop_check("QQA.US", row(), ev({}, {}, {"QQA.US": {}}), K())[1],
             ep.stop_check("QQA.US", row(), ev({}), K())[1],
             ep.stop_check("QQA.US", row(), ev({}, {"QQA.US": [(92.0, 10.0)]}), K())[1],
             ep.stop_check("QQA.US", row(), None, K(), 80.0)[1]]
    assert len(said) == 15 and all(said)
    for s in said:
        assert "->" not in s and chr(0x2192) not in s, s
        assert "the state rule does not sell it while the close stays above" not in s, s
        assert "the sale is the owner's manual decision" not in s, s
        assert "raise the stop" not in s and ";" not in s.replace("; IBKR holds", "").replace(
            "; the stop of record", "").replace("; working at IBKR", "").replace("; the workbook's", "").replace(
            "; a stop at", ""), s


# ----------------------------------------------------------------------------- C12
def test_c12_workflow_pins_and_lane():
    raw = (ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_EXIT_STOP_CHECK"] == "${{ vars.TFB_EXIT_STOP_CHECK || 'on' }}"
    assert env["TFB_EXIT_STOP_CHECK_TOL_PCT"] == "${{ vars.TFB_EXIT_STOP_CHECK_TOL_PCT || '1' }}"
    assert "# VERSION 1.13.0 (2026-12-08)" in raw and "# VERSION 1.12.0 (2026-12-06)" in raw
    doc = ep.__doc__ or ""
    assert ep.__version__ in ("1.13.0", "1.13.1", "1.13.2", "1.14.0", "1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.17.0") and "1.13.0 (8 Dec 2026)" in doc
    assert "1.13.0 (8 Dec 2026): ONE WORD SAYS WHETHER THE BROKER'S STOP MATCHES THE STOP OF RECORD [STOP-CHECK]" in doc
    for w in ep.STOP_CHECK_WORDS:
        assert "      %s " % w in doc or "      %s\n" % w in doc, w                  # every word is in the header
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    assert "tests/test_exit_plan_v1130_stop_check.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    # the Today Action Plan's tolerance is the same number, so the two pages call the same stop the same
    tap = yaml.safe_load((ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8"))
    tenv = {}
    for job in tap["jobs"].values():
        for st in job.get("steps", []):
            tenv.update(st.get("env") or {})
    assert tenv["TFB_TAP_STOP_TOL_PCT"] == "${{ vars.TFB_TAP_STOP_TOL_PCT || '1' }}"
    # the commit sheet is in the evidence folder
    assert (ROOT / "docs/evidence/TFB_Commit_Sheet_exit_plan_1.13.0_Stop_Check_2026-12-08.md").is_file()
