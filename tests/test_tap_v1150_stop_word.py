"""today_action_plan 1.15.0 [STOP-WORD]: the holdings table shows the Exit Plan's own stop-check word.

Outside review of 9 Dec 2026: a holding the Exit Plan's state rule held, with its broker stop at the rule's floor,
read ALIGNED on the Exit Plan and "broker stop below the plan" on this page - two readings of one working order.
Every symbol, price and share count below is invented.
"""
from __future__ import annotations

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import NOW, ROOT, Sheet, _env, cards, full_book, ib_capture, ib_order  # noqa: F401

HEAD = ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %", "Gain at high (R)",
        "Stop", "Was", "Target", "Action", "Why", "Broker stop", "Stop check"]
PAUSE = ("last close 91.50 is at or below the first stop 92.00 on a day the US market is in a shock and still falling: "
         "the state rule does not sell it while the close stays above 85.00 (15% under the entry); the stop of record "
         "is unchanged, and a stop order working at the broker still fills; broker stop 85.00 is at the state rule's "
         "floor 85.00 (the stop of record 92.00 is held)")
CAP_AT = "2026-11-12 08:41"
LINE = "STOP CHECK - the Exit Plan's word per holding · IBKR capture of %s Riyadh: " % CAP_AT
POS = [("QQA", 10), ("QQB", 20), ("QQC", 20), ("QQD", 30)]
RAISE_A = "The broker stop on QQA.US (85.00) is below the plan's stop (92.00): raise it for all 10 shares."
RAISE_D = "The broker stop on QQD.US (29.00) is below the plan's stop (30.00): raise it for all 30 shares."


def rows(a_live="", a_word="ALIGNED", a_bs="85.00", b_word="ALIGNED", c_word="NO STOP", d_word="BROKER LOOSER",
         c_bs="unknown"):
    """QQA: held by the state rule (stop of record 92.00, floor 85.00); QQB: a plain aligned row; QQC: no stop at
    the broker; QQD: a stop under the stop of record; QQF: a holding with no rule."""
    return [["QQA.US", "Name A", "10", "100.00", "91.50", a_live, "-8.5", "101", "2.0", "0.1", "92.00", "92.00",
             "108.00", "HOLD", PAUSE, a_bs, a_word],
            ["QQB.US", "Name B", "20", "48.00", "55.00", "", "+14.6", "56", "2.0", "1.2", "50.00", "50.00", "58.00",
             "HOLD", "+1.2R at the high", "50.00", b_word],
            ["QQC.US", "Name C", "20", "42.00", "44.00", "", "+4.8", "45", "2.0", "0.4", "40.00", "40.00", "46.00",
             "HOLD", "+0.4R at the high", c_bs, c_word],
            ["QQD.US", "Name D", "30", "31.00", "33.00", "", "+6.5", "34", "2.0", "0.5", "30.00", "30.00", "35.00",
             "HOLD", "+0.5R at the high", "29.00", d_word],
            ["QQF.SR", "Sukuk F", "10", "", "", "", "", "", "", "", "", "", "", "NO RULE", "fixed income", "", ""]]


def page(table, width=17, capture=True):
    head = "As of 2026-11-12 08:45 Riyadh · daily bars to 2026-11-11"
    if capture:
        head += " · broker orders from the IBKR capture of %s Riyadh" % CAP_AT
    return ([["EXIT PLAN - stop and target per holding, reviewed after every close"], [head], ["Rule: ..."],
             ["Today: HOLD 4"], [], ["HOLDINGS (%d)" % len(table)], HEAD[:width]] + [r[:width] for r in table]
            + [[], ["TODAY'S PLAN PICKS - per-stock levels (0)"], ["Symbol", "Entry", "Plan stop"]])


def stop(sym, px, n):
    return ib_order("Sell %d %s" % (n, sym), "STOP", "SELL", "STP %s, GTC" % px if px != "?" else "STP, GTC", n)


def stops(a="85.00", b="50.00", c=None, d="29.00"):
    return [stop(sym, px, n) for sym, px, n in (("QQA", a, 10), ("QQB", b, 20), ("QQC", c, 20), ("QQD", d, 30)) if px]


LATER = "2026-11-12T08:55:00+03:00"                # a capture after the one the Exit Plan judged (08:41)
OWN = " (this page's own capture; the Exit Plan read %s)"
APART = " · 1 read otherwise by this page's own capture (see the Note)"


def later(orders=None, positions=None):
    return ib_capture(stops() if orders is None else orders, POS if positions is None else positions, at=LATER)


class Run:
    def __init__(self, table, capture="same", width=17, sheet=None, head_capture=True):
        if capture == "same":
            capture = ib_capture(stops(), POS)
        self.book = full_book(Exit_Plan=sheet or Sheet(page(table, width, head_capture)))
        assert tap.run_once(False, book=self.book, now=NOW, capture=capture) == 0
        self.page = self.book.tabs["Today_Action_Plan"].values
        b = [i for i, r in enumerate(self.page) if str(r[0]).startswith("B. HOLDINGS")][0]
        self.notes = {}
        for r in self.page[b + 2:]:
            if not r[0]:
                break
            self.notes[r[0]] = r[9]
        self.steps = dict((c[1].split(" ")[0], c[2]) for c in cards(self.page) if c[1].startswith("QQ"))
        self.line = ([r[0] for r in self.page if str(r[0]).startswith("STOP CHECK")] or [""])[0]
        fin = self.book.tabs["Final_Decisions"].values
        self.order = dict((r[0], r[-1]) for r in fin[1:] if str(r[0]).startswith("QQ"))
        self.do = dict((r[0], r[2]) for r in fin[1:] if str(r[0]).startswith("QQ"))


# ----------------------------------------------------------------------------- readers
def test_s1_the_word_is_a_word_and_nothing_else():
    assert tap.stop_check_word("ALIGNED") == "ALIGNED" and tap.stop_check_word("  broker   looser ") == "BROKER LOOSER"
    assert tap.stop_check_word("by decision") == "BY DECISION" and tap.stop_check_word("Not Known") == "NOT KNOWN"
    for bad in ("", None, "85.00", 85, "#REF!", "#N/A", "OK", "A", "ALIGNED.", "NO STOP: none", "=A1", "STOP 2",
                "A WORD THAT RUNS ON AND ON FOR A WHOLE SENTENCE", "unknown-word"):
        assert tap.stop_check_word(bad) == "", bad
    assert set(tap.STOP_WORDS) == set(__import__("scripts.exit_plan", fromlist=["x"]).STOP_CHECK_WORDS)   # one list
    assert list(tap.STOP_WORDS) == list(__import__("scripts.exit_plan", fromlist=["x"]).STOP_CHECK_WORDS)  # one order
    assert tap.STOP_WORD_COLUMN == "Stop check"


def test_s1_the_capture_time_is_read_from_the_exit_plans_headline():
    assert tap.exit_capture_at(page(rows())) == CAP_AT
    assert tap.exit_capture_at(page(rows(), capture=False)) == "" and tap.exit_capture_at([]) == ""
    low = [["x"]] * 4 + [["broker orders from the IBKR capture of 2026-11-12 08:41 Riyadh"]]
    assert tap.exit_capture_at(low) == ""                                       # the headline, not a row of the table
    assert tap.exit_capture_at([["IBKR capture of yesterday Riyadh"]]) == ""


def test_s1_read_holdings_carries_the_word():
    hold = tap.read_holdings(page(rows()))
    assert [(h["symbol"], h["stop_check"]) for h in hold] == [
        ("QQA.US", "ALIGNED"), ("QQB.US", "ALIGNED"), ("QQC.US", "NO STOP"), ("QQD.US", "BROKER LOOSER"), ("QQF.SR", "")]
    old = tap.read_holdings(page(rows(), width=16))                             # the page before exit_plan 1.13.0
    assert [h["stop_check"] for h in old] == [""] * 5 and old[0]["broker_stop"] == 85.0
    odd = tap.read_holdings(page(rows(a_word="#REF!", b_word="50.00")))
    assert [h["stop_check"] for h in odd][:2] == ["", ""]


# ----------------------------------------------------------------------------- the word stands, or it does not
def _h(word, stop=50.0, qty=20.0, why="+1.2R at the high", **more):
    h = {"symbol": "QQB.US", "qty": qty, "stop": stop, "last": 55.0, "action": "HOLD", "why": why, "stop_check": word,
         "broker_stop": 50.0, "broker_cover": 20.0}
    h.update(more)
    return h


def _ev(rows_=((50.0, 20.0),), held=20.0, closed=False, ok=True):
    """exit_plan.broker_evidence() of an invented capture: the stop orders and the shares of QQB."""
    if not ok:
        return {"ok": False, "why": "no IBKR capture was read"}
    return {"ok": True, "why": "", "at": "2026-11-12 08:55", "positions": {"QQB": held} if held else {},
            "stops": {"QQB": list(rows_)} if rows_ else {}, "closed": {"QQB"} if closed else set()}


def test_s2_this_page_judges_its_capture_with_the_exit_plans_own_rule():
    own = tap.own_stop_word
    assert own(_h("ALIGNED"), _ev(), 1.0) == "ALIGNED"
    assert own(_h("ALIGNED"), _ev(((50.3, 20.0),)), 1.0) == "ALIGNED"                    # inside the tolerance
    assert own(_h("ALIGNED"), _ev(((49.0, 20.0),)), 1.0) == "BROKER LOOSER"
    assert own(_h("ALIGNED"), _ev(((52.0, 20.0),)), 1.0) == "BROKER TIGHTER"
    assert own(_h("ALIGNED"), _ev(()), 1.0) == "NO STOP"
    assert own(_h("ALIGNED"), _ev(((50.0, 12.0),)), 1.0) == "PART COVERED"
    assert own(_h("ALIGNED"), _ev(((None, 20.0),)), 1.0) == "PRICE NOT READ"
    assert own(_h("ALIGNED"), _ev(held=25.0, rows_=((50.0, 25.0),)), 1.0) == "SHARES DIFFER"
    assert own(_h("ALIGNED"), _ev(held=0.0, rows_=(), closed=True), 1.0) == "SOLD AT BROKER"
    assert own(_h("ALIGNED"), _ev(held=0.0, rows_=()), 1.0) == "NOT AT IBKR"
    # Codex P2 on #1227: more stops than shares, the lowest price unchanged - and the other way round
    assert own(_h("ALIGNED"), _ev(((50.0, 20.0), (50.0, 20.0))), 1.0) == "OVER COVERED"
    assert own(_h("OVER COVERED"), _ev(), 1.0) == "ALIGNED"
    assert own(_h("ALIGNED"), _ev(((50.0, 10.0), (53.0, 10.0))), 1.0) == "BROKER TIGHTER"   # the highest stop moved
    # what the rule takes from the Exit Plan's decision is read from its page
    assert own(_h("BY DECISION"), _ev(()), 1.0) == "BY DECISION" and own(_h("BY DECISION"), _ev(), 1.0) == "BY DECISION"
    assert own(_h("BY DECISION"), _ev(held=0.0, rows_=(), closed=True), 1.0) == "SOLD AT BROKER"
    held = _h("ALIGNED", stop=92.0, qty=10.0, why=PAUSE)                                 # floor 85.00
    assert own(held, _ev(((85.0, 10.0),), held=10.0), 1.0) == "ALIGNED"
    assert own(held, _ev(((92.0, 10.0),), held=10.0), 1.0) == "CONFLICT"                 # at the stop of record
    assert own(held, _ev(((85.0, 5.0), (90.0, 5.0)), held=10.0), 1.0) == "CONFLICT"      # one of two stops
    assert own(held, _ev(((80.0, 10.0),), held=10.0), 1.0) == "BROKER LOOSER"
    assert own(dict(held, why="+0.1R at the high"), _ev(((85.0, 10.0),), held=10.0), 1.0) == "BROKER LOOSER"
    # the tolerance is this page's
    assert own(_h("ALIGNED"), _ev(((49.0, 20.0),)), 3.0) == "ALIGNED"
    # nothing to judge
    assert own(_h("ALIGNED"), None, 1.0) == "" and own(_h("ALIGNED"), _ev(ok=False), 1.0) == ""
    assert own(_h("ALIGNED", stop=None), _ev(), 1.0) == ""


def test_s2_the_word_stands_or_this_pages_capture_gives_another():
    settle = tap.settle_stop_word
    assert settle(_h("ALIGNED"), _ev(), False, 1.0) == ("ALIGNED", "")                   # a later capture, same word
    assert settle(_h("ALIGNED"), _ev(()), False, 1.0) == ("", "NO STOP")                 # a later capture, another
    assert settle(_h("ALIGNED"), _ev(((50.0, 20.0), (50.0, 20.0))), False, 1.0) == ("", "OVER COVERED")
    assert settle(_h("OVER COVERED"), _ev(), False, 1.0) == ("", "ALIGNED")
    assert settle(_h("NOT KNOWN"), _ev(), False, 1.0) == ("", "ALIGNED")                 # the Exit Plan had no capture
    assert settle(_h("NO STOP"), _ev(), False, 1.0) == ("", "ALIGNED")                   # a stop placed since
    assert settle(_h("SOLD AT BROKER"), _ev(), False, 1.0) == ("", "ALIGNED")            # the shares are there
    # the very capture the Exit Plan judged: its word, as it is
    assert settle(_h("ALIGNED"), _ev(()), True, 1.0) == ("ALIGNED", "")
    # no usable capture read here: the word is the only reading
    for word in tap.STOP_WORDS:
        assert settle(_h(word), None, False, 1.0) == (word, ""), word
        assert settle(_h(word), _ev(ok=False), False, 1.0) == (word, ""), word
    # a word of a later Exit Plan is shown as it is; no word, no reading
    assert settle(_h("LATER WORD"), _ev(()), False, 1.0) == ("LATER WORD", "")
    assert settle(_h(""), _ev(()), False, 1.0) == ("", "") and settle({"symbol": "QQB.US"}, _ev(), False, 1.0) == ("", "")


# ----------------------------------------------------------------------------- the Note
def test_s3_the_note_is_the_word_with_what_it_means_here():
    note = tap.stop_word_note
    assert note(_h("ALIGNED"), "ALIGNED") == ("ALIGNED: stop in place", "ok")
    assert note(_h("NO STOP"), "NO STOP") == ("NO STOP: no stop at IBKR", "bad")
    assert note(_h("BROKER LOOSER"), "BROKER LOOSER") == ("BROKER LOOSER: broker stop below the plan", "warn")
    assert note(_h("PART COVERED"), "PART COVERED") == ("PART COVERED: the stop covers part of the shares", "bad")
    assert note(_h("BY DECISION"), "BY DECISION") == ("BY DECISION: cash offer, manual sale - no stop asked for", "warn")
    assert note(_h("LATER WORD"), "LATER WORD") == ("LATER WORD", "warn")
    assert [tap.STOP_WORDS[w][1] for w in ("CONFLICT", "OVER COVERED", "PRICE NOT READ", "NOT KNOWN")] == [
        "bad", "bad", "warn", "warn"]
    held = _h("ALIGNED", why=PAUSE)                                                     # the state rule holds the row
    assert note(held, "ALIGNED") == ("ALIGNED: stop at the state rule's floor 85.00", "ok")
    assert note(held, "BROKER LOOSER") == ("BROKER LOOSER: broker stop below the state rule's floor 85.00", "warn")
    assert note(held, "CONFLICT") == ("CONFLICT: a broker stop works above the state rule's floor 85.00 - the broker "
                                      "sells where the plan holds", "bad")
    assert note(held, "SHARES DIFFER")[0] == ("SHARES DIFFER: stop at the state rule's floor 85.00, IBKR's share "
                                              "count is not the plan's")
    assert note(held, "NO STOP") == ("NO STOP: no stop at IBKR", "bad")                 # not a word about the price


def test_s3_another_word_on_this_pages_capture_is_shown_with_the_one_the_exit_plan_read():
    d = {"stop_word_on": True}
    stands = _h("ALIGNED", stop_word="ALIGNED", stop_own="")
    assert tap.holding_note(stands, d, 1.0) == ("ALIGNED: stop in place", "ok")
    gone = _h("ALIGNED", stop_word="NO STOP", stop_own="NO STOP", broker_stop=None, broker_cover=0.0)
    assert tap.holding_note(gone, d, 1.0) == ("NO STOP: no stop at IBKR" + OWN % "ALIGNED", "bad")
    low = _h("ALIGNED", stop_word="BROKER LOOSER", stop_own="BROKER LOOSER", broker_stop=49.0)
    assert tap.holding_note(low, d, 1.0) == ("BROKER LOOSER: broker stop below the plan" + OWN % "ALIGNED", "warn")
    over = _h("ALIGNED", stop_word="OVER COVERED", stop_own="OVER COVERED", broker_cover=40.0)
    assert tap.holding_note(over, d, 1.0) == ("OVER COVERED: stops cover more shares than IBKR holds" + OWN % "ALIGNED",
                                              "bad")
    fine = _h("OVER COVERED", stop_word="ALIGNED", stop_own="ALIGNED")                   # good news is not green yet:
    assert tap.holding_note(fine, d, 1.0) == ("ALIGNED: stop in place" + OWN % "OVER COVERED", "warn")   # two readings
    # a page with no word keeps the Note of 1.14.1, word for word
    assert tap.holding_note(_h("", stop_word="", stop_own=""), d, 1.0) == ("stop in place", "ok")
    assert tap.holding_note(_h("", stop_word="", broker_stop=49.0), d, 1.0) == ("broker stop below the plan", "warn")
    assert tap.holding_note(_h("", stop_word="", broker_stop=None, broker_cover=0.0), d, 1.0) == ("no stop at IBKR", "bad")
    assert tap.holding_note(_h("", stop_word="", broker_cover=12.0), d, 1.0) == ("stop covers 12 of 20 shares", "bad")
    # a holding with no rule, one to verify and one sold at the broker keep the Note they had
    assert tap.holding_note(dict(stands, action="NO RULE"), d, 1.0)[0] == ""
    assert tap.holding_note(dict(stands, review_reason="plan quantity 20 differs from broker quantity 25"), d, 1.0)[0] == (
        "plan quantity 20 differs from broker quantity 25")
    assert tap.holding_note(dict(stands, sold_at_broker=True), d, 1.0)[0] == "sold at IBKR today - record it in the ledger"


# ----------------------------------------------------------------------------- the line
def _d(holdings, at=CAP_AT, on=True, used=True):
    return {"holdings": holdings, "exit_cap_at": at, "stop_word_on": on, "broker": {"used": used}}


def test_s4_the_line_counts_the_words_in_the_exit_plans_order():
    hs = [dict(_h(w), stop_seen=w) for w in ("BY DECISION", "ALIGNED", "ALIGNED", "BROKER TIGHTER")]
    assert tap.stop_word_line(_d(hs)) == (LINE + "2 aligned · 1 broker tighter · 1 by decision", False)
    hs.append(dict(_h("NO STOP"), stop_seen="NO STOP"))
    assert tap.stop_word_line(_d(hs)) == (LINE + "2 aligned · 1 broker tighter · 1 no stop · 1 by decision", True)
    hs.append(dict(_h("ALIGNED"), stop_seen="", stop_own="BROKER LOOSER"))              # read otherwise here
    hs.append(dict(_h("ALIGNED", action="NO RULE"), stop_seen="ALIGNED"))               # no rule: not counted
    hs.append(dict(_h(""), stop_seen=""))                                               # no word: not counted
    assert tap.stop_word_line(_d(hs))[0] == LINE + "2 aligned · 1 broker tighter · 1 no stop · 1 by decision" + APART
    assert tap.stop_word_line(_d(hs, at=""))[0].startswith("STOP CHECK - the Exit Plan's word per holding: 2 aligned")
    assert tap.stop_word_line(_d(hs, on=False)) == ("", False)
    assert tap.stop_word_line(_d([dict(_h(""), stop_seen="")])) == ("", False) and tap.stop_word_line({}) == ("", False)
    later_word = [dict(_h("LATER WORD"), stop_seen="LATER WORD"), dict(_h("ALIGNED"), stop_seen="ALIGNED")]
    assert tap.stop_word_line(_d(later_word)) == (LINE + "1 aligned · 1 later word", False)
    alone = tap.stop_word_line(_d([dict(_h("ALIGNED"), stop_seen="ALIGNED")], used=False))
    assert alone == (LINE + "1 aligned - not read again here: this page has no usable IBKR capture of its own", False)
    for bad in ("CONFLICT", "PART COVERED", "OVER COVERED"):
        assert tap.stop_word_line(_d([dict(_h(bad), stop_seen=bad)]))[1] is True
    # the alert is also this page's own: a word the newer capture gives
    calm = [dict(_h("ALIGNED"), stop_seen="ALIGNED"), dict(_h("ALIGNED"), stop_seen="", stop_own="BROKER LOOSER")]
    assert tap.stop_word_line(_d(calm)) == (LINE + "1 aligned" + APART, False)
    worse = [dict(_h("ALIGNED"), stop_seen="ALIGNED"), dict(_h("ALIGNED"), stop_seen="", stop_own="NO STOP")]
    assert tap.stop_word_line(_d(worse)) == (LINE + "1 aligned" + APART, True)


# ----------------------------------------------------------------------------- the page
def test_s5_section_b_shows_the_exit_plans_word_and_the_line_counts_them(capsys):
    run = Run(rows())
    assert run.line == LINE + "2 aligned · 1 broker looser · 1 no stop"
    assert run.notes == {"QQA.US": "ALIGNED: stop at the state rule's floor 85.00", "QQB.US": "ALIGNED: stop in place",
                         "QQC.US": "NO STOP: no stop at IBKR", "QQD.US": "BROKER LOOSER: broker stop below the plan",
                         "QQF.SR": ""}
    # the steps of 1.14.1, each of which agrees with its word
    assert set(run.steps) == {"QQA.US", "QQC.US", "QQD.US"} and run.steps["QQD.US"] == RAISE_D
    assert run.steps["QQA.US"].startswith("QQA.US is at 91.50, at or under the plan's stop 92.00")
    assert run.steps["QQA.US"].endswith("The broker stop at 85.00 stays working on 10 shares until then.")
    assert run.steps["QQC.US"] == "No stop order is working at IBKR for QQC.US: place one at 40.00 for all 20 shares."
    assert run.order["QQA.US"] == ("stop 85.00 working on 10 share(s), at the state rule's floor 85.00 (Exit Plan stop "
                                   "check: ALIGNED)")
    assert run.order["QQD.US"] == "stop 29.00 working on 30 share(s), below the plan's 30.00"
    i = [n for n, r in enumerate(run.page) if r[0] == run.line][0]
    a = [n for n, r in enumerate(run.page) if r[0] == "A. DO TODAY - in this order"][0]
    assert i < a                                                                # above the day's steps
    out = [ln for ln in capsys.readouterr().out.splitlines() if "stop word (1.15.0, on)" in ln]
    assert out == ["[today_plan %s] stop word (1.15.0, on): %s" % (tap.__version__, run.line)]
    assert "QQ" not in out[0] and "85.00" not in out[0] and "92.00" not in out[0]          # counts only


def test_s5_the_line_is_an_alert_when_a_word_asks_for_one():
    run = Run(rows())                                                           # NO STOP is on the page
    i = [n for n, r in enumerate(run.page) if r[0] == run.line][0]
    calm = Run(rows(c_word="ALIGNED", c_bs="40.00"), capture=ib_capture(stops(c="40.00"), POS))
    j = [n for n, r in enumerate(calm.page) if r[0] == calm.line][0]
    assert calm.line == LINE + "3 aligned · 1 broker looser" and "QQC.US" not in calm.steps
    fm, fc = run.book.tabs["Today_Action_Plan"].formats, calm.book.tabs["Today_Action_Plan"].formats
    assert fm[i][0] != fc[j][0]                                                 # the alert's own style


def test_s5_a_newer_capture_is_never_hidden_behind_an_older_word():
    same = Run(rows(), capture=later())                                         # later, and nothing has changed
    assert same.notes["QQB.US"] == "ALIGNED: stop in place" and same.line == LINE + "2 aligned · 1 broker looser · 1 no stop"
    near = Run(rows(), capture=later(stops(b="50.30")))                         # moved inside the tolerance
    assert near.notes["QQB.US"] == "ALIGNED: stop in place" and APART not in near.line
    gone = Run(rows(), capture=later(stops(b=None)))                            # the stop on QQB is no longer working
    assert gone.notes["QQB.US"] == "NO STOP: no stop at IBKR" + OWN % "ALIGNED"
    assert gone.steps["QQB.US"] == "No stop order is working at IBKR for QQB.US: place one at 50.00 for all 20 shares."
    assert gone.line == LINE + "1 aligned · 1 broker looser · 1 no stop" + APART
    assert gone.order["QQB.US"] == "NO STOP WORKING at IBKR"
    moved = Run(rows(), capture=later(stops(b="49.00")))                        # ... or works at another price
    assert moved.notes["QQB.US"] == "BROKER LOOSER: broker stop below the plan" + OWN % "ALIGNED"
    assert moved.steps["QQB.US"] == "The broker stop on QQB.US (49.00) is below the plan's stop (50.00): raise it for all 20 shares."
    placed = Run(rows(), capture=later(stops(c="40.00")))                       # a stop placed since the Exit Plan's run
    assert placed.notes["QQC.US"] == "ALIGNED: stop in place" + OWN % "NO STOP"
    assert "QQC.US" not in placed.steps and placed.line == LINE + "2 aligned · 1 broker looser" + APART
    part = Run(rows(), capture=later(stops(b=None) + [stop("QQB", "50.00", 12)]))
    assert part.notes["QQB.US"] == "PART COVERED: the stop covers part of the shares" + OWN % "ALIGNED"
    assert part.steps["QQB.US"] == "The stop on QQB.US covers 12 of 20 shares: add a stop at 50.00 for the other 8."
    unread = Run(rows(), capture=later(stops(b="?")))
    assert unread.notes["QQB.US"] == "PRICE NOT READ: stop price not read" + OWN % "ALIGNED"
    assert unread.steps["QQB.US"].startswith("Check the stop on QQB.US at IBKR: its price could not be read.")


def test_s5_more_stops_than_shares_and_back(capsys):
    """Codex P2 on #1227: the lowest stop price is unchanged in both, and the reading is not."""
    twice = Run(rows(), capture=later(stops() + [stop("QQB", "50.00", 20)]))    # a second stop on the same shares
    assert twice.notes["QQB.US"] == "OVER COVERED: stops cover more shares than IBKR holds" + OWN % "ALIGNED"
    assert twice.line == LINE + "1 aligned · 1 broker looser · 1 no stop" + APART
    once = Run(rows(b_word="OVER COVERED"), capture=later())                    # the duplicate was cancelled
    assert once.notes["QQB.US"] == "ALIGNED: stop in place" + OWN % "OVER COVERED"
    assert once.line == LINE + "1 aligned · 1 broker looser · 1 no stop" + APART
    # on the capture the Exit Plan judged, its word stands as it is
    at_run = Run(rows(b_word="OVER COVERED"), capture=ib_capture(stops() + [stop("QQB", "50.00", 20)], POS))
    assert at_run.notes["QQB.US"] == "OVER COVERED: stops cover more shares than IBKR holds"
    assert at_run.line == LINE + "1 aligned · 1 broker looser · 1 over covered · 1 no stop"
    out = capsys.readouterr().out
    assert "stop word (1.15.0, on)" in out and "QQB" not in "".join(ln for ln in out.splitlines() if "stop word" in ln)


def test_s5_on_the_capture_the_exit_plan_judged_its_word_stands_whatever_this_pages_tolerance(monkeypatch):
    monkeypatch.setenv("TFB_TAP_STOP_TOL_PCT", "0.1")                           # tighter than the Exit Plan's 1 %
    table = rows()
    table[1][15] = "50.30"                                                      # the stop the Exit Plan called aligned
    at_run = Run(table, capture=ib_capture(stops(b="50.30"), POS))
    assert at_run.notes["QQB.US"] == "ALIGNED: stop in place" and APART not in at_run.line
    after = Run(table, capture=later(stops(b="50.30")))                         # a later capture is judged here
    assert after.notes["QQB.US"] == ("BROKER TIGHTER: broker stop above the plan - the broker sells first"
                                     + OWN % "ALIGNED")


def test_s5_the_held_row_on_a_newer_capture():
    off = Run(rows(a_live="93.00"), capture=later(stops(a="80.00")))            # its stop moved under the floor
    assert off.notes["QQA.US"] == "BROKER LOOSER: broker stop below the state rule's floor 85.00" + OWN % "ALIGNED"
    assert "raise it to 85.00 for all 10 shares" in off.steps["QQA.US"]         # to the floor, by the same rule
    assert off.order["QQA.US"] == "stop 80.00 working on 10 share(s), below the plan's 92.00"
    up = Run(rows(a_live="93.00"), capture=later(stops(a="92.00")))             # ... or up to the stop of record
    assert up.notes["QQA.US"] == ("CONFLICT: a broker stop works above the state rule's floor 85.00 - the broker sells "
                                  "where the plan holds" + OWN % "ALIGNED")
    assert "QQA.US" not in up.steps
    two = Run(rows(a_live="93.00"), capture=later(stops(a=None) + [stop("QQA", "85.00", 5), stop("QQA", "90.00", 5)]))
    assert two.notes["QQA.US"].startswith("CONFLICT: ") and two.notes["QQA.US"].endswith(OWN % "ALIGNED")
    assert "QQA.US" not in two.steps                                            # the lowest stop is still at the floor
    assert two.line == LINE + "1 aligned · 1 broker looser · 1 no stop" + APART


def test_s5_a_capture_with_other_shares_is_this_pages_own_reading():
    fewer = Run(rows(), capture=later(positions=[("QQA", 10), ("QQB", 15), ("QQC", 20), ("QQD", 30)]))
    assert fewer.notes["QQB.US"] == "plan quantity 20 differs from broker quantity 15"      # the Note it had
    assert fewer.steps["QQB.US"].startswith("Verify QQB.US at IBKR before acting")
    assert fewer.line == LINE + "1 aligned · 1 broker looser · 1 no stop" + APART
    absent = Run(rows(), capture=later(stops(b=None), POS[:1] + POS[2:]))
    assert absent.notes["QQB.US"] == "the holding is absent from the broker capture"
    assert absent.line == fewer.line
    said = Run(rows(b_word="NOT AT IBKR"), capture=later(stops(b=None), POS[:1] + POS[2:]))
    assert said.notes["QQB.US"] == "the holding is absent from the broker capture"
    assert said.line == LINE + "1 aligned · 1 broker looser · 1 no stop · 1 not at ibkr"   # the two pages agree
    back = Run(rows(b_word="NOT AT IBKR"), capture=later())                     # the capture holds the shares, stopped
    assert back.notes["QQB.US"] == "ALIGNED: stop in place" + OWN % "NOT AT IBKR"


def test_s5_with_no_capture_of_its_own_the_page_still_shows_the_exit_plans_words():
    run = Run(rows(), capture=None)
    assert run.line == LINE + ("2 aligned · 1 broker looser · 1 no stop - not read again here: this page has no usable "
                               "IBKR capture of its own")
    assert set(run.notes.values()) == {"broker cash and orders are unverified (no capture given)", ""}   # as 1.14.1
    assert all(run.steps[s].startswith("Verify %s at IBKR before acting" % s) for s in run.steps) and len(run.steps) == 4


def test_s5_not_known_gives_way_to_a_capture_read_here():
    words = dict(a_word="NOT KNOWN", b_word="NOT KNOWN", c_word="NOT KNOWN", d_word="NOT KNOWN")
    run = Run(rows(**words), head_capture=False)                                # the Exit Plan had no usable capture
    assert run.notes["QQA.US"] == "ALIGNED: stop at the state rule's floor 85.00" + OWN % "NOT KNOWN"
    assert run.notes["QQB.US"] == "ALIGNED: stop in place" + OWN % "NOT KNOWN"
    assert run.notes["QQC.US"] == "NO STOP: no stop at IBKR" + OWN % "NOT KNOWN"
    assert run.line == ("STOP CHECK - the Exit Plan's word per holding: 4 read otherwise by this page's own capture "
                        "(see the Note)")
    assert run.steps["QQD.US"] == RAISE_D and "QQC.US" in run.steps
    blind = Run(rows(**words), capture=None, head_capture=False)
    assert blind.line == ("STOP CHECK - the Exit Plan's word per holding: 4 not known - not read again here: this page "
                          "has no usable IBKR capture of its own")


def test_s5_a_word_of_a_later_exit_plan_is_shown_as_it_is():
    run = Run(rows(b_word="LATER WORD"))
    assert run.notes["QQB.US"] == "LATER WORD" and run.line == LINE + "1 aligned · 1 broker looser · 1 no stop · 1 later word"
    assert "QQB.US" not in run.steps


# ----------------------------------------------------------------------------- the one step that contradicted the word
def test_s6_an_aligned_row_the_state_rule_holds_is_not_asked_to_raise_its_stop(monkeypatch):
    run = Run(rows(a_live="93.00"))                                             # the price is back above the stop
    assert run.notes["QQA.US"] == "ALIGNED: stop at the state rule's floor 85.00"
    assert "QQA.US" not in run.steps and run.do["QQA.US"] == "Hold; stop 92.00."
    assert run.steps["QQD.US"] == RAISE_D                                       # a row the rule does not hold: as before
    monkeypatch.setenv("TFB_TAP_STOP_WORD", "off")                              # = 1.14.1
    old = Run(rows(a_live="93.00"))
    assert old.steps["QQA.US"] == RAISE_A and old.notes["QQA.US"] == "broker stop below the plan" and old.line == ""
    assert old.order["QQA.US"] == "stop 85.00 working on 10 share(s), below the plan's 92.00"
    assert old.notes["QQB.US"] == "stop in place" and old.notes["QQC.US"] == "no stop at IBKR"


def test_s6_conflict_asks_nothing_and_broker_looser_asks_for_the_floor():
    conflict = Run(rows(a_live="93.00", a_word="CONFLICT", a_bs="88.00"), capture=ib_capture(stops(a="88.00"), POS))
    assert conflict.notes["QQA.US"] == ("CONFLICT: a broker stop works above the state rule's floor 85.00 - the broker "
                                        "sells where the plan holds")
    assert "QQA.US" not in conflict.steps and conflict.line == LINE + "1 aligned · 1 broker looser · 1 conflict · 1 no stop"
    looser = Run(rows(a_live="93.00", a_word="BROKER LOOSER", a_bs="80.00"), capture=ib_capture(stops(a="80.00"), POS))
    assert looser.notes["QQA.US"] == "BROKER LOOSER: broker stop below the state rule's floor 85.00"
    assert looser.steps["QQA.US"] == (
        "The broker stop on QQA.US (80.00) is below the state rule's floor (85.00), the close the Exit Plan sells on "
        "while it holds QQA.US: raise it to 85.00 for all 10 shares. Not to the stop of record 92.00 - the Exit Plan "
        "holds QQA.US above the floor, and a stop there would sell where the plan does not.")
    card = [c for c in cards(looser.page) if c[1].startswith("QQA.US")][0]
    assert card[4] == "state rule's floor 85.00 · broker stop 80.00 · stop of record 92.00"


def test_s6_the_steps_as_pure_functions():
    held = {"symbol": "QQA.US", "qty": 10.0, "stop": 92.0, "last": 93.0, "action": "HOLD", "why": PAUSE,
            "broker_stop": 85.0, "broker_cover": 10.0}
    assert [s["do"] for s in tap.holding_steps(held, 1.0)] == [RAISE_A]                 # no word: 1.14.1
    assert tap.holding_steps(dict(held, stop_word="ALIGNED"), 1.0) == []
    assert tap.holding_steps(dict(held, stop_word="CONFLICT", broker_stop=88.0), 1.0) == []
    floor = tap.holding_steps(dict(held, stop_word="BROKER LOOSER", broker_stop=80.0), 1.0)
    assert len(floor) == 1 and floor[0]["urgency"] == 2.5 and "raise it to 85.00 for all 10 shares" in floor[0]["do"]
    assert floor[0]["why"] == PAUSE and floor[0]["source"] == "Exit_Plan"
    # a word that says nothing against the raise leaves it
    for word in ("BROKER TIGHTER", "SHARES DIFFER", "BY DECISION", "OVER COVERED", "LATER WORD", ""):
        assert [s["do"] for s in tap.holding_steps(dict(held, stop_word=word), 1.0)] == [RAISE_A], word
    plain = dict(held, why="+0.1R at the high")                                         # a row the rule does not hold
    assert tap.holding_steps(dict(plain, stop_word="ALIGNED"), 1.0) == []               # the Exit Plan calls it right
    for word in ("BROKER LOOSER", "CONFLICT"):
        assert [s["do"] for s in tap.holding_steps(dict(plain, stop_word=word), 1.0)] == [RAISE_A], word
    assert tap.word_holds_raise(dict(held, stop_word="ALIGNED")) and not tap.word_holds_raise(held)
    assert tap.word_holds_raise(dict(held, stop_word="CONFLICT")) and not tap.word_holds_raise(dict(plain, stop_word="CONFLICT"))
    # the page's own stop column (no capture): the same rule
    page_only = dict(held, broker_cover=None)
    assert [s["do"] for s in tap.holding_steps(page_only, 1.0)] == [RAISE_A]
    assert tap.holding_steps(dict(page_only, stop_word="ALIGNED"), 1.0) == []
    # at or under the stop of record the at-the-stop step leads, with or without the word (1.12.0, 1.14.1)
    under = dict(held, last=91.5)
    for word in ("", "ALIGNED"):
        st = tap.holding_steps(dict(under, stop_word=word), 1.0)
        assert len(st) == 1 and st[0]["kind"] == "atstop", word


def test_s6_the_order_text_of_an_aligned_held_row():
    held = {"symbol": "QQA.US", "qty": 10.0, "stop": 92.0, "last": 93.0, "action": "HOLD", "why": PAUSE,
            "broker_stop": 85.0, "broker_cover": 10.0, "at_broker": True}
    assert tap._holding_order(held, 1.0) == "stop 85.00 working on 10 share(s), below the plan's 92.00"
    assert tap._holding_order(dict(held, stop_word="ALIGNED"), 1.0) == (
        "stop 85.00 working on 10 share(s), at the state rule's floor 85.00 (Exit Plan stop check: ALIGNED)")
    assert tap._holding_order(dict(held, stop_word="BROKER LOOSER", broker_stop=80.0), 1.0) == (
        "stop 80.00 working on 10 share(s), below the plan's 92.00")
    assert tap._holding_order(dict(held, stop_word="ALIGNED", why="+0.1R at the high"), 1.0) == (
        "stop 85.00 working on 10 share(s), below the plan's 92.00")                     # no floor to name


# ----------------------------------------------------------------------------- an older page, and off
def test_s7_a_page_without_the_column_or_with_an_empty_one_is_the_1_14_1_page(capsys):
    want = {"QQA.US": "broker stop below the plan", "QQB.US": "stop in place", "QQC.US": "no stop at IBKR",
            "QQD.US": "broker stop below the plan", "QQF.SR": ""}
    absent = Run(rows(), width=16)
    empty = Run(rows(a_word="", b_word="", c_word="", d_word=""))
    for run in (absent, empty):
        assert run.notes == want and run.line == "" and run.steps["QQD.US"] == RAISE_D
        assert run.order["QQA.US"] == "stop 85.00 working on 10 share(s), below the plan's 92.00"
    out = capsys.readouterr().out
    assert out.count("stop word (1.15.0, on): the Exit Plan page carries no stop-check word: the Notes are this "
                     "page's own reading") == 2
    up = Run(rows(a_live="93.00"), width=16)                                    # and it still asks for the raise
    assert up.steps["QQA.US"] == RAISE_A


class _Ranged(Sheet):
    def __init__(self, values):
        super().__init__(values)
        self.ranges = []

    def get(self, rng):
        self.ranges.append(rng)
        return super().get(rng)


def test_s7_the_read_range_and_the_switch(monkeypatch, capsys):
    ws = _Ranged(page(rows()))
    Run(rows(), sheet=ws)
    assert ws.ranges == ["A1:Q80"]                                              # column Q: the Exit Plan's stop check
    assert tap.stop_word_on() is True
    for word in ("off", "0", "false", "no", "OFF"):
        monkeypatch.setenv("TFB_TAP_STOP_WORD", word)
        assert tap.stop_word_on() is False, word
    capsys.readouterr()
    ws = _Ranged(page(rows()))
    off = Run(rows(), sheet=ws)
    assert ws.ranges == ["A1:P80"] and off.line == "" and off.notes["QQB.US"] == "stop in place"
    assert "stop word" not in capsys.readouterr().out
    assert "(the Exit Plan's stop check read" not in " ".join(off.notes.values())
    monkeypatch.setenv("TFB_TAP_STOP_WORD", "anything else")
    assert tap.stop_word_on() is True


def test_s7_a_holding_to_verify_keeps_its_note_and_stands_on_no_word():
    old = page(rows())
    old[1] = ["As of 2026-11-11 08:45 Riyadh · daily bars to 2026-11-10 · broker orders from the IBKR capture of "
              "2026-11-11 08:41 Riyadh"]                                        # a day-old Exit Plan
    run = Run(rows(), sheet=Sheet(old))
    assert all("old; refresh it first" in v for s, v in run.notes.items() if s != "QQF.SR")
    assert all(v.startswith("Verify ") or "confirm" in v.lower() or "refresh" in v.lower() for v in run.steps.values())
    assert run.line == ("STOP CHECK - the Exit Plan's word per holding · IBKR capture of 2026-11-11 08:41 Riyadh: "
                        "2 aligned · 1 broker looser · 1 no stop")              # its words, with the time they are of
    # the hold under the state rule is an old page's reading: the order text does not stand on its word
    assert run.order["QQA.US"] == "stop 85.00 working on 10 share(s), below the plan's 92.00"


# ----------------------------------------------------------------------------- version, pins, lanes
def test_s8_version_pins_workflow_and_lane():
    assert tap.__version__ in ("1.15.0", "1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.15.0: [STOP-WORD]" in (tap.__doc__ or "")   # 1.16.0 [EXIT-SET]
    read = lambda p: (ROOT / p).read_text(encoding="utf-8")  # noqa: E731
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in read("scripts/verify_deployment.py")
    wf = read(".github/workflows/today_action_plan.yml")
    assert "TFB_TAP_STOP_WORD: ${{ vars.TFB_TAP_STOP_WORD || 'on' }}" in wf
    assert "tests/test_tap_v1150_stop_word.py" in read(".github/workflows/ci.yml")
    src = read("scripts/today_action_plan.py")
    assert '"A1:Q80" if k["stop_word"] else "A1:P80"' in src
    assert "exit_plan.stop_check(" in src and "_ep.broker_evidence(" in src     # the one rule, not a copy of it
    ci = read(".github/workflows/ci.yml")
    assert "VERSION 1.1.153 (2026-12-09) -- ONE WORD FOR ONE WORKING STOP" in ci or (
        "(1.1.153, 2026-12-09: ONE WORD FOR ONE WORKING STOP)" in ci)
    import scripts.exit_plan as ep  # noqa: PLC0415
    assert ep.STOP_CHECK_COLUMN == tap.STOP_WORD_COLUMN and ep.PAGE_WIDTH == 17           # column Q of A1:Q80


@pytest.mark.parametrize("word", ["ALIGNED", "BROKER TIGHTER", "BROKER LOOSER", "CONFLICT", "PART COVERED",
                                  "OVER COVERED", "PRICE NOT READ", "NO STOP", "BY DECISION", "SHARES DIFFER",
                                  "SOLD AT BROKER", "NOT AT IBKR", "NOT KNOWN"])
def test_s8_every_word_of_the_exit_plan_has_its_words_here(word):
    say, tone = tap.STOP_WORDS[word]
    assert say and tone in ("ok", "warn", "bad")
    assert tap.stop_word_note(_h(word), word) == ("%s: %s" % (word, say), tone)
