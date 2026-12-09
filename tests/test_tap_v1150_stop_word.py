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
            + [[], ["PICKS"], ["Symbol", "Entry", "Plan stop"]])


def stops(a="85.00", b="50.00", c=None, d="29.00"):
    out = []
    for sym, px, n in (("QQA", a, 10), ("QQB", b, 20), ("QQC", c, 20), ("QQD", d, 30)):
        if px:
            out.append(ib_order("Sell %d %s" % (n, sym), "STOP", "SELL", "STP %s, GTC" % px, n))
    return out


class Run:
    def __init__(self, table, capture="same", width=17, sheet=None, positions=None, head_capture=True):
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


def test_s1_read_holdings_carries_the_word_and_the_stop_it_was_judged_on():
    hold = tap.read_holdings(page(rows()))
    assert [(h["symbol"], h["stop_check"], h["exit_broker_stop"]) for h in hold] == [
        ("QQA.US", "ALIGNED", 85.0), ("QQB.US", "ALIGNED", 50.0), ("QQC.US", "NO STOP", None),
        ("QQD.US", "BROKER LOOSER", 29.0), ("QQF.SR", "", None)]
    old = tap.read_holdings(page(rows(), width=16))                             # the page before exit_plan 1.13.0
    assert [h["stop_check"] for h in old] == [""] * 5 and old[0]["broker_stop"] == 85.0
    odd = tap.read_holdings(page(rows(a_word="#REF!", b_word="50.00")))
    assert [h["stop_check"] for h in odd][:2] == ["", ""]


# ----------------------------------------------------------------------------- the word stands, or it does not
def _h(word, stop=50.0, bs=50.0, cover=20.0, qty=20.0, seen="same", **more):
    h = {"symbol": "QQB.US", "qty": qty, "stop": stop, "last": 55.0, "action": "HOLD", "why": "+1.2R at the high",
         "broker_stop": bs, "broker_cover": cover, "stop_check": word, "exit_broker_stop": bs if seen == "same" else seen}
    h.update(more)
    return h


def test_s2_the_word_stands_on_the_capture_it_was_judged_on():
    assert tap.stop_word(_h("ALIGNED"), 1.0) == "ALIGNED"
    assert tap.stop_word(_h("ALIGNED", bs=49.0, seen=49.0), 1.0) == "ALIGNED"           # low here, aligned there
    assert tap.stop_word(_h("BROKER TIGHTER", bs=52.0), 1.0) == "BROKER TIGHTER"
    assert tap.stop_word(_h("BROKER LOOSER", bs=45.0), 1.0) == "BROKER LOOSER"
    assert tap.stop_word(_h("CONFLICT", bs=45.0), 1.0) == "CONFLICT"
    assert tap.stop_word(_h("NO STOP", bs=None, cover=0.0), 1.0) == "NO STOP"
    assert tap.stop_word(_h("PART COVERED", cover=12.0), 1.0) == "PART COVERED"
    assert tap.stop_word(_h("PRICE NOT READ", bs=None), 1.0) == "PRICE NOT READ"
    assert tap.stop_word(_h("OVER COVERED", cover=30.0), 1.0) == "OVER COVERED"
    assert tap.stop_word(_h("BY DECISION", bs=None, cover=0.0), 1.0) == "BY DECISION"   # a decision, not a cover
    assert tap.stop_word(_h("BY DECISION"), 1.0) == "BY DECISION"
    assert tap.stop_word(_h(""), 1.0) == "" and tap.stop_word({"symbol": "QQB.US"}, 1.0) == ""


def test_s2_a_capture_that_shows_another_order_is_this_pages_own_reading():
    assert tap.stop_word(_h("ALIGNED", bs=None, cover=0.0, seen=50.0), 1.0) == ""       # the stop is gone
    assert tap.stop_word(_h("ALIGNED", cover=12.0), 1.0) == ""                          # part of the shares
    assert tap.stop_word(_h("ALIGNED", bs=None, seen=50.0), 1.0) == ""                  # its price is not read
    assert tap.stop_word(_h("ALIGNED", bs=49.0, seen=50.0), 1.0) == ""                  # another price
    assert tap.stop_word(_h("ALIGNED", bs=50.0, seen=None), 1.0) == ""                  # the Exit Plan read no price
    assert tap.stop_word(_h("BROKER LOOSER", bs=46.0, seen=45.0), 1.0) == ""
    assert tap.stop_word(_h("NO STOP"), 1.0) == ""                                      # a stop is working now
    assert tap.stop_word(_h("PART COVERED"), 1.0) == ""                                 # every share is covered now
    assert tap.stop_word(_h("PRICE NOT READ"), 1.0) == ""
    assert tap.stop_word(_h("NOT KNOWN"), 1.0) == ""                                    # the Exit Plan had no capture
    assert tap.stop_word(_h("NOT KNOWN", bs=None, cover=0.0), 1.0) == ""
    assert tap.stop_word(_h("SOLD AT BROKER", at_broker=True), 1.0) == ""               # the capture holds the shares
    assert tap.stop_word(_h("NOT AT IBKR", at_broker=True), 1.0) == ""
    assert tap.stop_word(_h("SHARES DIFFER", broker_qty=20.0), 1.0) == ""               # the plan's count
    assert tap.stop_word(_h("SHARES DIFFER", broker_qty=25.0), 1.0) == "SHARES DIFFER"


def test_s2_with_no_capture_of_its_own_the_word_is_the_only_reading():
    for word in tap.STOP_WORDS:
        assert tap.stop_word(_h(word, cover=None), 1.0) == word, word
    assert tap.stop_word(_h("NOT AT IBKR", cover=None, at_broker=False), 1.0) == "NOT AT IBKR"
    assert tap.stop_word(_h("LATER WORD"), 1.0) == "LATER WORD"                          # a later Exit Plan's word
    assert tap.stop_word(_h("LATER WORD", bs=None, cover=0.0), 1.0) == "LATER WORD"


def test_s2_the_word_the_line_counts_follows_the_custody_this_page_read():
    seen = tap.stop_word_seen
    assert seen(_h("ALIGNED", at_broker=True, broker_qty=20.0), 1.0, True) == "ALIGNED"
    assert seen(_h("ALIGNED", cover=None), 1.0, False) == "ALIGNED"                      # no capture: the Exit Plan's
    assert seen(_h("ALIGNED", cover=None, at_broker=False), 1.0, True) == ""             # none of the shares
    assert seen(_h("SOLD AT BROKER", cover=None, at_broker=False), 1.0, True) == "SOLD AT BROKER"
    assert seen(_h("NOT AT IBKR", cover=None, at_broker=False), 1.0, True) == "NOT AT IBKR"
    assert seen(_h("ALIGNED", at_broker=True, broker_qty=25.0), 1.0, True) == ""         # another share count
    assert seen(_h("SHARES DIFFER", at_broker=True, broker_qty=25.0), 1.0, True) == "SHARES DIFFER"
    assert seen(_h("BY DECISION", at_broker=True, broker_qty=25.0), 1.0, True) == "BY DECISION"
    assert seen(_h("LATER WORD", cover=None, at_broker=False), 1.0, True) == "LATER WORD"
    assert seen(_h("", at_broker=True, broker_qty=20.0), 1.0, True) == ""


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


def test_s3_the_note_falls_back_to_this_pages_own_and_says_which_word_was_read():
    d = {"stop_word_on": True}
    stands = _h("ALIGNED", stop_word="ALIGNED")
    assert tap.holding_note(stands, d, 1.0) == ("ALIGNED: stop in place", "ok")
    gone = _h("ALIGNED", bs=None, cover=0.0, seen=50.0, stop_word="")
    assert tap.holding_note(gone, d, 1.0) == ("no stop at IBKR (the Exit Plan's stop check read ALIGNED)", "bad")
    low = _h("ALIGNED", bs=49.0, seen=50.0, stop_word="")
    assert tap.holding_note(low, d, 1.0) == ("broker stop below the plan (the Exit Plan's stop check read ALIGNED)",
                                             "warn")
    fine = _h("NOT KNOWN", stop_word="")                                                # a good stop, an old word
    assert tap.holding_note(fine, d, 1.0) == ("stop in place (the Exit Plan's stop check read NOT KNOWN)", "warn")
    none = _h("", stop_word="")                                                         # no word: the 1.14.1 Note
    assert tap.holding_note(none, d, 1.0) == ("stop in place", "ok")
    assert tap.holding_note(_h("", bs=49.0, stop_word=""), d, 1.0) == ("broker stop below the plan", "warn")
    assert tap.holding_note(_h("", bs=None, cover=0.0, stop_word=""), d, 1.0) == ("no stop at IBKR", "bad")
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
    hs.append(dict(_h("ALIGNED"), stop_seen=""))                                        # read otherwise here
    hs.append(dict(_h("ALIGNED", action="NO RULE"), stop_seen="ALIGNED"))               # no rule: not counted
    hs.append(dict(_h(""), stop_seen=""))                                               # no word: not counted
    assert tap.stop_word_line(_d(hs))[0] == LINE + ("2 aligned · 1 broker tighter · 1 no stop · 1 by decision · "
                                                    "1 read otherwise by this page's own capture (see the Note)")
    assert tap.stop_word_line(_d(hs, at=""))[0].startswith("STOP CHECK - the Exit Plan's word per holding: 2 aligned")
    assert tap.stop_word_line(_d(hs, on=False)) == ("", False)
    assert tap.stop_word_line(_d([dict(_h(""), stop_seen="")])) == ("", False) and tap.stop_word_line({}) == ("", False)
    later = [dict(_h("LATER WORD"), stop_seen="LATER WORD"), dict(_h("ALIGNED"), stop_seen="ALIGNED")]
    assert tap.stop_word_line(_d(later)) == (LINE + "1 aligned · 1 later word", False)
    alone = tap.stop_word_line(_d([dict(_h("ALIGNED"), stop_seen="ALIGNED")], used=False))
    assert alone == (LINE + "1 aligned - not read again here: this page has no usable IBKR capture of its own", False)
    for bad in ("CONFLICT", "PART COVERED", "OVER COVERED"):
        assert tap.stop_word_line(_d([dict(_h(bad), stop_seen=bad)]))[1] is True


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
    gone = Run(rows(), capture=ib_capture(stops(b=None), POS))                  # the stop on QQB is no longer working
    assert gone.notes["QQB.US"] == "no stop at IBKR (the Exit Plan's stop check read ALIGNED)"
    assert gone.steps["QQB.US"] == "No stop order is working at IBKR for QQB.US: place one at 50.00 for all 20 shares."
    assert gone.line == LINE + ("1 aligned · 1 broker looser · 1 no stop · 1 read otherwise by this page's own capture "
                                "(see the Note)")
    assert gone.order["QQB.US"] == "NO STOP WORKING at IBKR"
    moved = Run(rows(), capture=ib_capture(stops(b="49.00"), POS))              # ... or works at another price
    assert moved.notes["QQB.US"] == "broker stop below the plan (the Exit Plan's stop check read ALIGNED)"
    assert moved.steps["QQB.US"] == "The broker stop on QQB.US (49.00) is below the plan's stop (50.00): raise it for all 20 shares."
    placed = Run(rows(), capture=ib_capture(stops(c="40.00"), POS))             # a stop placed since the Exit Plan's run
    assert placed.notes["QQC.US"] == "stop in place (the Exit Plan's stop check read NO STOP)"
    assert "QQC.US" not in placed.steps and placed.line.endswith("1 read otherwise by this page's own capture (see the Note)")
    # the held row: its stop moved off the floor since - this page's own reading, and its own step
    off = Run(rows(a_live="93.00"), capture=ib_capture(stops(a="80.00"), POS))
    assert off.notes["QQA.US"] == "broker stop below the plan (the Exit Plan's stop check read ALIGNED)"
    assert off.steps["QQA.US"] == "The broker stop on QQA.US (80.00) is below the plan's stop (92.00): raise it for all 10 shares."
    assert off.order["QQA.US"] == "stop 80.00 working on 10 share(s), below the plan's 92.00"


def test_s5_a_capture_with_other_shares_is_this_pages_own_reading():
    fewer = Run(rows(), capture=ib_capture(stops(), [("QQA", 10), ("QQB", 15), ("QQC", 20), ("QQD", 30)]))
    assert fewer.notes["QQB.US"] == "plan quantity 20 differs from broker quantity 15"
    assert fewer.steps["QQB.US"].startswith("Verify QQB.US at IBKR before acting")
    assert fewer.line == LINE + ("1 aligned · 1 broker looser · 1 no stop · 1 read otherwise by this page's own capture "
                                 "(see the Note)")
    absent = Run(rows(), capture=ib_capture(stops(b=None), POS[:1] + POS[2:]))
    assert absent.notes["QQB.US"] == "the holding is absent from the broker capture"
    assert absent.line == fewer.line
    said = Run(rows(b_word="NOT AT IBKR"), capture=ib_capture(stops(b=None), POS[:1] + POS[2:]))
    assert said.notes["QQB.US"] == "the holding is absent from the broker capture"         # the Note it had
    assert said.line == LINE + "1 aligned · 1 broker looser · 1 no stop · 1 not at ibkr"   # the two pages agree
    back = Run(rows(b_word="NOT AT IBKR"))                                      # the capture holds the shares, stopped
    assert back.notes["QQB.US"] == "stop in place (the Exit Plan's stop check read NOT AT IBKR)"


def test_s5_with_no_capture_of_its_own_the_page_still_shows_the_exit_plans_words():
    run = Run(rows(), capture=None)
    assert run.line == LINE + ("2 aligned · 1 broker looser · 1 no stop - not read again here: this page has no usable "
                               "IBKR capture of its own")
    assert set(run.notes.values()) == {"broker cash and orders are unverified (no capture given)", ""}   # as 1.14.1
    assert all(run.steps[s].startswith("Verify %s at IBKR before acting" % s) for s in run.steps) and len(run.steps) == 4


def test_s5_not_known_gives_way_to_a_capture_read_here():
    run = Run(rows(a_word="NOT KNOWN", b_word="NOT KNOWN", c_word="NOT KNOWN", d_word="NOT KNOWN"))
    assert run.notes["QQB.US"] == "stop in place (the Exit Plan's stop check read NOT KNOWN)"
    assert run.notes["QQC.US"] == "no stop at IBKR (the Exit Plan's stop check read NOT KNOWN)"
    assert run.line == LINE + "4 read otherwise by this page's own capture (see the Note)"
    assert run.steps["QQD.US"] == RAISE_D and "QQC.US" in run.steps
    blind = Run(rows(a_word="NOT KNOWN", b_word="NOT KNOWN", c_word="NOT KNOWN", d_word="NOT KNOWN"), capture=None)
    assert blind.line.startswith(LINE + "4 not known - not read again here")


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
    for word in ("BROKER TIGHTER", "SHARES DIFFER", "BY DECISION", "LATER WORD", ""):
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
    assert tap.__version__ == "1.15.0" and "1.15.0: [STOP-WORD]" in (tap.__doc__ or "")
    read = lambda p: (ROOT / p).read_text(encoding="utf-8")  # noqa: E731
    assert '("today_action_plan", "1.15.0", "today action plan")' in read("scripts/verify_deployment.py")
    wf = read(".github/workflows/today_action_plan.yml")
    assert "TFB_TAP_STOP_WORD: ${{ vars.TFB_TAP_STOP_WORD || 'on' }}" in wf
    assert "tests/test_tap_v1150_stop_word.py" in read(".github/workflows/ci.yml")
    src = read("scripts/today_action_plan.py")
    assert '"A1:Q80" if k["stop_word"] else "A1:P80"' in src
    ci = read(".github/workflows/ci.yml")
    assert "VERSION 1.1.153 (2026-12-09) -- ONE WORD FOR ONE WORKING STOP" in ci or (
        "(1.1.153, 2026-12-09: ONE WORD FOR ONE WORKING STOP)" in ci)
    import scripts.exit_plan as ep  # noqa: PLC0415
    assert ep.STOP_CHECK_COLUMN == tap.STOP_WORD_COLUMN and ep.PAGE_WIDTH == 17           # column Q of A1:Q80


@pytest.mark.parametrize("word", ["ALIGNED", "BROKER TIGHTER", "BROKER LOOSER", "CONFLICT", "PART COVERED",
                                  "OVER COVERED", "PRICE NOT READ", "NO STOP", "BY DECISION", "SHARES DIFFER",
                                  "SOLD AT BROKER", "NOT AT IBKR", "NOT KNOWN"])
def test_s8_every_word_of_the_exit_plan_has_its_words_here(word):
    say, tone, rests = tap.STOP_WORDS[word]
    assert say and tone in ("ok", "warn", "bad") and (rests is None or set(rests) <= {"ok", "low", "none", "partial", "unpriced"})
    assert tap.stop_word_note(_h(word), word) == ("%s: %s" % (word, say), tone)
