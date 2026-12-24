"""today_action_plan 1.17.0 [PLAN-CAUTION]: the buy line says what the plan's checks under test say.

Lesson review of 12 Dec 2026. The Daily Plan's row for a pick carried three notes of its checks under test - the
confirmation check "would wait", the commission check "would wait" and the readiness line NOT READY. Those checks
do not bind while they are under test, so the plan listed the buy, and this page wrote the order with the notes at
the end of the Why cell. The page now says them in the line that gives the order.

Pinned here:
  P1  plan_cautions reads every "would wait" note and the NOT READY line, in the plan's own wordings
  P2  what is not a caution: READY, a size the cost rule would give, the rank, the state, an empty cell
  P3  the plan's order is kept, and caution_text joins the clauses
  P4  the buy step: said first, the order sentence unchanged after it, the levels say it
  P5  a pick without such a note reads as in 1.16.1, word for word
  P6  a cut that was not verified keeps its own lead in front
  P7  an order already at IBKR - working, or larger than the plan - is told the same
  P8  the steps that say do not buy are unchanged
  P9  the Final Decision: the cell other pages show opens with it; every other decision is unchanged
  P10 the page run: section A, Final_Decisions, and nothing else about the pick moves
  P11 the run log: a count, no name; nothing when no open pick carries a note
  P12 the workbook's readers take the Do today cell whole
  P13 version, header, pins and the lane

Every symbol, price, quantity and percentage is invented.
Run: pytest -q tests/test_tap_v1170_plan_caution.py
"""
from __future__ import annotations

import re

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env: the autouse fixture that clears TFB_TAP_*)
    DAILY, HDR, NOW, ROOT, Book, Sheet, _env, cards, ib_capture, ib_order, lrow,
)
from tests.test_tap_v1160_exit_set import CONS, EVID, EXIT, OPEN, WAIT

DAY = "2026-11-12"
CONFIRM = "[observe] confirmation: qualified on 0 of the last 2 market session(s) - would wait"
COST = "[observe] cost: would wait - the round-trip commission would be 0.61% of a 20-share ticket (limit 0.35%)"
NOT_READY = "[observe] readiness: NOT READY - confirmation: qualified on 0 of the last 2 market session(s)"
PLAIN = ["evidence rule PASS (risk 31.0, upside +22%)", "ranked by analyst upside +22% (engine rank 14)",
         "[observe] choice: 1 of 9 qualified name(s) could be bought today - no other name to choose from"]
ROW = " · ".join(PLAIN[:2] + [CONFIRM, COST, PLAIN[2], NOT_READY])        # the shape of the row of the lesson
SAID = ("not confirmed (qualified on 0 of the last 2 market session(s)); round-trip commission 0.61% of the ticket "
        "(limit 0.35%); readiness NOT READY")
DO = "Buy 20 QQB.US with a limit between 48.50 and 50.50; place the stop at 46.00."
LEAD = ("Before buying QQB.US: the plan's checks under test say wait or not ready - %s. They do not bind, so the buy "
        "stays listed and the decision is yours. Then: " % SAID)
TAIL = " · checks under test: wait or not ready"
PLACED_SAID = (" The plan's checks under test say wait or not ready: %s. They do not bind - the decision to keep the "
               "order is yours." % SAID)


def pick(**over):
    p = {"symbol": "QQB.US", "status": "OPEN", "qty": 20.0, "entry": 50.0, "zone_low": 48.5, "zone_high": 50.5,
         "stop": 46.0, "tp1": 58.25, "price": 49.9, "rank": 1.0, "reason": "price is inside the entry zone", "labels": ""}
    p.update(over)
    return p


def ledger(labels="", wait_labels=""):
    return [HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", labels=labels, **OPEN),
            lrow(DAY, "PICK", 2, "QQC.US", "WAIT", labels=wait_labels, **WAIT),
            lrow(DAY, "PIPELINE", 9, "QQD.US", "", wait="next in line (rank 9)")]


def book(rows):
    return Book({"Exit_Plan": Sheet(EXIT), "Daily_Plan": Sheet(DAILY), "_Daily_Plan": Sheet(rows),
                 "Evidence_Board": Sheet(EVID), "Consistency_Check": Sheet(CONS)})


def capture(orders=None):
    orders = orders if orders is not None else [ib_order("Sell 10 QQA", "STOP", "SELL", "STP 92.00, GTC", 10)]
    return ib_capture(orders=orders, positions=[("QQA", 10)], cash=40000.0 / tap.PEG, settled=40000.0 / tap.PEG,
                      at=NOW.astimezone(tap.RIYADH).isoformat(), now=NOW)


def run_page(labels="", wait_labels="", cap=None):
    b = book(ledger(labels, wait_labels))
    assert tap.run_once(False, book=b, now=NOW, capture=cap or capture()) == 0
    return b, b.tabs["Today_Action_Plan"].values


def final(b):
    rows = [r for r in b.tabs["Final_Decisions"].values if any(c != "" for c in r)]
    head = rows[0]
    return dict((r[0], dict(zip(head, r))) for r in rows[1:])


# ----------------------------------------------------------------------------- P1
@pytest.mark.parametrize("note, clause", [
    (CONFIRM, "not confirmed (qualified on 0 of the last 2 market session(s))"),
    ("[observe] confirmation: qualified on 1 of the last 2 market session(s) (the plan's ledger holds 1) - would wait",
     "not confirmed (qualified on 1 of the last 2 market session(s))"),
    ("confirmation: qualified on 2 of the last 3 market session(s) - would wait",
     "not confirmed (qualified on 2 of the last 3 market session(s))"),
    (COST, "round-trip commission 0.61% of the ticket (limit 0.35%)"),
    ("[observe] cost: a share at 3.10 costs 1.47% of a ticket of any size in round-trip commission (limit 0.35%) - "
     "would wait", "round-trip commission 1.47% of the ticket (limit 0.35%)"),
    ("[observe] cost: would wait - the round-trip commission would be 1% of a 3-share ticket (limit 0.5%)",
     "round-trip commission 1% of the ticket (limit 0.5%)"),
    ("[observe] cost: would wait - the split under the limit leaves it out", "the plan's cost check would wait"),
    ("[observe] cost: would wait - with the picks over the commission limit out, its larger ticket would carry "
     "widgets to 31.0% of the account (group cap 30%)", "the plan's cost check would wait"),
    ("[observe] group limit: widgets is 31.0% of the account (limit 30%) - would wait",
     "group limit: widgets is 31.0% of the account (limit 30%)"),
    ("[observe] group cap: widgets would be 33.5% of the account with this buy (limit 30%) - would wait",
     "group cap: widgets would be 33.5% of the account with this buy (limit 30%)"),
    ("[observe] seat wait: the main page has not sized this seat (fast-track (sizing suspended)) - would wait",
     "seat wait: the main page has not sized this seat (fast-track (sizing suspended))"),
    ("[observe] keep-size: would wait (cash for 3 of 9 shares)", "keep-size would wait (cash for 3 of 9 shares)"),
    ("[observe] keep-size: would wait", "keep-size would wait"),
    (NOT_READY, "readiness NOT READY"),
    ("readiness: NOT READY - confirmation: qualified on 0 of the last 2 market session(s)", "readiness NOT READY"),
    ("[observe] readiness: NOT READY - no target: no 12-month forecast and no analyst target above the price",
     "readiness NOT READY (no target above the price)"),
    ("[observe] readiness: NOT READY - analyst target held 3 sync(s): the target is a copy from an earlier sync",
     "readiness NOT READY (its analyst target is a copy from an earlier sync)"),
    ("readiness: NOT READY - analyst target held 3 sync(s): the target is a copy from an earlier sync; no target: no "
     "12-month forecast and no analyst target above the price",
     "readiness NOT READY (no target above the price and its analyst target is a copy from an earlier sync)"),
])
def test_p1_every_wait_note_of_the_plan_is_read(note, clause):
    assert tap.plan_cautions(note) == [clause]
    assert tap.plan_cautions("  " + note + "  ") == [clause]                            # a padded cell
    assert tap.plan_cautions(PLAIN[0] + " · " + note + " · " + PLAIN[1]) == [clause]    # among other notes
    assert tap.plan_cautions(PLAIN[0] + " ·  " + note + "  · " + PLAIN[1]) == [clause]  # a hand-edited cell


def test_p1_the_wordings_are_the_daily_plans_own():
    """The notes this file feeds are the sentences scripts/daily_plan.py writes: if the plan rewords one, this fails
    here and the reader is looked at again."""
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    for piece in ('"confirmation: qualified on %d of the last %d market session(s)%s"',
                  'c["labels"].append("[observe] %s - would wait" % words)',
                  'p["labels"].append("[observe] %s - would wait" % words)',
                  'c["labels"].append("[observe] cost: %s - would wait" % words)',
                  'c["labels"].append("[observe] cost: would wait - %s" % (',
                  '"the round-trip commission would be %.2f%% of a %d-share ticket (limit %s%%)"',
                  '"a share at %s costs %.2f%% of a ticket of any size in round-trip commission (limit %s%%)"',
                  '"[observe] keep-size: would wait (%s)"', '"%sreadiness: NOT READY - %s"', '"%sreadiness: READY"',
                  '"no target: no 12-month forecast and no analyst target above the price"',
                  '"%s: the target is a copy from an earlier sync"', '" · ".join(c.get("labels") or [])'):
        assert piece in src, piece


# ----------------------------------------------------------------------------- P2
@pytest.mark.parametrize("note", PLAIN + [
    "", None, "   ", "[observe] readiness: READY", "readiness: READY",
    "[observe] cost: would be 40 share(s) (today's split: 31) once the picks over the commission limit give way",
    "[observe] cost: would be bought, 12 share(s), in place of a pick over the commission limit",
    "confirmation: qualified on 2 of the last 2 market session(s)",                     # confirmed: no wait
    "state rule: shock and still falling (50% size, 1 new name)", "honest 1M +1.5%", "analyst target held 3 sync(s)",
    "it would wait for no one", "a note that would wait in its middle - and goes on",
    "seat - would wait is not how this note ends", "The owner said: would wait", "would wait",
])
def test_p2_what_is_not_a_caution(note):
    assert tap.plan_cautions(note) == []
    assert tap.caution_text({"labels": note}) == ""
    assert tap.caution_text({}) == ""


# ----------------------------------------------------------------------------- P3
def test_p3_the_plans_order_is_kept_and_the_clauses_join():
    assert tap.plan_cautions(ROW) == SAID.split("; ")
    assert tap.caution_text({"labels": ROW}) == SAID
    back = " · ".join([NOT_READY, PLAIN[0], COST, CONFIRM])
    assert tap.plan_cautions(back) == list(reversed(SAID.split("; ")))
    assert tap.caution_text({"labels": CONFIRM}) == SAID.split("; ")[0]                 # one note, no joiner
    assert tap.plan_cautions(CONFIRM + " · " + CONFIRM) == [SAID.split("; ")[0]] * 2    # the row is read as written


# ----------------------------------------------------------------------------- P4
def test_p4_the_buy_step_says_it_first_and_the_order_after_it():
    plain = tap.pick_step(pick(labels=" · ".join(PLAIN)), {}, True)
    said = tap.pick_step(pick(labels=ROW), {}, True)
    assert plain["do"] == DO
    assert said["do"] == LEAD + DO and said["do"].endswith(DO) and said["do"].startswith("Before buying QQB.US: ")
    assert said["levels"] == plain["levels"] + TAIL == "price 49.90 · first target 58.25" + TAIL
    assert said["urgency"] == plain["urgency"] and said["symbol"] == plain["symbol"] and said["source"] == plain["source"]
    assert "kind" not in said and tap.step_kind(said) == tap.step_kind(plain) == "buy"   # the chip is the buy chip
    assert said["why"].endswith(ROW) and plain["why"].endswith(" · ".join(PLAIN))        # the Why cell still holds all
    one = tap.pick_step(pick(labels=COST), {}, True)
    assert one["do"] == ("Before buying QQB.US: the plan's checks under test say wait or not ready - round-trip "
                         "commission 0.61% of the ticket (limit 0.35%). They do not bind, so the buy stays listed and "
                         "the decision is yours. Then: " + DO)


def test_p4_the_exit_set_levels_keep_their_place():
    p = pick(labels=ROW)
    p["exit_set"] = tap.pick_exit_set(p)
    st = tap.pick_step(p, {}, True)
    assert st["levels"].startswith("price 49.90 · stop 46.00 · first target 54.00 ") and st["levels"].endswith(TAIL)
    assert st["levels"].count("checks under test") == 1


# ----------------------------------------------------------------------------- P5
@pytest.mark.parametrize("labels", ["", " · ".join(PLAIN), "[observe] readiness: READY",
                                    "confirmation: qualified on 2 of the last 2 market session(s)"])
def test_p5_a_pick_without_a_wait_note_reads_as_before(labels):
    st = tap.pick_step(pick(labels=labels), {}, True)
    assert st["do"] == DO and st["levels"] == "price 49.90 · first target 58.25"
    assert "checks under test" not in st["do"] + st["levels"]
    assert tap._pick_decision(pick(labels=labels)) == (
        "BUY", "Buy 20 shares with a limit between 48.50 and 50.50; place the stop at 46.00.")
    placed = tap.pick_step(pick(labels=labels, placed=[(50.2, 20.0)]), {}, True)
    assert "checks under test" not in placed["do"] + placed["levels"]


# ----------------------------------------------------------------------------- P6
def test_p6_a_cut_that_was_not_verified_keeps_its_lead_in_front():
    st = tap.pick_step(pick(labels=ROW), {}, False)
    first = "Before buying, check the main page: its source pages were not verified at the cut. Then: "
    assert st["do"] == first + LEAD + DO
    assert tap.pick_step(pick(), {}, False)["do"] == first + DO                          # 1.16.1


# ----------------------------------------------------------------------------- P7
def test_p7_an_order_already_working_is_told_the_same():
    plain = tap.pick_step(pick(placed=[(50.2, 20.0)]), {}, True)
    said = tap.pick_step(pick(labels=ROW, placed=[(50.2, 20.0)]), {}, True)
    assert plain["kind"] == said["kind"] == "placed" and plain["do"].startswith("The buy order for QQB.US is working")
    assert said["do"] == plain["do"] + PLACED_SAID
    assert said["levels"] == plain["levels"] + TAIL
    assert "Before buying" not in said["do"] and "Then: " not in said["do"]              # nothing new to place


def test_p7_an_order_larger_than_the_plan_is_told_the_same():
    over = dict(placed=[(50.2, 30.0)], order_excess=(30.0, 20.0))
    plain = tap.pick_step(pick(**over), {}, True)
    said = tap.pick_step(pick(labels=ROW, **over), {}, True)
    assert plain["kind"] == said["kind"] == "reduce" and plain["do"].startswith("Reduce the buy order for QQB.US")
    assert said["do"] == plain["do"] + PLACED_SAID
    assert said["levels"] == plain["levels"] + TAIL
    assert said["urgency"] == plain["urgency"]


def test_p7_the_sentence_for_an_order_at_the_broker():
    assert tap._placed_caution("") == "" and tap._placed_caution(SAID) == PLACED_SAID
    assert tap._CAUTION_LEVEL == TAIL


# ----------------------------------------------------------------------------- P8
@pytest.mark.parametrize("odd", [dict(review_reason="the capture is old"), dict(unfunded=(3750.0, 100.0)),
                                 dict(status="WAIT"), dict(status="INVALIDATED"), dict(status="EXECUTED"), dict(qty=0)])
def test_p8_the_steps_that_say_do_not_buy_are_unchanged(odd):
    a, b = tap.pick_step(pick(labels=ROW, **odd), {}, True), tap.pick_step(pick(**odd), {}, True)
    assert (a is None) == (b is None)
    assert (a is None) == ("status" in odd or "qty" in odd)                              # those give no step at all
    if a is not None:
        assert a["do"] == b["do"] and a["levels"] == b["levels"] and a["kind"] == b["kind"]
        assert "checks under test" not in a["do"] + a["levels"]


# ----------------------------------------------------------------------------- P9
def test_p9_the_final_decision_opens_with_it():
    assert tap._pick_decision(pick(labels=ROW)) == (
        "BUY", "Checks under test say wait or not ready (%s). Buy 20 shares with a limit between 48.50 and 50.50; "
               "place the stop at 46.00." % SAID)
    assert tap._pick_decision(pick(labels=ROW, placed=[(50.2, 20.0)])) == (
        "BUY", "The buy order is working at IBKR (20 shares); nothing new to place. The plan's checks under test say "
               "wait or not ready (%s)." % SAID)
    assert tap._pick_decision(pick(placed=[(50.2, 20.0)])) == (
        "BUY", "The buy order is working at IBKR (20 shares); nothing new to place.")


@pytest.mark.parametrize("odd", [dict(review_reason="the capture is old"), dict(unfunded=(3750.0, 100.0)),
                                 dict(ticket_problem="the stop is above the entry"), dict(qty=0),
                                 dict(status="WAIT", reason="price 31.00 is above the entry zone"),
                                 dict(status="INVALIDATED", reason="the stop was hit"), dict(status="EXECUTED"),
                                 dict(placed=[(50.2, 20.0)], placed_stale=True, review_reason="a day order was read")])
def test_p9_every_other_decision_is_unchanged(odd):
    got, was = tap._pick_decision(pick(labels=ROW, **odd)), tap._pick_decision(pick(**odd))
    assert got == was and "under test" not in got[1] and got[0] != "BUY"


# ----------------------------------------------------------------------------- P10
def test_p10_the_page_says_it_in_section_a_and_in_final_decisions():
    b0, page0 = run_page(labels=" · ".join(PLAIN))
    b1, page1 = run_page(labels=ROW)
    c0 = dict((c[1], c) for c in cards(page0))
    c1 = dict((c[1], c) for c in cards(page1))
    assert c0["QQB.US"][2] == DO and c1["QQB.US"][2] == LEAD + DO
    assert c1["QQB.US"][4] == c0["QQB.US"][4] + TAIL
    assert ROW in c1["QQB.US"][5]                                                      # the Why cell holds the notes
    # the same steps, in the same order, for the same symbols, from the same sources
    assert [(c[0], c[1], c[3]) for c in cards(page0)] == [(c[0], c[1], c[3]) for c in cards(page1)]
    # the Final Decision cell carries the step word for word (final_decisions: own_steps), so every page that shows
    # the plan's order - the main page's orders line, the v2 pages, the plan of record - shows the notes with it
    f0, f1 = final(b0), final(b1)
    assert f0["QQB.US"]["Do today"] == DO and f1["QQB.US"]["Do today"] == LEAD + DO
    for col in ("Decision", "Qty", "Limit", "Stop"):
        assert f1["QQB.US"][col] == f0["QQB.US"][col], col
    assert f1["QQB.US"]["Decision"] == "BUY"
    # nothing about any other stock moves
    assert sorted(f0) == sorted(f1)
    for sym in f0:
        if sym != "QQB.US":
            assert f1[sym] == f0[sym], sym


def test_p10_a_pick_that_waits_shows_no_caution_line():
    """A WAIT pick gives no buy step, so there is no order line to put the notes in front of."""
    b, page = run_page(wait_labels=ROW)
    assert all("checks under test" not in str(c) for r in page for c in r)
    assert "under test" not in final(b)["QQC.US"]["Do today"]


def test_p10_a_working_order_on_the_page():
    cap = capture(orders=[ib_order("Sell 10 QQA", "STOP", "SELL", "STP 92.00, GTC", 10),
                          ib_order("Buy 20 QQB", "LIMIT", "BUY", "LMT 50.20, DAY", 20, limit=50.2)])
    b, page = run_page(labels=ROW, cap=cap)
    card = dict((c[1], c) for c in cards(page))["QQB.US"]
    assert card[2].startswith("The buy order for QQB.US is working at IBKR: 20 shares at 50.20.")
    assert card[2].endswith(PLACED_SAID) and card[4].endswith(TAIL)
    assert final(b)["QQB.US"]["Do today"] == card[2]                                    # word for word


# ----------------------------------------------------------------------------- P11
def test_p11_the_run_log_counts_and_names_nothing(capsys, monkeypatch):
    monkeypatch.setenv("TFB_TAP_LOG_DETAIL", "off")                                      # the public log (1.8.2)
    run_page(labels=ROW)
    out = capsys.readouterr().out
    line = [ln for ln in out.splitlines() if "plan cautions (1.17.0)" in ln]
    assert line == ["[today_plan %s] plan cautions (1.17.0): 1 open pick(s) carry a wait or not-ready note of the "
                    "plan's checks under test - said in the buy line" % tap.__version__]
    assert "QQ" not in out                                                               # no symbol in the public log
    assert "step 1 of 1: Before buying" in out                                           # the step by its first words
    assert "0.61%" not in out and "qualified on" not in out                              # the notes stay on the page


def test_p11_nothing_is_logged_when_no_open_pick_carries_a_note(capsys):
    run_page(labels=" · ".join(PLAIN), wait_labels=ROW)                                  # the WAIT pick does not count
    assert "plan cautions" not in capsys.readouterr().out
    run_page()
    assert "plan cautions" not in capsys.readouterr().out


def test_p11_only_an_open_pick_with_a_size_is_counted(capsys):
    b = book([HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", labels=ROW, **dict(OPEN, qty=0)),
              lrow(DAY, "PICK", 2, "QQC.US", "WAIT", labels=ROW, **WAIT)])
    assert tap.run_once(False, book=b, now=NOW, capture=capture()) == 0
    assert "plan cautions" not in capsys.readouterr().out                                # no order line, nothing to count
    b = book([HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", labels=ROW, **OPEN),
              lrow(DAY, "PICK", 2, "QQC.US", "OPEN", labels=COST, **dict(WAIT, price=30.0, reason="inside the zone"))])
    assert tap.run_once(False, book=b, now=NOW, capture=capture()) == 0
    assert "plan cautions (1.17.0): 2 open pick(s) carry" in capsys.readouterr().out


def test_p11_the_step_kind_in_the_log_carries_no_symbol_or_number():
    st = tap.pick_step(pick(labels=ROW), {}, True)
    assert tap._step_kind(st) == "Before buying"
    assert tap._step_kind(tap.pick_step(pick(), {}, True)) == "Buy"


# ----------------------------------------------------------------------------- P12
def test_p12_the_workbook_readers_take_the_cell_whole():
    """The pages that show the plan's order read the Do today cell as one text. The three tests the v2 pages run on
    it look for words the new lead does not use, and two of them only on a HOLD row."""
    gs = (ROOT / "apps_script/31_Final_Decision_Column.gs").read_text(encoding="utf-8")
    assert "if (r.todo) return r.sym + ' - ' + r.todo.replace(/\\.\\s*$/, '');" in gs    # no parsing of the sentence
    assert "todo: fdcTrim_(cell(row, 'Do today'))" in gs
    por = (ROOT / "apps_script/28_Plan_Of_Record.gs").read_text(encoding="utf-8")
    assert "var todo = get(row, 'Do today').replace(/\\.\\s*$/, ''), txt = sym;" in por
    board = (ROOT / "scripts/markets_board.py").read_text(encoding="utf-8")
    assert 'out[sym] = (text(cells[1]).upper(), text(cells[2]))' in board                # the board reads it whole too
    v2 = (ROOT / "apps_script/27_Decision_Pages_v2.gs").read_text(encoding="utf-8")
    assert "/no stop order is asked for/i.test(dp2Str_(r.todo))" in v2
    assert "/\\bVerify\\b.*\\bbefore (any change|acting|any new buy)/i.test(dp2Str_(r.todo))" in v2
    assert "r.decision === 'HOLD' && !/\\b(raise|place|verify)\\b/i.test(dp2Str_(r.todo))" in v2
    for sentence in (LEAD + DO, "The buy order for QQB.US is working at IBKR: 20 shares at 50.20." + PLACED_SAID,
                     tap._pick_decision(pick(labels=ROW))[1]):
        assert "no stop order is asked for" not in sentence
        assert not re.search(r"\bVerify\b.*\bbefore (any change|acting|any new buy)", sentence, re.I)


# ----------------------------------------------------------------------------- P13
def test_p13_version_header_pins_and_the_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1") and "v1.17.0 (2026-12-12)" in doc and "1.17.0: [PLAN-CAUTION]" in doc
    assert "v1.16.1 (2026-12-11)" in doc                                                 # the history stays
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_tap_v1170_plan_caution.py" in ci and "# VERSION 1.1.162 (2026-12-12)" in ci
    assert "# VERSION 1.1.161 (2026-12-11)" in ci                                        # the line before it is kept


def test_p13_this_file_names_no_real_holding():
    me = (ROOT / "tests/test_tap_v1170_plan_caution.py").read_text(encoding="utf-8")
    used = set(re.findall(r"\b[A-Z]{2,5}\.(?:US|SR)\b", me))
    assert used <= {"QQA.US", "QQB.US", "QQC.US", "QQD.US"}, used


def test_ticket_caution_uses_final_commission_after_minimum_fee():
    floor = ("[observe] cost: a share at 8.00 costs 0.57% of a ticket of any size in round-trip "
             "commission (limit 0.35%) - would wait")
    ticket = "round-trip commission 1.14% of the ticket (limit 0.35%)"
    assert tap.caution_text({"labels": floor + " · [observe] " + ticket}) == ticket
    assert tap.plan_cautions(ticket + " · " + floor) == [ticket]
    assert tap.plan_cautions(ticket) == []


def test_ticket_caution_keeps_checks_separate():
    ticket = "round-trip commission 0.82% of the ticket (limit 0.35%)"
    assert tap.plan_cautions(COST + " · " + ticket) == [ticket]
    for other in (ticket.replace("0.35", "0.50"), ticket + " · " + ticket, "round-trip commission unknown"):
        assert tap.plan_cautions(COST + " · " + other) == tap.plan_cautions(COST)
