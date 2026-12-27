"""today_action_plan 1.16.0 [EXIT-SET]: a buy row shows the Exit Plan's first target and calls the forecast a forecast.

Full review of 11 Dec 2026, item D3. The page showed a pick's "first target" twice - in the levels of its buy step and
in the First target column of section C - and both carried the Daily Plan's TP1, half-way to the 12-month forecast.
The Exit Plan's first target is one risk unit above the entry. One stock had two first targets.

Pinned here:
  X1  pick_exit_set: target = entry + (entry - stop); None without an entry or a stop under it
  X2  the levels sentence: one stop, one first target, the forecast under its own name; "" when the setting is off
  X3  the buy step and the working-order step carry it; the "do" sentence does not change
  X4  build() gives every pick the key when the setting is on and removes it when it is off
  X5  the page: section A, the First target column of section C and the line under the table
  X6  off is 1.15.0 text for text; on and off differ in those cells only; Final_Decisions is the same
  X7  a pick with no stop gets no first target, and the forecast is never shown under that name
  X8  version, pins, the workflow mapping and the lane

Every symbol, price and quantity is invented.
Run: pytest -q tests/test_tap_v1160_exit_set.py
"""
from __future__ import annotations

import copy

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env: the autouse fixture that clears TFB_TAP_*)
    DAILY, HDR, NOW, ROOT, Book, Sheet, _env, cards, ib_capture, ib_order, lrow,
)

DAY = "2026-11-12"
EXIT = [["EXIT PLAN"],
        ["As of 2026-11-12 07:31 Riyadh · daily bars to 2026-11-11"], ["Rule: ..."], ["0 actions"], [],
        ["HOLDINGS (1)"],
        ["Symbol", "Name", "Qty", "Entry", "Last close", "Live", "P/L %", "Highest close", "ATR %", "Gain at high (R)",
         "Stop", "Was", "Target", "Action", "Why", "Broker stop"],
        ["QQA.US", "Invented holding", "10", "100.00", "101.00", "", "+1.0%", "102", "2.0", "0.2", "92.00", "92.00",
         "108.00", "HOLD", "+0.2R at the high", "92.00"],
        [], ["TODAY'S PLAN PICKS - per-stock levels (0)"], ["Symbol", "Entry", "Plan stop"]]
EVID = [["EVIDENCE BOARD"], ["Built 2026-11-12 07:40 Riyadh · evidence_board 1.1.0"], [], ["1. MARKET STATE"],
        ["Market", "Bars to", "Above 50-day avg", "Above 200-day avg", "State", "After this state: all names up", "Avg return",
         "Strong-trend names up", "Weeks seen", "Reading"],
        ["US", "2026-11-10", "40.4%", "48.1%", "MIXED", "55.1%", "1.09%", "50.6%", "16", ""], [],
        ["2. NAMES"],
        ["Symbol", "Name", "Engine label", "Engine score", "Shadow score", "Chance up, 21 bars", "Based on"],
        ["QQB.US (pick)", "Invented", "INVESTABLE", "74.8", "86.1", "56.2%", "US, mixed market"], [],
        ["How to read"]]
CONS = [["CONSISTENCY CHECK - the same figure on every page"], ["As of 2026-11-12 07:51 Riyadh · 0 mismatch(es)"], [],
        ["Check", "Status", "Detail", "First page", "Second page", "Pages compared"],
        ["C5 quantities", "MATCH", "quantities agree"]]
OPEN = dict(qty=20, entry=50.0, zl=48.5, zh=50.5, stop=46.0, tp1=58.25, price=49.9)          # R = 4.00: target 54.00
WAIT = dict(qty=10, entry=30.0, zl=29.1, zh=30.3, stop=27.6, tp1=33.0, price=31.0,           # R = 2.40: target 32.40
            reason="price 31.00 is above the entry zone")
SENTENCE = ("stop 46.00 · first target 54.00 (one risk unit each side of the entry 50.00: the Exit Plan's first levels, "
            "set again from the fill price) · 12-month forecast half-way 58.25")
DO = "Buy 20 QQB.US with a limit between 48.50 and 50.50; place the stop at 46.00."


def ledger(open_row=None, wait_row=None):
    return [HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", **(open_row or OPEN)),
            lrow(DAY, "PICK", 2, "QQC.US", "WAIT", **(wait_row or WAIT)),
            lrow(DAY, "PIPELINE", 9, "QQD.US", "", wait="next in line (rank 9)")]


def book(rows=None):
    return Book({"Exit_Plan": Sheet(EXIT), "Daily_Plan": Sheet(DAILY), "_Daily_Plan": Sheet(rows or ledger()),
                 "Evidence_Board": Sheet(EVID), "Consistency_Check": Sheet(CONS)})


def capture(orders=None, cash_sar=40000.0):
    """The broker as the Exit Plan's page shows it: the holding, its stop, and cash for the buy."""
    orders = orders if orders is not None else [ib_order("Sell 10 QQA", "STOP", "SELL", "STP 92.00, GTC", 10)]
    return ib_capture(orders=orders, positions=[("QQA", 10)], cash=cash_sar / tap.PEG, settled=cash_sar / tap.PEG,
                      at=NOW.astimezone(tap.RIYADH).isoformat(), now=NOW)


def run_page(monkeypatch, mode=None, rows=None, cap=None):
    if mode is not None:
        monkeypatch.setenv("TFB_TAP_EXIT_SET", mode)
    b = book(rows)
    assert tap.run_once(False, book=b, now=NOW, capture=cap or capture()) == 0
    return b, b.tabs["Today_Action_Plan"].values


def section_c(page):
    """(header row, pick rows by symbol, the rows between the last pick and section D)."""
    i = [n for n, r in enumerate(page) if str(r[0]).startswith("C. NEW BUYS")][0]
    j = [n for n, r in enumerate(page) if str(r[0]).startswith("D. PIPELINE")][0]
    head, body = page[i + 1], page[i + 2:j]
    picks = dict((r[0], r) for r in body if str(r[0]).endswith(".US"))
    return head, picks, [r[0] for r in body if r[0] and not str(r[0]).endswith(".US")]


def pick(**over):
    p = {"symbol": "QQB.US", "status": "OPEN", "qty": 20.0, "entry": 50.0, "zone_low": 48.5, "zone_high": 50.5,
         "stop": 46.0, "tp1": 58.25, "price": 49.9, "rank": 1.0, "reason": "price is inside the entry zone", "labels": ""}
    p.update(over)
    return p


# ----------------------------------------------------------------------------- X1
def test_x1_the_first_target_is_one_risk_unit_above_the_entry():
    es = tap.pick_exit_set(pick())
    assert es == {"entry": 50.0, "stop": 46.0, "target": 54.0, "pct": pytest.approx(8.0)}
    assert es["target"] - es["entry"] == es["entry"] - es["stop"]                       # the Exit Plan's rule
    assert tap.pick_exit_set(pick(entry=14.25, stop=13.11))["target"] == pytest.approx(15.39)
    for bad in (dict(stop=None), dict(stop=0), dict(stop=50.0), dict(stop=51.0), dict(stop=-1.0), dict(entry=None),
                dict(entry=0), dict(entry=None, stop=None)):
        assert tap.pick_exit_set(pick(**bad)) is None, bad


def test_x1_the_rule_is_the_exit_plans_own():
    from scripts import exit_plan as ep
    import datetime as dt
    bars = [(dt.date(2026, 10, i + 1), 50.0, 51.0, 49.0, 50.0, 1.0) for i in range(20)]   # a 2.00 range every day
    k = {"atr_init": 2.0, "min_pct": 4.0, "max_pct": 8.0, "sr_max_pct": 6.0, "wide_atr_init": 3.0, "wide_min_pct": 6.0,
         "wide_max_pct": 12.0}
    lv = ep.pick_levels("QQB.US", 50.0, bars, k)
    assert lv["ok"] and lv["stop"] == pytest.approx(46.0) and lv["target"] == pytest.approx(54.0)
    es = tap.pick_exit_set(pick(entry=50.0, stop=lv["stop"]))                            # the plan's stop is that stop
    assert es["target"] == pytest.approx(lv["target"]) and es["pct"] == pytest.approx(lv["dist_pct"])


# ----------------------------------------------------------------------------- X2
def test_x2_the_levels_sentence():
    on = pick(exit_set=tap.pick_exit_set(pick()))
    assert tap.exit_set_levels(on) == SENTENCE
    assert tap.exit_set_levels(dict(on, tp1=None)) == SENTENCE.split(" · 12-month")[0]   # no forecast, no forecast words
    assert tap.exit_set_levels(pick()) == ""                                             # the setting is off: no key
    assert tap.exit_set_levels(pick(exit_set=None)) == "12-month forecast half-way 58.25"
    assert tap.exit_set_levels(pick(exit_set=None, tp1=None)) == "no stop or target on the plan's row"
    assert SENTENCE.count("first target") == 1 and "first target 58.25" not in SENTENCE


# ----------------------------------------------------------------------------- X3
def test_x3_the_buy_step_and_the_working_order_step():
    off = tap.pick_step(pick(), {}, True)
    on = tap.pick_step(pick(exit_set=tap.pick_exit_set(pick())), {}, True)
    assert off["do"] == on["do"] == DO and off["why"] == on["why"]
    assert off["levels"] == "price 49.90 · first target 58.25"                           # 1.15.0
    assert on["levels"] == "price 49.90 · " + SENTENCE
    assert {k: v for k, v in on.items() if k != "levels"} == {k: v for k, v in off.items() if k != "levels"}
    placed = dict(placed=[(50.2, 20.0)])
    off = tap.pick_step(pick(**placed), {}, True)
    on = tap.pick_step(pick(exit_set=tap.pick_exit_set(pick()), **placed), {}, True)
    assert off["levels"] == "plan: 20 shares · limit 48.50 - 50.50 · first target 58.25"
    assert on["levels"] == "plan: 20 shares · limit 48.50 - 50.50 · " + SENTENCE
    assert off["do"] == on["do"] and on["kind"] == "placed"
    # the steps that never named a first target are the same with the key and without it
    for odd in (dict(review_reason="the capture is old"), dict(unfunded=(3750.0, 100.0)),
                dict(placed=[(50.2, 30.0)], order_excess=(30.0, 20.0))):
        assert tap.pick_step(pick(exit_set=tap.pick_exit_set(pick()), **odd), {}, True) == tap.pick_step(pick(**odd), {}, True)


# ----------------------------------------------------------------------------- X4
def test_x4_build_sets_the_key_only_while_the_setting_is_on():
    plan = tap.read_plan(ledger(), NOW.astimezone(tap.RIYADH).date())
    ages = {"Exit_Plan": 0.5, "Daily_Plan": 0.3}
    k = {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}
    d = tap.build(tap.read_holdings(EXIT), plan, tap.read_evidence(EVID), [], ages, dict(k, exit_set=True))
    assert d["exit_set"] is True and [p["exit_set"]["target"] for p in d["picks"]] == [54.0, pytest.approx(32.4)]
    steps_on = copy.deepcopy(d["steps"])
    d = tap.build(tap.read_holdings(EXIT), plan, tap.read_evidence(EVID), [], ages, k)   # the same plan, the setting off
    assert d["exit_set"] is False and all("exit_set" not in p for p in d["picks"])       # no stale key is left behind
    # with no broker capture a pick is a step to verify, and that step never named a first target: on = off
    assert [s["levels"] for s in d["steps"] if s["symbol"] == "QQB.US"] == ["research: 20 shares · limit 48.50 - 50.50 · stop 46.00"]
    assert d["steps"] == steps_on


# ----------------------------------------------------------------------------- X5
def test_x5_the_page_shows_one_first_target(monkeypatch):
    _b, page = run_page(monkeypatch)                                                     # the default is on
    step = [c for c in cards(page) if c[1] == "QQB.US"]
    assert len(step) == 1 and step[0][2] == DO and step[0][4] == "price 49.90 · " + SENTENCE
    head, picks, under = section_c(page)
    assert head == ["Symbol", "Status", "Shares", "Entry zone", "Price now", "Stop", "First target",
                    "Chance up, 21 bars", "Shadow score", "Reason"]
    assert picks["QQB.US"][5:7] == ["46.00", "54.00"] and picks["QQC.US"][5:7] == ["27.60", "32.40"]
    assert under == [tap.EXIT_SET_NOTE]
    flat = " | ".join(str(c) for r in page for c in r)
    assert "first target 58.25" not in flat and flat.count("12-month forecast half-way 58.25") == 1
    assert "33.00" not in " | ".join(str(c) for c in picks["QQC.US"])                    # a waiting pick's forecast is not its target


# ----------------------------------------------------------------------------- X6
def test_x6_off_is_the_page_of_1150_and_the_decisions_do_not_move(monkeypatch):
    b_on, on = run_page(monkeypatch, "on")
    b_off, off = run_page(monkeypatch, "off")
    step = [c for c in cards(off) if c[1] == "QQB.US"][0]
    assert step[2] == DO and step[4] == "price 49.90 · first target 58.25"
    head, picks, under = section_c(off)
    assert picks["QQB.US"][6] == "58.25" and picks["QQC.US"][6] == "33.00" and under == []
    assert tap.EXIT_SET_NOTE not in " | ".join(str(c) for r in off for c in r)
    # on and off: the same rows but for the note line; the same cells but for the levels and the two First targets
    rest = [r for r in on if r[0] != tap.EXIT_SET_NOTE]
    assert len(rest) == len(off) and len(on) == len(off) + 1
    changed = [(a, b) for row_on, row_off in zip(rest, off) for a, b in zip(row_on, row_off) if a != b]
    assert sorted(changed, key=str) == sorted([("price 49.90 · " + SENTENCE, "price 49.90 · first target 58.25"),
                                               ("54.00", "58.25"), ("32.40", "33.00")], key=str)
    assert b_on.tabs[tap.FINAL_TAB].values == b_off.tabs[tap.FINAL_TAB].values          # one decision per stock: unmoved
    for word in ("0", "false", "no", "OFF"):
        _b, page = run_page(monkeypatch, word)
        assert section_c(page)[1]["QQB.US"][6] == "58.25"
    for word in ("on", "1", "anything else"):
        _b, page = run_page(monkeypatch, word)
        assert section_c(page)[1]["QQB.US"][6] == "54.00"


# ----------------------------------------------------------------------------- X7
def test_x7_a_pick_with_no_stop_gets_no_first_target(monkeypatch):
    rows = ledger(open_row=dict(OPEN, stop=""), wait_row=dict(WAIT, stop=31.0))          # none; and one above the entry
    _b, page = run_page(monkeypatch, rows=rows)
    _head, picks, under = section_c(page)
    assert picks["QQB.US"][5:7] == ["", ""] and picks["QQC.US"][5:7] == ["31.00", ""] and under == [tap.EXIT_SET_NOTE]
    step = [c for c in cards(page) if c[1] == "QQB.US"][0]
    # the ticket check of 1.11.0 already stops such a pick: a step to verify, with the levels it always had
    assert step[2].startswith("Verify QQB.US before any new buy or stop change: the plan's ticket is not valid")
    assert step[4] == "research: 20 shares · limit 48.50 - 50.50 · stop "
    flat = " | ".join(str(c) for r in page for c in r)
    assert "first target 58.25" not in flat and "58.25" not in " | ".join(str(c) for c in picks["QQB.US"])
    monkeypatch.setenv("TFB_TAP_TICKET", "off")                                          # without that check: the buy step
    _b, page = run_page(monkeypatch, rows=rows)
    step = [c for c in cards(page) if c[1] == "QQB.US"][0]
    assert step[4] == "price 49.90 · 12-month forecast half-way 58.25"                   # the forecast, under its own name
    monkeypatch.delenv("TFB_TAP_TICKET")
    no_pick = [HDR, lrow(DAY, "PIPELINE", 9, "QQD.US", "", wait="next in line (rank 9)")]
    _b, page = run_page(monkeypatch, rows=no_pick)
    flat = " | ".join(str(c) for r in page for c in r)
    assert "Today's plan has no pick: no name passed the execution gates." in flat
    assert tap.EXIT_SET_NOTE not in flat and section_c(page)[1] == {}                    # no table, no line about it


# ----------------------------------------------------------------------------- X8
def test_x8_version_pins_workflow_and_lane():
    assert tap.__version__ in ("1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.16.0: [EXIT-SET]" in (tap.__doc__ or "")
    read = lambda p: (ROOT / p).read_text(encoding="utf-8")  # noqa: E731
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in read("scripts/verify_deployment.py")
    wf = read(".github/workflows/today_action_plan.yml")
    assert "TFB_TAP_EXIT_SET: ${{ vars.TFB_TAP_EXIT_SET || 'on' }}" in wf and "# VERSION 1.14.0 (2026-12-11)" in wf
    assert "tests/test_tap_v1160_exit_set.py" in read(".github/workflows/ci.yml")
    src = read("scripts/today_action_plan.py")
    assert '"exit_set": exit_set_on()' in src and src.count("def pick_exit_set(") == 1
    assert copy.deepcopy(tap.exit_set_on()) is True                                      # the default with no variable set
    # the Daily Plan's ledger and its readers are not part of this change
    assert '"tp1": num(cell(r, col.get("TP1")))' in src
