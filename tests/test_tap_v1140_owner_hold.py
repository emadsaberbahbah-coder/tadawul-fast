"""today_action_plan 1.14.0 [OWNER-HOLD]: a hold by the owner's own decision, with its reason, review date and result.

Owner, Sun 6 Dec 2026 10:48 Riyadh: build the five improvements of the morning review; one was "Hold by the owner's
decision" - a recorded choice with its reason and a review date, measured afterwards. A row in the workbook tab
Owner_Decisions turns the Exit Plan's sale of a holding into HOLD, rule "Owner", until its review date (at most 14 days)
and while the loss stays under 15%. Invented symbols only (the repository is public).
"""
from __future__ import annotations

import datetime as dt

import yaml

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    NOW, ROOT, Sheet, _env, _final, _final_book, cards,
)
from tests.test_tap_v1130_keep_decision import OLD_PAGE, _captured, _sell_exit

TODAY = dt.date(2026, 11, 12)                                   # NOW is 09:00 Riyadh on Thu 12 Nov 2026
D = dt.date


def _held(sym="KD1.US", action="SELL", qty=52, stop=63.20, **more):
    h = {"symbol": sym, "action": action, "qty": qty, "stop": stop, "entry": 68.74, "last": 62.90, "pl_pct": "-8.5%",
         "broker_stop": 63.20, "why": "last close is at or below the stop"}
    h.update(more)
    return h


def _row(decided=D(2026, 11, 10), review=D(2026, 11, 20), reason="waiting for the earnings call", price=64.0):
    return {"decided": decided, "review": review, "reason": reason, "price": price}


def _state(h=None, row=None, today=TODAY, mode="on", days=14, loss=15):
    out = tap.owner_state(h or _held(), row if row is not None else _row(), today, mode, days, loss)
    if out:
        out["max_loss"] = loss
    return out


# ----------------------------------------------------------------------------- O1 the tab
def test_o1_reading_the_owner_decisions_tab():
    vals = [["Owner decisions - one row per choice"],
            tap.OWNER_HEAD,
            ["kd1.us", "hold", "first reason", "2026-11-08", "2026-11-15", "61.5"],
            ["KD1.US", "HOLD", "second reason", "2026-11-10", "11/20/2026", ""],
            ["KD1.US", "HOLD", "older, listed later", "2026-11-09", "2026-11-12", ""],
            ["KD2.US", "SELL", "not a hold", "2026-11-10", "", ""],
            ["KD3.US", "HOLD", "no date", "", "2026-11-20", ""],
            ["KD4 US", "HOLD", "not a symbol", "2026-11-10", "", ""],
            ["", "HOLD", "no symbol", "2026-11-10", "", ""],
            ["KD5.US", "HOLD", "", "2026-11-11", "", "1,234.5"]]
    rows, counts = tap.read_owner_decisions(vals)
    assert counts == {"rows": 7, "ignored": 2, "other": 1}                                 # KD2's newest row is a SELL
    assert sorted(rows) == ["KD1.US", "KD5.US"]
    assert rows["KD1.US"] == {"decided": D(2026, 11, 10), "review": D(2026, 11, 20), "reason": "second reason", "price": None}
    assert rows["KD5.US"] == {"decided": D(2026, 11, 11), "review": None, "reason": "", "price": 1234.5}
    same_day = [tap.OWNER_HEAD, ["KD1.US", "HOLD", "a", "2026-11-10", "", ""], ["KD1.US", "HOLD", "b", "2026-11-10", "", ""]]
    assert tap.read_owner_decisions(same_day)[0]["KD1.US"]["reason"] == "b"               # a later row wins a tie
    # Codex P2 on #1198: a later row with another decision ends the hold; an earlier one does not
    ended = [tap.OWNER_HEAD, ["KD1.US", "HOLD", "a", "2026-11-10", "", ""], ["KD1.US", "SELL", "changed my mind", "2026-11-11", "", ""]]
    assert tap.read_owner_decisions(ended) == ({}, {"rows": 2, "ignored": 0, "other": 1})
    tie = [tap.OWNER_HEAD, ["KD1.US", "HOLD", "a", "2026-11-10", "", ""], ["KD1.US", "sell", "", "2026-11-10", "", ""]]
    assert tap.read_owner_decisions(tie)[0] == {}                                         # the later row on the same day
    before = [tap.OWNER_HEAD, ["KD1.US", "SELL", "", "2026-11-09", "", ""], ["KD1.US", "HOLD", "a", "2026-11-10", "", ""]]
    assert list(tap.read_owner_decisions(before)[0]) == ["KD1.US"]
    nodec = [tap.OWNER_HEAD, ["KD1.US", "HOLD", "a", "2026-11-10", "", ""], ["KD1.US", "", "a blank", "2026-11-11", "", ""]]
    assert list(tap.read_owner_decisions(nodec)[0]) == ["KD1.US"] and tap.read_owner_decisions(nodec)[1]["ignored"] == 1
    assert tap.read_owner_decisions([]) == ({}, {"rows": 0, "ignored": 0, "other": 0})
    assert tap.read_owner_decisions([["Symbol", "Reason"], ["KD1.US", "x"]]) == ({}, {"rows": 0, "ignored": 0, "other": 0})


# ----------------------------------------------------------------------------- O2 the state
def test_o2_when_a_row_holds_and_when_it_does_not():
    s = _state()
    assert (s["state"], s["until"], s["capped"], s["loss"], s["mode"]) == ("active", D(2026, 11, 20), False, -8.5, "on")
    assert _state(today=D(2026, 11, 20))["state"] == "active" and _state(today=D(2026, 11, 21))["state"] == "ended"
    assert _state(row=_row(decided=D(2026, 11, 12)))["state"] == "active"                 # decided today
    assert _state(row=_row(decided=D(2026, 11, 13))) is None                              # not yet in force
    capped = _state(row=_row(review=D(2026, 12, 31)))
    assert (capped["until"], capped["capped"]) == (D(2026, 11, 24), True)                 # 14 days at most
    assert _state(row=_row(review=None))["until"] == D(2026, 11, 24)
    assert _state(row=_row(review=D(2026, 11, 1)))["until"] == D(2026, 11, 24)           # before the decision: the limit
    assert _state(days=5)["until"] == D(2026, 11, 15)
    assert _state(h=_held(pl_pct="-15.0%"))["state"] == "lapsed"
    assert _state(h=_held(pl_pct="-14.9%"))["state"] == "active"
    assert _state(h=_held(pl_pct="-12%"), loss=10)["state"] == "lapsed"
    assert _state(h=_held(pl_pct="-20%"), today=D(2026, 11, 30))["state"] == "lapsed"     # the loss is named first
    assert _state(h=_held(pl_pct=""))["state"] == "active" and _state(h=_held(pl_pct=""))["loss"] is None
    assert _state(h=_held(action="TAKE PROFIT", qty=95))["state"] == "active"
    # not the rule's sale: nothing to hold
    for h in (_held(action="HOLD"), _held(action="RAISE STOP"), _held(action="NO RULE"), _held(sold_at_broker=True),
              _held(review_reason="the holding is absent from the broker capture"),
              _held(review_reason=OLD_PAGE),                                              # not only an age
              _held(offer_info={"sale": "manual", "price": 16.25, "expires": D(2026, 12, 10)})):
        assert _state(h=h) is None, h
    assert _state(h=_held(review_reason=OLD_PAGE, review_kind="age"))["state"] == "active"   # a kept sale holds too
    assert _state(mode="off") is None and _state(row={}) is None
    assert _state(mode="observe")["mode"] == "observe"


# ----------------------------------------------------------------------------- O3 the words
HOLD_DO = ("Hold KD1.US by your decision of 2026-11-10, until 2026-11-20: waiting for the earnings call. The Exit Plan "
           "reads SELL - its sale is set aside until then. Keep a stop working at IBKR at or above 58.43: at a loss of "
           "15% the hold ends and the sale returns.")


def test_o3_the_decision_the_step_and_the_final_row():
    h = _held()
    h["owner"] = _state()
    assert tap._holding_decision(h) == ("HOLD", HOLD_DO.replace("Hold KD1.US by", "Hold by"))
    st = tap.holding_steps(h, 1.0)
    assert len(st) == 1 and st[0]["kind"] == "owner" and st[0]["urgency"] == 2.7 and st[0]["source"] == "Exit_Plan"
    assert st[0]["do"] == HOLD_DO
    assert st[0]["levels"] == "last 62.90 · entry 68.74 · loss limit 58.43 (15%) · plan stop 63.20"
    assert st[0]["why"] == ("since the decision of 2026-11-10: 64.00 -> 62.90 (-1.7% against selling then). Exit Plan: "
                            "last close is at or below the stop")
    assert tap.step_kind(st[0]) == "owner" and tap.CHIP["owner"][1] == "OWNER HOLD"
    d = {"holdings": [h], "picks": [], "pipeline": [], "t10": {}, "v2": {}, "steps": st}
    row = tap.final_decisions(d)[0]
    assert (row["decision"], row["rule"], row["do"]) == ("HOLD", "Owner", HOLD_DO)
    assert row["why"] == st[0]["why"] and row["control"] == "OK"
    capped = _held()
    capped["owner"] = _state(row=_row(review=D(2027, 1, 1), reason="", price=None))
    assert ", until 2026-11-24 (capped at the limit): no reason written." in tap._holding_decision(capped)[1]
    assert tap.owner_measure(capped, capped["owner"]) == ("the price at the decision is not recorded: add it to "
                                                          "Owner_Decisions to measure the hold")
    no_entry = _held(entry=None)
    no_entry["owner"] = _state()
    assert "at or above the loss limit's price: at a loss of 15%" in tap._holding_decision(no_entry)[1]
    assert tap.holding_steps(no_entry, 1.0)[0]["levels"] == "last 62.90 · entry  · loss limit - (15%) · plan stop 63.20"


def test_o4_an_ended_lapsed_or_observed_row_keeps_the_sale_and_says_so():
    ended = _held()
    ended["owner"] = _state(today=D(2026, 11, 21))
    assert tap._holding_decision(ended) == ("SELL", "Sell all 52 shares.")
    lapsed = _held(pl_pct="-16.0%")
    lapsed["owner"] = _state(h=lapsed)
    observe = _held()
    observe["owner"] = _state(mode="observe")
    assert tap._holding_decision(observe) == ("SELL", "Sell all 52 shares.")
    notes = {
        "ended": "Your hold of 2026-11-10 ended on 2026-11-20: the Exit Plan's sale is the decision again (write a new "
                 "row in Owner_Decisions to hold longer).",
        "lapsed": "Your hold of 2026-11-10 has ended: the loss from the entry (-16.0%) reached the 15% limit, so the "
                  "Exit Plan's sale is the decision again.",
        "observe": "[observe] Owner_Decisions holds it until 2026-11-20 by your decision of 2026-11-10 (waiting for the "
                   "earnings call); with TFB_TAP_OWNER_HOLD=on it would read HOLD."}
    for name, h in (("ended", ended), ("lapsed", lapsed), ("observe", observe)):
        assert tap.owner_note(h, h["owner"], 15) == notes[name]
        d = {"holdings": [h], "picks": [], "pipeline": [], "t10": {}, "v2": {}, "steps": tap.holding_steps(h, 1.0)}
        row = tap.final_decisions(d)[0]
        assert (row["decision"], row["rule"]) == ("SELL", "Exit Plan"), name
        assert row["why"] == notes[name] + " last close is at or below the stop", name


# ----------------------------------------------------------------------------- O5 build()
def _plan():
    return {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}


def test_o5_build_reads_the_rows_for_the_holdings_it_sells():
    hs = [_held(at_broker=True, broker_qty=52), _held(sym="KD2.US", action="HOLD", at_broker=True, broker_qty=52)]
    owner = {"KD1.US": _row(), "KD2.US": _row()}
    k = {"stale_h": 3.0, "stop_tol": 1.0, "pipeline": 5.0}
    x = {"broker": {"used": True, "why": "", "cash": 0.0}, "cash": 0.0, "owner": owner, "owner_mode": "on", "today": TODAY}
    d = tap.build(hs, _plan(), {}, [], {"Exit_Plan": 0.5, "Daily_Plan": 0.3}, k, extra=x)
    a, b = d["holdings"]
    assert a["owner"]["state"] == "active" and a["owner"]["max_loss"] == 15 and "owner" not in b
    assert [s["kind"] for s in d["steps"] if s["symbol"] == "KD1.US"] == ["owner"]
    # the knobs come from k; an earlier run's mark does not stay
    d = tap.build(hs, _plan(), {}, [], {"Exit_Plan": 0.5, "Daily_Plan": 0.3}, dict(k, owner_days=3, owner_loss=5), extra=x)
    assert d["holdings"][0]["owner"]["state"] == "lapsed" and d["holdings"][0]["owner"]["until"] == D(2026, 11, 13)
    assert d["holdings"][0]["owner"]["max_loss"] == 5
    assert "reached the 5% limit" in [s for s in d["steps"] if s["symbol"] == "KD1.US"][0]["why"]
    d = tap.build(hs, _plan(), {}, [], {"Exit_Plan": 0.5, "Daily_Plan": 0.3}, k, extra=dict(x, owner_mode="off"))
    assert "owner" not in d["holdings"][0]
    d = tap.build(hs, _plan(), {}, [], {"Exit_Plan": 0.5, "Daily_Plan": 0.3}, k, extra=dict(x, today=D(2026, 11, 22)))
    s = [s for s in d["steps"] if s["symbol"] == "KD1.US"][0]
    assert s["urgency"] == 0 and s["why"].startswith("Your hold of 2026-11-10 ended on 2026-11-20")


# ----------------------------------------------------------------------------- O6 the run
OWNER_ROWS = [tap.OWNER_HEAD, ["KD1.US", "HOLD", "waiting for the earnings call", "2026-11-10", "2026-11-20", "64"]]


def _run(monkeypatch, tabs=None, mode=None, dry=False, kept=None):
    if mode:
        monkeypatch.setenv("TFB_TAP_OWNER_HOLD", mode)
    if kept is not None:
        from scripts import plan_archive
        monkeypatch.setattr(plan_archive, "archive", lambda rows, out, session=None: kept.extend(rows))
    book = _final_book(Exit_Plan=Sheet(_sell_exit()), **(tabs or {}))
    assert tap.run_once(dry, book=book, now=NOW, capture=_captured(NOW)) == 0
    return book


def test_o6_the_run_holds_by_the_row_and_the_archive_keeps_it(monkeypatch, capsys):
    monkeypatch.setenv("TFB_TAP_LOG_DETAIL", "off")
    kept = []
    capsys.readouterr()
    book = _run(monkeypatch, {"Owner_Decisions": Sheet(OWNER_ROWS)}, kept=kept)
    out = capsys.readouterr().out
    _, rows = _final(book)
    assert rows["KD1.US"]["Decision"] == "HOLD" and rows["KD1.US"]["Rule of record"] == "Owner"
    assert rows["KD1.US"]["Do today"] == HOLD_DO
    assert rows["KD1.US"]["Why"].startswith("since the decision of 2026-11-10: 64.00 -> 62.90 (-1.7% against selling then).")
    assert rows["KD3.US"]["Decision"] == "SELL" and rows["KD3.US"]["Rule of record"] == "Exit Plan"   # no row for it
    page = book.tabs["Today_Action_Plan"].values
    cs = [c for c in cards(page) if c[1] == "KD1.US"]
    assert len(cs) == 1 and cs[0][2] == HOLD_DO
    i = [n for n, r in enumerate(page) if len(r) > 2 and r[1] == "KD1.US" and r[2] == HOLD_DO][0]
    assert page[i + 1][0] == "OWNER HOLD"
    fin = [r for r in kept if r.get("row_type") == "final" and r.get("symbol") == "KD1.US"]
    assert fin and fin[0]["label"] == "HOLD" and fin[0]["source"] == "Owner" and "64.00 -> 62.90" in fin[0]["why"]
    assert ("owner decisions (on): read · 1 row(s), 0 ignored, 0 symbol(s) whose newest row is not a hold · 1 hold(s) "
            "in force, 0 ended, 0 past the loss limit") in out
    assert "KD1" not in out and "earnings" not in out
    assert book.tabs["Owner_Decisions"].values == OWNER_ROWS                              # the owner's tab: read only


def test_o7_the_tab_is_created_once_with_its_header_only(monkeypatch, capsys):
    book = _run(monkeypatch)
    assert book.tabs["Owner_Decisions"].values == [tap.OWNER_HEAD]
    assert "created the Owner_Decisions tab (header only)" in capsys.readouterr().out
    _, rows = _final(book)
    assert rows["KD1.US"]["Decision"] == "SELL"
    dry = _run(monkeypatch, dry=True)
    assert "Owner_Decisions" not in dry.tabs                                              # a dry run writes nothing
    again = _final_book(Exit_Plan=Sheet(_sell_exit()), Owner_Decisions=Sheet([tap.OWNER_HEAD]))
    looks = []
    plain = type(again).worksheet
    monkeypatch.setattr(type(again), "worksheet", lambda self, name: looks.append(name) or plain(self, name))
    capsys.readouterr()
    assert tap.run_once(False, book=again, now=NOW, capture=_captured(NOW)) == 0
    assert "created the" not in capsys.readouterr().out
    assert looks.count("Owner_Decisions") == 1                                            # read once; nothing more asked
    empty = _final_book(Exit_Plan=Sheet(_sell_exit()), Owner_Decisions=Sheet([]))        # there, but empty: left alone
    tab = empty.tabs["Owner_Decisions"]
    assert tap.run_once(False, book=empty, now=NOW, capture=_captured(NOW)) == 0
    assert empty.tabs["Owner_Decisions"] is tab and tab.values == [] and "created the" not in capsys.readouterr().out


def test_o8_observe_and_off(monkeypatch, capsys):
    book = _run(monkeypatch, {"Owner_Decisions": Sheet(OWNER_ROWS)}, mode="observe")
    _, rows = _final(book)
    assert rows["KD1.US"]["Decision"] == "SELL" and rows["KD1.US"]["Rule of record"] == "Exit Plan"
    assert rows["KD1.US"]["Why"].startswith("[observe] Owner_Decisions holds it until 2026-11-20 by your decision of 2026-11-10")
    class Refuses(Sheet):
        def get(self, rng):
            raise RuntimeError("read")
    capsys.readouterr()
    off = _run(monkeypatch, {"Owner_Decisions": Refuses(OWNER_ROWS)}, mode="off")
    assert "Owner_Decisions" not in capsys.readouterr().out                               # off: not even asked for
    base = _run(monkeypatch, mode="off")
    _, r_off = _final(off)
    _, r_base = _final(base)
    for sym in r_base:
        for col in ("Decision", "Do today", "Why", "Rule of record", "Control status", "Order status"):
            assert r_off[sym][col] == r_base[sym][col], (sym, col)
    assert "Owner_Decisions" not in base.tabs                                             # off: neither read nor created
    ended = _run(monkeypatch, {"Owner_Decisions": Sheet(OWNER_ROWS + [["KD1.US", "SELL", "", "2026-11-11", "", ""]])}, mode="on")
    assert _final(ended)[1]["KD1.US"]["Decision"] == "SELL"                               # ended by the later row
    for word in ("0", "false", "No", "OFF"):
        monkeypatch.setenv("TFB_TAP_OWNER_HOLD", word)
        assert tap.owner_hold_mode() == "off"
    monkeypatch.setenv("TFB_TAP_OWNER_HOLD", "anything")
    assert tap.owner_hold_mode() == "on"


# ----------------------------------------------------------------------------- O9 knobs, workflow, pins
def test_o9_workflow_pin_and_version():
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.12.0 (2026-12-06)" in raw
    wf = yaml.safe_load(raw)
    env = [s.get("env", {}) for j in wf["jobs"].values() for s in j["steps"] if "today_action_plan.py" in str(s.get("run", ""))][0]
    assert env["TFB_TAP_OWNER_HOLD"] == "${{ vars.TFB_TAP_OWNER_HOLD || 'on' }}"
    assert env["TFB_TAP_OWNER_HOLD_MAX_DAYS"] == "${{ vars.TFB_TAP_OWNER_HOLD_MAX_DAYS || '14' }}"
    assert env["TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT"] == "${{ vars.TFB_TAP_OWNER_HOLD_MAX_LOSS_PCT || '15' }}"
    assert tap.__version__ in ("1.14.0", "1.14.1", "1.15.0", "1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.14.0: [OWNER-HOLD]" in (tap.__doc__ or "")   # 1.14.1
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_tap_v1140_owner_hold.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
