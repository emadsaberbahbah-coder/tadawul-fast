"""today_action_plan 1.18.1 [CLOSED-MARKET].

Seen live on 22 Dec 2026 at 07:22 Riyadh: "4 step(s) on holdings", each "Verify ... at IBKR before acting: Exit_Plan is
6.6 h old", on four holdings that all read HOLD, before any US session had opened. A hold with nothing new to look at
is not a task. Invented symbols only (the repository is public).
"""
from __future__ import annotations

import datetime as dt
import re

import pytest

from scripts import today_action_plan as tap
from tests.test_tap_v1130_keep_decision import EXIT, _held, ib_order  # noqa: F401
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    K, NOW, ROOT, Sheet, _env, _final, _final_book, cards, ib_capture,
)

LATE = NOW + dt.timedelta(hours=6)                                  # 15:00 Riyadh, 07:00 New York: the page is 7.5 h old
STALE, FRESH = {"Exit_Plan": 6.6, "Daily_Plan": 0.3}, {"Exit_Plan": 0.7, "Daily_Plan": 0.3}
USED = {"used": True, "why": "", "cash": 0.0}


def _exit(*rows):
    out = [list(r) for r in EXIT[:7]]
    for sym, action, qty, stop in rows:
        out.append([sym, "Invented", str(qty), "38.88", "39.27", "", "+1.0%", "39.5", "1.5", "0.3", stop, stop, "41.96",
                    action, "+0.3R at the high", stop])
    return out + [list(r) for r in EXIT[-3:]]


def _run(now, rows=(("KD2.US", "HOLD", 79, "35.74"),), held=None):
    book = _final_book(Exit_Plan=Sheet(_exit(*rows)))
    pos = held if held is not None else [(s.split(".")[0], q) for s, _a, q, _p in rows]
    cap = ib_capture(orders=[ib_order("Sell %d %s" % (q, s.split(".")[0]), "STOP", "SELL", "STP %s, GTC" % p, q)
                             for s, _a, q, p in rows], positions=pos, at=now.astimezone(tap.RIYADH).isoformat(), now=now)
    assert tap.run_once(False, book=book, now=now, capture=cap) == 0
    page = book.tabs["Today_Action_Plan"].values
    return page, _final(book)[1]


def _text(page):
    return "\n".join(" | ".join(str(c) for c in r) for r in page)


def _old(page):
    """The source pages the summary line names as old (the suite's book has two others that are)."""
    m = re.search(r"OLD SOURCE: ([A-Za-z_0-9, ]+)", _text(page))
    return [x.strip() for x in m.group(1).split(",")] if m else []


def _build(ages=STALE, broker=USED, shut=True, h=None):
    hs = [h or _held(action="HOLD", at_broker=True, broker_qty=10)]
    plan = {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    return tap.build(hs, plan, {}, [], ages, K, extra={"broker": broker, "cash": 0.0, "exit_quiet": shut, "exit_shut": shut})


# ----------------------------------------------------------------------------- C1 the page
def test_c1_a_hold_read_before_the_market_opens_is_no_step():
    page, rows = _run(LATE)
    text = _text(page)
    assert rows["KD2.US"]["Decision"] == "HOLD" and rows["KD2.US"]["Do today"] == "Hold; stop 35.74."
    assert rows["KD2.US"]["Control status"] == "OK"
    assert not [c for c in cards(page) if c[1] == "KD2.US"]
    assert "0 step(s) on holdings" in text and "Exit_Plan" not in _old(page) and "Verify KD2.US" not in text
    line = [r for r in page if r[0] == "Exit_Plan" and "7.5" in [str(c) for c in r]]
    assert len(line) == 1 and "current - no US session since" in line[0]


def test_c1_the_same_page_after_part_of_a_session_asks_as_before():
    open_ = dt.datetime(2026, 11, 12, 14, 31, tzinfo=dt.timezone.utc)          # 09:31 New York, one minute into it
    page, rows = _run(open_)
    text = _text(page)
    assert rows["KD2.US"]["Do today"].startswith("Verify KD2.US at IBKR before acting: Exit_Plan is 10.0 h old")
    assert "1 step(s) on holdings" in text and "Exit_Plan" in _old(page) and "OLD - refresh it before acting" in text


def test_c1_off_is_1_18_0(monkeypatch):
    monkeypatch.setenv("TFB_TAP_CLOSED_MARKET", "off")
    page, rows = _run(LATE)
    assert rows["KD2.US"]["Do today"].startswith("Verify KD2.US at IBKR before acting: Exit_Plan is 7.5 h old")
    assert "Exit_Plan" in _old(page)
    for word, on in (("0", False), ("no", False), ("OFF", False), ("on", True), ("anything", True)):
        monkeypatch.setenv("TFB_TAP_CLOSED_MARKET", word)
        assert tap.closed_market_on() is on


def test_c1_a_holding_that_must_be_checked_keeps_the_page_old():
    page, rows = _run(LATE, (("KD1.US", "SELL", 52, "63.20"), ("KD2.US", "HOLD", 79, "35.74")))
    text = _text(page)
    assert rows["KD1.US"]["Do today"].startswith("Sell all 52 shares of KD1.US - after verifying it at IBKR: Exit_Plan is")
    assert rows["KD2.US"]["Do today"] == "Hold; stop 35.74." and not [c for c in cards(page) if c[1] == "KD2.US"]
    assert "Exit_Plan" in _old(page) and "1 step(s) on holdings" in text


# ----------------------------------------------------------------------------- C2 what does not count
@pytest.mark.parametrize("why,args", [
    ("a session since", {"shut": False}),
    ("time unknown", {"ages": {"Exit_Plan": None, "Daily_Plan": 0.3}}),
    ("no capture", {"broker": {"used": False, "why": "no capture given"}}),
    ("old capture, quiet market", {"broker": {"used": False, "why": "the newest capture is 32 h old", "quiet": True}}),
    ("a sale", {"h": _held(action="SELL", at_broker=True, broker_qty=10)}),
    ("a first target", {"h": _held(action="TAKE PROFIT", at_broker=True, broker_qty=10)}),
    ("a stop to raise", {"h": _held(action="RAISE STOP", at_broker=True, broker_qty=10)}),
    ("listed elsewhere", {"h": _held(sym="1234.SR", action="HOLD", at_broker=True, broker_qty=10)}),
    ("another quantity at the broker", {"h": _held(action="HOLD", at_broker=True, broker_qty=4)}),
    ("absent at the broker", {"h": _held(action="HOLD", at_broker=False)}),
])
def test_c2_everything_else_still_asks(why, args):
    d = _build(**args)
    assert d["holdings"][0]["review_reason"], why
    assert not d["shut_ok"] and ("Exit_Plan" in d["stale"] or args.get("ages")), why


def test_c2_the_plain_case_and_a_fresh_page():
    d = _build()
    assert "review_reason" not in d["holdings"][0] and d["shut_ok"] and d["stale"] == []
    d = _build(ages=FRESH)
    assert "review_reason" not in d["holdings"][0] and not d["shut_ok"] and d["stale"] == []
    # a page nobody has a rule on does not keep the source old; another old page is still named
    d = _build(ages={**STALE, "Daily_Plan": 9.0}, h=_held(sym="9999.SR", action="NO RULE", at_broker=True, broker_qty=10))
    assert d["shut_ok"] and d["stale"] == ["Daily_Plan"]


# ----------------------------------------------------------------------------- C3
def test_c3_version_workflow_and_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ == "1.18.1" and "1.18.1: [CLOSED-MARKET]" in doc and "TFB_TAP_CLOSED_MARKET (on | off; 1.18.1)" in doc
    assert '("today_action_plan", "1.18.1", "today action plan")' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    flow = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_CLOSED_MARKET: ${{ vars.TFB_TAP_CLOSED_MARKET || 'on' }}" in flow
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1180_agree.py \\\n"
            "            tests/test_tap_v1181_closed_market.py \\\n") in ci
