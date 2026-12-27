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
USED = {"used": True, "why": "", "cash": 0.0, "shut": True}


def _ev(cover=10.0, price=83.88, sym="KD1", held=10.0):
    """What the Exit Plan's own reading (broker_evidence) says of the capture: one stop on the holding."""
    return {"ok": True, "at": "2026-11-12 15:00", "positions": {sym: held}, "stops": {sym: [(price, cover)]}}


def _safe(**more):
    """A HOLD protected at IBKR exactly as the plan has it: the same shares, one stop on all of them at the plan's."""
    h = dict(action="HOLD", at_broker=True, broker_qty=10, broker_cover=10.0, broker_stop=83.88, last=90.0)
    h.update(more)
    return _held(**h)


def _exit(*rows):
    out = [list(r) for r in EXIT[:7]]
    out[5] = ["HOLDINGS (%d)" % len(rows)]
    for sym, action, qty, stop in rows:
        out.append([sym, "Invented", str(qty), "38.88", "39.27", "", "+1.0%", "39.5", "1.5", "0.3", stop, stop, "41.96",
                    action, "+0.3R at the high", stop])
    return out + [list(r) for r in EXIT[-3:]]


def _run(now, rows=(("KD2.US", "HOLD", 79, "35.74"),), held=None, orders=None, head=None, cap_at=None, last=None):
    page = _exit(*rows)
    if last is not None:                                             # the page's last close, and no live price
        for r in page[7:7 + len(rows)]:
            r[4], r[5] = last, ""
    if head is not None:
        page[1] = [head]
    book = _final_book(Exit_Plan=Sheet(page))
    pos = held if held is not None else [(s.split(".")[0], q) for s, _a, q, _p in rows]
    cap = ib_capture(orders=orders if orders is not None else [
        ib_order("Sell %d %s" % (q, s.split(".")[0]), "STOP", "SELL", "STP %s, GTC" % p, q) for s, _a, q, p in rows],
        positions=pos, at=(cap_at or now).astimezone(tap.RIYADH).isoformat(), now=now)
    assert tap.run_once(False, book=book, now=now, capture=cap) == 0
    page = book.tabs["Today_Action_Plan"].values
    return page, _final(book)[1]


def _text(page):
    return "\n".join(" | ".join(str(c) for c in r) for r in page)


def _old(page):
    """The source pages the summary line names as old (the suite's book has two others that are)."""
    m = re.search(r"OLD SOURCE: ([A-Za-z_0-9, ]+)", _text(page))
    return [x.strip() for x in m.group(1).split(",")] if m else []


def _build(ages=STALE, broker=USED, shut=True, h=None, ev=None):
    hs = [h or _safe()]
    plan = {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    return tap.build(hs, plan, {}, [], ages, K, extra={"broker": broker, "cash": 0.0, "exit_quiet": shut, "exit_shut": shut,
                                                                "stop_ev": ev if ev is not None else _ev()})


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
    ("a session since the capture", {"broker": {**USED, "shut": False}}),
    ("a capture whose sessions were not judged", {"broker": {"used": True, "why": "", "cash": 0.0}}),
    ("an order without a symbol", {"broker": {**USED, "unread": [{"side": "SELL", "type": "STOP", "qty": 10}]}}),
    ("a sale", {"h": _safe(action="SELL")}),
    ("a first target", {"h": _safe(action="TAKE PROFIT")}),
    ("a stop to raise", {"h": _safe(action="RAISE STOP")}),
    ("a review", {"h": _safe(action="REVIEW")}),
    ("listed elsewhere", {"h": _safe(sym="1234.SR")}),
    ("another quantity at the broker", {"h": _safe(broker_qty=4)}),
    ("absent at the broker", {"h": _safe(at_broker=False)}),
    ("no stop of record", {"h": _safe(stop=None)}),
    ("no quantity on the page", {"h": _safe(qty=None)}),
    ("orders not read", {"h": _safe(broker_cover=None, broker_stop=None)}),
    ("no stop at IBKR", {"h": _safe(broker_cover=0.0, broker_stop=None), "ev": {**_ev(), "stops": {}}}),
    ("a stop on part of the shares", {"h": _safe(broker_cover=6.0), "ev": _ev(cover=6.0)}),
    ("a stop on more shares than are held", {"h": _safe(broker_cover=12.0), "ev": _ev(cover=12.0)}),
    ("a lower stop", {"h": _safe(broker_stop=80.0), "ev": _ev(price=80.0)}),
    ("a higher stop", {"h": _safe(broker_stop=86.0), "ev": _ev(price=86.0)}),
    ("a stop price not read", {"h": _safe(broker_stop=None, broker_unread=10.0), "ev": _ev(price=None)}),
    ("a stop not confirmed", {"h": _safe(broker_unsure=[(83.88, 10.0, "its status reads HELD")])}),
    ("the price at the stop", {"h": _safe(last=83.88)}),
    ("no price known", {"h": _safe(last=None)}),
    ("the price between the plan's stop and the broker's", {"h": _safe(last=84.0, broker_stop=84.3), "ev": _ev(price=84.3)}),
    ("no trigger in the evidence", {"ev": {**_ev(), "stops": {"KD1": [(None, 10.0)]}}}),
    ("no evidence by the Exit Plan's rule", {"ev": {"ok": False, "why": "no IBKR capture was read"}}),
    ("the Exit Plan's rule sees another cover", {"ev": _ev(cover=6.0)}),
    ("the page's own word is not ALIGNED", {"h": _safe(stop_check="BROKER TIGHTER"), "ev": {**_ev(), "at": "2026-11-12 07:31"}}),
])
def test_c2_everything_else_still_asks(why, args):
    d = _build(**args)
    if why == "the page's own word is not ALIGNED":                  # the word stands: both pages read one capture
        plan = {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
        d = tap.build([args["h"]], plan, {}, [], STALE, K, extra={"broker": USED, "cash": 0.0, "exit_quiet": True,
                      "exit_shut": True, "stop_ev": args["ev"], "exit_cap_at": args["ev"]["at"]})
    assert d["holdings"][0]["review_reason"], why
    assert not d["shut_ok"] and ("Exit_Plan" in d["stale"] or args.get("ages")), why


def test_c2_the_plain_case_and_a_fresh_page():
    d = _build()
    assert "review_reason" not in d["holdings"][0] and d["shut_ok"] and d["stale"] == []
    d = _build(ages=FRESH)
    assert "review_reason" not in d["holdings"][0] and not d["shut_ok"] and d["stale"] == []
    # a page nobody has a rule on does not keep the source old; another old page is still named
    d = _build(ages={**STALE, "Daily_Plan": 9.0}, h=_safe(sym="9999.SR", action="NO RULE"))
    assert d["shut_ok"] and d["stale"] == ["Daily_Plan"]


def test_c2_an_offer_or_the_owners_decision_keeps_the_check():
    ok = dict(broker=USED, ev=_ev(), tol_pct=K["stop_tol"])
    assert tap.closed_market_ok(_safe(), **ok)
    assert tap.closed_market_ok(_safe(broker_stop=83.40), broker=USED, ev=_ev(price=83.40), tol_pct=1.0)   # within 1 %
    assert not tap.closed_market_ok(_safe(offer=True), **ok)
    assert not tap.closed_market_ok(_safe(owner={"state": "active"}), **ok)


# ----------------------------------------------------------------------------- C3 ChatGPT's HOLD on 0aa8eaac
@pytest.mark.parametrize("why,orders,plain", [
    ("79 at 35.74", [(79, "35.74")], True),
    ("no stop", [], False),
    ("40 at 35.74", [(40, "35.74")], False),
    ("79 at 32.20", [(79, "32.20")], False),
    ("90 at 35.74", [(90, "35.74")], False),
    ("the 79 in two orders", [(40, "35.74"), (39, "35.74")], True),
    ("two orders, one higher", [(40, "35.74"), (39, "38.90")], False),
])
def test_c3_a_matching_quantity_is_not_a_matching_protection(why, orders, plain):
    """P1-1, on the page: 79 shares, plan's stop 35.74. Every case but the exact cover keeps 1.18.0's check, and never
    becomes an order made from the old page ("place a stop", "add a stop", "raise the stop")."""
    page, rows = _run(LATE, orders=[ib_order("Sell %d KD2" % q, "STOP", "SELL", "STP %s, GTC" % p, q) for q, p in orders])
    do = rows["KD2.US"]["Do today"]
    if plain:
        assert do == "Hold; stop 35.74." and rows["KD2.US"]["Control status"] == "OK" and "Exit_Plan" not in _old(page), why
    else:
        assert do.startswith("Verify KD2.US at IBKR before acting: Exit_Plan is 7.5 h old"), why
        assert rows["KD2.US"]["Control status"] != "OK" and "Exit_Plan" in _old(page), why


def test_c3_a_stop_ibkr_does_not_confirm_keeps_the_check():
    orders = [ib_order("Sell 79 KD2", "STOP", "SELL", "STP 35.74, GTC", 79, status="Inactive")]
    assert _run(LATE, orders=orders)[1]["KD2.US"]["Do today"].startswith("Verify KD2.US")


def test_c3_a_take_profit_beside_the_stop_is_no_matter():
    orders = [ib_order("Sell 79 KD2", "STOP", "SELL", "STP 35.74, GTC", 79),
              ib_order("Sell 79 KD2", "LIMIT", "SELL", "Limit 41.96, GTC", 79, limit=41.96)]
    assert _run(LATE, orders=orders)[1]["KD2.US"]["Do today"] == "Hold; stop 35.74."


@pytest.mark.parametrize("last,orders", [
    ("", [(79, "35.74")]), ("35.80", [(79, "35.95")]), ("35.80", [(40, "35.74"), (39, "35.95")]),
])
def test_c3_the_price_is_known_and_above_every_trigger(last, orders):
    """ChatGPT's P1-1 on 7cd84c60: the tolerance between two stops never says that a price between them is above both."""
    page, rows = _run(LATE, last=last, orders=[ib_order("Sell %d KD2" % q, "STOP", "SELL", "STP %s, GTC" % p, q) for q, p in orders])
    assert rows["KD2.US"]["Do today"].startswith("Verify KD2.US") and rows["KD2.US"]["Control status"] != "OK"
    assert _run(LATE, last="36.00", orders=[ib_order("Sell %d KD2" % q, "STOP", "SELL", "STP %s, GTC" % p, q) for q, p in orders]
                )[1]["KD2.US"]["Do today"] == "Hold; stop 35.74."


@pytest.mark.parametrize("head", ["As of unknown", "As of 2026-11-11 07:31 Riyadh · daily bars to 2026-11-10"])
def test_c3_a_new_capture_does_not_make_an_old_page_new(monkeypatch, head):
    """P1-2 on 7cd84c60: read at 14:55, five minutes ago, with no stop working. The page itself is of unknown age, or older
    than yesterday's session: no order is made from it."""
    text = head + " · broker orders from the IBKR capture of 2026-11-12 14:55 Riyadh"
    page, rows = _run(LATE, head=text, orders=[])
    do = rows["KD2.US"]["Do today"]
    assert do.startswith("Verify KD2.US at IBKR before acting: Exit_Plan ") and "lace " not in do
    assert ("update time is unknown" in do) is (head == "As of unknown") and rows["KD2.US"]["Control status"] != "OK"
    monkeypatch.setenv("TFB_TAP_CLOSED_MARKET", "off")               # 1.18.0's reading, row for row
    assert "place one at 35.74" in _run(LATE, head=text, orders=[])[1]["KD2.US"]["Do today"]


CAP = "broker orders from the IBKR capture of 2026-11-12 14:55 Riyadh"


@pytest.mark.parametrize("head", [
    "As of unknown · daily bars to 2026-11-11 · " + CAP, "daily bars to 2026-11-11 · " + CAP,
    "As of 2026-13-45 07:31 Riyadh · " + CAP, "As of 2026-11-12 23:31 Riyadh · " + CAP, "",
])
def test_c3_the_captures_time_is_not_the_pages(head):
    """P1-2: with no readable "As of" the page is of unknown age, whatever the capture it names was read at."""
    assert tap.exit_page_at([["EXIT PLAN"], [head]], LATE) is None
    # the capture named 14:55 would make the page 0.1 h old: the old case needs one that is over the limit
    late = head.replace("2026-11-12 14:55", "2026-11-12 08:00")
    page, rows = _run(LATE, head=late)
    assert rows["KD2.US"]["Do today"].startswith("Verify KD2.US at IBKR before acting: Exit_Plan ")
    assert "current - no US session since" not in _text(page)


def test_c3_the_pages_own_time_is_read_from_its_headline():
    good = "As of 2026-11-12 07:31 Riyadh · daily bars to 2026-11-11 · " + CAP
    assert tap.exit_page_at([["EXIT PLAN"], [good]], LATE) == dt.datetime(2026, 11, 12, 7, 31, tzinfo=tap.RIYADH)
    assert _run(LATE, head=good.replace("14:55", "08:00"))[1]["KD2.US"]["Do today"] == "Hold; stop 35.74."
    # written before Wednesday's session, with a capture read after it: the page itself is what is old
    before = "As of 2026-11-11 07:31 Riyadh · daily bars to 2026-11-10 · " + CAP.replace("14:55", "08:00")
    assert _run(LATE, head=before)[1]["KD2.US"]["Do today"].startswith("Verify KD2.US")


def test_c3_the_opening_minute_is_a_session():
    """P2: 09:30:00 New York is open, as exit_plan.us_session_open() has it; one second earlier is not."""
    at = dt.datetime(2026, 11, 12, 7, 31, tzinfo=tap.RIYADH)
    bell = dt.datetime(2026, 11, 12, 14, 30, tzinfo=dt.timezone.utc)
    assert tap.us_shut_since(at, bell - dt.timedelta(seconds=1)) and not tap.us_shut_since(at, bell)
    assert not tap.us_shut_since(None, LATE)
    assert _run(bell - dt.timedelta(seconds=1))[1]["KD2.US"]["Do today"] == "Hold; stop 35.74."
    for now in (bell, bell + dt.timedelta(seconds=1)):              # with a capture of five hours before, as he ran it
        for cap_at in (now, now - dt.timedelta(hours=5)):
            assert _run(now, cap_at=cap_at)[1]["KD2.US"]["Do today"].startswith("Verify KD2.US")


def test_c3_a_session_after_the_capture_counts_too():
    """P2: the page is newer than the last session and the capture is older than it: the stop may have filled."""
    old = dt.datetime(2026, 11, 11, 15, 30, tzinfo=dt.timezone.utc)                    # inside Wednesday's session
    page, rows = _run(LATE, cap_at=old)
    assert rows["KD2.US"]["Do today"].startswith("Verify KD2.US") and "Exit_Plan" in _old(page)


# ----------------------------------------------------------------------------- C4
def test_c4_version_workflow_and_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.18.1: [CLOSED-MARKET]" in doc and "TFB_TAP_CLOSED_MARKET (on | off; 1.18.1)" in doc
    assert ('("today_action_plan", "%s", "today action plan")' % tap.__version__) in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    flow = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_CLOSED_MARKET: ${{ vars.TFB_TAP_CLOSED_MARKET || 'on' }}" in flow
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1180_agree.py \\\n"
            "            tests/test_tap_v1181_closed_market.py \\\n") in ci


# ----------------------------------------------------------------------------- 1.19.3 [TWO-ROWS] and [WHOLE-TABLE]
@pytest.mark.parametrize("now", [NOW, LATE], ids=["fresh page", "old page, no session since"])
@pytest.mark.parametrize("rows,held", [
    ((("KD2.US", "SELL", 5, "35.74"), ("KD2.US", "TAKE PROFIT", 5, "35.74")), 5),            # the reviewer's page: OK, "Sell all 5", "Sell half ... 2"
    ((("KD2.US", "SELL", 5, "35.74"), ("KD2.US", "TAKE PROFIT", 5, "35.74")), 10),
    ((("KD2.US", "HOLD", 5, "35.74"), ("KD2.US", "HOLD", 5, "35.74")), 5)])
def test_two_rows_of_one_security_are_verified_and_no_part_is_sold(now, rows, held):
    page, final = _run(now, rows, held=[("KD2", held)], orders=[ib_order("Sell %d KD2" % held, "STOP", "SELL", "STP 35.74, GTC", held)])
    mine = [c for c in cards(page) if c[1] == "KD2.US"]
    assert mine and not [c for c in mine if re.search(r"[Ss]ell (all|half)", " ".join(str(v) for v in c))]
    assert final["KD2.US"]["Decision"].startswith("HOLD") and "stands on 2 rows of the Exit Plan" in final["KD2.US"]["Do today"]
    assert final["KD2.US"]["Control status"].startswith("VERIFY")


def test_two_rows_do_not_touch_another_holding():
    page, final = _run(NOW, (("KD2.US", "HOLD", 5, "35.74"), ("KD2.US", "HOLD", 5, "35.74"), ("KD1.US", "HOLD", 7, "35.74")),
                       held=[("KD2", 10), ("KD1", 7)])
    assert final["KD1.US"]["Control status"] == "OK" and final["KD2.US"]["Control status"].startswith("VERIFY")


def _page(*rows, title="HOLDINGS (2)"):
    """An Exit Plan page with these rows under its header, as they are, blank ones too."""
    full = lambda sym, act: [sym, "Invented", "5", "38.88", "39.27", "", "+1.0%", "39.5", "1.5", "0.3", "35.74", "35.74", "41.96", act, "+0.3R at the high", "35.74"]  # noqa: E731
    top = [list(r) for r in EXIT[:7]]
    top[5] = [title]
    return top + [full(*r) if isinstance(r, tuple) else r for r in rows] + [list(r) for r in EXIT[-3:]]


NEXT = "TODAY'S PLAN PICKS - per-stock levels (0)"


def _stop(value, action="TAKE PROFIT", last=None):
    """A whole page of one holding with this in its Stop cell (and this for its last close)."""
    out = _page(("KD2.US", action), title="HOLDINGS (1)")
    if last is not None:
        out[7][out[6].index("Last close")] = last
    out[7][out[6].index("Stop")] = value
    return out


def _twice(page, old, new, value):
    """The page with a column under the name of another one."""
    out = [list(r) for r in page]
    c = out[6].index(old)
    out[6][c] = new
    out[7][c] = value
    return out


def _look(now, page, offers=None, **tabs):
    book = _final_book(Exit_Plan=Sheet(page), **tabs)
    cap = ib_capture(orders=[ib_order("Sell 5 %s" % s, "STOP", "SELL", "STP 35.74, GTC", 5) for s in ("KD2",)], positions=[("KD2", 5)],
                     at=now.astimezone(tap.RIYADH).isoformat(), now=now)
    assert tap.run_once(False, book=book, now=now, capture=cap, **({"offers": offers} if offers is not None else {})) == 0
    return book.tabs["Today_Action_Plan"].values, _final(book)[1]


SELL2, HALF2 = ("KD2.US", "SELL"), ("KD2.US", "TAKE PROFIT")
BROKEN = {"a blank row between": (_page(SELL2, [], HALF2), "2 rows"), "blank rows between": (_page(SELL2, [], [""] * 17, HALF2), "2 rows"),
          "a symbol with a space": (_page(("KD.2.US", "SELL"), ("KD 2.US", "TAKE PROFIT")), "2 rows"),
          "a row less than counted": (_page(SELL2), "counts 2 holding(s) and lists 1"), "a row more than counted": (_page(SELL2, ("KD1.US", "HOLD"), title="HOLDINGS (1)"), "counts 1 holding(s) and lists 2"),
          "no count": (_page(SELL2, title="HOLDINGS"), "no HOLDINGS title"), "two titles": (_page(SELL2, ["HOLDINGS (2)"], HALF2), "more than one"),
          "a row without a symbol": (_page(SELL2, ("", "TAKE PROFIT")), "no symbol"), "a second header": (_page(SELL2, list(EXIT[6]), HALF2), "more than one HOLDINGS table"),
          "a row without a rule after it": (_page(SELL2, ("KD2.US", "NO RULE")), "2 rows"), "two rows without a rule": (_page(("KD2.US", "NO RULE"), ("KD2.US", "NO RULE")), "2 rows"),
          "a row of one cell": (_page(SELL2, ["KD2.US"], HALF2, title="HOLDINGS (1)"), "no action"), "a row of one cell, counted": (_page(SELL2, ["KD1.US"]), "no action"),
          "a word alone": (_page(SELL2, ["PICKS"], title="HOLDINGS (1)"), "no action"), "a row called Symbol": (_page(SELL2, ("Symbol", "HOLD")), "no symbol"),
          "a heading inside the table": (_page(SELL2, [NEXT], HALF2, title="HOLDINGS (1)"), "stands twice"), "a heading inside with its header": (_page(SELL2, [NEXT], ["Symbol", "Entry", "Plan stop"], HALF2, title="HOLDINGS (1)"), "stands twice"),
          "a heading with something beside it": ([[*r, "x"] if r and r[0] == NEXT else r for r in _page(SELL2, title="HOLDINGS (1)")], "the end of its HOLDINGS table"),
          "a heading of another form": ([["TODAY'S PLAN PICKS"] if r and r[0] == NEXT else r for r in _page(SELL2, title="HOLDINGS (1)")], "the end of its HOLDINGS table"),
          "an action of its own": (_page(("KD2.US", "SELL ALL"), title="HOLDINGS (1)"), "does not give"),
          "a half sale without a stop": (_stop(""), "no stop that can be read"), "a half sale with a stop of zero": (_stop("0"), "no stop that can be read"), "a half sale with a negative stop": (_stop("-35.74"), "no stop that can be read"),
          "a raise without a stop": (_stop("—", "RAISE STOP"), "no stop that can be read"), "a hold without a stop": (_stop("", "HOLD"), "no stop that can be read"),
          **{"a stop written %r" % v: (_stop(v), "no stop that can be read") for v in ("35,74", "35.74%", "0.002", "0.004", "35.74 unknown", "1,2345.00", "35.7.4", "nan", "3.5e1", "$35.74")},
          **{"a price of %s over a stop of 39.27" % v: (_stop("39.27", last=v), "sells them too") for v in ("39.27", "39.26", "0.01")},
          "a second action column": (_twice(_page(SELL2, title="HOLDINGS (1)"), "Broker stop", "Action", "HOLD"), "stands twice"),
          "a second quantity column": (_twice(_page(SELL2, title="HOLDINGS (1)"), "Name", "Qty", "2"), "stands twice"),
          "no end": ([r for r in _page(SELL2, title="HOLDINGS (1)") if not str((r or [""])[0]).startswith("TODAY'S PLAN PICKS")], "the end of its HOLDINGS table"),
          "a title apart": (_page(SELL2, title="HOLDINGS (1)")[:6] + [["a note"]] + _page(SELL2, title="HOLDINGS (1)")[6:], "does not stand over the header")}


@pytest.mark.parametrize("now", [NOW, LATE], ids=["fresh page", "old page, no session since"])
@pytest.mark.parametrize("name", sorted(BROKEN))
def test_a_page_that_is_not_whole_sells_nothing(name, now):
    """ChatGPT P1 of 1b3d16bf: the rows after a blank one, or after a symbol with a space, were not seen, and the first asked for a sale with its control OK."""
    page, why = BROKEN[name]
    out, final = _look(now, page)
    assert why in _text(out)
    assert not [c for c in cards(out) if re.search(r"[Ss]ell (all|half)", " ".join(str(v) for v in c))]
    for sym, r in final.items():
        if sym.startswith("KD"):
            assert r["Decision"].startswith("HOLD") and r["Control status"].startswith("VERIFY"), (sym, r)


def test_a_whole_page_with_a_blank_row_and_one_row_a_security_sells_as_before():
    assert tap.holdings_fault(EXIT) == "" and tap.holdings_fault([["x"]]) != ""
    out, final = _look(NOW, _page(SELL2, title="HOLDINGS (1)"))
    assert final["KD2.US"]["Decision"].startswith("SELL")
    assert final["KD2.US"]["Control status"] == "OK" and "not whole" not in _text(out)
    assert [h["symbol"] for h in tap.read_holdings(_page(SELL2, [], ("KD1.US", "HOLD")))] == ["KD2.US", "KD1.US"] and tap.holdings_fault(_page(SELL2, [], ("KD1.US", "HOLD"))) == ""


def test_the_exit_plans_own_page_is_whole():
    from scripts import exit_plan as ep
    page = ep.page_rows([], [], {"headline": "h", "summary": "s", "date": "2026-11-12"}, ep.knobs())
    assert tap.holdings_fault(page) == "" and set(tap.EXIT_ACTIONS) == set(ep.ORDER)


@pytest.mark.parametrize("cell,want", [("35.74", 35.74), ("1,234.50", 1234.5), ("12,345,678.9", 12345678.9), ("0.01", 0.01), (35.74, 35.74), ("7", 7.0), ("", None), (None, None), ("\u2014", None), (0, None), (-1, None), (True, None), (float("nan"), None)])
def test_a_price_cell_is_one_whole_number(cell, want):
    assert tap.price_cell(cell) == want


def test_a_half_sale_over_its_stop_stands():
    out, final = _look(NOW, _stop("39.26", last="39.27"))
    assert final["KD2.US"]["Decision"] == "SELL" and "stop at 39.26" in final["KD2.US"]["Do today"] and final["KD2.US"]["Control status"] == "OK"
    out, final = _look(NOW, _stop("1,234.50", last="2,000.00"))
    assert "stop at 1,234.50" in final["KD2.US"]["Do today"]


def _offer(sale):
    from core import corporate_offers as co
    return co.parse({"schema": co.SCHEMA, "offers": [{"symbol": "KD2.US", "kind": "cash_tender", "price": 41.0, "announced": "2026-11-09", "expires": "2026-12-10", "sale": sale, "bidder": "Invented"}]})


@pytest.mark.parametrize("now", [NOW, LATE], ids=["fresh page", "old page, no session since"])
def test_an_offer_lends_no_sale_and_no_missing_stop(now):
    """ChatGPT P1-1 of c5547a22: an offer named by Holding_Read, or one whose sale is the rule's, let a half sale go without a stop."""
    pinned = {"Holding_Read": Sheet([["Symbol", "Next session read"], ["KD2.US", "PINNED BY AN OFFER"]])}
    for kw in (pinned, {"offers": _offer("rule")}):
        _out_, final = _look(now, _stop(""), **kw)
        assert final["KD2.US"]["Decision"] == "HOLD" and "no stop that can be read" in final["KD2.US"]["Control status"], kw
    for act in ("SELL", "TAKE PROFIT"):
        out, final = _look(now, _stop("35.74", act), offers=_offer("manual"))
        assert final["KD2.US"]["Decision"] == "HOLD" and "manual decision" in final["KD2.US"]["Control status"]
        assert not [c for c in cards(out) if re.search(r"[Ss]ell (all|half)", " ".join(str(v) for v in c))]
    _out_, final = _look(NOW, _stop("", "HOLD"), offers=_offer("manual"))      # what the owner decided: no stop is asked for
    assert final["KD2.US"]["Control status"] == "OK" and "no stop order is asked for" in final["KD2.US"]["Do today"]
