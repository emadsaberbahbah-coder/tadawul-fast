"""today_action_plan 1.13.0 [KEEP-DECISION].

Owner, Sun 6 Dec 2026 09:25 Riyadh: a full review and health check. Read in the archive of this page: the Exit Plan
asked for the sale of a holding on the US close of Fri 4 Dec and the FINAL DECISION read SELL on every run, except the
first morning runs of each day, where it read HOLD - "Exit_Plan is 5.9 h old", "the newest capture is 32 h old" -
while nothing had traded. An old source now holds back the step, not the decision: SELL, to be verified first.
Invented symbols only (the repository is public).
"""
from __future__ import annotations

import datetime as dt

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    EXIT, K, NOW, ROOT, Sheet, _env, _final, _final_book, cards, ib_capture, ib_order, plan_capture,
)

UTC = dt.timezone.utc
OLD_PAGE = "Exit_Plan is 5.9 h old; refresh it first"
OLD_CAPTURE = "broker cash and orders are unverified (the newest capture is 32 h old (limit 30 h))"


def _held(sym="KD1.US", action="SELL", qty=10, stop=83.88, **more):
    h = {"symbol": sym, "action": action, "qty": qty, "stop": stop, "last": 83.46, "broker_stop": 82.0, "why": "at the stop"}
    h.update(more)
    return h


# ----------------------------------------------------------------------------- K1 the session reading
def test_k1_a_part_of_a_us_session_between_two_times():
    sat = dt.datetime(2026, 12, 4, 21, 10, tzinfo=UTC)          # Fri 16:10 New York: after the close
    sun = dt.datetime(2026, 12, 6, 5, 22, tzinfo=UTC)           # Sun 08:22 Riyadh
    assert tap.us_traded_between(sat, sun) is False             # a weekend: nothing traded
    assert tap.us_traded_between(sat, dt.datetime(2026, 12, 5, 15, 0, tzinfo=UTC)) is False   # Sat 10:00 New York: session hours, no session
    assert tap.us_traded_between(sat, dt.datetime(2026, 12, 7, 14, 29, tzinfo=UTC)) is False   # Mon 09:29: not open yet
    assert tap.us_traded_between(sat, dt.datetime(2026, 12, 7, 14, 31, tzinfo=UTC)) is True    # Mon 09:31: in session
    assert tap.us_traded_between(sat, dt.datetime(2026, 12, 7, 21, 0, tzinfo=UTC)) is True     # the close itself
    thu = dt.datetime(2026, 12, 3, 5, 40, tzinfo=UTC)           # Thu 08:40 Riyadh, before that day's session
    assert tap.us_traded_between(thu, dt.datetime(2026, 12, 4, 12, 0, tzinfo=UTC)) is True     # Thursday's session lies between
    in_a, in_b = dt.datetime(2026, 12, 3, 15, 0, tzinfo=UTC), dt.datetime(2026, 12, 3, 16, 0, tzinfo=UTC)
    assert tap.us_traded_between(in_a, in_b) is True            # both inside one session
    assert tap.us_traded_between(in_b, in_a) is False and tap.us_traded_between(in_a, in_a) is False
    # before the open of a weekday, read after the last close: nothing traded since
    assert tap.us_traded_between(dt.datetime(2026, 12, 3, 21, 30, tzinfo=UTC), dt.datetime(2026, 12, 4, 14, 0, tzinfo=UTC)) is False


# ----------------------------------------------------------------------------- K2 the decision words
def test_k2_a_sale_keeps_its_decision_only_on_an_age_reason():
    hd = tap._holding_decision
    kept = _held(review_reason=OLD_PAGE, review_kind="age")
    assert hd(kept) == ("SELL", "Sell all 10 shares - after verifying it at IBKR: %s." % OLD_PAGE)
    half = _held(action="TAKE PROFIT", qty=95, review_reason=OLD_CAPTURE, review_kind="age")
    assert hd(half) == ("SELL", "Sell half (47 shares) and keep the stop on the 48 that remain - after verifying it at IBKR: %s." % OLD_CAPTURE)
    assert hd(_held(qty=0, review_reason=OLD_PAGE, review_kind="age"))[1].startswith("Sell all the position - after")
    # a reason that is not only an age: never a sale on an unverified book (1.12.1 words)
    plain = ("HOLD", "Hold. Verify at IBKR before any change: %s." % OLD_PAGE)
    assert hd(_held(review_reason=OLD_PAGE)) == plain
    assert hd(_held(review_reason="plan quantity 10 differs from broker quantity 4")) == (
        "HOLD", "Hold. Verify at IBKR before any change: plan quantity 10 differs from broker quantity 4.")
    # not a sale, not a US listing, the owner's manual sale under an offer: as before
    assert hd(_held(action="HOLD", review_reason=OLD_PAGE, review_kind="age")) == plain
    assert hd(_held(action="RAISE STOP", review_reason=OLD_PAGE, review_kind="age")) == plain
    assert hd(_held(sym="1234.SR", review_reason=OLD_PAGE, review_kind="age")) == plain
    assert hd(_held(sym="KD1", review_reason=OLD_PAGE, review_kind="age")) == plain
    offer = {"sale": "manual", "price": 16.25, "expires": dt.date(2026, 12, 10)}
    assert hd(_held(review_reason=OLD_PAGE, review_kind="age", offer_info=offer)) == plain
    assert hd(_held(review_reason=OLD_PAGE, review_kind="age", offer_info=dict(offer, sale="rule")))[0] == "SELL"
    assert tap.kept_sale(_held(review_kind="age")) is False     # no review reason: the plain sale, not a kept one
    assert hd(_held()) == ("SELL", "Sell all 10 shares.")


def test_k3_off_is_1_12_1(monkeypatch):
    monkeypatch.setenv("TFB_TAP_KEEP_DECISION", "off")
    kept = _held(review_reason=OLD_PAGE, review_kind="age")
    assert tap.keep_decision_on() is False and tap.kept_sale(kept) is False
    assert tap._holding_decision(kept) == ("HOLD", "Hold. Verify at IBKR before any change: %s." % OLD_PAGE)
    step = tap.holding_steps(kept, 1.0)
    assert len(step) == 1 and step[0]["urgency"] == 2.6
    assert step[0]["do"] == "Verify KD1.US at IBKR before acting: %s." % OLD_PAGE
    for word in ("0", "false", "no", "OFF"):
        monkeypatch.setenv("TFB_TAP_KEEP_DECISION", word)
        assert tap.keep_decision_on() is False
    monkeypatch.setenv("TFB_TAP_KEEP_DECISION", "anything")
    assert tap.keep_decision_on() is True


# ----------------------------------------------------------------------------- K4 the step
def test_k4_the_step_stays_a_verify_step_listed_with_the_sales():
    kept = _held(review_reason=OLD_PAGE, review_kind="age")
    steps = tap.holding_steps(kept, 1.0)
    assert len(steps) == 1
    s = steps[0]
    assert s["kind"] == "verify" and s["urgency"] == 0.6 and s["source"] == "Exit_Plan"
    assert s["do"] == "Sell all 10 shares of KD1.US - after verifying it at IBKR: %s." % OLD_PAGE
    assert s["levels"] == "research: 10 shares · last 83.46 · plan stop 83.88"
    # no instruction to place or change an order rides along
    assert "Raise" not in s["do"] and "raise" not in s["do"] and "stop at" not in s["do"]
    custody = tap.holding_steps(_held(review_reason="the holding is absent from the broker capture"), 1.0)
    assert custody[0]["urgency"] == 2.6 and custody[0]["do"].startswith("Verify KD1.US at IBKR before acting:")
    # the final row carries the step's words and the decision SELL
    d = {"holdings": [kept], "picks": [], "pipeline": [], "t10": {}, "v2": {}, "steps": steps}
    row = tap.final_decisions(d)[0]
    assert row["decision"] == "SELL" and row["do"] == s["do"] and row["control"] == "VERIFY: %s" % OLD_PAGE


# ----------------------------------------------------------------------------- K5 build(): what counts as "only old"
def _build(ages, broker, exit_quiet, holdings=None):
    hs = holdings or [_held(at_broker=True, broker_qty=10)]
    plan = {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    d = tap.build(hs, plan, {}, [], ages, K, extra={"broker": broker, "cash": 0.0, "exit_quiet": exit_quiet})
    return d["holdings"][0]


def test_k5_only_old_sources_with_a_quiet_market_mark_the_reason_an_age():
    used = {"used": True, "why": "", "cash": 0.0}
    old_cap = {"used": False, "why": "the newest capture is 32 h old (limit 30 h)", "quiet": True}
    fresh, stale = {"Exit_Plan": 0.7, "Daily_Plan": 0.3}, {"Exit_Plan": 5.9, "Daily_Plan": 0.3}
    assert "review_reason" not in _build(fresh, used, True)                              # nothing to verify
    h = _build(stale, used, True)
    assert h["review_reason"] == OLD_PAGE and h["review_kind"] == "age"
    assert "review_kind" not in _build(stale, used, False)                               # a US close since the page
    unknown = _build({"Exit_Plan": None, "Daily_Plan": 0.3}, used, True)
    assert unknown["review_reason"] == "Exit_Plan update time is unknown" and "review_kind" not in unknown
    h = _build(fresh, old_cap, True)
    assert h["review_reason"] == OLD_CAPTURE and h["review_kind"] == "age"
    assert "review_kind" not in _build(fresh, dict(old_cap, quiet=False), True)          # a session since the capture
    assert "review_kind" not in _build(fresh, {"used": False, "why": "no capture given"}, True)
    assert "review_kind" not in _build(fresh, {"used": False, "why": "capture not read"}, True)
    both = _build(stale, old_cap, True)                                                  # the 07:22 Sunday run
    assert both["review_reason"] == OLD_PAGE and both["review_kind"] == "age"
    assert "review_kind" not in _build(stale, dict(old_cap, quiet=False), True)
    assert "review_kind" not in _build(stale, old_cap, False)
    # a custody mismatch is never an age, and an earlier run's mark does not stay on the holding
    diff = _build(fresh, used, True, [_held(at_broker=True, broker_qty=4, review_kind="age")])
    assert diff["review_reason"] == "plan quantity 10 differs from broker quantity 4" and "review_kind" not in diff
    gone = _build(fresh, used, True, [_held(at_broker=False, review_kind="age")])
    assert gone["review_reason"] == "the holding is absent from the broker capture" and "review_kind" not in gone
    # Codex P2 on #1194: the page is old AND a current capture disagrees with the book - not "only old"
    for part in ({"at_broker": True, "broker_qty": 4}, {"at_broker": False}, {"at_broker": False, "broker_qty": 10},
                 {"at_broker": True, "broker_qty": None},
                 {"at_broker": True, "broker_qty": 10, "qty": None}):
        odd = _build(stale, used, True, [_held(**part)])
        assert odd["review_reason"] == OLD_PAGE and "review_kind" not in odd, part
        assert tap._holding_decision(odd)[0] == "HOLD", part
        assert tap.holding_steps(odd, 1.0)[0]["do"].startswith("Verify KD1.US at IBKR before acting:"), part
    same = _build(stale, used, True, [_held(at_broker=True, broker_qty=10)])
    assert same["review_kind"] == "age" and tap._holding_decision(same)[0] == "SELL"
    # an old capture is not applied to the holdings, so there is nothing to compare: the quiet market decides
    assert tap.custody_differs(_held(), False) is False and tap.custody_differs(_held(at_broker=True, broker_qty=10), True) is False
    assert tap.custody_differs(_held(at_broker=True, broker_qty=10.0000001), True) is False


def test_k6_an_old_capture_says_whether_the_market_was_shut_since():
    sunday = dt.datetime(2026, 12, 6, 5, 22, tzinfo=UTC)                                 # 08:22 Riyadh
    weekend = ib_capture(at="2026-12-05T00:10:00+03:00", now=sunday)                     # Fri 16:10 New York
    out = tap.apply_capture([], {"picks": []}, weekend, 30.0, sunday)
    assert out["used"] is False and out["why"] == "the newest capture is 32 h old (limit 30 h)" and out["quiet"] is True
    friday = dt.datetime(2026, 12, 4, 12, 0, tzinfo=UTC)                                 # 15:00 Riyadh
    weekday = ib_capture(at="2026-12-03T08:40:00+03:00", now=friday)                     # before Thursday's session
    out = tap.apply_capture([], {"picks": []}, weekday, 30.0, friday)
    assert out["used"] is False and out["quiet"] is False
    assert "quiet" not in tap.apply_capture([], {"picks": []}, None, 30.0, sunday)       # no capture: not "only old"
    assert tap.apply_capture([], {"picks": []}, weekend, 30.0, None)["quiet"] is False   # no clock given: not quiet


# ----------------------------------------------------------------------------- K7 the page and the Final_Decisions tab
def _sell_exit():
    """The Exit Plan page of the suite with three invented holdings: a sale, a hold and a first target."""
    rows = [list(r) for r in EXIT[:7]]
    rows[5] = ["HOLDINGS (3)"]
    rows += [["KD1.US", "Invented One", "52", "68.74", "62.90", "", "-8.5%", "69", "1.8", "0.0", "63.20", "63.20", "74.20",
              "SELL", "last close is at or below the stop", "63.20"],
             ["KD2.US", "Invented Two", "79", "38.88", "39.27", "", "+1.0%", "39.5", "1.5", "0.3", "35.74", "35.74", "41.96",
              "HOLD", "+0.3R at the high", "35.74"],
             ["KD3.US", "Invented Three", "95", "27.49", "29.45", "", "+7.1%", "31", "2.9", "0.6", "24.25", "24.25", "30.73",
              "TAKE PROFIT", "first target reached", "24.25"]]
    return rows + [list(r) for r in EXIT[-3:]]


def _captured(now):
    orders = [ib_order("Sell 52 KD1", "STOP", "SELL", "STP 63.20, GTC", 52), ib_order("Sell 79 KD2", "STOP", "SELL", "STP 35.74, GTC", 79),
              ib_order("Sell 95 KD3", "STOP", "SELL", "STP 24.25, GTC", 95)]
    return ib_capture(orders=orders, positions=[("KD1", 52), ("KD2", 79), ("KD3", 95)],
                      at=now.astimezone(tap.RIYADH).isoformat(), now=now)


def _page(now, monkeypatch=None, off=False):
    if off:
        monkeypatch.setenv("TFB_TAP_KEEP_DECISION", "off")
    book = _final_book(Exit_Plan=Sheet(_sell_exit()))
    assert tap.run_once(False, book=book, now=now, capture=_captured(now)) == 0
    _, rows = _final(book)
    return cards(book.tabs["Today_Action_Plan"].values), rows, book.tabs["Today_Action_Plan"].values


def test_k7_the_morning_run_keeps_the_sale_as_the_decision(monkeypatch):
    # fresh sources: the plain sale
    cs, rows, _ = _page(NOW)
    assert rows["KD1.US"]["Decision"] == "SELL" and rows["KD1.US"]["Do today"] == "Sell all 52 shares of KD1.US."
    assert rows["KD1.US"]["Control status"] == "OK" and rows["KD2.US"]["Decision"] == "HOLD"
    # 15:00 Riyadh the same day: the Exit Plan page is 7.5 h old and no US session has closed since it was built
    late = NOW + dt.timedelta(hours=6)
    cs, rows, page = _page(late)
    want = "Sell all 52 shares of KD1.US - after verifying it at IBKR: Exit_Plan is 7.5 h old; refresh it first."
    assert rows["KD1.US"]["Decision"] == "SELL" and rows["KD1.US"]["Do today"] == want
    assert rows["KD1.US"]["Control status"] == "VERIFY: Exit_Plan is 7.5 h old; refresh it first"
    step = [c for c in cs if c[1] == "KD1.US"]
    assert len(step) == 1 and step[0][2] == want and step[0][0] == 1                    # listed first, with the sales
    i = [n for n, r in enumerate(page) if len(r) > 2 and r[1] == "KD1.US" and r[2] == want][0]
    assert page[i + 1][0] == "VERIFY"                                                   # the chip still says verify
    # the other holdings: a hold is a plain hold (1.18.1 [CLOSED-MARKET]; before, a hold to verify), the half sale is kept too
    assert rows["KD2.US"]["Decision"] == "HOLD" and rows["KD2.US"]["Do today"] == "Hold; stop 35.74."
    assert rows["KD3.US"]["Decision"] == "SELL"
    assert rows["KD3.US"]["Do today"] == ("Sell half of KD3.US (47 shares) and keep the stop on the 48 that remain - after verifying it at IBKR: Exit_Plan is 7.5 h old; "
                                          "refresh it first.")
    # 02:00 Riyadh the next day: a US session has closed since the page was built - its action is not this close's
    after = NOW + dt.timedelta(hours=17)
    _, rows, _ = _page(after)
    assert rows["KD1.US"]["Decision"] == "HOLD" and rows["KD3.US"]["Decision"] == "HOLD"
    assert rows["KD1.US"]["Do today"] == "Verify KD1.US at IBKR before acting: Exit_Plan is 18.5 h old; refresh it first."
    # off: the 1.12.1 page
    _, rows, _ = _page(late, monkeypatch, off=True)
    assert rows["KD1.US"]["Decision"] == "HOLD" and rows["KD3.US"]["Decision"] == "HOLD"
    assert rows["KD1.US"]["Do today"] == "Verify KD1.US at IBKR before acting: Exit_Plan is 7.5 h old; refresh it first."


def test_k8_workflow_pin_and_version():
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_KEEP_DECISION: ${{ vars.TFB_TAP_KEEP_DECISION || 'on' }}" in raw and "1.11.0: AN OLD SOURCE HOLDS BACK" in raw
    assert tap.__version__ in ("1.13.0", "1.14.0", "1.14.1", "1.15.0", "1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.13.0: [KEEP-DECISION]" in (tap.__doc__ or "")   # 1.14.0 [OWNER-HOLD]
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_tap_v1130_keep_decision.py" in ci
    src = (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8")
    assert "TFB_TAP_KEEP_DECISION = on (default) | off (= 1.12.1)" in src
