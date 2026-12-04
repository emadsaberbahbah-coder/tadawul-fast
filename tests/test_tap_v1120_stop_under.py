"""today_action_plan 1.12.0 [STOP-UNDER].

Owner, Fri 4 Dec 2026 21:23 Riyadh, full review of the workbook. AX.US was at 83.65 on the Exit Plan's live quote,
under the plan's stop of 83.88, with the broker stop at 82.00, and the step read "The broker stop on AX.US (82.00) is
below the plan's stop (83.88): raise it for all 10 shares." A sell stop above the price fills at once: that step asked
for a sale at market while the Exit Plan's own rule acts on the close. The step now says so.
"""
from __future__ import annotations

from scripts import today_action_plan as tap
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    EXIT, NOW, ROOT, Sheet, _env, _offer_reg, cards, full_book, ib_capture, ib_order,
)

AX = {"symbol": "AX.US", "qty": 10.0, "stop": 83.88, "last": 83.65, "action": "HOLD", "why": "+0.0R at the high",
      "broker_stop": 82.00, "broker_cover": 10.0}
HEAD = ("AX.US is at 83.65, at or under the plan's stop 83.88: a sell stop at 83.88 now would fill at once - placing it "
        "is a sale at market today, not a protective stop. The Exit Plan's rule acts on the close: if AX.US closes at "
        "or under 83.88, its next run asks for the sale.")


# ----------------------------------------------------------------------------- U1 the test (pure)
def test_u1_under_stop_reads_the_price_against_the_plan_stop():
    assert tap.under_stop(AX) is True
    assert tap.under_stop(dict(AX, last=83.88)) is True                                   # at the stop: a stop there fills
    assert tap.under_stop(dict(AX, last=83.89)) is False
    assert tap.under_stop(dict(AX, last=None)) is False and tap.under_stop(dict(AX, stop=None)) is False
    assert tap.under_stop(dict(AX, last=0.0)) is False and tap.under_stop(dict(AX, stop=0.0)) is False
    assert tap.under_stop(dict(AX, last=-1.0)) is False and tap.under_stop(dict(AX, stop=-1.0, last=-2.0)) is False


def test_u2_the_sentence():
    assert tap.under_text(AX, "The broker stop at 82.00 stays working on 10 shares until then.") == (
        HEAD + " The broker stop at 82.00 stays working on 10 shares until then.")
    assert tap.under_text(AX, "") == HEAD


def test_u3_the_switch(monkeypatch):
    assert tap.stop_under_on() is True
    for v in ("off", "0", "false", "no", "OFF"):
        monkeypatch.setenv("TFB_TAP_STOP_UNDER", v)
        assert tap.stop_under_on() is False
    monkeypatch.setenv("TFB_TAP_STOP_UNDER", "on")
    assert tap.stop_under_on() is True


# ----------------------------------------------------------------------------- U2 the steps
def test_u4_a_broker_stop_below_the_plan_with_the_price_under_it(monkeypatch):
    st = tap.holding_steps(AX, 1.0)
    assert len(st) == 1 and st[0]["urgency"] == 2.0 and st[0]["source"] == "Exit_Plan"
    assert st[0]["do"] == HEAD + " The broker stop at 82.00 stays working on 10 shares until then."
    assert st[0]["levels"] == "last 83.65 · plan stop 83.88 · broker stop 82.00"
    assert tap.step_kind(st[0]) == "atstop" and tap.CHIP["atstop"][1] == "AT THE STOP" and "raise it" not in st[0]["do"]
    monkeypatch.setenv("TFB_TAP_STOP_UNDER", "off")                                      # = 1.11.0
    old = tap.holding_steps(AX, 1.0)
    assert old[0]["do"] == "The broker stop on AX.US (82.00) is below the plan's stop (83.88): raise it for all 10 shares."
    assert old[0]["urgency"] == 2.5


def test_u5_above_the_stop_reads_as_before():
    st = tap.holding_steps(dict(AX, last=84.54), 1.0)
    assert st[0]["do"] == "The broker stop on AX.US (82.00) is below the plan's stop (83.88): raise it for all 10 shares."
    assert tap.holding_steps(dict(AX, last=84.54, broker_stop=83.88), 1.0) == []         # in place: nothing
    assert tap.holding_steps(dict(AX, broker_stop=83.88), 1.0) == []                      # in place, even under: nothing


def test_u6_no_stop_and_part_of_the_shares():
    none = tap.holding_steps(dict(AX, broker_stop=None, broker_cover=0.0), 1.0)
    assert len(none) == 1 and none[0]["do"] == HEAD + " No stop order is working at IBKR for AX.US."
    assert none[0]["levels"] == "last 83.65 · plan stop 83.88 · broker stop none"
    part = tap.holding_steps(dict(AX, broker_stop=83.88, broker_cover=6.0), 1.0)
    assert part[0]["do"] == HEAD + " The stop at IBKR covers 6 of 10 shares." and part[0]["urgency"] == 2.0
    assert part[0]["levels"] == "last 83.65 · plan stop 83.88 · broker stop 83.88"
    p2 = tap.holding_steps(dict(AX, broker_stop=None, broker_cover=6.0), 1.0)
    assert p2[0]["levels"].endswith("broker stop price not read")
    up = tap.holding_steps(dict(AX, last=90.0, broker_stop=None, broker_cover=0.0), 1.0)
    assert up[0]["do"] == "No stop order is working at IBKR for AX.US: place one at 83.88 for all 10 shares."
    up2 = tap.holding_steps(dict(AX, last=90.0, broker_stop=83.88, broker_cover=6.0), 1.0)
    assert up2[0]["do"] == "The stop on AX.US covers 6 of 10 shares: add a stop at 83.88 for the other 4."


def test_u7_a_raise_the_price_is_already_under():
    r = dict(AX, action="RAISE STOP", was=82.0)
    st = tap.holding_steps(r, 1.0)
    assert len(st) == 1 and st[0]["urgency"] == 2.0                                     # one step, never "Raise the stop"
    assert st[0]["do"] == HEAD + " The broker stop now: 82.00."
    assert st[0]["levels"] == "last 83.65 · plan stop 83.88 · broker stop 82.00"
    unread = tap.holding_steps(dict(r, broker_stop=None, broker_cover=None), 1.0)
    assert unread[0]["do"] == HEAD + " The broker stop now: not read." and len(unread) == 1
    gone = tap.holding_steps(dict(r, broker_stop=None, broker_cover=0.0), 1.0)
    assert gone[0]["do"] == HEAD + " The broker stop now: none."
    assert tap.holding_steps(dict(r, broker_stop=83.88), 1.0) == []                      # the broker carries it already
    above = tap.holding_steps(dict(r, last=86.0), 1.0)
    assert above[0]["do"] == "Raise the stop on AX.US to 83.88 for all 10 shares."


def test_u8_no_capture_the_exit_plans_broker_column():
    h = dict(AX, broker_cover=None)                                                       # the Exit Plan's own column only
    st = tap.holding_steps(h, 1.0)
    assert len(st) == 1 and st[0]["do"] == HEAD + " The broker stop at 82.00 stays working on 10 shares until then."
    near = tap.holding_steps(dict(h, broker_stop=83.50), 1.0)                            # inside the tolerance: nothing
    assert near == []
    assert tap.holding_steps(dict(h, last=84.0), 1.0)[0]["do"].startswith("The broker stop on AX.US (82.00) is below")


def test_u9_sell_tender_and_no_rule_are_untouched():
    assert tap.holding_steps(dict(AX, action="SELL"), 1.0)[0]["do"] == "Sell all 10 shares of AX.US."
    assert len(tap.holding_steps(dict(AX, action="SELL"), 1.0)) == 1
    tender = tap.holding_steps(dict(AX, broker_stop=None, broker_cover=0.0, offer=True), 1.0)
    assert tender[0]["do"].startswith("No stop order is working at IBKR for AX.US, which is under a cash tender offer")
    assert tap.holding_steps(dict(AX, action="NO RULE"), 1.0) == []
    assert tap.holding_steps(dict(AX, stop=None), 1.0) == []


def test_u9b_a_manual_sale_under_a_cash_offer_keeps_its_own_steps():
    """Codex P2, #1176: under a manual cash offer the Exit Plan does not sell on the stop, so no step may say that its
    next run asks for the sale; 1.11.0 filtered the raise out there, and so does 1.12.0."""
    o = _offer_reg(symbol="AX.US")[0]
    man = dict(AX, offer_info=o)
    for h in (dict(man, action="RAISE STOP", broker_stop=None, broker_cover=0.0),
              dict(man, action="RAISE STOP", broker_stop=None, broker_cover=None)):
        st = tap.holding_steps(h, 1.0)
        assert not any("next run asks for the sale" in s["do"] or s["do"].startswith("Raise the stop") for s in st)
        assert st == tap.holding_steps(dict(h, last=90.0), 1.0)                          # as when the price is above
    held = tap.holding_steps(dict(man, action="RAISE STOP"), 1.0)                      # a stop is working at IBKR
    assert len(held) == 1 and held[0]["do"].startswith("A stop order is working at IBKR on AX.US (82.00 on 10 of 10")
    assert tap.under_stop(man) is True                                                  # the price test itself is unchanged
    rule = dict(AX, offer_info=_offer_reg(symbol="AX.US", sale="rule")[0], action="RAISE STOP")
    assert tap.holding_steps(rule, 1.0)[0]["do"] == HEAD + " The broker stop now: 82.00."   # a rule sale: the new step


def test_u10_the_page_and_the_final_decision():
    rows = [list(r) for r in EXIT]
    for r in rows:
        if r and r[0] == "GLPI.US":
            r[5] = "35.60"                                                                # live under the plan's 35.74
    orders = [ib_order("Sell 240 DDI", "STOP", "SELL", "STP 14.80, GTC", 240),
              ib_order("Sell 79 GLPI", "STOP", "SELL", "STP 34.00, GTC", 79),
              ib_order("Sell 52 IBOC", "STOP", "SELL", "STP 63.20, GTC", 52),
              ib_order("Sell 95 SUPN", "STOP", "SELL", "STP 24.25, GTC", 95)]
    book = full_book(Exit_Plan=Sheet(rows))
    assert tap.run_once(False, book=book, now=NOW, capture=ib_capture(orders)) == 0
    glpi = [c for c in cards(book.tabs["Today_Action_Plan"].values) if c[1] == "GLPI.US"]
    assert len(glpi) == 1 and glpi[0][2] == (
        "GLPI.US is at 35.60, at or under the plan's stop 35.74: a sell stop at 35.74 now would fill at once - placing "
        "it is a sale at market today, not a protective stop. The Exit Plan's rule acts on the close: if GLPI.US closes "
        "at or under 35.74, its next run asks for the sale. The broker stop at 34.00 stays working on 79 shares until "
        "then.")
    vals = [r for r in book.tabs["Final_Decisions"].values if any(c != "" for c in r)]
    by = {r[0]: dict(zip(vals[0], r)) for r in vals[1:]}
    assert by["GLPI.US"]["Decision"] == "HOLD" and by["GLPI.US"]["Do today"] == glpi[0][2]


def test_u11_workflow_pin_and_version():
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_STOP_UNDER: ${{ vars.TFB_TAP_STOP_UNDER || 'on' }}" in raw and "# 1.9.0: A STOP ABOVE THE PRICE IS A SALE" in raw
    assert tuple(int(x) for x in tap.__version__.split(".")) >= (1, 12, 0)
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
