"""today_action_plan 1.12.1 [LATE-COPY].

Owner, Fri 4 Dec 2026 21:54 Riyadh: a full audit of the day's updates. Found live: at 21:22 NMM.US went from BUY to WAIT
(price above the entry zone) and the page read PAGES "DISAGREE - do not buy: NMM.US", with a step whose reason said
"The Top 10 pages size from their own rules and times". The only sized ticket was the v2 page's own copy of this
page's earlier order (1.11.0 [MIRROR]): one decision shown late, not a second opinion. The step stays; the words are
true now.
"""
from __future__ import annotations

from scripts import today_action_plan as tap
from tests.test_tap_v1110_ticket import NMM_V2, T10_QUIET, _ledger, _v2
from tests.test_today_action_plan import (  # noqa: F401  (_env is the autouse fixture that clears TFB_TAP_*)
    NOW, ROOT, Sheet, _env, aligned_book, cards, lrow, plan_capture, tiles_of,
)

WAIT = dict(reason="price 86.47 is above the entry zone (up to 86.42)")


def _wait_ledger():
    """Today's NMM.US pick as WAIT: the plan no longer buys it."""
    rows = [list(r) for r in _ledger()]
    for i, r in enumerate(rows):
        if r[6] == "NMM.US" and r[0] == "2026-11-12":
            rows[i] = lrow("2026-11-12", "PICK", 2, "NMM.US", "WAIT", **WAIT)
    return rows


def _run(t10=None, v2=None, ledger=None):
    book = aligned_book(**{"Top_10_Investments": Sheet(t10 or T10_QUIET),
                           "Top_10_Investments_v2": Sheet(v2 or _v2(NMM_V2)),
                           "_Daily_Plan": Sheet(ledger or _wait_ledger())})
    assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
    page = book.tabs["Today_Action_Plan"].values
    return page, [c for c in cards(page) if c[1] == "NMM.US"]


# ----------------------------------------------------------------------------- L1 pure
def test_l1_align_marks_a_late_copy_only_when_the_copy_is_alone():
    plan = tap.read_plan(_wait_ledger(), NOW.astimezone(tap.RIYADH).date())
    t10, v2 = tap.read_top10(T10_QUIET), tap.read_top10_v2(_v2(NMM_V2))
    row = [a for a in tap.align(plan, t10, v2) if a["symbol"] == "NMM.US"][0]
    assert row["level"] == "hard" and row["late_copy"] is True and row["copy"] == ["Top_10_Investments_v2"]
    plain = [a for a in tap.align(plan, t10, tap.read_top10_v2(_v2(NMM_V2, mirror=False))) if a["symbol"] == "NMM.US"][0]
    assert plain["level"] == "hard" and plain["late_copy"] is False                      # the v2 page's own ticket
    both_t10 = tap.read_top10(T10_QUIET[:6] + [["2", "NMM.US", "Navios", "88", "7,800 SAR", "24", "Cash", ""]])
    both = [a for a in tap.align(plan, both_t10, v2) if a["symbol"] == "NMM.US"][0]
    assert both["level"] == "hard" and both["late_copy"] is False                        # the main page sizes it too
    buys = tap.read_plan(_ledger(), NOW.astimezone(tap.RIYADH).date())
    ok = [a for a in tap.align(buys, t10, v2) if a["symbol"] == "NMM.US"][0]
    assert ok["level"] == "soft" and ok["late_copy"] is False                            # this page still buys: no copy issue


def test_l2_helpers():
    rows = [{"symbol": "A.US", "level": "hard", "late_copy": True, "copy": ["Top_10_Investments_v2"]},
            {"symbol": "B.US", "level": "hard", "late_copy": False, "copy": []},
            {"symbol": "C.US", "level": "soft", "late_copy": True, "copy": ["Top_10_Investments_v2"]}]
    assert tap.late_copies(rows, ["B.US", "A.US"]) == ["A.US"] and tap.late_copies(rows, ["C.US"]) == []
    assert tap.late_copies([], ["A.US"]) == []
    assert tap.late_note(rows, ["A.US"]) == ("Top_10_Investments_v2 still shows this page's earlier order - do not buy "
                                             "from it: A.US")
    assert tap.late_note([], ["A.US", "D.US"]).endswith("do not buy from it: A.US, D.US")
    assert "Top_10_Investments_v2 copies this page's order when it is built" in tap.LATE_COPY_WHY % "Top_10_Investments_v2"


def test_l3_the_switch(monkeypatch):
    assert tap.late_copy_on() is True
    for v in ("off", "0", "false", "no", "OFF"):
        monkeypatch.setenv("TFB_TAP_LATE_COPY", v)
        assert tap.late_copy_on() is False
    monkeypatch.setenv("TFB_TAP_LATE_COPY", "on")
    assert tap.late_copy_on() is True


# ----------------------------------------------------------------------------- L2 the page
def test_l4_the_4_dec_case_on_the_page():
    page, steps = _run()
    assert tiles_of(page)["PAGES"] == ("COPY IS LATE", "Top_10_Investments_v2 still shows this page's earlier order - do "
                                                       "not buy from it: NMM.US")
    assert len(steps) == 1
    assert steps[0][2] == "Do not buy NMM.US from Top_10_Investments_v2: it reads WAIT here."
    assert steps[0][4] == "still shown there: 24 shares, 7,921 SAR - this page's earlier order"
    assert steps[0][5] == tap.LATE_COPY_WHY % "Top_10_Investments_v2" and "second opinion" in steps[0][5]


def test_l5_off_reads_as_1_12_0(monkeypatch):
    monkeypatch.setenv("TFB_TAP_LATE_COPY", "off")
    page, steps = _run()
    assert tiles_of(page)["PAGES"] == ("DISAGREE", "do not buy: NMM.US")
    assert steps[0][4] == "shown there: 24 shares, 7,921 SAR"
    assert steps[0][5].startswith("Orders come from this page only. The Top 10 pages size from their own rules")


def test_l6_a_ticket_of_its_own_still_disagrees():
    page, steps = _run(v2=_v2(NMM_V2, mirror=False))                                   # the v2 page sizing on its own
    assert tiles_of(page)["PAGES"] == ("DISAGREE", "do not buy: NMM.US")
    assert steps[0][4] == "shown there: 24 shares, 7,921 SAR" and "own rules" in steps[0][5]
    t10 = T10_QUIET[:6] + [["2", "NMM.US", "Navios", "88", "7,800 SAR", "24", "Cash", ""]]
    page, steps = _run(t10=t10)                                                         # the main page sizes it as well
    assert tiles_of(page)["PAGES"][0] == "DISAGREE"
    assert steps[0][2] == "Do not buy NMM.US from Top_10_Investments or Top_10_Investments_v2: it reads WAIT here."
    assert steps[0][4].startswith("shown there: ") and "own rules" in steps[0][5]


def test_l7_a_late_copy_beside_a_real_disagreement_reads_disagree():
    zto = ["5", "ZTO.US · ZTO", "", "", "BUY", "20.46 USD", "4,000", "50", "research"]
    t10 = T10_QUIET[:5] + [["1", "ZTO.US", "ZTO", "20.46", "4,000 SAR", "50", "Cash", "ACTIVE (day 3)"]] + T10_QUIET[6:]
    page, _ = _run(t10=t10, v2=_v2(NMM_V2, zto))
    label, note = tiles_of(page)["PAGES"]
    assert label == "DISAGREE" and note.startswith("do not buy: ") and "NMM.US" in note and "ZTO.US" in note


def _tile(align_hold, **over):
    late = {"symbol": "NMM.US", "level": "hard", "late_copy": True, "copy": ["Top_10_Investments_v2"], "sized": ["x"]}
    d = dict({"picks": [], "news": {}, "cash": 1000.0, "cash_left": 1000.0, "align": [late], "align_hold": align_hold},
             **over)
    return [t for t in tap.day_tiles(d, 0, ["NMM.US"], []) if t[0] == "PAGES"][0]


def test_l7b_the_tile_beside_the_portfolio_pages():
    words = "Top_10_Investments_v2 still shows this page's earlier order - do not buy from it: NMM.US"
    soft = [{"symbol": "AX.US", "level": "soft"}]
    assert _tile(soft) == ("PAGES", "COPY IS LATE", words, "bad")                     # another stop only: still a late copy
    sell = [{"symbol": "AX.US", "level": "hard"}]
    assert _tile(sell) == ("PAGES", "DISAGREE", words + " · another page says sell: AX.US", "bad")
    assert _tile(sell, late_copy=False) == ("PAGES", "DISAGREE", "do not buy: NMM.US · another page says sell: AX.US", "bad")
    assert _tile([], late_copy=False) == ("PAGES", "DISAGREE", "do not buy: NMM.US", "bad")
    assert _tile([]) == ("PAGES", "COPY IS LATE", words, "bad")


# ----------------------------------------------------------------------------- A1 [AT-THE-STOP]
def test_a1_the_stop_under_step_has_its_own_chip():
    """The first live run of 1.12.0 (4 Dec, 22:22) showed the step under the chip RAISE STOP."""
    ax = {"symbol": "AX.US", "qty": 10.0, "stop": 83.88, "last": 83.32, "action": "HOLD", "why": "", "broker_stop": 82.0,
          "broker_cover": 10.0}
    for h in (ax, dict(ax, action="RAISE STOP"), dict(ax, broker_stop=None, broker_cover=0.0),
              dict(ax, broker_cover=6.0), dict(ax, broker_cover=None)):
        st = tap.holding_steps(h, 1.0)
        assert len(st) == 1 and st[0]["kind"] == "atstop" and tap.step_kind(st[0]) == "atstop", h
        assert tap.CHIP[tap.step_kind(st[0])][1] == "AT THE STOP"
    assert tap.CHIP["atstop"][0] == tap.CHIP["stop"][0] and "chip_atstop" in tap.STYLES and "chiplabel_atstop" in tap.STYLES
    above = tap.holding_steps(dict(ax, last=86.0), 1.0)                                # above the stop: 1.11.0's chip
    assert "kind" not in above[0] and tap.CHIP[tap.step_kind(above[0])][1] == "CONFIRM"
    raise_ = tap.holding_steps(dict(ax, last=86.0, action="RAISE STOP"), 1.0)
    assert tap.CHIP[tap.step_kind(raise_[0])][1] == "RAISE STOP"


def test_a2_the_chip_on_the_page():
    from tests.test_today_action_plan import EXIT, full_book, ib_capture, ib_order
    rows = [list(r) for r in EXIT]
    for r in rows:
        if r and r[0] == "GLPI.US":
            r[5] = "35.60"                                                              # live under the plan's 35.74
    book = full_book(Exit_Plan=Sheet(rows))
    orders = [ib_order("Sell 240 DDI", "STOP", "SELL", "STP 14.80, GTC", 240), ib_order("Sell 79 GLPI", "STOP", "SELL", "STP 34.00, GTC", 79),
              ib_order("Sell 52 IBOC", "STOP", "SELL", "STP 63.20, GTC", 52), ib_order("Sell 95 SUPN", "STOP", "SELL", "STP 24.25, GTC", 95)]
    assert tap.run_once(False, book=book, now=NOW, capture=ib_capture(orders)) == 0
    page = book.tabs["Today_Action_Plan"].values
    i = [n for n, r in enumerate(page) if len(r) > 2 and r[1] == "GLPI.US" and str(r[2]).startswith("GLPI.US is at 35.60")][0]
    assert page[i + 1][0] == "AT THE STOP"


def test_l8_workflow_pin_and_version():
    raw = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_LATE_COPY: ${{ vars.TFB_TAP_LATE_COPY || 'on' }}" in raw and "# 1.10.0: A LATE COPY IS NOT A DISAGREEMENT" in raw
    assert tap.__version__ in ("1.13.0", "1.14.0", "1.14.1", "1.15.0", "1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3")                         # moved by 1.13.0, 1.14.0
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
