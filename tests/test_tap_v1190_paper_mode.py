"""today_action_plan 1.19.0 [PAPER-MODE] and [SALE-QTY]: a new buy is recorded on paper and never asked for as a real order, on every
page that reads the decision; holdings, the plan and every older reading stay as they were. Invented symbols only."""
from __future__ import annotations

import re

import pytest

from scripts import today_action_plan as tap
from tests.test_tap_v1130_keep_decision import _held
from tests.test_tap_v1170_plan_caution import (  # noqa: F401
    DAY, DO, HDR, OPEN, ROW, SAID, book, capture, final, lrow, pick, run_page,
)
from tests.test_today_action_plan import NOW, ROOT, _env, cards, ib_order  # noqa: F401


@pytest.fixture(autouse=True)
def _paper(_env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(tap, "PAPER_ONLY", True)                          # as the module has it (q10)


def _text(page):
    return "\n".join(" | ".join(str(c) for c in r) for r in page)


@pytest.mark.parametrize("value,said", [(None, False), ("", False), ("paper", False), ("live", False), ("on", False),
                                        ("stage_0", True), ("OWNER_LIMITS ", True)])
def test_q1_every_word_reads_as_paper_and_a_funded_one_says_so(monkeypatch, value, said):
    if value is not None:
        monkeypatch.setenv("TFB_OPERATING_MODE", value)
    mode, note = tap.operating_mode()
    assert mode == "paper" and bool(note) is said and (not said or "paper stays in force" in note)
    b, page = run_page(labels=ROW)
    row = final(b)["QQB.US"]
    assert row["Decision"] == "WATCH" and ("paper stays in force" in row["Do today"]) is said


@pytest.mark.parametrize("labels", ["", ROW])
def test_q2_no_word_on_the_page_asks_for_the_purchase(labels):
    b, page = run_page(labels=labels)
    row = final(b)["QQB.US"]
    assert row["Decision"] == "WATCH" and row["Do today"].startswith("QQB.US: PAPER BUY - no real order: 20 shares, limit 48.50 - 50.50, stop 46.00")
    assert row["Qty"] == "" and row["Limit"] == "" and row["Cost SAR"] == "" and row["Order status"] == ""
    assert ("Checks that fail: " + SAID in row["Do today"]) is bool(labels)
    whole = _text(page)
    assert DO not in whole and "do not bind" not in whole and "NEW BUYS ON PAPER" in whole and "0 new buy(s) open" in whole
    assert "1 on paper" in whole and "no open buy" in whole
    assert [c for c in cards(page) if c[1] == "QQB.US"] and not [c for c in cards(page) if c[2].startswith("Buy ")]


def test_q3_the_older_renderer_is_1181_and_no_setting_reaches_it(monkeypatch):
    for name in ("TFB_TAP_PAPER_MODE", "TFB_TAP_PAPER", "TFB_OPERATING_MODE"):
        monkeypatch.setenv(name, "off")
    assert final(run_page()[0])["QQB.US"]["Decision"] == "WATCH"
    monkeypatch.setattr(tap, "PAPER_ONLY", False)
    b, page = run_page()
    assert final(b)["QQB.US"]["Decision"] == "BUY" and DO in _text(page) and "PAPER" not in _text(page)


def test_q4_an_order_already_at_ibkr_keeps_its_step_and_is_no_buy_of_this_page():
    b, page = run_page(cap=capture([ib_order("Buy 20 QQB", "LIMIT", "BUY", "Limit 50.20, GTC", 20, 50.2)]))
    row = final(b)["QQB.US"]
    assert row["Decision"] == "WATCH" and "is working at IBKR: 20 shares" in row["Do today"] and tap.PAPER_PLACED.strip() in row["Do today"]
    assert "WORKING at IBKR" in row["Order status"]
    whole = _text(page)
    assert "1 order(s) working" in whole and "0 of 1" in whole and "OPEN - buy" not in whole and "0 new buy(s) open" in whole


def test_q5_the_older_reasons_not_to_buy_come_first():
    assert tap._pick_decision(pick(ticket_problem="no stop", paper={"checks": "", "note": ""}))[1].startswith("Do not buy: the plan's ticket")
    b = book([HDR, lrow(DAY, "PICK", 1, "QQB.US", "WAIT", **OPEN)])
    assert tap.run_once(False, book=b, now=NOW, capture=capture()) == 0
    assert "PAPER BUY" not in final(b)["QQB.US"]["Do today"]


def test_q6_the_paper_pick_takes_no_cash_and_the_news_gate_is_named():
    plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    from tests.test_today_action_plan import K
    def run(paper, news):
        return tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=paper), extra={
            "broker": {"used": True, "why": ""}, "cash": 10.0, "news": news})
    stop = {"read": True, "verdict": "NO_NEW_ENTRY", "age_h": 1.0, "at": "x"}
    d = run(("paper", ""), stop)
    assert d["cash_left"] == 10.0 and not d["picks"][0].get("unfunded") and "news gate NO NEW ENTRY" in d["picks"][0]["paper"]["checks"]
    seen = {"checked": {tap._bare(pick()["symbol"])}, "filings": {tap._bare(pick()["symbol"])}, "blocks": {}, "names_read": True, "news": {tap._bare(pick()["symbol"]): {"finnhub": 1, "google_news": 1}}, "news_failed": {}}
    assert run(("paper", ""), dict(stop, verdict="GO", companies=seen))["picks"][0]["paper"]["checks"] == ""
    for unknown in (dict(stop, age_h=99.0), dict(stop, age_h=None), {}):    # 1.19.2 [NEWS-WORD]: not known is said, never quiet
        assert "news gate" in run(("paper", ""), unknown)["picks"][0]["paper"]["checks"]
    old = run(None, stop)["picks"][0]                                    # rebuilt without the mode: nothing is left over
    assert "paper" not in old and old.get("unfunded")                    # and the cash would not have covered a real one
    d = tap.build([], dict(plan, quality="CHECK"), {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={
        "broker": {"used": True, "why": ""}, "cash": 9e9})
    assert "paper" not in d["picks"][0] and tap._pick_decision(d["picks"][0])[1].startswith("Do not buy yet: verify first")
    t10 = {"read": True, "seats": {"QQB.US": {"ticket": 900.0, "shares": 9.0, "seat": "1"}}}
    row = tap.align(plan, t10, {})[0] if run(("paper", ""), {}) else None
    assert row["level"] == "hard" and row["held"] == "new buys are on paper"          # a page that sizes it is told not to

def test_q7_the_agreement_of_the_pages_is_still_read():
    p = pick(paper={"checks": "", "note": ""}, ccy="USD")
    plan = {"is_today": True, "picks": [p], "pipeline": []}
    d = {"picks": [p], "holdings": [], "final": [{"symbol": "QQB.US", "decision": "WATCH"}], "cash": 9e9}
    blocks = tap.agree_blocks(d)
    assert blocks == {"QQB.US": ""}
    row = tap.agreement(plan, {"read": True, "complete": True, "why": {"QQB.US": ""}}, blocks)[0]
    assert row["plan"] == "PAPER BUY" and row["reading"] == "AGREE"


def test_q7b_a_working_order_is_no_new_buy_of_any_table():
    p = pick(paper_placed=True, placed=[(50.2, 20.0)], ccy="USD")
    plan = {"is_today": True, "picks": [p], "pipeline": []}
    d = {"picks": [p], "holdings": [], "final": [{"symbol": "QQB.US", "decision": "WATCH"}], "cash": 9e9}
    row = tap.agreement(plan, {"read": True, "complete": True, "why": {"QQB.US": ""}}, tap.agree_blocks(d))[0]
    assert row["plan"] == "ORDER WORKING" and row["reading"] == "AGREE"
    seat = {"read": True, "seats": {"QQB.US": {"ticket": 900.0, "shares": 9.0, "seat": "1"}}}
    line = tap.align(plan, seat, {})[0]
    assert line["plan"] == "ORDER WORKING at IBKR" and line["level"] == "hard"
    assert "buy" not in tap.align(plan, {}, {})[0]["plan"].lower()


def test_q7c_a_paper_pick_leaves_a_holdings_words_alone():
    h = _held(symbol="QQB.US")
    own = tap.holding_steps(h, 1.0, True)
    base = {"holdings": [h], "steps": own, "picks": [], "pipeline": []}
    paper = tap.pick_step(pick(paper={"checks": "", "note": ""}), {}, True)
    want = tap.final_decisions(base)[0]
    got = tap.final_decisions(dict(base, steps=own + [paper], picks=[pick(paper={"checks": "", "note": ""})]))
    assert len(got) == 1 and got[0]["do"] == want["do"] and "PAPER" not in got[0]["do"] and got[0]["decision"] == want["decision"]


def test_q7d_a_working_purchase_leaves_a_holdings_words_alone_too():
    h = _held(symbol="QQB.US", action="TAKE PROFIT", qty=11, broker_qty=11, stop=49.0)
    p = pick(paper_placed=True, placed=[(50.2, 20.0)], placed_stop=[], ccy="USD")
    own, buy = tap.holding_steps(h, 1.0, True), tap.pick_step(p, {}, True)
    assert "working at IBKR" in buy["do"] and buy["source"] == "Daily_Plan"
    got = tap.final_decisions({"holdings": [h], "picks": [p], "pipeline": [], "steps": own + [buy]})
    assert len(got) == 1 and got[0]["do"] == " ".join(s["do"] for s in own) and "46" not in got[0]["do"] and "6 shares that remain" in got[0]["do"]


def test_q7e_a_day_order_of_a_closed_session_is_verified_and_not_called_working():
    from tests.test_today_action_plan import K
    plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    d = tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", ""), day_order=True), extra={
        "broker": {"used": True, "why": "", "us_closed": True, "open_orders": {"QQB.US": [(50.2, 20.0)]}, "day_buys": {"QQB.US": 20.0}}, "cash": 9e9})
    p = d["picks"][0]
    assert p["placed_stale"] and p["review_reason"] and not p.get("paper_placed") and not p.get("paper")
    assert d["cash_left"] == pytest.approx(9e9 - 20 * 50.2 * 3.75)                        # the reservation stays
    d["final"] = tap.final_decisions(d)
    row = tap.agreement(plan, {"read": True, "complete": True, "why": {"QQB.US": ""}}, tap.agree_blocks(d))[0]
    assert row["plan"] == "pick, not bought" and d["align"][0]["plan"].startswith("VERIFY")
    tile = tap.day_tiles(d, 0, [], [])[1]
    assert tile[1].startswith("0 of") and "working" not in tile[2] and "placed" not in tile[2]


@pytest.mark.parametrize("day,orders,want", [(24.0, [24.0], "stale"), (0.0, [24.0], "working"), (10.0, [10.0, 14.0], "stale"), (24.0, [24.0, 24.0], "stale"),
                                              (0.0, [16.0, 16.0], "excess"), (0.0, [24.0, 24.0], "excess"), (0.0, [40.0], "excess"), (0.0, [10.0], "working")])
def test_q7f_no_order_at_the_broker_is_changed_by_a_paper_size(day, orders, want):
    from tests.test_today_action_plan import K
    plan = {"picks": [pick(qty=24.0, ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    d = tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", ""), day_order=True, order_size=True), extra={
        "broker": {"used": True, "why": "", "us_closed": True, "open_orders": {"QQB.US": [(50.2, q) for q in orders]}, "day_buys": {"QQB.US": day}}, "cash": 9e9})
    p = d["picks"][0]
    d["final"] = tap.final_decisions(d)
    said = " ".join(s["do"] for s in d["steps"]) + " " + d["final"][0]["do"] + " " + d["final"][0]["order"] + " " + tap._pick_decision(p)[1]
    for word in ("Cancel the duplicate", "raise it", "reduce it", "Reduce the buy", "Keep one", "keep 24"):
        assert word not in said, word
    if orders == [10.0, 14.0]:                                            # 1.19.1: both parts are named
        assert "Orders for 24 shares were read at IBKR before the US close: 10 in day orders, 14 in other listed orders." in said
    elif want == "stale" and day == sum(orders):
        assert "A day order for" in said
    assert bool(p.get("placed_stale")) is (want == "stale") and bool(p.get("paper_placed")) is (want != "stale")
    assert ("asks for no change of an order" in said) is (want == "excess") and "order_excess" not in p
    assert d["cash_left"] == pytest.approx(9e9 - sum(orders) * 50.2 * 3.75) and d["final"][0]["decision"] == "WATCH"   # the whole reservation


def test_q8_the_public_log_names_nothing(capsys, monkeypatch):
    monkeypatch.setenv("TFB_TAP_LOG_DETAIL", "off")
    run_page(labels=ROW)
    out = capsys.readouterr().out
    assert "QQB" not in out and "48.50" not in out


@pytest.mark.parametrize("action,qty,dec,want", [("TAKE PROFIT", 30, "SELL", 15), ("TAKE PROFIT", 11, "SELL", 5), ("TAKE PROFIT", 1, "SELL", None),
                                                ("SELL", 30, "SELL", 30), ("HOLD", 30, "HOLD", 30), ("TAKE PROFIT", 30, "HOLD", 30)])
def test_q9_the_quantity_is_what_the_decision_touches(action, qty, dec, want):
    h = _held(action=action, qty=qty)
    assert tap.sale_quantity(h, dec) == want
    assert tap.sale_quantity(dict(h, sold_at_broker=True), dec) is None
    if (action, dec) == ("TAKE PROFIT", "SELL") and want:                         # the final row carries it
        assert tap.final_decisions({"holdings": [h]})[0]["qty"] == want


def test_q9b_a_half_sale_names_the_rest_and_one_share_is_checked_not_sold():
    assert "(5 shares)" in tap._holding_decision(_held(action="TAKE PROFIT", qty=11))[1] and "(6 shares)" in tap._holding_decision(_held(action="TAKE PROFIT", qty=11))[1]
    one = _held(action="TAKE PROFIT", qty=1, broker_qty=1)
    dec, words = tap._holding_decision(one)
    steps = tap.holding_steps(one, 1.0, True)
    assert dec == "HOLD" and words.startswith("Verify before any sale") and steps[0]["kind"] == "verify"
    assert tap._holding_control(one).startswith("VERIFY")
    for over, word in ((dict(broker_cover=0.0, broker_stop=None), "No stop order is working"), (dict(broker_cover=1.0, broker_stop=60.0), "stop")):
        h = dict(one, stop=80.0, last=90.0, at_broker=True, **over)
        got, calm = tap.holding_steps(h, 1.0, True), tap.holding_steps(dict(h, action="HOLD"), 1.0, True)
        assert calm and got[1:] == calm and word in got[1]["do"]            # a hold's own protection steps, word for word
    assert "Sell half" not in steps[0]["do"]


def test_q9e_section_b_reads_verify_for_one_share(monkeypatch):
    rows = {}
    for qty in (1, 11):
        h = dict({"name": "Invented"}, **_held(action="TAKE PROFIT", qty=qty, broker_qty=qty, last=90.0, stop=80.0))
        d = tap.build([h], {"picks": [], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}, {}, [],
                      {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, __import__("tests.test_today_action_plan", fromlist=["K"]).K, extra={"broker": {"used": True, "why": "", "at": "x"}, "cash": 0.0})
        d["final"] = tap.final_decisions(d)
        page = tap.page_layout(d, "2026-11-12 09:00", "Thu", __import__("tests.test_today_action_plan", fromlist=["K"]).K).rows
        rows[qty] = [r[5] for r in page if r and r[0] == h["symbol"] and r[2] == str(qty)]
    assert rows[1] == ["VERIFY"] and rows[11] == ["TAKE PROFIT"]


def test_q9d_an_old_exit_plan_keeps_no_half_sale_of_one_share():
    old = dict(action="TAKE PROFIT", review_reason="Exit_Plan is 9.0 h old; refresh it first", review_kind="age", last=90.0, stop=80.0)
    one, many = _held(qty=1, broker_qty=1, **old), _held(qty=11, broker_qty=11, **old)
    assert tap.kept_sale(many) and "Sell half (5 shares) and keep the stop on the 6 that remain" in tap._holding_decision(many)[1]
    assert not tap.kept_sale(one)
    said = tap._holding_decision(one)[1] + " ".join(s["do"] for s in tap.holding_steps(one, 1.0, True))
    assert tap._holding_decision(one)[0] == "HOLD" and "Verify" in said and "ell half" not in said


def _old_final():
    return [list(tap.FINAL_HEAD), ["QQB.US", "BUY", "Buy 20", 20, "48.50 - 50.50", 46, 3787, "why", "Daily Plan", "", "none", "2026-11-11 10:00", "1.18.1", "OK", "NOT PLACED"],
            ["QQB.US", "SELL", "Sell all 5 shares.", 5]]


def test_q9c_an_earlier_buy_does_not_outlive_an_empty_or_a_failed_run(monkeypatch):
    from tests.test_today_action_plan import Sheet
    new = tap.retired_buys(_old_final())
    assert new[1][1:7] == ["WATCH", tap.OLD_BUY, "", "", "", ""] and new[2] == _old_final()[2]
    assert tap.retired_buys(new) is None and tap.retired_buys([]) is None and tap.retired_buys([["x", "BUY"], ["y", "BUY"]]) is None
    # a run that cannot read its sources
    b = book([HDR]); b.tabs["Final_Decisions"] = Sheet(_old_final()); del b.tabs["Exit_Plan"]
    def broken(*a, **k):
        raise RuntimeError("no page")
    real = __import__("scripts.daily_plan", fromlist=["_read"])._read
    monkeypatch.setattr("scripts.daily_plan._read", lambda bk, tab, rng: real(bk, tab, rng) if tab == "Final_Decisions" else broken())
    assert tap.run_once(False, book=b, now=NOW, capture=capture()) != 0
    assert "BUY" not in [r[1] for r in b.tabs["Final_Decisions"].values if len(r) > 1]
    monkeypatch.setattr("scripts.daily_plan._read", real)
    # a run that decides on nothing
    b = book([HDR]); b.tabs["Final_Decisions"] = Sheet(_old_final())
    monkeypatch.setattr(tap, "final_decisions", lambda *a, **k: [])
    assert tap.run_once(False, book=b, now=NOW, capture=capture()) == 0
    left = [r for r in b.tabs["Final_Decisions"].values if any(c != "" for c in r)]
    assert left == [list(tap.FINAL_HEAD)]
    # a dry run writes nothing
    b = book([HDR]); b.tabs["Final_Decisions"] = Sheet(_old_final())
    assert tap.run_once(True, book=b, now=NOW, capture=capture()) == 0 and b.tabs["Final_Decisions"].values == _old_final()


def test_q10_version_pins_workflow_lane_and_symbols():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.19.0: [PAPER-MODE]" in doc and set(tap.DECISIONS) == {"SELL", "BUY", "HOLD", "WATCH", "DO NOT INVEST"}
    assert '("today_action_plan", "%s"' % tap.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    flow = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_OPERATING_MODE: ${{ vars.TFB_OPERATING_MODE || 'paper' }}" in flow and "PAPER_MODE" not in flow
    assert re.search(r"^PAPER_ONLY = True ", (ROOT / "scripts/today_action_plan.py").read_text(encoding="utf-8"), re.M)
    assert "tests/test_tap_v1190_paper_mode.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    me = (ROOT / "tests/test_tap_v1190_paper_mode.py").read_text(encoding="utf-8")
    assert set(re.findall(r"\b[A-Z]{2,5}\.(?:US|SR)\b", me)) == {"QQB.US"}
