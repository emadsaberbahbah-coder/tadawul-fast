#!/usr/bin/env python3
"""
tests/test_tap_v1180_agree.py - today_action_plan 1.18.0 [AGREE]
====================================================================================
Owner, 22 Dec 2026: every investment page should agree on buying the same stock, or a strong reason should explain
the difference; a three-day wait alone may be unsuitable.

    A1  each reason the two pages write is STRONG or WEAK as agreed; an unknown one is never weak
    A2  the main page's own "Why Not Selected" is read, and only from its ALL QUALIFIED table
    A3  the readings: agree, weak difference, strong reason, weak reasons only, not explained
    A4  the page shows the table; no decision, step, tile or other row moves; off is 1.17.2
    A5  the public log carries counts, never a name
    A6  version, header, pins, the workflow and the lane
    A7  1.20.2 [CALENDAR-WORDS]: a name that the earnings or the dividend calendar holds back is said to wait for the
        calendar, on the table and in its final decision

Every symbol is invented (ZQ...); the page runs on the shared fixtures of tests/test_today_action_plan.py.
"""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import EXIT, LEDGER, NOW, T10, Sheet, _env, aligned_book, ib_capture, ib_order, lrow, plan_capture  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
DAY = "2026-11-12"
BAND = "DO THE PAGES AGREE ON A NAME?"
# the two names of the shared ledger these tests need, read from it: the day's whole OPEN pick, and a pipeline name
PICKED = next(r[6] for r in LEDGER[1:] if r[0] == DAY and r[4] == "PICK" and r[24] == "OPEN" and r[14])
QUEUED = next(r[6] for r in LEDGER[1:] if r[0] == DAY and r[4] == "PIPELINE" and "next in line" in r[23])


# ----------------------------------------------------------------------------- A1
STRONG = [
    "earnings in 3 day(s)", "already held", "sold 4 day(s) ago (cool-down 10 days)", "no price on its source page",
    "currency HKD is not fundable (USD)", "priced in USD but not a US listing (ZQ.L)", "evidence rule not met",
    "ex-dividend in 7 day(s): 0.22 a share (1.1%); bought before it, 30% is withheld = 0.34% of the price - buy after "
    "the ex-date", "12-month forecast 34.8% is at the cap (34%+): no new money",
    "the record: US buy calls like it lost money over 1M (-1.6% on 234 calls)",
    "re-entry test: the chance of profit is not clearly higher - only 35% of buy calls like it rose (needs 55%)",
    "main page seat not sized yet: fast-track (sizing suspended)", "analyst target held 57h (limit 48h)",
    "sector cap (Financials already has 1)", "sector limit with holdings (Real Estate: 2 held + 0 picked; the limit is 2)",
    "score 70.9 is under the entry level 72 (a pick stays down to 67)", "cash: 1,500 SAR per pick is below 2,000",
    "cost: a share at 8.88 costs 0.52% of a ticket of any size in round-trip commission (limit 0.35%)",
    "US market is WEAK as of 2026-12-18: no new US buy until the market is calm", "Held target (analyst_lkg:49h) \u2014 no new money until the provider leg returns",
    "Portfolio: held vs exclude holdings (Include Portfolio Holdings = No) | [f1b-observe] plan3m 12.3% vs 3%/3M",
    "Unfunded \u2014 ticket at the per-seat cap 1,400 SAR below minimum ticket floor 2,000 SAR (research)",     # not "research"
    "Unfunded \u2014 one board lot (1,000 sh) exceeds the per-seat cap 9,000 SAR (research)",
    "Diversification: sector cap 2 reached (Financials)", "Diversification: market cap reached (US)",
    "group limit: Banks is 31.0% of the account (limit 30%)",
    "group cap: Banks would be 31.0% of the account with this buy (limit 30%)",
    "US market is STRESS as of 2026-12-18 (VIX 27.4): no new US buy until the market is calm",
    "US market is DRAWDOWN as of 2026-12-18: no new US buy until the market is calm",
    "US market is CRASH DAY as of 2026-12-18: no new US buy until the market is calm",
    "US market is 21% under its high and not rising: no new US buy until it turns up",
    "loss limit: the account is down 4.2%, read to 2026-12-18 - no new buy until it is back inside the limit", "cash: the kept picks hold their size; 900 SAR is left",
    "Held target (analyst_lkg:48.5h) \u2014 no new money", "Held target (age unknown) \u2014 no new money",
]
WEAK = [
    "stability: awaiting confirmation (0/3 days) \u2014 qualified on merit, seat withheld until confirmed",
    "awaiting confirmation: qualified on 0 of the last 2 market session(s)",
    "Held target (analyst_lkg:3h) \u2014 no new money until the provider leg returns",
    "Held target (analyst_lkg:48h) \u2014 no new money until the provider leg returns",
    "Held research seat \u2014 RESEARCH (NO ALLOCATION); stability: ACTIVE (day 13); no executable allocation today",
    "Held research seat \u2014 GRACE-HELD; stability: GRACE (1/3 missed); no executable allocation today",
    "ranked below the Max Selected cut", "next in line (upside order 4; engine rank 9)",
    "Held target (analyst_lkg:7.5h) \u2014 no new money until the provider leg returns",
]
UNKNOWN = [
    "a rule nobody has told this page about",
    "not selected \u2014 no seat was taken this run; see Status line",                    # not "the seats are full"
    "not selected \u2014 qualified, but absent from this run's ticket set (3 seat(s) taken); see Status line",
]


@pytest.mark.parametrize("why", STRONG)
def test_a1_strong(why):
    level, words = tap.reason_class(why)
    assert level == tap.STRONG and words and len(words) < 60


@pytest.mark.parametrize("why", WEAK)
def test_a1_weak(why):
    level, words = tap.reason_class(why)
    assert level == tap.WEAK and words


def test_a1_nothing_and_unknown():
    for none in ("", None, "\u2014 selected", "Selected"):
        assert tap.reason_class(none) == ("", "")
    for why in UNKNOWN:
        assert tap.reason_class(why) == (tap.UNCLASSED, why.lstrip()[:80])


def test_a1_the_age_limit_is_the_plans_own(monkeypatch):
    why = "Held target (analyst_lkg:7.5h) \u2014 no new money"
    assert tap.held_target_max_h() == 48 and tap.reason_class(why)[0] == tap.WEAK
    monkeypatch.setenv("TFB_PLAN_HELD_TARGET_MAX_H", "7")
    assert tap.reason_class(why) == (tap.STRONG, "the analyst target is too old")


def test_a1_every_reason_the_plan_can_write_is_known():
    """The daily plan's own waiting texts, read from its source: a new one must be classed here on purpose."""
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    src = src[src.index("def decide("):]
    src = src[:src.index("\ndef ")]
    ways = src[src.index("    def why_not("):]                        # the reasons of the size and sector step
    lit = r'"((?:[^"\\]|\\.){6,})"'
    raw = (re.findall(r'\breason = \(?' + lit, src) + re.findall(r'c\["waiting"\] = ' + lit, src)
           + re.findall(r"return " + lit, ways[:ways.index("\n\n")]))
    texts = [re.sub(r"%[-+.\d]*[a-z]", "7", t).replace("%%", "%") for t in raw
             if t != "awaiting "]                                      # its words follow: "confirmation: ..." is in WEAK
    assert len(texts) >= 10, texts
    unknown = [t for t in texts if tap.reason_class(t)[0] == tap.UNCLASSED]
    assert unknown == []


# ----------------------------------------------------------------------------- A2
def _t10(*rows):
    """The live page's shape: the decision table, a blank row, the ALL QUALIFIED table, then NEAR MISS."""
    head = ["Rank", "Symbol", "Name", "Market", "Sector", "Score", "Selected", "Why Not Selected"]
    return T10[:9] + [["ALL QUALIFIED \u2014 INVEST opportunity set (%d)" % len(rows)], head] + [
        [str(i), s, "x", "US", "Sec", "80", "No", w] for i, (s, w) in enumerate(rows, 1)] + [
        [], ["NEAR MISS \u2014 closest to qualifying (1)"], ["Symbol", "Failed Gate"], ["ZQMISS.US", "x"]]


def test_a2_the_main_pages_reasons():
    got = tap.read_qualified(_t10(("ZQA.US", WEAK[0]), ("ZQB.US", "Held  target\n(analyst_lkg:3h)")))
    assert got == {"read": True, "complete": True, "why": {"ZQA.US": WEAK[0], "ZQB.US": "Held target (analyst_lkg:3h)"}}
    for none in ([], T10):                                                      # no table, or one without the column
        assert tap.read_qualified(none) == {"read": False, "complete": False, "why": {}}
    assert tap.read_top10(_t10(("ZQA.US", WEAK[0])))["seats"] == tap.read_top10(T10)["seats"]


def test_a2_a_table_that_was_not_read_whole_says_so():
    rows = [("ZQ%02d.US" % i, WEAK[0]) for i in range(8)]
    full = _t10(*rows)
    assert tap.read_qualified(full)["complete"]
    cut = tap.read_qualified(full[:-6])                                         # the read stopped inside the table
    assert cut["read"] and not cut["complete"] and len(cut["why"]) == 6
    untitled = [list(r) for r in full]
    untitled[9] = ["ALL QUALIFIED"]                                             # no count in the title: a blank row ends it
    assert tap.read_qualified(untitled)["complete"] and not tap.read_qualified(untitled[:-6])["complete"]
    zero = _t10()
    assert tap.read_qualified(zero) == {"read": True, "complete": True, "why": {}}


# ----------------------------------------------------------------------------- A3
def _plan(*rows, day=DAY):
    return tap.read_plan([LEDGER[0]] + [lrow(day, *r[:4], **(r[4] if len(r) > 4 else {})) for r in rows],
                         dt.date(2026, 11, 12))


def _main(why, complete=True):
    return {"read": True, "complete": complete, "why": why}


def _buys(plan, bought):
    """What agree_blocks() gives: '' for a pick that is bought, else its status and reason."""
    return {p["symbol"]: "" if p["symbol"] in bought else "%s - %s" % (p["status"], p["reason"]) for p in plan["picks"]}


def _read(plan, why, bought=()):
    return {r["symbol"]: (r["plan"], r["main"], r["reading"], r["level"])
            for r in tap.agreement(plan, _main(why), _buys(plan, bought))}


def test_a3_the_readings():
    plan = _plan(("PICK", 1, "ZQA.US", "OPEN"), ("PICK", 2, "ZQB.US", "OPEN"), ("PICK", 3, "ZQC.US", "OPEN"),
                 ("PICK", 4, "ZQD.US", "WAIT", {"reason": "price 9.10 is above the entry zone"}),
                 ("PIPELINE", 5, "ZQE.US", "", {"wait": WEAK[1]}), ("PIPELINE", 6, "ZQF.US", "", {"wait": STRONG[8]}),
                 ("PIPELINE", 7, "ZQG.US", "", {"wait": "a new rule"}), ("PIPELINE", 8, "ZQH.US", "", {"wait": STRONG[0]}))
    why = {"ZQA.US": "", "ZQB.US": WEAK[0], "ZQC.US": STRONG[-1], "ZQE.US": WEAK[4], "ZQF.US": WEAK[0], "ZQG.US": WEAK[0]}
    assert _read(plan, why, ["ZQA.US", "ZQB.US", "ZQC.US"]) == {
        "ZQA.US": ("BUY", "qualified", "AGREE", "ok"),
        "ZQB.US": ("BUY", "qualified", "WEAK DIFFERENCE", "warn"),
        "ZQC.US": ("BUY", "qualified", "STRONG REASON", "bad"),                      # the main page holds it: look first
        "ZQD.US": ("pick, not bought", "not listed", "STRONG REASON", "bad"),        # its price is outside the zone
        "ZQE.US": ("held back", "qualified", "WEAK REASONS ONLY", "warn"),
        "ZQF.US": ("held back", "qualified", "STRONG REASON", "bad"),
        "ZQG.US": ("held back", "qualified", "NOT EXPLAINED", "bad")}                # unknown: never weak
    assert "ZQH.US" not in _read(plan, why)                                          # on one page only and not a pick
    rows = tap.agreement(plan, _main(why), _buys(plan, ["ZQA.US", "ZQB.US", "ZQC.US"]))
    assert [r["symbol"] for r in rows][:3] == ["ZQA.US", "ZQB.US", "ZQC.US"]         # what is bought comes first
    assert rows[1]["reasons"] == ["Top_10_Investments: it waits for days on the list"]
    f = next(r for r in rows if r["symbol"] == "ZQF.US")
    assert f["reasons"][0] == "this plan: the 12-month forecast is at the cap" and len(f["reasons"]) == 2     # strong first


def test_a3_a_pick_the_main_page_does_not_list_and_a_day_without_a_plan():
    plan = _plan(("PICK", 1, "ZQA.US", "OPEN"))
    assert _read(plan, {}, ["ZQA.US"]) == {"ZQA.US": ("BUY", "not listed", "ONE PAGE ONLY", "bad")}       # no agreement
    assert tap.agreement(plan, _main({}), _buys(plan, ["ZQA.US"]))[0]["reasons"] == ["Top_10_Investments: it is not among its qualified names"]
    seat = tap.agreement(plan, _main({}), _buys(plan, ["ZQA.US"]), ["ZQA.US"])[0]
    assert (seat["main"], seat["reading"]) == ("seat, not qualified", "ONE PAGE ONLY") and "keeps a seat" in seat["reasons"][0]
    back = _plan(("PICK", 901, "ZQR.US", "OPEN", {"labels": "SECOND SOURCE - the rebound list of 2026-11-12, place 3: 30.5% "
                  "under its 52-week high; the engine's own call on it is HOLD; next earnings 2027-01-27. 50% of the usual"}))
    for main in ({}, {"ZQR.US": ""}):                                                # on the main page's table or not
        row = tap.agreement(back, _main(main), _buys(back, ["ZQR.US"]))[0]
        assert row["reading"] == "ONE PAGE ONLY"
        assert row["reasons"][-1] == "it comes from the rebound list; the engine's own call is HOLD"
    assert tap.agreement(plan, _main({"ZQA.US": ""}), _buys(plan, ["ZQA.US"]))[0]["reasons"] == ["the main page qualifies it too"]
    assert _read(plan, {"ZQA.US": ""}, []) == {"ZQA.US": ("pick, not bought", "qualified", "STRONG REASON", "bad")}
    assert tap.agreement(_plan(("PICK", 1, "ZQA.US", "OPEN"), day="2026-11-11"), _main({"ZQA.US": ""}), {}) == []


def test_a3_a_main_page_that_was_not_read_whole_is_not_a_disagreement():
    plan = _plan(("PICK", 1, "ZQA.US", "OPEN"), ("PICK", 2, "ZQB.US", "OPEN"))
    rows = {r["symbol"]: r for r in tap.agreement(plan, _main({"ZQB.US": ""}, complete=False), _buys(plan, ["ZQA.US", "ZQB.US"]))}
    assert (rows["ZQA.US"]["main"], rows["ZQA.US"]["reading"]) == ("not read", "MAIN PAGE NOT READ")
    assert rows["ZQB.US"]["reading"] == "AGREE"                                      # what was read still counts


def test_a3_an_executed_pick_keeps_its_status():
    plan = _plan(("PICK", 1, "ZQA.US", "EXECUTED", {"reason": "bought 2026-11-12"}))
    row = tap.agreement(plan, _main({"ZQA.US": "already held"}), _buys(plan, []))[0]
    assert (row["plan"], row["reading"], row["level"]) == ("EXECUTED", "EXECUTED", "ok")
    assert row["reasons"][0] == "this plan: bought 2026-11-12"


def test_a3_only_a_whole_funded_verified_ticket_is_a_buy():
    good = _plan(("PICK", 1, "ZQA.US", "OPEN"))["picks"][0]
    read = lambda p=good, **d: tap.agree_blocks({"picks": [p], "cash": 1.0, **d})["ZQA.US"]                 # noqa: E731
    assert read() == ""
    for bad, words in (({"qty": -2}, "share count"), ({"stop": None}, "stop"), ({"unfunded": (9.0, 1.0)}, "no cash is left"),
                       ({"review_reason": "x y"}, "x y"), ({"status": "WAIT", "reason": "above the zone"}, "WAIT - above the zone")):
        assert words in read(dict(good, **bad)), bad
    # cash that was not read, or not checked, is a reason and never a pass (review of 94f96607)
    assert read(cash=None) == "the cash for it is not verified: the cash at the broker was not read"
    assert read(funding_reason="a working buy reservation has no limit price").endswith("has no limit price")
    final = lambda **r: [{"symbol": "ZQA.US", **r}]                                                         # noqa: E731
    assert read(final=final(decision="BUY")) == "" and read(final=final(decision="WATCH")) == "the final decision is WATCH"
    assert read(final=[{"symbol": "ZQB.US", "decision": "BUY"}]) == "it has no final decision"
    # a ledger row without a currency and an allocation has no cost to check (review of def75d6e)
    assert read(dict(good, ccy="", alloc=None)) == "the cost of its ticket is not known"
    # a holding is named as one, not by its plan status, with the final decisions on or off
    for action in ("SELL HALF", "RAISE STOP", "HOLD"):
        assert read(holdings=[{"symbol": "ZQA.US", "action": action}]) == (
            "already in the portfolio: the Exit Plan says %s" % action)
    assert read(final=final(decision="HOLD", rule="Exit Plan", held=True)) == (
        "already in the portfolio: the final decision is HOLD (Exit Plan)")


# ----------------------------------------------------------------------------- A4
def _page(t10, capture=True):
    """The page as a run writes it; without a broker capture every buy must first be verified."""
    book = aligned_book(Top_10_Investments=Sheet(t10))
    assert tap.run_once(False, book=book, now=NOW, capture=plan_capture() if capture else None) == 0
    return book, book.tabs["Today_Action_Plan"].values


def _cut(values):
    """(the rows of the new table, every other row)."""
    a = next(i for i, r in enumerate(values) if str(r[0]).startswith(BAND))
    b = next(i for i, r in enumerate(values) if str(r[0]).startswith("PAGE ALIGNMENT"))
    return values[a:b], values[:a - 1] + values[b - 1:]


def test_a4_the_page_shows_it_and_nothing_else_moves(monkeypatch):
    t10 = _t10((PICKED, WEAK[0]), (QUEUED, STRONG[8]))
    book, on = _page(t10)
    table, rest = _cut(on)
    names = {r[0]: r for r in table}
    assert names[PICKED][1:3] == ["BUY", "qualified"] and names[PICKED][4] == "WEAK DIFFERENCE"
    assert names[PICKED][6] == "Top_10_Investments: it waits for days on the list"
    assert names[QUEUED][4] in ("STRONG REASON", "NOT EXPLAINED") and "a weak one" in str(table).lower()
    monkeypatch.setenv("TFB_TAP_AGREE", "off")
    book_off, off = _page(t10)
    assert not [r for r in off if str(r[0]).startswith(BAND)]
    assert rest == off                                                                         # row for row 1.17.2
    fin = lambda b: b.tabs["Final_Decisions"].values if "Final_Decisions" in b.tabs else None  # noqa: E731
    assert fin(book) == fin(book_off)
    for v, want in (("on", True), ("", True), ("OFF", False), ("0", False), ("no", False), ("false", False)):
        monkeypatch.setenv("TFB_TAP_AGREE", v)
        assert tap.agree_on() is want, v


def _ledger(**change):
    """The shared ledger with the day's whole pick changed."""
    return [lrow(DAY, "PICK", 2, PICKED, "OPEN", **change) if r[0] == DAY and r[6] == PICKED else list(r) for r in LEDGER]


def _row_and_final(ledger, capture):
    """(the pick's row in the table, its final decision) of one run with the final decisions on."""
    book = aligned_book(Top_10_Investments=Sheet(_t10((PICKED, ""))), _Daily_Plan=Sheet(ledger), Final_Decisions=Sheet([["old"]]))
    assert tap.run_once(False, book=book, now=NOW, capture=capture) == 0
    table, _ = _cut(book.tabs["Today_Action_Plan"].values)
    final = {r[0]: r[1] for r in book.tabs["Final_Decisions"].values}
    return next(r for r in table if r[0] == PICKED), final[PICKED]


def test_a4_the_table_never_contradicts_the_final_decision(monkeypatch):
    """Review of 1ce79d1e: a broken ticket with an order already working read BUY / AGREE while the final decision
    said WATCH, and a working order without the cash read AGREE too."""
    monkeypatch.setenv("TFB_TAP_FINAL", "on")
    order = [ib_order("Buy 24 " + PICKED.split(".")[0], "LIMIT", "BUY", "Limit 87.90, GTC", 24, limit=87.9)]
    row, final = _row_and_final(_ledger(), ib_capture(orders=order))
    assert (final, row[1], row[4]) == ("BUY", "BUY", "AGREE")                                   # a whole one, for contrast
    row, final = _row_and_final(_ledger(qty=-2), ib_capture(orders=order))
    assert final == "WATCH" and (row[1], row[4]) == ("pick, not bought", "STRONG REASON") and "not valid" in row[6]
    row, final = _row_and_final(_ledger(), ib_capture(orders=order, cash=10.0))
    assert row[1] == "pick, not bought" and row[4] == "STRONG REASON" and "cash" in row[6]
    # an unrelated market order makes the cash impossible to check: that is not enough cash (review of 94f96607)
    other = ib_order("Buy 5 ZQZ", "MARKET", "BUY", "Market, DAY", 5)
    row, _final = _row_and_final(_ledger(), ib_capture(orders=order + [other], cash=10.0))
    assert row[1] == "pick, not bought" and row[4] == "STRONG REASON" and "not verified" in row[6]


@pytest.mark.parametrize("final", ["on", "off"])
def test_a4_a_holding_is_never_an_agreement_to_buy(monkeypatch, final):
    """Review of def75d6e: with TFB_TAP_FINAL=off a pick that the Exit Plan already holds, with a half to sell or a
    stop to raise, read BUY / AGREE."""
    monkeypatch.setenv("TFB_TAP_FINAL", final)
    held = {r[0]: r[13] for r in EXIT if len(r) > 13 and r[0].endswith(".US")}
    acts = {a: s for s, a in held.items() if a not in ("HOLD", "NO RULE")}
    assert acts                                                                  # the shared page has such holdings
    for action, sym in acts.items():
        ledger = LEDGER + [lrow(DAY, "PICK", 5, sym, "OPEN")]
        book = aligned_book(Top_10_Investments=Sheet(_t10((sym, ""))), _Daily_Plan=Sheet(ledger))
        assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
        row = next(r for r in _cut(book.tabs["Today_Action_Plan"].values)[0] if r[0] == sym)
        assert (row[1], row[4]) == ("pick, not bought", "STRONG REASON"), action
        assert row[6].startswith("this plan: already in the portfolio: the "), action


def test_a4_a_main_page_that_was_not_read_is_said_when_the_plan_has_no_pick():
    ledger = [LEDGER[0], lrow(DAY, "PIPELINE", 9, "ZQA.US", "", wait=WEAK[1])]
    for t10, words in ((T10, "MAIN PAGE NOT READ"), (_t10(("ZQB.US", "")), "shares no name with the main page")):
        book = aligned_book(Top_10_Investments=Sheet(t10), _Daily_Plan=Sheet(ledger))
        assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
        assert words in str(_cut(book.tabs["Today_Action_Plan"].values)[0])


class RangedSheet(Sheet):
    """The shared fake returns every row whatever range is asked for; the live API stops at the range's last row."""

    def get(self, rng):
        last = re.search(r":[A-Z]+(\d+)$", rng)
        return super().get(rng)[:int(last.group(1)) if last else None]


def test_a4_a_name_under_row_60_of_the_main_page_is_read(monkeypatch):
    many = [("ZQ%02d.US" % i, WEAK[0]) for i in range(60)] + [(PICKED, "")]
    page = _t10(*many)
    assert max(i for i, r in enumerate(page, 1) if len(r) > 1 and r[1] == PICKED) > 60      # its row in ALL QUALIFIED
    assert len(RangedSheet(page).get("A1:AE60")) == 60 and len(RangedSheet(page).get("A1:AE120")) == len(page)

    def row():
        book = aligned_book(Top_10_Investments=RangedSheet(page))
        assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
        return next(r for r in _cut(book.tabs["Today_Action_Plan"].values)[0] if r[0] == PICKED)
    assert (row()[2], row()[4]) == ("qualified", "AGREE")
    # and a page cut short by its range says so instead of reporting a disagreement
    monkeypatch.setattr(RangedSheet, "get", lambda self, rng: Sheet.get(self, rng)[:60])
    assert (row()[2], row()[4]) == ("not read", "MAIN PAGE NOT READ")

def test_a4_a_long_list_is_cut_and_says_so():
    many = [("ZQ%02d.US" % i, WEAK[0]) for i in range(tap.AGREE_MAX + 3)]
    ledger = LEDGER + [lrow(DAY, "PIPELINE", 20 + i, s, "", wait=WEAK[1]) for i, (s, _w) in enumerate(many)]
    book = aligned_book(Top_10_Investments=Sheet(_t10(*many)), _Daily_Plan=Sheet(ledger))
    assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
    table, _ = _cut(book.tabs["Today_Action_Plan"].values)
    shown = [r for r in table if r[4] and r[0] != "Symbol"]
    total = len(many) + 3                                                                      # and the three picks of the day
    assert len(shown) == tap.AGREE_MAX and any("%d more name(s) are not shown." % (total - tap.AGREE_MAX) in str(r) for r in table)


# ----------------------------------------------------------------------------- A5
def test_a4_a_pick_that_must_be_verified_is_not_an_agreement():
    table, _ = _cut(_page(_t10((PICKED, WEAK[0])), capture=False)[1])
    row = next(r for r in table if r[0] == PICKED)
    assert (row[1], row[4]) == ("pick, not bought", "STRONG REASON")
    assert row[6].startswith("this plan: broker cash and orders are unverified")


def test_a5_the_log_carries_counts_only(capsys):
    _page(_t10((PICKED, WEAK[0]), (QUEUED, STRONG[8])))
    line = [x for x in capsys.readouterr().out.splitlines() if "] agree: " in x]
    assert len(line) == 1 and "WEAK DIFFERENCE 1" in line[0] and ".US" not in line[0]


# ----------------------------------------------------------------------------- A6
def test_a6_version_header_pins_workflow_and_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "v1.18.0 (2026-12-22)" in doc and "1.18.0: [AGREE]" in doc
    assert "v1.17.2 (2026-12-18)" in doc and "TFB_TAP_AGREE (on | off; 1.18.0)" in doc
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    flow = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_AGREE: ${{ vars.TFB_TAP_AGREE || 'on' }}" in flow
    limit = "TFB_PLAN_HELD_TARGET_MAX_H: ${{ vars.TFB_PLAN_HELD_TARGET_MAX_H || '48' }}"
    assert limit in flow and limit in (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1172_skill_unproven.py \\\n"
            "            tests/test_tap_v1180_agree.py \\\n") in ci


# ----------------------------------------------------------------------------- A7
REPORT, DIVIDEND = "not ready: its next report is not known - ", "not ready: its next dividend is not known - "
# what follows the reason is the calendar's own sentence: each of these holds words that another pattern looks for
SAID = [
    "the calendar has no row for it", "the run that made the calendar left no record",
    "the calendar's date for it (2027-02-11) clears nothing: its note does not say when it was seen",
    "the provider's last answer for it is 9 day(s) old: earnings in 3 day(s)", "its row names an ex-dividend date and no report",
    "its row is a held research seat's", "the answer is weak", "sector cap", "its price was not read: no price on its page",
    "the score is under the entry level", "it is already held by the last answer", "Unfunded",
]
NO_LEVEL = [
    "not ready: no 12-month forecast and no analyst target above the price",
    "not ready: no valid score on the main page - the entry level 72 cannot be read on it (a pick stays down to 67)",
    "score 70.9 is under the entry level 72 (a pick stays down to 67)",
]


@pytest.mark.parametrize("said", SAID)
def test_a7_a_calendar_reason_is_said_in_the_calendars_words(said):
    assert tap.reason_class(REPORT + said) == (tap.STRONG, "the date of its next report is not confirmed")
    assert tap.reason_class(DIVIDEND + said) == (tap.STRONG, "its next dividend is not confirmed")


@pytest.mark.parametrize("why", NO_LEVEL)
def test_a7_a_missing_score_or_target_keeps_its_own_words(why):
    assert tap.reason_class(why) == (tap.STRONG, "the score or the target is missing or too low")


def test_a7_the_plans_own_not_ready_texts_are_told_apart():
    """Read from the plan's source: a "not ready" text that says neither what the calendar lacks nor what the main page
    lacks is a new kind and needs its own words here."""
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    kinds = {}
    for t in set(re.findall(r'"(not ready: [^"]{6,})"', src)):
        kinds.setdefault(tap.reason_class(re.sub(r"%[-+.\d]*[a-z]", "7", t))[1], set()).add(t)
    assert REPORT + "%s" in kinds["the date of its next report is not confirmed"]
    for words, texts in kinds.items():
        for t in texts:
            assert ("its next report" in t) == ("next report" in words) and ("its next dividend" in t) == ("next dividend" in words), t
            assert (("forecast" in t or "score" in t) == ("score or the target" in words)), t


def test_a7_the_table_and_the_final_decision_say_it(monkeypatch):
    """Both pages qualify the name; the plan waits for the calendar. On 25 Dec 2026 the table said that its score or its
    target was missing or too low, and its final decision "waiting for not ready: ..."."""
    monkeypatch.setenv("TFB_TAP_FINAL", "on")
    why = REPORT + "the run that made the calendar left no record."
    ledger = [LEDGER[0], lrow(DAY, "PIPELINE", 4, "ZQA.US", "", wait=why), lrow(DAY, "PIPELINE", 5, "ZQB.US", "", wait=NO_LEVEL[0]),
              lrow(DAY, "PIPELINE", 6, "ZQC.US", "", wait="already held"), lrow(DAY, "PIPELINE", 7, "ZQD.US", "", wait="")]
    book = aligned_book(Top_10_Investments=Sheet(_t10(("ZQA.US", WEAK[0]), ("ZQB.US", ""), ("ZQC.US", ""), ("ZQD.US", ""))),
                        _Daily_Plan=Sheet(ledger), Final_Decisions=Sheet([["old"]]))
    assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
    table = {r[0]: r for r in _cut(book.tabs["Today_Action_Plan"].values)[0]}
    assert table["ZQA.US"][4] == "STRONG REASON"
    assert table["ZQA.US"][6] == ("this plan: the date of its next report is not confirmed \u00b7 "
                                  "Top_10_Investments: it waits for days on the list")
    assert table["ZQB.US"][6] == "this plan: the score or the target is missing or too low"
    values = book.tabs["Final_Decisions"].values
    head = next(r for r in values if r and r[0] == "Symbol")
    final = {r[0]: dict(zip(head, r)) for r in values}
    want = {"ZQA.US": "Not today's pick: " + why, "ZQB.US": "Not today's pick: " + NO_LEVEL[0] + ".",
            "ZQC.US": "Not today's pick: already held.", "ZQD.US": "Not today's pick: waiting for the plan."}
    assert {k: (final[k]["Decision"], final[k]["Do today"]) for k in want} == {k: ("WATCH", v) for k, v in want.items()}


def test_a7_only_the_words_differ_from_the_version_before(monkeypatch):
    """The same book under 1.20.1's words: every cell but the reason of the calendar name, its two sentences and the
    page's version is equal."""
    monkeypatch.setenv("TFB_TAP_FINAL", "on")
    ledger = LEDGER + [lrow(DAY, "PIPELINE", 11, "ZQA.US", "", wait=REPORT + SAID[0])]

    def pages():
        book = aligned_book(Top_10_Investments=Sheet(_t10((PICKED, WEAK[0]), ("ZQA.US", ""))), _Daily_Plan=Sheet(ledger),
                            Final_Decisions=Sheet([["old"]]))
        assert tap.run_once(False, book=book, now=NOW, capture=plan_capture()) == 0
        return {n: [list(r) for r in book.tabs[n].values] for n in ("Today_Action_Plan", "Final_Decisions")}
    now = pages()
    monkeypatch.setattr(tap, "_REASONS", tuple(r for r in tap._REASONS if not r[0].startswith("^not ready: its next")))
    old = pages()
    moved = [(n, a, b) for n in now for a, b in zip(now[n], old[n]) if a != b]
    assert {n: len(now[n]) for n in now} == {n: len(old[n]) for n in old}
    assert [(n, a[0]) for n, a, _b in moved] == [("Today_Action_Plan", "ZQA.US")]
    assert "the score or the target is missing or too low" in str(moved[0][2]) and "not confirmed" in str(moved[0][1])


def test_a7_version_and_header():
    assert "v1.20.2 (2026-12-25)" in (tap.__doc__ or "") and "1.20.2: [CALENDAR-WORDS]" in (tap.__doc__ or "")
