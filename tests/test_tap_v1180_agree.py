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

Every symbol is invented (ZQ...); the page runs on the shared fixtures of tests/test_today_action_plan.py.
"""
from __future__ import annotations

import datetime as dt
import re
from pathlib import Path

import pytest

from scripts import today_action_plan as tap
from tests.test_today_action_plan import LEDGER, NOW, T10, Sheet, _env, aligned_book, lrow, plan_capture  # noqa: F401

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
    "US market is weak: no new buy", "Held target (analyst_lkg:49h) \u2014 no new money until the provider leg returns",
    "Portfolio: held vs exclude holdings (Include Portfolio Holdings = No) | [f1b-observe] plan3m 12.3% vs 3%/3M",
]
WEAK = [
    "stability: awaiting confirmation (0/3 days) \u2014 qualified on merit, seat withheld until confirmed",
    "awaiting confirmation: qualified on 0 of the last 2 market session(s)",
    "Held target (analyst_lkg:3h) \u2014 no new money until the provider leg returns",
    "Held target (analyst_lkg:48h) \u2014 no new money until the provider leg returns",
    "Held research seat \u2014 RESEARCH (NO ALLOCATION); stability: ACTIVE (day 13); no executable allocation today",
    "Held research seat \u2014 GRACE-HELD; stability: GRACE (1/3 missed); no executable allocation today",
    "not selected \u2014 ranked below the Max Selected cut",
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
    assert tap.reason_class("a rule nobody has told this page about") == (tap.UNCLASSED, "a rule nobody has told this page about")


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
    why = tap.read_qualified_why(_t10(("ZQA.US", WEAK[0]), ("ZQB.US", "Held  target\n(analyst_lkg:3h)")))
    assert why == {"ZQA.US": WEAK[0], "ZQB.US": "Held target (analyst_lkg:3h)"}
    assert tap.read_qualified_why([]) == {} and tap.read_qualified_why(T10) == {}          # an older table without the column
    assert tap.read_top10(_t10(("ZQA.US", WEAK[0])))["seats"] == tap.read_top10(T10)["seats"]


# ----------------------------------------------------------------------------- A3
def _plan(*rows, day=DAY):
    return tap.read_plan([LEDGER[0]] + [lrow(day, *r[:4], **(r[4] if len(r) > 4 else {})) for r in rows],
                         dt.date(2026, 11, 12))


def _read(plan, why, bought=()):
    return {r["symbol"]: (r["plan"], r["main"], r["reading"], r["level"]) for r in tap.agreement(plan, why, bought)}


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
    rows = tap.agreement(plan, why, ["ZQA.US", "ZQB.US", "ZQC.US"])
    assert [r["symbol"] for r in rows][:3] == ["ZQA.US", "ZQB.US", "ZQC.US"]         # what is bought comes first
    assert rows[1]["reasons"] == ["Top_10_Investments: it waits for days on the list"]
    f = next(r for r in rows if r["symbol"] == "ZQF.US")
    assert f["reasons"][0] == "this plan: the 12-month forecast is at the cap" and len(f["reasons"]) == 2     # strong first


def test_a3_a_pick_the_main_page_does_not_list_and_a_day_without_a_plan():
    plan = _plan(("PICK", 1, "ZQA.US", "OPEN"))
    assert _read(plan, {}, ["ZQA.US"]) == {"ZQA.US": ("BUY", "not listed", "ONE PAGE ONLY", "bad")}       # no agreement
    assert tap.agreement(plan, {}, ["ZQA.US"])[0]["reasons"] == ["Top_10_Investments: it is not among its qualified names"]
    seat = tap.agreement(plan, {}, ["ZQA.US"], ["ZQA.US"])[0]
    assert (seat["main"], seat["reading"]) == ("seat, not qualified", "ONE PAGE ONLY") and "keeps a seat" in seat["reasons"][0]
    back = _plan(("PICK", 901, "ZQR.US", "OPEN", {"labels": "SECOND SOURCE - the rebound list of 2026-11-12, place 3: 30.5% "
                  "under its 52-week high; the engine's own call on it is HOLD; next earnings 2027-01-27. 50% of the usual"}))
    row = tap.agreement(back, {}, ["ZQR.US"])[0]
    assert row["reading"] == "ONE PAGE ONLY"
    assert row["reasons"][1] == "it comes from the rebound list; the engine's own call is HOLD"
    assert tap.agreement(plan, {"ZQA.US": ""}, ["ZQA.US"])[0]["reasons"] == ["the main page qualifies it too"]
    assert _read(plan, {"ZQA.US": ""}, []) == {"ZQA.US": ("pick, not bought", "qualified", "STRONG REASON", "bad")}
    assert tap.agreement(_plan(("PICK", 1, "ZQA.US", "OPEN"), day="2026-11-11"), {"ZQA.US": ""}, []) == []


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
    assert tap.__version__ == "1.18.0" and "v1.18.0 (2026-12-22)" in doc and "1.18.0: [AGREE]" in doc
    assert "v1.17.2 (2026-12-18)" in doc and "TFB_TAP_AGREE (on | off; 1.18.0)" in doc
    assert '("today_action_plan", "1.18.0", "today action plan")' in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    flow = (ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8")
    assert "TFB_TAP_AGREE: ${{ vars.TFB_TAP_AGREE || 'on' }}" in flow
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1172_skill_unproven.py \\\n"
            "            tests/test_tap_v1180_agree.py \\\n") in ci
