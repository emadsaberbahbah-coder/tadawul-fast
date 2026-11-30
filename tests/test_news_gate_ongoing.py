"""news_macro_gate 1.14.0 [ONGOING]: a Gulf situation already in the news on 5 of the last 7 days raises CAUTION, not
NO_NEW_ENTRY, unless it surges; observe keeps the verdict and says what the rule would read; off is 1.13.2.

O1  situation_history reads the gate's own log: the 7 Riyadh days before today, the day's largest independent count,
    every 'macro ...:' driver form (plain, unconfirmed, few sources, ongoing, surge); today and older days are left out
O2  ongoing_reading: ongoing, surge (both 1.5 x and +5 over the median), new (fewer than 5 days), no history
O3  evaluate on: an ongoing situation is CAUTION with the reason; a surge stays NO_NEW_ENTRY; a new one too
O4  evaluate observe: NO_NEW_ENTRY kept, an '[observe] ongoing rule' line added; off and no history: 1.13.2 drivers
O5  the market rules are untouched: S&P -3% is NO_NEW_ENTRY whatever the history
O6  main(): the log is read once and the run-log line counts the ongoing situations; off reads nothing
"""
from __future__ import annotations

import datetime as dt
from typing import Any, Dict, List

from scripts import news_macro_gate as ng
from tests.test_news_macro_gate import QUIET, _clusters, armed, gdelt_articles  # noqa: F401 (armed is a fixture)

UTC = dt.timezone.utc


def _iran_items():
    return ng.parse_gdelt(gdelt_articles([
        ("https://www.reuters.com/f1", "Iran launches missile strikes as diplomatic efforts fail", "20261030T100000Z", "reuters.com"),
        ("https://apnews.com/f2", "Iran fires missiles at Gulf targets as diplomatic efforts fail", "20261030T101000Z", "apnews.com"),
        ("https://www.bbc.com/f3", "Iran missile strikes follow failed diplomatic efforts", "20261030T102000Z", "bbc.com"),
    ]), "MACRO", "geo")


def _log(days: List[int], key: str = "war_escalation/iran", n: int = 3, indep: int = None) -> List[List[Any]]:
    """_News_Gate rows: one run on each given number of days before QUIET (30 Oct)."""
    rows = []
    for d in days:
        day = (QUIET - dt.timedelta(days=d)).astimezone(ng.RIYADH).strftime("%Y-%m-%d")
        src = f"{n} sources" + (f" ({indep} independent)" if indep is not None else "")
        rows.append([day + " 09:00:00", "1", "NO_NEW_ENTRY", f"macro: {key} grade 1, {src}: headline | scheduled: x"])
    return rows


def test_o1_situation_history_reads_seven_days_before_today():
    rows = _log([1, 2, 3], n=30, indep=26) + _log([4], n=5) + _log([0, 8], n=99)
    rows += [["2026-10-25 10:00:00", "2", "CAUTION", "macro (unconfirmed): war_escalation/hormuz grade 3, 1 sources: h"],
             ["2026-10-26 10:00:00", "3", "CAUTION", "macro (ongoing 5 of 7 days, about 9 independent a day): war_escalation/hormuz grade 1, 12 sources (10 independent): h"],
             ["2026-10-27 11:00:00", "4", "NO_NEW_ENTRY", "macro (surge: 40 vs about 9 a day): war_escalation/hormuz grade 1, 44 sources (40 independent): h"],
             ["2026-10-27 15:00:00", "5", "CAUTION", "macro (few sources): war_escalation/hormuz grade 2, 2 sources: h"],
             ["bad date", "6", "GO", "macro: war_escalation/houthi grade 1, 9 sources: h"], ["2026-10-28"], []]
    h = ng.situation_history(rows, QUIET)
    assert h["war_escalation/iran"] == {"days": 4, "counts": [5, 26, 26, 26]}
    assert h["war_escalation/hormuz"] == {"days": 3, "counts": [1, 10, 40]}
    assert "war_escalation/houthi" not in h
    assert ng.situation_history([], QUIET) == {}


def test_o2_ongoing_reading():
    hist = {"war_escalation/iran": {"days": 6, "counts": [20, 22, 24, 24, 26, 30]}}
    assert ng.ongoing_reading("war_escalation/iran", 26, hist) == ("ongoing", "ongoing 6 of 7 days, about 24 independent a day")
    assert ng.ongoing_reading("war_escalation/iran", 36, hist) == ("surge", "surge: 36 vs about 24 a day")
    assert ng.ongoing_reading("war_escalation/iran", 35, hist)[0] == "ongoing"          # 1.5 x not reached
    small = {"k": {"days": 5, "counts": [2, 2, 3, 3, 3]}}
    assert ng.ongoing_reading("k", 6, small)[0] == "ongoing"                             # 2 x but not +5
    assert ng.ongoing_reading("k", 8, small)[0] == "surge"
    assert ng.ongoing_reading("war_escalation/iran", 26, {"war_escalation/iran": {"days": 4, "counts": [9] * 4}}) is None
    assert ng.ongoing_reading("war_escalation/hormuz", 26, hist) is None
    assert ng.ongoing_reading("war_escalation/iran", 26, None) is None


def test_o3_on_ongoing_is_caution_surge_and_new_stay_no_new_entry():
    cl = _clusters(_iran_items(), QUIET)
    hist = ng.situation_history(_log([1, 2, 3, 4, 5]), QUIET)
    g = ng.evaluate(cl, [], {}, QUIET, history=hist, ongoing="on")
    assert g["verdict"] == "CAUTION"
    assert g["drivers"][0].startswith("macro (ongoing 5 of 7 days, about 3 independent a day): war_escalation/iran grade 1, 3 sources")
    surge = ng.situation_history(_log([1, 2, 3, 4, 5], n=1), QUIET)                  # about 1 a day; today 3 is not +5
    assert ng.evaluate(cl, [], {}, QUIET, history=surge, ongoing="on")["verdict"] == "CAUTION"
    new = ng.situation_history(_log([1, 2, 3, 4]), QUIET)                              # 4 days: not ongoing
    g = ng.evaluate(cl, [], {}, QUIET, history=new, ongoing="on")
    assert g["verdict"] == "NO_NEW_ENTRY" and g["drivers"][0].startswith("macro: war_escalation/iran grade 1, 3 sources")


def test_o3b_a_surge_keeps_no_new_entry():
    words = ["Tehran", "overnight", "Thursday", "officials say", "witnesses report", "state media", "second wave",
             "new salvo", "fresh barrage", "pre-dawn", "late night", "again"]
    many = gdelt_articles([(f"https://www.site{i}.com/a{i}", f"Iran launches missile strikes {w} as diplomatic efforts fail",
                            "20261030T1%02d000Z" % i, f"site{i}.com") for i, w in enumerate(words)]
                          + [("https://www.reuters.com/w", "Iran fires missiles at Gulf targets", "20261030T100500Z", "reuters.com")])
    cl = _clusters(ng.parse_gdelt(many, "MACRO", "geo"), QUIET)
    hist = {"war_escalation/iran": {"days": 7, "counts": [3, 3, 4, 4, 4, 5, 5]}}
    g = ng.evaluate(cl, [], {}, QUIET, history=hist, ongoing="on")
    assert g["verdict"] == "NO_NEW_ENTRY", g["drivers"]
    assert g["drivers"][0].startswith("macro (surge: ") and " vs about 4 a day): war_escalation/iran grade 1" in g["drivers"][0]


def test_o4_observe_keeps_the_verdict_off_and_no_history_are_1132():
    cl = _clusters(_iran_items(), QUIET)
    hist = ng.situation_history(_log([1, 2, 3, 4, 5, 6, 7]), QUIET)
    base = ng.evaluate(cl, [], {}, QUIET)
    assert base["verdict"] == "NO_NEW_ENTRY"
    g = ng.evaluate(cl, [], {}, QUIET, history=hist, ongoing="observe")
    assert g["verdict"] == "NO_NEW_ENTRY"
    assert g["drivers"][0] == base["drivers"][0]
    assert "[observe] ongoing rule: CAUTION (ongoing 7 of 7 days, about 3 independent a day): war_escalation/iran" in g["drivers"]
    assert ng.evaluate(cl, [], {}, QUIET, history=hist, ongoing="off") == base
    assert ng.evaluate(cl, [], {}, QUIET, history={}, ongoing="on") == base


def test_o5_market_rules_untouched():
    cl = _clusters(_iran_items(), QUIET)
    hist = ng.situation_history(_log([1, 2, 3, 4, 5]), QUIET)
    g = ng.evaluate(cl, [], {"GSPC.INDX": {"change_p": -3.2}}, QUIET, history=hist, ongoing="on")
    assert g["verdict"] == "NO_NEW_ENTRY"
    assert "market: S&P 500 -3.2% on the day" in g["drivers"]


def test_o6_mode_and_version(monkeypatch):
    assert ng.__version__ >= "1.14.0"   # 2026-12-01: 1.15.0 [SECTOR-WATCH] keeps the ongoing rule
    for raw, want in (("", "on"), ("on", "on"), (" OBSERVE ", "observe"), ("off", "off"), ("junk", "on")):
        monkeypatch.setenv("TFB_NEWS_ONGOING", raw)
        assert ng.ongoing_mode() == want
    src = open(ng.__file__, encoding="utf-8").read()
    assert 'for tab, cut in ((GATE_TAB, 800), (SITUATIONS_TAB, 3000)):' in src
    assert "gate = evaluate(clusters, econ, market, now, history=history, ongoing=o_mode)" in src


# ----------------------------------------------------------------------------- O7 (Codex P2 on #1124)
def test_o7_situations_tab_keeps_what_the_drivers_cell_cuts():
    cl = _clusters(_iran_items(), QUIET)
    g = ng.evaluate(cl, [], {}, QUIET)
    assert g["situations"] == [["war_escalation/iran", 3]]
    # the Drivers cell of five earlier days was cut before the Iran line; the situations tab still has it
    cut = [[r[0], r[1], r[2], "scheduled: x | " + "y" * 1490] for r in _log([1, 2, 3, 4, 5])]
    sits = [[r[0], r[1], "war_escalation/iran", 3] for r in _log([1, 2, 3, 4, 5])]
    assert ng.situation_history(cut, QUIET) == {}
    hist = ng.merge_history(cut, sits, QUIET)
    assert hist["war_escalation/iran"] == {"days": 5, "counts": [3, 3, 3, 3, 3]}
    assert ng.evaluate(cl, [], {}, QUIET, history=hist, ongoing="on")["verdict"] == "CAUTION"
    # both readings merge per day, the larger count wins; bad rows are skipped
    both = ng.merge_history(_log([1, 2], n=9), [[_log([2])[0][0], "r", "war_escalation/iran", 12],
                                                ["junk", "r", "x/y", 1], [_log([3])[0][0], "r", "noslash", 4]], QUIET)
    assert both["war_escalation/iran"] == {"days": 2, "counts": [12, 9]}
    assert ng.situation_history_rows([[_log([0])[0][0], "r", "war_escalation/iran", 5]], QUIET) == {}   # today left out


def test_o8_main_writes_one_row_per_situation_and_reads_both_tabs(armed):
    from tests.test_news_macro_gate import NOW, _run, workbook
    (rc, rep), sh = _run()
    assert rep["gate"]["verdict"] == "NO_NEW_ENTRY"                         # 1.13: no history yet
    assert sh.tabs[ng.SITUATIONS_TAB][0] == ng.SITUATIONS_HEADER
    rows = sh.tabs[ng.SITUATIONS_TAB][1:]
    assert ["war_escalation/hormuz", 4] in [r[2:4] for r in rows]
    assert all(r[0] == ng.fmt_riyadh(NOW) and r[1] == "r1" for r in rows)
    # five earlier days in the situations tab only (their Drivers cells were cut): the situation is ongoing
    seeded = workbook()
    seeded.tabs[ng.SITUATIONS_TAB] = [list(ng.SITUATIONS_HEADER)] + [
        [ng.fmt_riyadh(NOW - dt.timedelta(days=d)), "old", "war_escalation/hormuz", 4] for d in range(1, 6)]
    (rc2, rep2), _ = _run(sheets=seeded)
    assert rep2["gate"]["verdict"] == "CAUTION"
    assert any(d.startswith("macro (ongoing 5 of 7 days, about 4 independent a day): war_escalation/hormuz grade 1")
               for d in rep2["gate"]["drivers"]), rep2["gate"]["drivers"]
