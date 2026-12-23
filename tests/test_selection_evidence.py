"""daily_plan 1.38.0 [SELECTION-EVIDENCE], plan_publication 1.1.0 and decision_receipt 1.0.2: what is missing is not a pass.
Invented symbols and prices only.

An outside review of the selection criteria (23 Dec 2026) found three places where missing evidence passed; ChatGPT reproduced each on
main 2a0746bb and ruled that they are corrected before the paper record starts.

  S1 the forecast record's state: whole as its writer makes it; every damage has a word; what is no fault
  S2 the one seat: with the record whole the higher third takes it; with the tab absent, a column gone or a blank row before the
     bands the other name takes it - and now the cut says so, uses none of the record, and the day is no decision of its source
  S3 the score under strict: a blank, "72abc" and a number out of range wait, a new name and a kept pick alike; prefer is as it was;
     the rebound list is not asked for a score
  S4 the earnings evidence: CLEAR, BLOCK, UNKNOWN; the 7-day rule is the one it was; a calendar whose provider gave nothing - also
     when every row of that run keeps an earlier date (run_calendar_sync 1.3.3: the run says so beside the date's own source)
  S5 the receipt: a source that needed the record and did not have it whole is technical, the rebound list with it when it took the
     seats that were left; an UNKNOWN date on a calendar that answered is an observation, on one that failed it is not
  S6 pins and CI
"""
from __future__ import annotations

import copy
import datetime as dt
import re

import pytest

from scripts import daily_plan as dp
from scripts import decision_receipt as R
from scripts import forecast_record as fr
from scripts import plan_publication as pp
from scripts import run_calendar_sync as sync
from scripts import today_action_plan as tap
from tests import test_daily_plan_v1310_rebound as RB
from tests import test_decision_receipt as T
from tests.test_daily_plan import K, NOW, ROOT, Sheet, _env, board, book, lots, qrow  # noqa: F401  (_env: autouse)
from tests.test_plan_publication import ANSWERED, CAL_HEAD, LEADERS, record, run

TODAY = NOW.astimezone(dp.RIYADH).date()                                  # 2026-11-10
HEAD = list(pp.TABLES["Global_Markets"])


def view(market="US", suffix="US", through="2026-11-09", low=0.5, high=6.0, low_reading="made money, behind its index"):
    """v_forecast_record's rows of one market: every call and the thirds, at one and three months."""
    out = []
    for h, cuts in (("1M", (3.0, 6.0)), ("3M", (8.0, 12.0))):
        for band, delivered, reading in (("all", 2.0, "made money, behind its index"), ("low", low, low_reading), ("mid", 1.5, "made money, behind its index"),
                                         ("high", high, "beat its index")):
            out.append({"market": market, "horizon": h, "band": band, "period": "all", "low_to_pp": cuts[0], "mid_to_pp": cuts[1], "promise_from_pp": 0.5, "promise_to_pp": 14.0,
                        "calls": 120, "symbols": 30, "days": 40, "first_call": "2026-06-28", "last_call": "2026-10-09", "scored_through": through, "promised_pp": 4.0,
                        "delivered_pp": delivered, "share_of_promise": 0.5, "rose_pct": 55.0, "index_symbol": "SPY", "index_pp": 1.0, "excess_pp": 1.0, "beat_pct": 52.0,
                        "reading": reading, "suffixes": suffix})
    return out


def page(rows=None, stamp="2026-11-10 03:10"):
    """The Forecast_Record tab as scripts/forecast_record.py writes it and the workbook gives it back."""
    return [[str(c) for c in r] for r in fr.page_rows(view() if rows is None else rows, stamp)]


def at(grid, name):
    head = next(n for n, r in enumerate(grid) if "Market" in r and "Horizon" in r)
    return head, grid[head].index(name)


def changed(name, value, row=1, grid=None):
    """The page with one cell of the table changed: `row` counts from the header."""
    g = copy.deepcopy(page() if grid is None else grid)
    head, c = at(g, name)
    g[head + row][c] = value
    return g


def src(sym, price, target, fp1m, sector):
    d = {"Symbol": sym, "Current Price": price, "Currency": "USD", "Sector": sector, "Name": sym[:3], "Target Price": target, "Forecast Price 1M": fp1m,
         "Last Updated (UTC)": "2026-11-10 06:30:00", "Risk Score": "20"}
    return [d.get(h, "") for h in HEAD]


SOURCES = [HEAD, src("QQA.US", "50", "70", "51", "Technology"), src("QQB.US", "50", "60", "55", "Energy")]
TWO = [qrow(1, "QQA.US", "Technology", 20.0, ""), qrow(2, "QQB.US", "Energy", 20.0, "")]
CAL_TWO = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "2026-12-28", 48, "", "", "2026-11-09 15:16", ANSWERED]]


def tabs(qual=TWO, forecast=None, cal=CAL_TWO, **over):
    all_ = {"Top_10_Investments": Sheet(board(qual=qual)), "Global_Markets": Sheet(SOURCES), "Market_Leaders": Sheet(LEADERS), "Calendar_Events": Sheet(cal),
            "Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"])]), "_Portfolio_CostBasis": Sheet([list(pp.TABLES["_Portfolio_CostBasis"])])}
    if forecast is not False:
        all_["Forecast_Record"] = Sheet(page() if forecast is None else forecast)
    return book(**dict(all_, **over))


def one_seat(monkeypatch, honest="enforce"):
    monkeypatch.setenv("TFB_PLAN_PICKS", "1")
    monkeypatch.setenv("TFB_PLAN_HONEST", honest)
    monkeypatch.setenv("TFB_PLAN_RANKER", "upside")


def picks(b):
    head = b.tabs["_Daily_Plan"].values[0]
    return [(r[head.index("Symbol")], r[head.index("Labels")]) for r in b.tabs["_Daily_Plan"].values[1:] if r[head.index("Kind")] == "PICK"]


# ----------------------------------------------------------------------------- S1
def test_s1_the_page_its_writer_makes_is_whole_and_bound():
    st = pp.record_state(page(), NOW)
    assert st["whole"] and st["why"] == "" and st["faults"] == [] and st["missing"] == [] and st["twice"] == []
    assert (st["built"], st["through"], st["markets"], st["rows"]) == ("2026-11-10T00:10:00Z", "2026-11-09", 1, 8) and re.fullmatch(r"[0-9a-f]{64}", st["sha256"])
    assert pp.record_state(page(), NOW)["sha256"] == st["sha256"] != pp.record_state(changed("Delivered %", "6.1", 4), NOW)["sha256"]      # any cell of the table
    two = pp.record_state(page(view() + view("Hong Kong", "HK")), NOW)
    assert two["whole"] and (two["markets"], two["rows"]) == (2, 16)
    assert set(pp.RECORD_COLUMNS) <= set(fr.HEAD) and set(pp.READINGS) == {"too few calls", "lost money", "beat its index", "made money, behind its index"}


def _without(grid, name):
    head, c = at(grid, name)
    return [r[:c] + r[c + 1:] if n >= head else r for n, r in enumerate(grid)]


def _renamed(grid, name, to):
    head, c = at(grid, name)
    return [[to if (n == head and i == c) else v for i, v in enumerate(r)] for n, r in enumerate(grid)]


def _gap(grid, after=1):
    head, _c = at(grid, "Market")
    return grid[: head + 1 + after] + [[]] + grid[head + 1 + after:]


DAMAGE = {
    "the tab is not there": ([], "header is not there"),
    "a page of words": ([["nothing"], ["here"]], "header is not there"),
    "the suffix column is gone": (_without(page(), "Suffixes"), "lacks Suffixes"),
    "the suffix column has another name": (_renamed(page(), "Suffixes", "Sufixes"), "lacks Suffixes"),
    "the reading column is gone": (_without(page(), "Reading"), "lacks Reading"),
    "a column stands twice": (_renamed(page(), "Index %", "Beat %"), "stands twice: Beat %"),
    "a blank row before the bands": (_gap(page()), "goes on after a row that ends it"),
    "a blank row before the three months": (_gap(page(), 4), "goes on after a row that ends it"),
    "a row without a horizon": (changed("Horizon", "", 2), "no market or no horizon"),
    "a row without a market": (changed("Market", "", 3), "no market or no horizon"),
    "a band that the reader skips": (changed("Band", "hgih", 4), "band or a period that the plan does not know"),
    "a period that the reader skips": (changed("Period", "al", 1), "band or a period that the plan does not know"),
    "one third twice": (changed("Band", "low", 3), "stand twice"),
    "calls that are no number": (changed("Calls", "120abc", 1), "should hold a number"),
    "calls that are no whole number": (changed("Calls", "12.5", 2), "should hold a number"),
    "days that are blank": (changed("Days", "", 2), "should hold a number"),
    "a result that is no number": (changed("Delivered %", "n/a", 4), "should hold a number"),
    "a reading without its result": (changed("Delivered %", "", 4), "should hold a number"),
    "a third's edge that is no number": (changed("Low To %", "3.0%", 1), "should hold a number"),
    "a reading that is none of the four": (changed("Reading", "won", 4), "without one of the fixed readings"),
    "a blank reading": (changed("Reading", "", 2), "without one of the fixed readings"),
    "a market without its suffixes": (changed("Suffixes", "", 1), "without their listing suffixes"),
    "no day it is scored through": (changed("Scored Through", "", 1), "without the day they are scored through"),
    "scored through tomorrow": (page(view(through="2026-11-11")), "later day than the cut's"),
    "the line and the rows on different days": (changed("Scored Through", "2026-11-08", 1, [[c.replace("through 2026-11-09", "through 2026-11-07") for c in r] for r in page()]), "do not agree on the last scored day"),
    "a market less than the page says": ([[c.replace("1 market(s)", "2 market(s)") for c in r] for r in page()], "says 2 market(s) and its table holds 1"),
    "built after the cut": (page(stamp="2026-11-10 10:01"), "built after the cut"),
    "no line of when it was built": ([r for r in page() if not r[0].startswith("Built ")], "does not say when it was built"),
    "a table without a row": (page()[: at(page(), "Market")[0] + 1], "holds no row"),
}


@pytest.mark.parametrize("name", sorted(DAMAGE))
def test_s1_every_damage_has_a_word(name):
    grid, word = DAMAGE[name]
    st = pp.record_state(grid, NOW)
    assert st["whole"] is False and word in " | ".join(st["faults"]) and st["why"] == st["faults"][0], st["faults"]


def test_s1_what_is_no_fault_of_a_record():
    few = [dict(r, calls=4, days=3, delivered_pp=None, rose_pct=None, beat_pct=None, reading="too few calls") if r["band"] == "high" else r for r in view()]
    forward = view() + [dict(r, period="forward", calls=9, reading="too few calls") for r in view() if r["band"] in ("all", "mid")]
    no_edge = [dict(r, mid_to_pp=None) for r in view()]
    blank_share = [dict(r, share_of_promise=None) for r in view()]
    lost = view(low=-1.3, low_reading="lost money")
    for rows in (few, forward, no_edge, blank_share, lost, view() + view("Tadawul", "SR")):
        assert pp.record_state(page(rows), NOW)["whole"], rows[0]
    built_now = pp.record_state(page(stamp="2026-11-10 10:00"), NOW)             # the minute of the cut is not after it
    assert built_now["whole"] and pp.record_state(page(view(through="2026-11-10")), NOW)["whole"]
    assert pp.record_state([list(r) + ["", ""] for r in page()], NOW)["whole"]      # blank cells to the right change nothing
    assert dp.read_record(page())["through"] == "2026-11-09"                      # and the reader takes the same page


@pytest.mark.parametrize("cell,number", [("72", 72.0), (72, 72.0), ("71.99", 71.99), ("0", 0.0), ("100", 100.0), ("1,234.5", 1234.5), ("\u22123.5", -3.5), ("-3.5", -3.5),
                                         ("72abc", None), ("", None), (None, None), ("5.00E+01", None), ("72 %", None), ("7 2", None), (True, None), (float("nan"), None),
                                         (float("inf"), None), ("1,2", None)])
def test_s1_a_number_is_the_whole_cell(cell, number):
    assert pp.whole_number(cell) == number


def test_s1_the_calendar_says_whether_its_provider_answered():
    ok = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", ANSWERED + " [events unknown:earnings/ex-div]"]]
    assert pp.calendar_state(ok) == {"said": True, "rows": 2, "failed": 0, "newest": "2026-11-09 15:16"}
    bad = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED + " +carried"],
           ["QQB.US", "", "", "", "", "", "provider error \u2014 blank dates [events unknown:earnings/ex-div]"], ["QQC.US", "", "", "", "", "", "provider disabled \u2014 blank dates"]]
    assert pp.calendar_state(bad) == {"said": True, "rows": 3, "failed": 2, "newest": "2026-11-08 15:16"}
    assert pp.calendar_state([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]])["said"] is False and pp.calendar_state([])["said"] is False
    assert "Source" in pp.TABLES["Calendar_Events"] and pp.table_state("Calendar_Events", ok)["whole"]
    assert pp.table_state("Calendar_Events", [CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]])["missing"] == ["Source"]      # a page that cannot say is not whole


# ----------------------------------------------------------------------------- S2
def test_s2_with_the_record_whole_the_higher_third_takes_the_seat(monkeypatch, capsys):
    one_seat(monkeypatch)
    b = tabs()
    assert run(b, monkeypatch=monkeypatch) == 0
    assert [s for s, _l in picks(b)] == ["QQB.US"] and "forecast record whole: built 2026-11-10T00:10:00Z, scored through 2026-11-09, 8 row(s)" in capsys.readouterr().out
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["whole"] is True and ev["required"] == {"primary": True, "rebound_list": False} and ev["mode"] == "enforce" and ev["faults"] == []
    assert ev["columns"] == {"read": list(pp.RECORD_COLUMNS), "missing": [], "twice": []}
    assert (ev["built"], ev["through"], ev["rows"], ev["markets"]) == ("2026-11-10T00:10:00Z", "2026-11-09", 8, 1) and ev["sha256"] == pp.record_state(page(), NOW)["sha256"]
    assert ev["applied"]["US|1M"] == {"cuts": [3.0, 6.0], "bands": {"all": [120, 40, 2.0, "made money, behind its index"], "low": [120, 40, 0.5, "made money, behind its index"],
                                                                     "mid": [120, 40, 1.5, "made money, behind its index"], "high": [120, 40, 6.0, "beat its index"]}}
    assert set(ev["applied"]) == {"US|1M", "US|3M"}
    seen = record(b)["cut"]["considered"]["primary"]
    assert seen["QQA.US"]["record"] == {"band": "low", "reading": "made money, behind its index"} and seen["QQB.US"]["record"] == {"band": "high", "reading": "beat its index"}
    assert pp.source_faults(record(b)) == {"primary": ""} and not any("forecast record" in l for _s, l in picks(b))


LOST = {"the tab is not there": False, "the suffix column is gone": _without(page(), "Suffixes"), "the suffix column has another name": _renamed(page(), "Suffixes", "Sufixes"),
        "a blank row before the bands": _gap(page()), "built after the cut": page(stamp="2026-11-10 10:01"), "scored through tomorrow": page(view(through="2026-11-11"))}


@pytest.mark.parametrize("name", sorted(LOST))
def test_s2_without_it_the_other_name_wins_and_the_cut_says_that_it_is_no_decision(name, monkeypatch, capsys):
    """ChatGPT's case: both at 50, targets 70 and 60, one-month forecasts 51 and 55. The record absent, its suffix column damaged or a blank row
    before the bands gave QQA the seat, an economic BUY on whole evidence."""
    one_seat(monkeypatch)
    b = tabs(forecast=LOST[name])
    assert run(b, monkeypatch=monkeypatch) == 0
    out, (sym, labels) = capsys.readouterr().out, picks(b)[0]
    assert sym == "QQA.US" and "FORECAST RECORD NOT WHOLE" in out and "the forecast record was not whole (" in labels and "were not applied to this cut" in labels
    assert "honest 1M" not in labels                                          # none of a damaged record is used: no label of it either
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["whole"] is False and ev["why"] and ev["required"]["primary"] is True and ev["applied"] == {}
    assert ev["columns"]["missing"] == (["Suffixes"] if "suffix" in name else list(pp.RECORD_COLUMNS) if name == "the tab is not there" else [])
    fault = pp.source_faults(record(b))["primary"]
    assert fault.startswith("the forecast record was not whole at the cut and a rule of the plan reads it: ") and ev["why"] in fault
    assert pp.matches(record(b), b.tabs["_Daily_Plan"].values, TODAY.isoformat()) == ""      # the chain itself is whole: the fault is the source's


def test_s2_a_name_that_a_whole_record_does_not_measure_is_as_before(monkeypatch):
    one_seat(monkeypatch)
    b = tabs(Global_Markets=Sheet([HEAD, src("QQA.US", "50", "70", "", "Technology"), src("QQB.US", "50", "60", "", "Energy")]))      # no forecast price on the page
    assert run(b, monkeypatch=monkeypatch) == 0
    assert [s for s, _l in picks(b)] == ["QQA.US"] and "honest 1M: not measured (no 1M forecast price on its source page)" in picks(b)[0][1]
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["record"] is None and pp.source_faults(record(b)) == {"primary": ""}
    other = tabs(forecast=page(view("Tadawul", "SR")))                         # a whole record that holds no call of this listing
    assert run(other, monkeypatch=monkeypatch) == 0 and pp.source_faults(record(other)) == {"primary": ""} and record(other)["cut"]["evidence"]["forecast_record"]["applied"] == {}


def test_s2_the_record_holds_a_name_as_it_did(monkeypatch):
    one_seat(monkeypatch)
    b = tabs(forecast=page(view(low=-1.3, low_reading="lost money")))
    assert run(b, monkeypatch=monkeypatch) == 0 and [s for s, _l in picks(b)] == ["QQB.US"]
    head = b.tabs["_Daily_Plan"].values[0]
    waits = {r[head.index("Symbol")]: r[head.index("Waiting For")] for r in b.tabs["_Daily_Plan"].values[1:] if r[head.index("Kind")] == "PIPELINE"}
    assert waits == {"QQA.US": "the record: US buy calls like it lost money over 1M (-1.3% on 120 calls)"}


def test_s2_labels_alone_decide_nothing_and_an_empty_list_needs_no_record(monkeypatch):
    one_seat(monkeypatch, honest="observe")
    b = tabs(forecast=_gap(page()))
    assert run(b, monkeypatch=monkeypatch) == 0 and [s for s, _l in picks(b)] == ["QQA.US"]
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["required"] == {"primary": False, "rebound_list": False} and ev["whole"] is False and pp.source_faults(record(b)) == {"primary": ""}
    assert "honest 1M" in picks(b)[0][1] and "forecast record was not whole" not in picks(b)[0][1]      # 1.37.0 to the word
    monkeypatch.setenv("TFB_PLAN_HONEST", "off")
    quiet = tabs(forecast=False)
    assert run(quiet, monkeypatch=monkeypatch) == 0
    assert record(quiet)["cut"]["evidence"]["forecast_record"]["read"] is False and pp.source_faults(record(quiet)) == {"primary": ""}
    monkeypatch.setenv("TFB_PLAN_HONEST", "enforce")
    empty = tabs(qual=[], forecast=False)                                      # no name was judged: NO BUY rests on no record
    assert run(empty, monkeypatch=monkeypatch) == 0 and record(empty)["cut"]["state"] == "empty"
    assert record(empty)["cut"]["evidence"]["forecast_record"]["required"]["primary"] is False and pp.source_faults(record(empty)) == {"primary": ""}


def test_s2_which_source_needs_the_record():
    whole = {"whole": True, "why": "", "faults": []}
    need = lambda k, primary, tried: dp.cut_evidence(dict(k, record_state=whole, record=dp.read_record(page())), primary, {"tried": tried, "asked": ["FALA.US"]})["forecast_record"]["required"]  # noqa: E731
    assert need({"honest": "enforce"}, ["QQA.US"], 0) == {"primary": True, "rebound_list": False}
    assert need({"honest": "enforce"}, ["QQA.US"], 2) == {"primary": True, "rebound_list": False}      # the list reads labels only
    assert need({"honest": "observe", "reentry_test": "on", "reentry_basis": "profit"}, ["QQA.US"], 2) == {"primary": True, "rebound_list": True}
    assert need({"honest": "observe", "reentry_test": "on", "reentry_basis": "profit"}, [], 2) == {"primary": False, "rebound_list": True}
    assert need({"honest": "observe", "reentry_test": "on", "reentry_basis": "price"}, ["QQA.US"], 2) == {"primary": False, "rebound_list": False}
    assert need({"honest": "off"}, ["QQA.US"], 1) == {"primary": False, "rebound_list": False}
    for required, whole_, want in (({"primary": True}, True, ""), ({"primary": False}, False, ""), ({"primary": True}, False, "was not whole"), ({"primary": True}, None, "was not whole"),
                                   ({}, True, "does not say"), (None, True, "does not say"), ("yes", True, "does not say")):
        got = pp.record_fault({"evidence": {"forecast_record": {"required": required, "whole": whole_, "why": "x"}}}, "primary")
        assert (want in got) if want else got == "", (required, whole_)
    assert "does not say" in pp.record_fault({}, "primary") and "does not say" in pp.record_fault({"evidence": None}, "rebound_list")      # a cut of 1.37.0


# ----------------------------------------------------------------------------- S3
def scored(cell, sym="QQA.US", rank=1, sector="Technology"):
    r = qrow(rank, sym, sector, 20.0, "")
    r[12] = cell
    return r


def cut(cells, prior=(), stable="strict"):
    """decide() on a main page whose Score cells are `cells`: ({picked}, {waiting: why})."""
    qual = [scored(c, "QQ%s.US" % "ABCDEFG"[n], n + 1, ["Technology", "Energy", "Industrials", "Financials", "Utilities", "Materials", "Health Care"][n]) for n, c in enumerate(cells)]
    rows = [HEAD] + [src(q[1], "50", "70", "51", q[4]) for q in qual]
    p = dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([rows]), {}, lots(), 500000.0, 2, K(stable=stable, picks=7), prior_picks=prior)
    return {c["symbol"] for c in p["picks"]}, {c["symbol"]: c["waiting"] for c in p["pipeline"]}


def test_s3_strict_needs_a_score_for_a_new_name_and_for_a_kept_pick():
    """ChatGPT's table: a blank new name was selected, a blank previous pick was selected and kept, "72abc" was selected as 72."""
    got, waits = cut(["", "", "72abc", "71.99", "72", "67", "66.9"], prior=("QQB.US", "QQF.US", "QQG.US"))
    assert got == {"QQE.US", "QQF.US"}                                        # 72 new and 67 kept
    for sym in ("QQA.US", "QQB.US", "QQC.US"):
        assert waits[sym] == "not ready: no valid score on the main page - the entry level 72 cannot be read on it (a pick stays down to 67)", sym
        assert tap.reason_class(waits[sym]) == (tap.STRONG, "the score or the target is missing or too low")      # the action page reads it as what it is
    assert "under the entry level 72" in waits["QQD.US"] and "under the entry level 72" in waits["QQG.US"]      # the two levels themselves are as they were
    assert cut([72.0, 67, "100", "0", "101", "-1", "1e2"], prior=("QQB.US",))[0] == {"QQA.US", "QQB.US", "QQC.US"}
    assert set(cut([None, "n/a", "7 2"])[1]) == {"QQA.US", "QQB.US", "QQC.US"}


def test_s3_prefer_and_off_are_as_they_were():
    for mode in ("prefer", "off"):
        got, waits = cut(["", "72abc", "60", "80"], stable=mode)
        assert got == {"QQA.US", "QQB.US", "QQC.US", "QQD.US"} and waits == {}, mode
    assert dp.valid_score("80.9") and dp.valid_score(0) and not dp.valid_score("80.9 / 100") and not dp.valid_score("")
    assert [q["score_ok"] for q in dp.read_qualified(board(qual=[scored("80.9"), scored("", "QQB.US", 2), scored("72abc", "QQC.US", 3)]))] == [True, False, False]


def test_s3_the_rebound_list_is_not_asked_for_a_score(monkeypatch):
    RB.on(monkeypatch)
    plan, sources, k = RB.setup(RB.FALLING, qual=RB.QUAL3[1:], stable="strict")
    got = RB.add(plan, sources, k)
    assert got["picked"] == 1 and plan["picks"][0]["score"] is None and plan["picks"][0]["rank"] == 901


# ----------------------------------------------------------------------------- S4
D = dt.date


@pytest.mark.parametrize("row,state,why,failed", [
    ({"date": D(2026, 12, 24), "count": 44.0, "failed": False}, "CLEAR", "its next report is on 2026-12-24", False),
    ({"date": D(2026, 11, 18), "count": None, "failed": False}, "CLEAR", "its next report is on 2026-11-18", False),      # 8 days: outside 0 to 7
    ({"date": D(2026, 11, 17), "count": 99.0, "failed": False}, "BLOCK", "its next report is on 2026-11-17", False),      # the date speaks, not the count
    ({"date": D(2026, 11, 10), "count": None, "failed": False}, "BLOCK", "its next report is on 2026-11-10", False),
    ({"date": None, "count": 3.0, "failed": False}, "BLOCK", "the calendar counts 3 day(s) to its report", False),        # the 1.0.1 rule
    ({"date": None, "count": 0.0, "failed": False}, "BLOCK", "the calendar counts 0 day(s) to its report", False),
    ({"date": None, "count": 44.0, "failed": False}, "UNKNOWN", "the calendar holds a day count and no date", False),     # a count cannot clear
    ({"date": D(2026, 11, 9), "count": 3.0, "failed": False}, "UNKNOWN", "the calendar's date is past", False),
    ({"date": None, "count": None, "failed": False}, "UNKNOWN", "the calendar holds no date for it", False),
    (None, "UNKNOWN", "it is not on the calendar", False),
    ({"date": None, "count": None, "failed": True}, "UNKNOWN", "the calendar's provider gave nothing", True),
    ({"date": D(2026, 12, 24), "count": None, "failed": True}, "CLEAR", "its next report is on 2026-12-24", False)])      # a date it still holds stands
def test_s4_the_three_states(row, state, why, failed):
    assert dp.earnings_state(row, TODAY, 7) == {"state": state, "why": why, "failed": failed}


def test_s4_a_calendar_that_failed_leaves_every_unknown_name_without_an_answer():
    for row in (None, {"date": None, "count": None, "failed": False}, {"date": D(2026, 11, 1), "count": None, "failed": False}):
        assert dp.earnings_state(row, TODAY, 7, page_failed=True) == {"state": "UNKNOWN", "why": "the calendar's provider gave nothing", "failed": True}
    assert dp.earnings_state({"date": D(2026, 12, 24), "count": None, "failed": False}, TODAY, 7, page_failed=True)["state"] == "CLEAR"
    grid = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "x", ANSWERED], ["qqb.us", "", 3, "", "", "", "Provider error \u2014 blank dates"], ["QQA.US", "2026-11-11", 1, "", "", "x", ANSWERED]]
    assert dp.read_earnings(grid) == {"QQA.US": {"date": D(2026, 12, 24), "count": 44.0, "failed": False}, "QQB.US": {"date": None, "count": 3.0, "failed": True}}
    assert dp.read_earnings([]) == {} and dp.read_earnings([CAL_HEAD[:5], ["QQA.US", "", "", "", ""]]) == {"QQA.US": {"date": None, "count": None, "failed": False}}


def earn_cut(cal, monkeypatch, **env):
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    for name, v in env.items():
        monkeypatch.setenv(name, v)
    b = tabs(forecast=False, cal=cal)
    assert run(b, monkeypatch=monkeypatch) == 0
    return b


def test_s4_the_rule_is_the_one_it_was_and_the_plan_says_what_it_knows(monkeypatch, capsys):
    cal = [CAL_HEAD, ["QQA.US", "2026-11-14", 4, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", ANSWERED + " [events unknown:earnings/ex-div]"]]
    b = earn_cut(cal, monkeypatch)
    head = b.tabs["_Daily_Plan"].values[0]
    rows = {r[head.index("Symbol")]: dict(zip(head, r)) for r in b.tabs["_Daily_Plan"].values[1:]}
    assert (rows["QQA.US"]["Kind"], rows["QQA.US"]["Waiting For"]) == ("PIPELINE", "earnings in 4 day(s)")      # 0 to 7 days holds the name, as before
    assert rows["QQB.US"]["Kind"] == "PICK" and "earnings UNKNOWN: the calendar holds no date for it - eligible on paper only, never for a funded purchase" in rows["QQB.US"]["Labels"]
    assert "earnings date not on the calendar" not in rows["QQB.US"]["Labels"]
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("BLOCK", False) and (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_why"], seen["QQB.US"]["earn_failed"]) == (
        "UNKNOWN", "the calendar holds no date for it", False)
    assert record(b)["cut"]["evidence"]["calendar"] == {"said": True, "rows": 2, "failed": 0, "newest": "2026-11-09 15:16"}
    assert "earnings evidence: calendar 2 row(s), 0 without an answer of the provider; of 2 name(s) of the main list 0 CLEAR, 1 BLOCK, 1 UNKNOWN; 0 UNKNOWN on a calendar that had failed" in capsys.readouterr().out
    assert R.names_faults(record(b), NOW + dt.timedelta(hours=1))[0]["primary"] == []      # an unknown date on a calendar that answered is an observation


def test_s4_a_clear_date_says_nothing_and_a_past_date_no_longer_passes_in_silence(monkeypatch):
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "2026-11-03", -7, "", "", "2026-11-02 15:16", ANSWERED + " +carried"]]
    b = earn_cut(cal, monkeypatch)
    said = dict(picks(b))
    assert "earnings" not in said["QQA.US"] and "earnings UNKNOWN: the calendar's date is past - eligible on paper only" in said["QQB.US"]
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "CLEAR"


def test_s4_a_calendar_whose_provider_failed_is_no_clearance(monkeypatch, capsys):
    """ChatGPT: an economic BUY with evidence PASS although the calendar's own source said that its provider had failed."""
    failed = "provider error \u2014 blank dates [events unknown:earnings/ex-div]"
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED + " +carried"], ["QQB.US", "", "", "", "", "", failed]]
    b = earn_cut(cal, monkeypatch)
    said = dict(picks(b))
    assert set(said) == {"QQA.US", "QQB.US"} and "earnings UNKNOWN: the calendar's provider gave nothing - eligible on paper only" in said["QQB.US"]
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"]) == ("CLEAR", False, "UNKNOWN", True)
    assert record(b)["cut"]["evidence"]["calendar"]["failed"] == 1 and "1 UNKNOWN on a calendar that had failed" in capsys.readouterr().out
    first = R.names_faults(record(b), NOW + dt.timedelta(hours=1))[0]
    assert first["primary"] == ["a candidate was judged on an earnings calendar whose provider had given nothing: no clearance rests on it"] and first["rebound_list"] == []


def _synced(prior_rows, source, symbols=("QQA.US", "QQB.US"), fresh=None):
    """The calendar page after one run of the sync on `prior_rows`: its header and the rows build_rows() writes."""
    prior = sync.parse_prior([list(sync.HEADERS)] + prior_rows)
    names, ctx, carried, _fill, _res = sync.apply_sticky(list(symbols), fresh or {}, prior)
    return [list(sync.HEADERS)] + sync.build_rows(names, ctx, source, carried)


def test_s4_a_failed_run_says_so_on_the_rows_it_carries(monkeypatch):
    """Codex P2 on #1359: a failed sync that carries every row forward wrote no "provider error" anywhere: a name with a carried ex-dividend date
    and no earnings date read "eodhd [events unknown:earnings] +carried", UNKNOWN on a calendar that had answered."""
    far, soon = (dt.date.today() + dt.timedelta(days=40)).isoformat(), (dt.date.today() + dt.timedelta(days=12)).isoformat()
    before = [["QQA.US", far, 40, "", "", "2026-11-08 15:16", ANSWERED], ["QQB.US", "", "", soon, 12, "2026-11-08 15:16", ANSWERED + " [events unknown:earnings]"]]
    failed = _synced(before, "provider error \u2014 blank dates")
    assert [r[6] for r in failed[1:]] == [ANSWERED + " [events unknown:ex-div] [sync failed: provider error] +carried",
                                          ANSWERED + " [events unknown:earnings] [sync failed: provider error] +carried"]
    assert [r[1:6] for r in failed[1:]] == [[far, 40, "", "", "2026-11-08 15:16"], ["", "", soon, 12, "2026-11-08 15:16"]]      # the dates, the counts and their time stay
    assert pp.calendar_state(failed)["failed"] == 2 and [x["failed"] for x in dp.read_earnings(failed).values()] == [True, True]
    assert all(pp.calendar_failed(s) for s in ("provider error \u2014 blank dates", "Provider disabled \u2014 blank dates", "x [sync failed: provider disabled] +carried"))
    assert not any(pp.calendar_failed(s) for s in (ANSWERED, ANSWERED + " +carried", ANSWERED + " [events unknown:earnings] +carried", "", None, "the provider error log"))
    off = _synced(before, "provider disabled \u2014 blank dates")
    assert off[2][6] == ANSWERED + " [events unknown:earnings] [sync failed: provider disabled] +carried"
    again = _synced(failed[1:], "provider error \u2014 blank dates")              # a second failed run: one note, not two
    assert [r[6] for r in again[1:]] == [r[6] for r in failed[1:]]
    healed = _synced(failed[1:], ANSWERED, fresh={"QQA.US": {"next_earnings_date": far}})      # the next run that answers drops the note
    assert healed[1][6] == ANSWERED + " [events unknown:ex-div]" and healed[2][6] == ANSWERED + " [events unknown:earnings] +carried"
    assert pp.calendar_state(healed)["failed"] == 0
    other = _synced(before, "latest provider failed")                          # only the two words that the sync itself writes
    assert "sync failed" not in other[1][6] + other[2][6] and sync.__version__ == "1.3.3"
    assert sync.build_rows(["QQC.US"], {}, "provider error \u2014 blank dates")[0][6] == "provider error \u2014 blank dates [events unknown:earnings/ex-div]"      # a row without a date: as it was
    # the plan on that page: the name with a date it still holds is CLEAR, the one without is UNKNOWN on a calendar that failed - no observation
    page_ = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED + " [events unknown:ex-div] [sync failed: provider error] +carried"],
             ["QQB.US", "", "", "2026-11-22", 12, "2026-11-08 15:16", ANSWERED + " [events unknown:earnings] [sync failed: provider error] +carried"]]
    b = earn_cut(page_, monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("CLEAR", False)
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_why"], seen["QQB.US"]["earn_failed"]) == ("UNKNOWN", "the calendar's provider gave nothing", True)
    assert record(b)["cut"]["evidence"]["calendar"]["failed"] == 2
    assert R.names_faults(record(b), NOW + dt.timedelta(hours=1))[0]["primary"] == ["a candidate was judged on an earnings calendar whose provider had given nothing: no clearance rests on it"]


def test_s4_a_calendar_without_its_source_column_is_not_whole(monkeypatch):
    b = earn_cut([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""], ["QQB.US", "2026-12-28", 48, "", ""]], monkeypatch)
    assert record(b)["cut"]["evidence"]["calendar"]["said"] is False and "Calendar_Events" in pp.tables_fault(record(b)["cut"]["tables"])


def test_s4_decide_without_the_calendar_rows_reads_as_1370():
    """A caller that gives decide() no earnings rows (every older suite, a what-if) gets the old label and no state."""
    p = dp.decide(dp.read_qualified(board(qual=TWO)), dp.read_sources([SOURCES]), {}, lots(), 500000.0, 2, K(picks=2))
    assert all("earnings date not on the calendar" in c["labels"] and "earn" not in c for c in p["picks"]) and len(p["picks"]) == 2


# ----------------------------------------------------------------------------- S5
def day(cut=None, rows=None):
    rows = [T.row(), T.GONE[1]] if rows is None else rows
    got = T.receipt(T.run(rows, pub=T.publication(rows, cut=cut)))
    return {k: v["day"] for k, v in got["sources"].items()}, got


def evidence(**change):
    ev = copy.deepcopy(T.EVIDENCE)
    ev["forecast_record"].update(change)
    return {"evidence": ev}


def test_s5_a_source_that_needed_the_record_and_did_not_have_it_whole_is_technical():
    assert day()[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    days, got = day(evidence(whole=False, why="the table goes on after a row that ends it", required={"primary": True, "rebound_list": False}))
    assert days == {"primary": "technical", "rebound_list": "NO BUY"} and got["kind"] == "technical"
    assert got["sources"]["primary"]["faults"] == ["the forecast record was not whole at the cut and a rule of the plan reads it: the table goes on after a row that ends it"]
    assert day(evidence(whole=False, why="x", required={"primary": False, "rebound_list": False}))[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    assert day(evidence(whole=False, why="x", required={"primary": False, "rebound_list": True}))[0] == {"primary": "BUY", "rebound_list": "technical"}
    assert day(evidence(whole=None, why="", required={"primary": True, "rebound_list": True}))[0] == {"primary": "technical", "rebound_list": "technical"}
    assert got["evidence"]["publication"]["cut"]["evidence"]["forecast_record"]["sha256"] == "cd" * 32      # the receipt's body holds what the cut bound


def test_s5_the_seats_that_a_list_without_its_record_left_buy_nothing():
    second = T.row("QQF.US", labels=T.SECOND, Rank=901)
    bought = {"sources": {"primary": dict(T.WHOLE), "rebound_list": dict(T.listed(), read=1)}}
    assert day(bought, [T.row(), second])[0] == {"primary": "BUY", "rebound_list": "BUY"}
    lost = dict(bought, **evidence(whole=False, why="x", required={"primary": True, "rebound_list": False}))
    days, got = day(lost, [T.row(), second])
    assert days == {"primary": "technical", "rebound_list": "technical"}
    assert "it was bought from with the seats that the primary list left, and that list's evidence was not whole" in got["sources"]["rebound_list"]["faults"]
    calm = dict(lost, sources={"primary": dict(T.WHOLE), "rebound_list": {"mode": "on", "whole": True, "why": "", "said": "the market's state does not buy the list"}})
    assert day(calm)[0] == {"primary": "technical", "rebound_list": "NO BUY"}      # a list that was not asked depended on no seat


def test_s5_a_cut_that_does_not_say_is_held_as_one_that_needed_it():
    assert day({"evidence": None})[0] == {"primary": "technical", "rebound_list": "technical"}      # a cut of daily_plan 1.37.0
    assert day({"evidence": {"calendar": {"said": True}}})[1]["sources"]["primary"]["faults"] == ["the cut does not say what its forecast record was"]


def test_s5_the_earnings_evidence_of_the_main_list():
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "earn": "CLEAR", "earn_failed": False}
    seen = lambda **x: {"considered": {"primary": {"QQA.US": ok, "QQZ.US": dict(ok, **x)}, "rebound_list": {"QQF.US": {"price": 30.0, "quote_at": "2027-01-04T07:55:00Z"}}}}  # noqa: E731
    assert day(seen())[0] == day(seen(earn="UNKNOWN"))[0] == day(seen(earn="BLOCK"))[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    days, got = day(seen(earn="UNKNOWN", earn_failed=True))
    assert days == {"primary": "technical", "rebound_list": "NO BUY"}
    assert got["sources"]["primary"]["faults"] == ["a candidate was judged on an earnings calendar whose provider had given nothing: no clearance rests on it"]
    for odd in ({"earn": None}, {"earn": "clear"}, {"earn": ""}):
        assert day(seen(**odd))[1]["sources"]["primary"]["faults"] == ["the cut does not say what the earnings evidence of a candidate was"], odd
    assert R.EARN_STATES == dp.EARN_STATES


# ----------------------------------------------------------------------------- S6
def test_s6_pins_and_ci():
    assert (dp.__version__, pp.__version__, R.__version__, sync.__version__) == ("1.38.0", "1.1.0", "1.0.2", "1.3.3") and "[SELECTION-EVIDENCE]" in dp.__doc__
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert all(p in pins for p in ('("daily_plan", "1.38.0", ', '("plan_publication", "1.1.0", ', '("decision_receipt", "1.0.2", ', '("run_calendar_sync", "1.3.3", '))
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_evidence.py" in ci and "VERSION 1.1.234" in ci
    workflow = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_SELECTION" not in workflow                               # no setting was added: the rules are the ones in force
    sheet = (ROOT / "docs/evidence/TFB_Commit_Sheet_daily_plan_1.38.0_selection_evidence_2026-12-23.md").read_text(encoding="utf-8")
    assert "1.38.0" in sheet and "Rollback" in sheet
