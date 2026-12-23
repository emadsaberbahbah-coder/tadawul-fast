"""daily_plan 1.38.0 [SELECTION-EVIDENCE], plan_publication 1.1.0, decision_receipt 1.0.2, run_calendar_sync 1.3.4, calendar_provider 1.5.0 and
forecast_record 1.0.2: what is missing is not a pass. Invented symbols and prices only.

An outside review of the selection criteria (23 Dec 2026) found three places where missing evidence passed; ChatGPT reproduced each on
main 2a0746bb and ruled that they are corrected before the paper record starts. Its review of the first correction (fa11e129) found five
more ways through, and each of them is a case here (T1 to T5), beside its rulings on the age of the record and on what observes.

  S1 the forecast record's state: whole as its writer makes it; every damage has a word; what is no fault; ONE table is judged and read
  S2 the one seat: with the record whole the higher third takes it; with the tab absent, a column gone or a blank row before the
     bands the day of the list is technical - the name that would have won is a diagnostic row, not a pick
  S3 the score under strict: a blank, "72abc" and a number out of range wait, a new name and a kept pick alike; prefer is as it was;
     the rebound list is not asked for a score
  S4 the earnings evidence: a date with its time and its source, an answer of a fresh calendar, a name the provider cannot answer for,
     a name nobody was asked about, and everything that is no answer
  S5 the receipt: a source that needed the record and did not have it whole is technical, the rebound list with it when it took the
     seats that were left; a failed answer counts where the name had to be judged on it
  T1 a technical day gives nothing to the next day: no kept pick at the lower level, no kept size, no day of the confirm history; no
     reader of the ledger takes a diagnostic row for a pick; the receipt never reads such a day as NO BUY
  T2 the provider, the calendar's run, the plan and the receipt together: an honest empty answer, a timeout, an error object in a 200,
     a 404 for one code, a page of the calendar's own that could not be read
  T3 the forecast table: ChatGPT's six changes that each gave the seat to the other name, and what its producer says of its own rows
  T4 the profit test: a share that is not there or is no share is no pass; the numbers it was read on are in the record of the cut;
     a test that only observes binds nothing
  T5 a date that an earlier run saw: its time not after the cut, its source named - or it clears nothing
  S6 pins and CI
"""
from __future__ import annotations

import copy
import datetime as dt
import re

import httpx
import pytest

from core.providers import calendar_provider as cp
from scripts import daily_plan as dp
from scripts import decision_receipt as R
from scripts import forecast_record as fr
from scripts import paper_book
from scripts import plan_publication as pp
from scripts import run_calendar_sync as sync
from scripts import today_action_plan as tap
from tests import test_daily_plan_v1310_rebound as RB
from tests import test_decision_receipt as T
from tests.test_daily_plan import K, NOW, OK_LINE, ROOT, Sheet, _env, board, book, lots, qrow  # noqa: F401  (_env: autouse)
from tests.test_plan_publication import ANSWERED, CAL_HEAD, LEADERS, NO_DATE, record, run

TODAY = NOW.astimezone(dp.RIYADH).date()                                  # 2026-11-10; the cut is at 10:00 Riyadh
HEAD = list(pp.TABLES["Global_Markets"])
BEHIND, BEAT, LOST_MONEY, FEW, NO_INDEX = "made money, behind its index", "beat its index", "lost money", "too few calls", "no index read"
CUTS = {"1M": (2.6724, 4.2143), "3M": (6.0638, 10.5)}                     # the view's own limits of the US thirds
DIAG = pp.DIAGNOSTIC


def view(market="US", suffix="US", through="2026-11-09", low=0.5, high=6.0, low_reading=BEHIND, thirds=(40, 40, 40), cuts=CUTS, rose=55.0, beat=52.0):
    """v_forecast_record's rows of one market: every call and the thirds that have a call, at one and three months. 120 calls, 40 a third."""
    out = []
    for h in ("1M", "3M"):
        lim = (cuts or {}).get(h) or (None, None)
        bands = [(b, n, d, r) for b, n, d, r in (("low", thirds[0], low, low_reading), ("mid", thirds[1], 1.5, BEHIND), ("high", thirds[2], high, BEAT)) if n and lim[0] is not None]
        for band, calls, delivered, reading in [("all", sum(n for _b, n, _d, _r in bands) or 120, 2.0, BEHIND)] + bands:
            out.append({"market": market, "horizon": h, "band": band, "period": "all", "low_to_pp": lim[0], "mid_to_pp": lim[1], "promise_from_pp": 0.5, "promise_to_pp": 14.0,
                        "calls": calls, "symbols": 30, "days": 40 if band == "all" else 20, "first_call": "2026-06-28", "last_call": "2026-10-09", "scored_through": through,
                        "promised_pp": 4.0, "delivered_pp": delivered, "share_of_promise": 0.5, "rose_pct": rose, "index_symbol": "SPY", "index_pp": 1.0, "excess_pp": 1.0,
                        "beat_pct": beat, "reading": reading, "suffixes": suffix})
    return out


def page(rows=None, stamp="2026-11-10 03:10"):
    """The Forecast_Record tab as scripts/forecast_record.py writes it and the workbook gives it back."""
    return [[str(c) for c in r] for r in fr.page_rows(view() if rows is None else rows, stamp)]


def at(grid, name):
    head = next(n for n, r in enumerate(grid) if "Market" in r and "Horizon" in r)
    return head, grid[head].index(name)


def changed(name, value, row=1, grid=None):
    """The page with one cell of the table changed: `row` counts from the header (1 = US 1M all, 2 low, 3 mid, 4 high, 5 = US 3M all)."""
    g = copy.deepcopy(page() if grid is None else grid)
    head, c = at(g, name)
    g[head + row][c] = value
    return g


def dropped(*rows_):
    """The page without some rows of its table (counted from the header): what its producer wrote of them stays in the line."""
    g = page()
    head, _c = at(g, "Market")
    return [r for n, r in enumerate(g) if n - head not in rows_]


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
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")


def ledger(b, day=None):
    """The plan's rows of a day by their column's name."""
    head = b.tabs["_Daily_Plan"].values[0]
    return [dict(zip(head, r)) for r in b.tabs["_Daily_Plan"].values[1:] if day is None or str(r[0]) == day]


def kinds(b, day=None):
    return {r["Symbol"]: r["Kind"] for r in ledger(b, day)}


def picks(b, day=None):
    return [(r["Symbol"], r["Labels"]) for r in ledger(b, day) if r["Kind"] == "PICK"]


def held(b, now=NOW, day=TODAY):
    """What a receipt would hold against each list of the day: {source: [faults]} - [] is a day on whole evidence."""
    return R.record_faults(record(b), b.tabs["_Daily_Plan"].values, day, now + dt.timedelta(minutes=1), {}, [])


# ----------------------------------------------------------------------------- S1
def test_s1_the_page_its_writer_makes_is_whole_and_bound():
    st = pp.record_state(page(), NOW)
    assert st["whole"] and st["why"] == "" and st["faults"] == [] and st["missing"] == [] and st["twice"] == []
    assert (st["built"], st["through"], st["markets"], st["rows"], st["age_h"], st["sessions_behind"]) == ("2026-11-10T00:10:00Z", "2026-11-09", 1, 8, 6.83, 0)
    assert re.fullmatch(r"[0-9a-f]{64}", st["sha256"]) and re.fullmatch(r"[0-9a-f]{64}", st["keys"])
    assert "| 8 row(s), keys %s |" % st["keys"] in page()[1][0] and st["keys"] == fr.table_keys(fr.order_rows(view()))      # its producer says the same of its rows
    assert pp.record_state(page(), NOW)["sha256"] == st["sha256"] != pp.record_state(changed("Delivered %", "6.1", 4), NOW)["sha256"]      # any cell of the table
    two = pp.record_state(page(view() + view("Hong Kong", "HK", cuts={"1M": (3.0, 6.0), "3M": (8.0, 12.0)})), NOW)
    assert two["whole"] and (two["markets"], two["rows"]) == (2, 16)
    assert set(pp.RECORD_COLUMNS) <= set(fr.HEAD) and pp.READINGS == (FEW, LOST_MONEY, NO_INDEX, BEAT, BEHIND) and set(pp.RECORD_HORIZONS) == set(fr.HORIZON_ORDER)
    sql = (ROOT / "sql/bigquery/152_v_forecast_record.sql").read_text(encoding="utf-8")
    assert all("'%s'" % r in sql for r in pp.READINGS) and "g.calls < %d OR g.days < %d" % pp.RECORD_MIN in sql      # the five readings and the counts are the view's own


def test_s1_the_plan_reads_the_rows_that_were_judged_and_no_other():
    """P1-3 of fa11e129: the validator and the reader each found a table of their own. The state now carries what the plan reads."""
    st = pp.record_state(page(), NOW)
    assert st["table"] == dp.read_record(page())                             # on a whole page the two say the same, cell for cell
    assert st["table"]["cuts"][("US", "1M")] == CUTS["1M"] and st["table"]["rows"][("US", "1M", "high")]["reading"] == BEAT and st["table"]["suffix"] == {"US": "US"}
    assert pp.record_state(changed("Reading", "won", 4), NOW)["table"] == {}  # and a page that is not whole gives the plan nothing to read


def _without(grid, name):
    head, c = at(grid, name)
    return [r[:c] + r[c + 1:] if n >= head else r for n, r in enumerate(grid)]


def _renamed(grid, name, to):
    head, c = at(grid, name)
    return [[to if (n == head and i == c) else v for i, v in enumerate(r)] for n, r in enumerate(grid)]


def _gap(grid, after=1):
    head, _c = at(grid, "Market")
    return grid[: head + 1 + after] + [[]] + grid[head + 1 + after:]


def _line(old, new, grid=None):
    return [[c.replace(old, new) for c in r] for r in (page() if grid is None else grid)]


SECOND_HEADER = page()[:3] + [list(dp.RECORD_NEED)] + page()[3:]            # ChatGPT's sixth change: the reader's eight columns in row four
DAMAGE = {
    "the tab is not there": ([], "header is not in the page's first rows"),
    "a page of words": ([["nothing"], ["here"]], "header is not in the page's first rows"),
    "the suffix column is gone": (_without(page(), "Suffixes"), "lacks Suffixes"),
    "the suffix column has another name": (_renamed(page(), "Suffixes", "Sufixes"), "lacks Suffixes"),
    "the reading column is gone": (_without(page(), "Reading"), "lacks Reading"),
    "a column stands twice": (_renamed(page(), "Index %", "Beat %"), "stands twice: Beat %"),
    "a second header above the table": (SECOND_HEADER, "holds 2 header rows"),
    "the header far down the page": ([[""]] * 8 + page(), "header is not in the page's first rows"),
    "a blank row before the bands": (_gap(page()), "goes on after a row that ends it"),
    "a blank row before the three months": (_gap(page(), 4), "goes on after a row that ends it"),
    "a row without a horizon": (changed("Horizon", "", 2), "no market or no horizon"),
    "a row without a market": (changed("Market", "", 3), "no market or no horizon"),
    "a band that the reader skips": (changed("Band", "hgih", 4), "band or a period that the plan does not know"),
    "a period that the reader skips": (changed("Period", "al", 1), "band or a period that the plan does not know"),
    "a horizon that the record does not have": (changed("Horizon", "IM", 1), "horizon that the record does not have"),
    "one third twice": (changed("Band", "low", 3), "stand twice"),
    "calls that are no number": (changed("Calls", "120abc", 1), "should hold a number"),
    "calls that are no whole number": (changed("Calls", "12.5", 2), "should hold a number"),
    "a row of no calls": (changed("Calls", "0", 2), "should hold a number"),
    "days that are blank": (changed("Days", "", 2), "should hold a number"),
    "a result that is no number": (changed("Delivered %", "n/a", 4), "should hold a number"),
    "a third's edge that is no number": (changed("Low To %", "3.0%", 1), "should hold a number"),
    "a row without its result": (changed("Delivered %", "", 4), "without their result or their share"),
    "no share that rose": (changed("Rose %", "", 2), "without their result or their share"),
    "a share that rose of 110": (changed("Rose %", "110", 2), "outside 0 to 100"),
    "a share that beat of -1": (changed("Beat %", "-1", 3), "outside 0 to 100"),
    "no share that beat under a reading that speaks of the index": (changed("Beat %", "", 2), "without their result or their share"),
    "beat its index on 49 in 100": (changed("Beat %", "49", 4), "reading that their result does not give"),
    "a reading that is none of the five": (changed("Reading", "won", 4), "not one of the five"),
    "a blank reading": (changed("Reading", "", 2), "not one of the five"),
    "too few calls on 40 calls": (changed("Reading", FEW, 2), "not the one their counts give"),
    "a reading on 29 calls": (page([dict(r, calls=29) if r["band"] == "high" else dict(r, calls=109) if r["band"] == "all" else r for r in view()]), "not the one their counts give"),
    "lost money on a result of +6": (changed("Reading", LOST_MONEY, 4), "reading that their result does not give"),
    "made money on a result of -2": (changed("Delivered %", "-2", 3), "reading that their result does not give"),
    "the row of all calls is gone": (dropped(1), "thirds without the row of all calls"),
    "a third is gone and its calls stay in the row of all": (dropped(4), "their thirds do not add up to"),
    "a third's calls are another number": (changed("Calls", "41", 3), "their thirds do not add up to"),
    "the lower limit is blank on the row of all calls": (changed("Low To %", "", 1), "do not agree on the limits"),
    "the lower limit of one row is above the upper": (changed("Low To %", "9.9", 1), "do not agree on the limits"),
    "the limits of a market are out of order": (page(view(cuts={"1M": (4.2143, 2.6724), "3M": CUTS["3M"]})), "limits are out of order"),
    "an upper limit without a lower one": (page(view(cuts={"1M": (None, 4.2143), "3M": CUTS["3M"]}, thirds=(0, 0, 0))), "limits are out of order"),
    "a market without its suffixes": (changed("Suffixes", "", 1), "without their listing suffixes"),
    "no day it is scored through": (changed("Scored Through", "", 1), "without the day they are scored through"),
    "scored through tomorrow": (page(view(through="2026-11-11")), "later day than the cut's"),
    "scored through a later day than it was built": (page(stamp="2026-11-08 23:30"), "later day than the day it was built"),
    "the line and the rows on different days": (changed("Scored Through", "2026-11-08", 1, _line("through 2026-11-09", "through 2026-11-07")), "do not agree on the last scored day"),
    "a market less than the page says": (_line("1 market(s)", "2 market(s)"), "says 2 market(s) and its table holds 1"),
    "built after the cut": (page(stamp="2026-11-10 10:01"), "built after the cut"),
    "built 36 hours and a minute before the cut": (page(view(through="2026-11-08"), stamp="2026-11-08 21:59"), "more than the 36"),
    "no line of when it was built": ([r for r in page() if not r[0].startswith("Built ")], "does not say when it was built"),
    "two lines of when it was built": (page()[:2] + [page()[1]] + page()[2:], "says 2 times when it was built"),
    "a table without a row": (page()[: at(page(), "Market")[0] + 1], "holds no row"),
    "a page that does not say what its producer wrote": (_line(re.search(r"\| \d+ row\(s\), keys [0-9a-f]{64} ", page()[1][0]).group(0), ""), "does not say how many rows"),
    "a market and horizon gone without a trace": (dropped(5, 6, 7, 8), "producer wrote 8 row(s) with another digest than the 4"),
    "another row count in the line": (_line("| 8 row(s)", "| 9 row(s)"), "producer wrote 9 row(s)"),
}


@pytest.mark.parametrize("name", sorted(DAMAGE))
def test_s1_every_damage_has_a_word(name):
    grid, word = DAMAGE[name]
    st = pp.record_state(grid, NOW)
    assert st["whole"] is False and st["table"] == {} and word in " | ".join(st["faults"]) and st["why"] == st["faults"][0], st["faults"]


def test_s1_what_is_no_fault_of_a_record():
    few = [dict(r, calls=4, days=3, reading=FEW) if r["band"] == "high" else dict(r, calls=84) if r["band"] == "all" else r for r in view()]      # a third on too few calls
    sparse = view(thirds=(40, 40, 0))                                         # a third without a call has no row
    forward = view() + [dict(r, period="forward", calls=9, days=3, reading=FEW) for r in view() if r["band"] in ("all", "mid")]
    no_upper = view(cuts={"1M": (2.6724, None), "3M": (6.0638, None)}, thirds=(60, 60, 0))      # two thirds where the view has no upper limit
    no_limits = view(cuts={})                                                 # a market that was never cut into thirds: the row of all calls alone
    one_limit = view(cuts={"1M": (6.12, 6.12), "3M": (14.28, 14.28)})         # the two limits at one value, as the view has them for a market
    blank_share = [dict(r, share_of_promise=None, promised_pp=None) for r in view()]
    lost = view(low=-1.3, low_reading=LOST_MONEY)
    index_less = [dict(r, reading=NO_INDEX, beat_pct=None, index_pp=None, excess_pp=None) for r in view("Hong Kong", "HK")]      # P2-1: the producer's fifth reading
    zero = [dict(r, delivered_pp=0.0, reading=LOST_MONEY if r["band"] == "low" else r["reading"]) if r["band"] in ("low", "mid") else r for r in view()]      # 0.00 as shown: either
    for rows in (few, sparse, forward, no_upper, no_limits, one_limit, blank_share, lost, view() + index_less, zero, view() + view("Tadawul", "SR")):
        st = pp.record_state(page(rows), NOW)
        assert st["whole"], (rows[1], st["faults"])
    built_now = pp.record_state(page(stamp="2026-11-10 10:00"), NOW)             # the minute of the cut is not after it
    assert built_now["whole"] and pp.record_state(page(view(through="2026-11-10")), NOW)["whole"]
    edge = pp.record_state(page(view(through="2026-11-08"), stamp="2026-11-08 22:00"), NOW)      # 36 hours to the minute: inside (ruling d of fa11e129)
    assert edge["whole"] and edge["age_h"] == 36.0 == pp.RECORD_MAX_H and edge["sessions_behind"] == 1      # Monday 9 Nov closed since: said, not judged
    assert pp.record_state([list(r) + ["", ""] for r in page()], NOW)["whole"]      # blank cells to the right change nothing


@pytest.mark.parametrize("cell,number", [("72", 72.0), (72, 72.0), ("71.99", 71.99), ("0", 0.0), ("100", 100.0), ("1,234.5", 1234.5), ("\u22123.5", -3.5), ("-3.5", -3.5),
                                         ("72abc", None), ("", None), (None, None), ("5.00E+01", None), ("72 %", None), ("7 2", None), (True, None), (float("nan"), None),
                                         (float("inf"), None), ("1,2", None)])
def test_s1_a_number_is_the_whole_cell(cell, number):
    assert pp.whole_number(cell) == number


def test_s1_the_calendar_says_how_each_request_went_and_when_it_last_ran():
    ok = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", NO_DATE]]
    st = pp.calendar_state(ok, NOW)
    assert (st["said"], st["rows"], st["failed"], st["answers"], st["newest"], st["age_h"], st["fresh"], st["why"]) == (True, 2, 0, {"answered": 2}, "2026-11-09 15:16", 18.73, True, "")
    assert pp.calendar_state(ok)["fresh"] is False and pp.calendar_state(ok)["age_h"] is None      # without the cut's time nothing is called fresh
    bad = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", "eodhd via x [sync failed: provider error] +carried"],
           ["QQB.US", "", "", "", "", "", "provider error \u2014 blank dates [events unknown:earnings/ex-div]"], ["QQC.US", "", "", "", "", "", "provider disabled \u2014 blank dates"]]
    old = pp.calendar_state(bad, NOW)
    assert (old["rows"], old["failed"], old["answers"], old["fresh"]) == (3, 3, {"not said": 3}, False) and "42.7 hours before the cut: more than the 36" in old["why"]
    late = pp.calendar_state([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-10 10:01", ANSWERED]], NOW)
    assert late["fresh"] is False and late["why"] == "the calendar: its newest time is after the cut"
    only = pp.calendar_state([CAL_HEAD, ["QQA.US", "", "", "", "", "", NO_DATE]], NOW)      # a run in which no date came still has its time: each row says when it was asked
    assert (only["newest"], only["fresh"]) == ("2026-11-09 15:16", True)
    assert pp.calendar_state([CAL_HEAD, ["QQA.US", "", "", "", "", "", "eodhd via x [earnings: answered]"]], NOW)["why"] == "the calendar: it holds no time of its last run"
    assert pp.calendar_state([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]], NOW)["said"] is False and pp.calendar_state([], NOW)["fresh"] is False
    assert {"Source", "Updated At (Riyadh)"} <= set(pp.TABLES["Calendar_Events"]) and pp.table_state("Calendar_Events", ok)["whole"]
    assert pp.table_state("Calendar_Events", [CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]])["missing"] == ["Updated At (Riyadh)", "Source"]      # a page that cannot say is not whole
    t = "2026-11-09 15:16"
    for source, want in ((ANSWERED, ("answered", t, "", False)), ("x [earnings: failed at %s - timeout]" % t, ("failed", t, "timeout", False)), ("x [earnings: rejected at %s]" % t, ("rejected", t, "", False)),
                         ("x [earnings: not covered at %s - the provider does not cover the Saudi market] +carried" % t, ("not covered", t, "the provider does not cover the Saudi market", False)),
                         ("x [earnings: failed at %s - HTTP 503; date kept] +carried" % t, ("failed", t, "HTTP 503", True)), ("x [earnings: answered at %s; date kept] +carried" % t, ("answered", t, "", True)),
                         ("x [earnings: answered]", ("answered", None, "", False)), ("x [earnings: answered at 9 Nov]", ("not said", None, "", False)),      # a time that is none
                         ("x", ("not said", None, "", False)), ("", ("not said", None, "", False)), (None, ("not said", None, "", False)), ("x [earnings: won]", ("not said", None, "", False)),
                         ("x [earnings: answered at %s] [earnings: failed at %s - timeout]" % (t, t), ("not said", None, "", False))):      # two notes say nothing
        got = pp.earnings_answer(source)
        assert (got["outcome"], got["at"], got["why"], got["kept"]) == want, source
    assert pp.answer_age(t, NOW) == "" and pp.answer_age("2026-11-08 22:00", NOW) == "" and "36.0 hours before the cut" in pp.answer_age("2026-11-08 21:59", NOW)      # 36 hours: inside
    assert pp.answer_age("2026-11-10 10:01", NOW) == "its newest time is after the cut" and pp.answer_age(None, NOW) == pp.answer_age("9 Nov", NOW) == pp.answer_age(t, None) == "it holds no time of its last run"
    for source, want in ((ANSWERED, "eodhd via calendar_provider v1.5.0"), ("eodhd via x [events unknown:ex-div] [sync failed: provider error] +carried", "eodhd via x"),
                         ("fresh earnings: eodhd via new; carried ex-div: eodhd via old +carried", "eodhd via new"), ("fresh ex-div: eodhd via new; carried earnings: eodhd via old +carried", "eodhd via old"),
                         ("prior source unknown +carried", ""), ("provider error \u2014 blank dates", ""), ("Provider disabled \u2014 blank dates [events unknown:earnings]", ""), ("", ""), (None, "")):
        assert pp.earnings_source(source) == want, source


# ----------------------------------------------------------------------------- S2
def test_s2_with_the_record_whole_the_higher_third_takes_the_seat(monkeypatch, capsys):
    one_seat(monkeypatch)
    b = tabs()
    assert run(b, monkeypatch=monkeypatch) == 0
    out = capsys.readouterr().out
    assert [s for s, _l in picks(b)] == ["QQB.US"] and "forecast record whole: built 2026-11-10T00:10:00Z (6.83 h before the cut), scored through 2026-11-09 (0 US session(s) behind), 8 row(s)" in out
    assert "TECHNICAL DAY" not in out
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["whole"] is True and ev["required"] == {"primary": True, "rebound_list": False} and ev["mode"] == "enforce" and ev["faults"] == [] and ev["profit_test"] == "off"
    assert ev["columns"] == {"read": list(pp.RECORD_COLUMNS), "missing": [], "twice": []} and (ev["age_h"], ev["max_age_h"], ev["sessions_behind"]) == (6.83, 36.0, 0)
    st = pp.record_state(page(), NOW)
    assert (ev["built"], ev["through"], ev["rows"], ev["markets"]) == ("2026-11-10T00:10:00Z", "2026-11-09", 8, 1) and (ev["sha256"], ev["keys"]) == (st["sha256"], st["keys"])
    assert ev["applied"]["US|1M"] == {"cuts": [2.6724, 4.2143], "bands": {"all": [120, 40, 2.0, BEHIND], "low": [40, 20, 0.5, BEHIND], "mid": [40, 20, 1.5, BEHIND], "high": [40, 20, 6.0, BEAT]}}
    assert set(ev["applied"]) == {"US|1M", "US|3M"}
    seen = record(b)["cut"]["considered"]["primary"]
    assert seen["QQA.US"]["record"] == {"band": "low", "reading": BEHIND} and seen["QQB.US"]["record"] == {"band": "high", "reading": BEAT}
    assert record(b)["cut"]["disposition"] == pp.technical(record(b)["cut"]) == {"primary": ""} and held(b) == {"primary": []} and not any("forecast record" in l for _s, l in picks(b))


LOST = {"the tab is not there": False, "the suffix column is gone": _without(page(), "Suffixes"), "the suffix column has another name": _renamed(page(), "Suffixes", "Sufixes"),
        "a blank row before the bands": _gap(page()), "built after the cut": page(stamp="2026-11-10 10:01"), "scored through tomorrow": page(view(through="2026-11-11")),
        # ChatGPT's six on fa11e129, each of which gave the seat to the other name as an economic BUY without a fault:
        "the row of all calls is gone": dropped(1), "the high third is gone and its calls stay": dropped(4), "the horizon reads IM": changed("Horizon", "IM", 1),
        "the lower limit is blank": changed("Low To %", "", 1), "the lower limit is above the upper": changed("Low To %", "9.9", 1),
        "the high third reads lost money on +6": changed("Reading", LOST_MONEY, 4), "a second header in row four": SECOND_HEADER}


@pytest.mark.parametrize("name", sorted(LOST))
def test_s2_without_it_the_day_is_technical_and_the_other_name_is_no_pick(name, monkeypatch, capsys):
    """ChatGPT's case: both at 50, targets 70 and 60, one-month forecasts 51 and 55. The record absent or damaged gave QQA the seat as an
    economic BUY on whole evidence. 1.38.0 said so on the pick; after the review of fa11e129 the name is no pick at all."""
    one_seat(monkeypatch)
    b = tabs(forecast=LOST[name])
    assert run(b, monkeypatch=monkeypatch) == 0
    out, rows = capsys.readouterr().out, {r["Symbol"]: r for r in ledger(b)}
    assert kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and picks(b) == []
    assert "FORECAST RECORD NOT WHOLE" in out and "TECHNICAL DAY of the main list: the forecast record was not whole at the cut and a rule of the plan reads it: " in out
    assert "1 name(s) it would have picked are written as DIAGNOSTIC rows" in out and "CUT 2026-11-10" in out and "0 pick(s), 1 shown as diagnostic, 1 in the pipeline" in out
    a = rows["QQA.US"]
    assert pp.is_technical(a["Labels"]) and pp.is_technical(rows["QQB.US"]["Labels"]) and a["Labels"].startswith("TECHNICAL DAY of the main list - no recommendation, no size and no right of a kept pick tomorrow: ")
    assert (a["Qty"], a["Alloc SAR"], a["Risk SAR"], a["Status"]) == ("", "", "", "") and a["Entry"] and a["Stop"]      # its levels for a reader; nothing to execute
    assert "honest 1M" not in a["Labels"]                                     # none of a damaged record is used: no label of it either
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["whole"] is False and ev["why"] and ev["required"]["primary"] is True and ev["applied"] == {}
    said = record(b)["cut"]["disposition"]["primary"]
    assert said.startswith("the forecast record was not whole at the cut and a rule of the plan reads it: ") and ev["why"] in said and said == pp.technical(record(b)["cut"])["primary"]
    assert pp.matches(record(b), b.tabs["_Daily_Plan"].values, TODAY.isoformat()) == ""      # the chain itself is whole: the fault is the source's
    faults = held(b)["primary"]
    assert said in faults and any("the plan made no recommendation of this list" in w for w in faults)      # never a NO BUY of a list that decided nothing
    page_ = [" | ".join(str(c) for c in r) for r in b.tabs["Daily_Plan"].values]
    assert any(r.startswith("TODAY'S PICKS (0)") for r in page_) and any(r.startswith("TECHNICAL TODAY (1) \u2014 NOT PICKS") for r in page_)
    assert any("No recommendation today: the evidence of the list was not whole at the cut" in r for r in page_) and any("QQA.US" in r and "TECHNICAL DAY of the main list" in r for r in page_)


def test_s2_a_name_that_a_whole_record_does_not_measure_is_as_before(monkeypatch):
    one_seat(monkeypatch)
    b = tabs(Global_Markets=Sheet([HEAD, src("QQA.US", "50", "70", "", "Technology"), src("QQB.US", "50", "60", "", "Energy")]))      # no forecast price on the page
    assert run(b, monkeypatch=monkeypatch) == 0
    assert [s for s, _l in picks(b)] == ["QQA.US"] and "honest 1M: not measured (no 1M forecast price on its source page)" in picks(b)[0][1]
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["record"] is None and pp.technical(record(b)["cut"]) == {"primary": ""}
    other = tabs(forecast=page(view("Tadawul", "SR")))                         # a whole record that holds no call of this listing
    assert run(other, monkeypatch=monkeypatch) == 0 and pp.technical(record(other)["cut"]) == {"primary": ""} and record(other)["cut"]["evidence"]["forecast_record"]["applied"] == {}


def test_s2_the_record_holds_a_name_as_it_did(monkeypatch):
    one_seat(monkeypatch)
    b = tabs(forecast=page(view(low=-1.3, low_reading=LOST_MONEY)))
    assert run(b, monkeypatch=monkeypatch) == 0 and [s for s, _l in picks(b)] == ["QQB.US"]
    waits = {r["Symbol"]: r["Waiting For"] for r in ledger(b) if r["Kind"] == "PIPELINE"}
    assert waits == {"QQA.US": "the record: US buy calls like it lost money over 1M (-1.3% on 40 calls)"}


def test_s2_labels_alone_decide_nothing_and_an_empty_list_needs_no_record(monkeypatch):
    one_seat(monkeypatch, honest="observe")
    b = tabs(forecast=_gap(page()))
    assert run(b, monkeypatch=monkeypatch) == 0 and [s for s, _l in picks(b)] == ["QQA.US"]
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["required"] == {"primary": False, "rebound_list": False} and ev["whole"] is False and pp.technical(record(b)["cut"]) == {"primary": ""} and held(b) == {"primary": []}
    assert "honest 1M" in picks(b)[0][1] and "forecast record was not whole" not in picks(b)[0][1]      # 1.37.0 to the word
    monkeypatch.setenv("TFB_PLAN_HONEST", "off")
    quiet = tabs(forecast=False)
    assert run(quiet, monkeypatch=monkeypatch) == 0
    assert record(quiet)["cut"]["evidence"]["forecast_record"]["read"] is False and pp.technical(record(quiet)["cut"]) == {"primary": ""}
    monkeypatch.setenv("TFB_PLAN_HONEST", "enforce")
    empty = tabs(qual=[], forecast=False)                                      # no name was judged: NO BUY rests on no record
    assert run(empty, monkeypatch=monkeypatch) == 0 and record(empty)["cut"]["state"] == "empty"
    assert record(empty)["cut"]["evidence"]["forecast_record"]["required"]["primary"] is False and pp.source_faults(record(empty)) == {"primary": ""}


def test_s2_which_source_needs_the_record():
    whole = pp.record_state(page(), NOW)
    need = lambda k, primary, tried: dp.cut_evidence(dict(k, record_state=whole, record=whole["table"]), primary, {"tried": tried, "asked": ["FALA.US"]})["forecast_record"]["required"]  # noqa: E731
    test = {"honest": "observe", "reentry_test": "on", "reentry_basis": "profit"}
    assert need({"honest": "enforce"}, ["QQA.US"], 0) == {"primary": True, "rebound_list": False}
    assert need({"honest": "enforce"}, ["QQA.US"], 2) == {"primary": True, "rebound_list": False}      # the list reads labels only
    assert need(test, ["QQA.US"], 2) == {"primary": True, "rebound_list": True}
    assert need(test, [], 2) == {"primary": False, "rebound_list": True}
    assert need(dict(test, reentry_basis="price"), ["QQA.US"], 2) == {"primary": False, "rebound_list": False}
    assert need(dict(test, reentry_test="observe"), ["QQA.US"], 2) == {"primary": False, "rebound_list": False}      # P2-2 of fa11e129: a test that only observes binds nothing
    assert need(dict(test, reentry_test="observe", honest="enforce"), ["QQA.US"], 2) == {"primary": True, "rebound_list": False}
    assert need({"honest": "off"}, ["QQA.US"], 1) == {"primary": False, "rebound_list": False}
    assert dp.profit_needs_record(dict(test, reentry_test="observe")) and not dp.profit_decides(dict(test, reentry_test="observe")) and dp.profit_decides(test)      # it still reads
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
FRESH = pp.calendar_state(CAL_TWO, NOW)                                   # last run 9 Nov 15:16: 18.7 hours before the cut
STALE = pp.calendar_state([CAL_HEAD, ["QQZ.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED.replace("2026-11-09 15:16", "2026-11-08 15:16")]], NOW)      # 42.7 hours
SEEN = dt.datetime(2026, 11, 9, 15, 16, tzinfo=dp.RIYADH)
EVE, OLD = "2026-11-09 15:16", "2026-11-08 15:16"                         # 18.7 and 42.7 hours before the cut


def erow(date=None, count=None, outcome="answered", why="", kept=False, seen=SEEN, source="eodhd via calendar_provider v1.5.0", failed=False, at=EVE):
    return {"date": date, "count": count, "failed": failed, "answer": {"outcome": outcome, "at": at, "why": why, "kept": kept}, "seen": seen, "source": source}


@pytest.mark.parametrize("row,cal,state,eligible,failed,why", [
    (erow(D(2026, 12, 24), 44.0), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),
    (erow(D(2026, 11, 18)), FRESH, "CLEAR", True, False, "its next report is on 2026-11-18"),                     # 8 days: outside 0 to 7
    (erow(D(2026, 11, 17), 99.0), FRESH, "BLOCK", False, False, "its next report is on 2026-11-17"),               # the date speaks, not the count
    (erow(D(2026, 11, 10)), FRESH, "BLOCK", False, False, "its next report is on 2026-11-10"),
    (erow(None, 3.0), FRESH, "BLOCK", False, False, "the calendar counts 3 day(s) to its report"),                  # the 1.0.1 rule
    (erow(None, 0.0), FRESH, "BLOCK", False, False, "the calendar counts 0 day(s) to its report"),
    (erow(D(2026, 12, 24), outcome="failed", why="timeout", kept=True), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),      # P1-5: a kept date with its time and its source
    (erow(D(2026, 12, 24)), STALE, "CLEAR", True, False, "its next report is on 2026-12-24"),                      # and on an old calendar the same: it is an answer that was seen
    (erow(None), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report ahead"),     # an honest empty answer: on paper only
    (erow(D(2026, 11, 9), 3.0), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report after 2026-11-09"),
    (erow(None, 44.0), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report ahead"),      # a count cannot clear, and blocks nothing at 44
    (erow(None, outcome="rejected"), FRESH, "UNKNOWN", False, False, "the calendar's provider cannot answer for it (rejected)"),
    (erow(None, outcome="not covered", why="the provider does not cover the Saudi market"), FRESH, "UNKNOWN", False, False,
     "the calendar's provider cannot answer for it (not covered: the provider does not cover the Saudi market)"),
    (None, FRESH, "UNKNOWN", False, False, "the calendar was not asked about it: it was not on the calendar's pages when it last ran"),
    (erow(None, outcome="failed", why="timeout"), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (failed: timeout)"),
    (erow(None, outcome="not asked", why="the run's request limit was reached"), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (not asked: the run's request limit was reached)"),
    (erow(None, outcome="not said", at=None), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (not said)"),      # a row of a run before 1.3.4
    (erow(None, failed=True, outcome="not said", at=None), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (the run fetched nothing)"),
    (erow(None, at=OLD), FRESH, "UNKNOWN", False, True,
     "no date is known for it, and the calendar's word on it (answered) does not stand: it last ran 42.7 hours before the cut: more than the 36 that an answer may be old"),
    (erow(None, at="2026-11-10 10:01"), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: its newest time is after the cut"),
    (erow(None, at=None), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: it holds no time of its last run"),
    (erow(None, outcome="rejected", at=OLD), FRESH, "UNKNOWN", False, True,
     "no date is known for it, and the calendar's word on it (rejected) does not stand: it last ran 42.7 hours before the cut: more than the 36 that an answer may be old"),
    (None, STALE, "UNKNOWN", False, True, "the calendar holds no row for it, and the calendar: it last ran 42.7 hours before the cut: more than the 36 that an answer may be old"),
    (None, {}, "UNKNOWN", False, True, "the calendar holds no row for it, and the calendar does not say when it last ran"),
    (erow(D(2026, 12, 24), seen=None), FRESH, "UNKNOWN", False, True, "the calendar's date for it (2026-12-24) has no time before the cut, or no source: it clears nothing"),
    (erow(D(2026, 12, 24), source=""), FRESH, "UNKNOWN", False, True, "the calendar's date for it (2026-12-24) has no time before the cut, or no source: it clears nothing"),
    (erow(D(2026, 12, 24), seen=NOW + dt.timedelta(minutes=1)), FRESH, "UNKNOWN", False, True, "the calendar's date for it (2026-12-24) has no time before the cut, or no source: it clears nothing"),
    (erow(D(2026, 11, 14), seen=None, source=""), FRESH, "BLOCK", False, False,
     "its next report is on 2026-11-14 - a date without a time before the cut or without a source: it blocks, it could not clear")])
def test_s4_the_evidence_of_one_name(row, cal, state, eligible, failed, why):
    got = dp.earnings_evidence(row, TODAY, 7, cal, NOW)
    assert (got["state"], got["eligible"], got["failed"], got["why"]) == (state, eligible, failed, why)
    assert got["answer"] == (row or {"answer": {"outcome": "not said"}})["answer"]["outcome"] and got["state"] in dp.EARN_STATES == R.EARN_STATES
    assert got["asked"] == ((row or {}).get("answer") or {}).get("at")


def test_s4_the_calendar_reader_takes_the_time_the_source_and_the_answer():
    grid = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["qqb.us", "", 3, "", "", "", "Provider error \u2014 blank dates"],
            ["QQA.US", "2026-11-11", 1, "", "", "x", ANSWERED], ["QQC.US", "2026-12-01", 21, "", "", "9 Nov", "prior source unknown [earnings: failed - HTTP 503; date kept] +carried"]]
    got = dp.read_earnings(grid)
    assert got["QQA.US"] == erow(D(2026, 12, 24), 44.0) and got["QQB.US"] == erow(None, 3.0, outcome="not said", seen=None, source="", failed=True, at=None)      # the first row of a symbol speaks
    assert got["QQC.US"] == erow(D(2026, 12, 1), 21.0, outcome="failed", why="HTTP 503", kept=True, seen=None, source="", at=None)
    assert dp.read_earnings([]) == {} and dp.read_earnings([CAL_HEAD[:5], ["QQA.US", "", "", "", ""]])["QQA.US"]["answer"]["outcome"] == "not said"


def earn_cut(cal, monkeypatch, qual=TWO, **env):
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    for name, v in env.items():
        monkeypatch.setenv(name, v)
    b = tabs(qual=qual, forecast=False, cal=cal)
    assert run(b, monkeypatch=monkeypatch) == 0
    return b


def test_s4_the_rule_is_the_one_it_was_and_the_plan_says_what_it_knows(monkeypatch, capsys):
    cal = [CAL_HEAD, ["QQA.US", "2026-11-14", 4, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", NO_DATE]]
    b = earn_cut(cal, monkeypatch)
    rows = {r["Symbol"]: r for r in ledger(b)}
    assert (rows["QQA.US"]["Kind"], rows["QQA.US"]["Waiting For"]) == ("PIPELINE", "earnings in 4 day(s)")      # 0 to 7 days holds the name, as before
    assert rows["QQB.US"]["Kind"] == "PICK" and "earnings UNKNOWN: the calendar's provider was asked and names no report ahead - eligible on paper only, never for a funded purchase" in rows["QQB.US"]["Labels"]
    assert "earnings date not on the calendar" not in rows["QQB.US"]["Labels"]
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_needed"], seen["QQA.US"]["earn_seen"]) == ("BLOCK", False, True, "2026-11-09T12:16:00Z")
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"], seen["QQB.US"]["earn_answer"], seen["QQB.US"]["earn_asked"], seen["QQB.US"]["earn_kept"]) == (
        "UNKNOWN", False, True, "answered", EVE, False)
    cal_ev = record(b)["cut"]["evidence"]["calendar"]
    assert (cal_ev["fresh"], cal_ev["newest"], cal_ev["answers"], cal_ev["max_age_h"]) == (True, "2026-11-09 15:16", {"answered": 2}, 36.0)
    assert ("earnings evidence: calendar 2 row(s), last run 2026-11-09 15:16 (fresh); of 2 name(s) of the main list 0 CLEAR, 1 BLOCK, 1 UNKNOWN; 0 not eligible by rule, "
            "0 without an answer that was due (0 of them had to be judged)") in capsys.readouterr().out
    assert held(b) == {"primary": []}                                         # an unknown date on a calendar that answered is an observation


def test_s4_a_clear_date_says_nothing_and_a_name_nobody_asked_about_waits_by_rule(monkeypatch):
    b = earn_cut([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED]], monkeypatch)      # QQB came to the main page after the calendar ran
    rows = {r["Symbol"]: r for r in ledger(b)}
    assert rows["QQA.US"]["Kind"] == "PICK" and "earnings" not in rows["QQA.US"]["Labels"] and record(b)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "CLEAR"
    want = "not ready: its next report is not known - the calendar was not asked about it: it was not on the calendar's pages when it last ran"
    assert (rows["QQB.US"]["Kind"], rows["QQB.US"]["Waiting For"]) == ("PIPELINE", want) and tap.reason_class(want)[0] == tap.STRONG
    assert held(b) == {"primary": []} and record(b)["cut"]["disposition"] == {"primary": ""}      # a rule that turned a name away: the day stands
    turned = earn_cut([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", "eodhd via x [earnings: rejected at %s]" % EVE]], monkeypatch)
    assert kinds(turned) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(turned) == {"primary": []}
    assert "the calendar's provider cannot answer for it (rejected)" in {r["Symbol"]: r for r in ledger(turned)}["QQB.US"]["Waiting For"]


def test_s4_an_answer_that_is_not_needed_spoils_no_day(monkeypatch):
    """The earnings answer of a name that another rule had already turned away changes nothing: a list is technical for what it had to judge."""
    monkeypatch.setenv("TFB_PLAN_FUNDABLE_CCY", "USD")
    sar = src("2222.SR", "30", "40", "31", "Energy")
    sar[HEAD.index("Currency")] = "SAR"
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["2222.SR", "", "", "", "", "", "eodhd via x [earnings: failed at %s - timeout]" % EVE]]
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(qual=[TWO[0], qrow(2, "2222.SR", "Energy", 20.0, "")], forecast=False, cal=cal, Global_Markets=Sheet([HEAD, SOURCES[1], sar]))
    assert run(b, monkeypatch=monkeypatch) == 0
    seen = record(b)["cut"]["considered"]["primary"]["2222.SR"]
    assert (seen["earn"], seen["earn_failed"], seen["earn_needed"]) == ("UNKNOWN", True, False)
    assert "currency SAR is not fundable" in {r["Symbol"]: r for r in ledger(b)}["2222.SR"]["Waiting For"]
    assert kinds(b)["QQA.US"] == "PICK" and record(b)["cut"]["disposition"] == {"primary": ""} and held(b) == {"primary": []}


def test_s4_a_calendar_whose_provider_failed_is_no_clearance(monkeypatch, capsys):
    """ChatGPT: an economic BUY with evidence PASS although the calendar's own source said that its provider had failed."""
    failed = "provider error \u2014 blank dates [events unknown:earnings/ex-div]"
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", "eodhd via x [sync failed: provider error] +carried"], ["QQB.US", "", "", "", "", "", failed]]
    b = earn_cut(cal, monkeypatch)
    rows = {r["Symbol"]: r for r in ledger(b)}
    assert kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"}                # QQA's date is an answer that was seen; the list that had to judge QQB decided nothing
    assert rows["QQB.US"]["Waiting For"] == "not ready: its next report is not known - the calendar's request for it gave no answer (the run fetched nothing)"
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"]) == ("CLEAR", False, "UNKNOWN", True, True)
    assert record(b)["cut"]["evidence"]["calendar"]["failed"] == 2 and "1 without an answer that was due (1 of them had to be judged)" in capsys.readouterr().out
    word = "a name was to be judged on an earnings calendar that gave no answer for it: no clearance and no turning away rests on that"
    assert record(b)["cut"]["disposition"] == {"primary": word} and word in held(b)["primary"]
    assert all(pp.is_technical(r["Labels"]) for r in ledger(b))


def _synced(prior_rows, source, symbols=("QQA.US", "QQB.US"), fresh=None, asked=None):
    """The calendar page after one run of the sync on `prior_rows`: its header and the rows build_rows() writes."""
    prior = sync.parse_prior([list(sync.HEADERS)] + prior_rows)
    names, ctx, carried, _fill, _res = sync.apply_sticky(list(symbols), fresh or {}, prior)
    return [list(sync.HEADERS)] + sync.build_rows(names, ctx, source, carried, asked)


def test_s4_a_failed_run_says_so_on_the_rows_it_carries():
    """Codex P2 on #1359: a failed sync that carries every row forward wrote no "provider error" anywhere: a name with a carried ex-dividend date
    and no earnings date read "eodhd [events unknown:earnings] +carried", UNKNOWN on a calendar that had answered."""
    far, soon, old = (dt.date.today() + dt.timedelta(days=40)).isoformat(), (dt.date.today() + dt.timedelta(days=12)).isoformat(), "eodhd via calendar_provider v1.4.0"
    before = [["QQA.US", far, 40, "", "", "2026-11-08 15:16", old], ["QQB.US", "", "", soon, 12, "2026-11-08 15:16", old + " [events unknown:earnings]"]]
    failed = _synced(before, "provider error \u2014 blank dates")
    assert [r[6] for r in failed[1:]] == [old + " [events unknown:ex-div] [sync failed: provider error] +carried", old + " [events unknown:earnings] [sync failed: provider error] +carried"]
    assert [r[1:6] for r in failed[1:]] == [[far, 40, "", "", "2026-11-08 15:16"], ["", "", soon, 12, "2026-11-08 15:16"]]      # the dates, the counts and their time stay
    assert pp.calendar_state(failed)["failed"] == 2 and [x["failed"] for x in dp.read_earnings(failed).values()] == [True, True]
    assert all(pp.calendar_failed(s) for s in ("provider error \u2014 blank dates", "Provider disabled \u2014 blank dates", "x [sync failed: provider disabled] +carried"))
    assert not any(pp.calendar_failed(s) for s in (old, old + " +carried", old + " [events unknown:earnings] +carried", "", None, "the provider error log"))
    off = _synced(before, "provider disabled \u2014 blank dates")
    assert off[2][6] == old + " [events unknown:earnings] [sync failed: provider disabled] +carried"
    again = _synced(failed[1:], "provider error \u2014 blank dates")              # a second failed run: one note, not two
    assert [r[6] for r in again[1:]] == [r[6] for r in failed[1:]]
    healed = _synced(failed[1:], old, fresh={"QQA.US": {"next_earnings_date": far}})      # the next run that answers drops the note
    assert healed[1][6] == old + " [events unknown:ex-div]" and healed[2][6] == old + " [events unknown:earnings] +carried"
    assert pp.calendar_state(healed)["failed"] == 0
    other = _synced(before, "latest provider failed")                          # only the two words that the sync itself writes
    assert "sync failed" not in other[1][6] + other[2][6]
    assert sync.build_rows(["QQC.US"], {}, "provider error \u2014 blank dates")[0][6] == "provider error \u2014 blank dates [events unknown:earnings/ex-div]"      # a row without a date: as it was


def test_s4_each_row_says_how_its_own_request_went():
    """run_calendar_sync 1.3.4: the note of this run, on every row, before "+carried"; the next run drops it as it drops the others."""
    far, new = (dt.date.today() + dt.timedelta(days=40)).isoformat(), "eodhd via calendar_provider v1.5.0"
    plain = lambda cell: re.sub(r" at 20\d\d-\d\d-\d\d \d\d:\d\d", " at T", cell)  # noqa: E731  (the time of a run is the machine's)
    before = [["QQA.US", far, 40, "", "", "2026-11-08 15:16", new + " [events unknown:ex-div] [earnings: answered at 2026-11-08 15:16]"]]
    asked = {"QQA.US": {"outcome": "failed", "why": "timeout"}, "QQB.US": {"outcome": "answered", "why": ""}, "QQC.US": {"outcome": "rejected", "why": "the provider does not know its code"},
             "QQD.US": {"outcome": "not asked", "why": "the run's request limit was reached"}, "QQE.US": {"outcome": "not covered", "why": "it has no code; at [the] provider"}, "QQF.US": {"outcome": "odd"}}
    got = _synced(before, new, symbols=("QQA.US", "QQB.US", "QQC.US", "QQD.US", "QQE.US", "QQF.US", "QQG.US"), fresh={"QQB.US": {"next_earnings_date": far}}, asked=asked)
    assert [plain(r[6]) for r in got[1:]] == [
        new + " [events unknown:ex-div] [earnings: failed at T - timeout; date kept] +carried",      # an earlier answer's date, its time and its source: this run's request failed
        new + " [events unknown:ex-div] [earnings: answered at T]",
        new + " [events unknown:earnings/ex-div] [earnings: rejected at T]",
        new + " [events unknown:earnings/ex-div] [earnings: not asked at T - the run's request limit was reached]",
        new + " [events unknown:earnings/ex-div] [earnings: not covered at T - it has no code, at the provider]",      # no bracket and no semicolon of another's reaches the note
        new + " [events unknown:earnings/ex-div] [earnings: not said at T]",
        new + " [events unknown:earnings/ex-div] [earnings: not asked at T - it is not on the pages of this run]"]
    said = pp.earnings_answer(got[1][6])
    assert got[1][5] == "2026-11-08 15:16" and (said["outcome"], said["why"], said["kept"]) == ("failed", "timeout", True) and pp.earnings_source(got[1][6]) == new
    assert said["at"] == got[2][5] and dt.datetime.strptime(said["at"], "%Y-%m-%d %H:%M")      # the time of the run: the one its dated rows are stamped with
    again = _synced([list(r) for r in got[1:]], new, symbols=("QQA.US",), fresh={"QQA.US": {"next_earnings_date": far}}, asked={"QQA.US": {"outcome": "answered", "why": ""}})
    assert plain(again[1][6]) == new + " [events unknown:ex-div] [earnings: answered at T]"      # one note, this run's own
    assert _synced(before, new, symbols=("QQA.US",))[1][6] == new + " [events unknown:ex-div] +carried"      # a run that cannot say per symbol writes 1.3.3's rows
    for said, kept, want in ((None, False, " [earnings: not said at 2026-11-09 15:16]"), ({"outcome": "answered", "why": "by the Yahoo fallback"}, True, " [earnings: answered at 2026-11-09 15:16; date kept]"),
                             ({"outcome": "FAILED", "why": "HTTP 503"}, False, " [earnings: failed at 2026-11-09 15:16 - HTTP 503]"), ({"outcome": "failed"}, False, " [earnings: failed at 2026-11-09 15:16]")):
        assert sync._earnings_note(said, kept, "2026-11-09 15:16") == want
    assert sync._earnings_note({"outcome": "answered"}, False) == " [earnings: answered]"      # without a time it gives none: a reader holds that for no answer that stands


def test_s4_a_calendar_without_its_source_column_is_not_whole(monkeypatch):
    b = earn_cut([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""], ["QQB.US", "2026-12-28", 48, "", ""]], monkeypatch)
    assert record(b)["cut"]["evidence"]["calendar"]["said"] is False and "Calendar_Events" in pp.tables_fault(record(b)["cut"]["tables"])
    assert set(kinds(b).values()) == {"PIPELINE"} and picks(b) == [] and "Calendar_Events" in record(b)["cut"]["disposition"]["primary"]      # a table that is not whole: no pick of the list
    assert all("has no time before the cut, or no source: it clears nothing" in r["Waiting For"] and pp.is_technical(r["Labels"]) for r in ledger(b))


def test_s4_without_the_record_of_the_cut_the_plan_reads_as_1370(monkeypatch):
    """TFB_PLAN_PUBLICATION off (the code's default, every older suite): no evidence is asked for, the old label, no state, no diagnostic row."""
    p = dp.decide(dp.read_qualified(board(qual=TWO)), dp.read_sources([SOURCES]), {}, lots(), 500000.0, 2, K(picks=2))
    assert all("earnings date not on the calendar" in c["labels"] and "earn" not in c for c in p["picks"]) and len(p["picks"]) == 2
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    b = tabs(forecast=False, cal=[CAL_HEAD, ["QQA.US", "", "", "", "", "", "provider error \u2014 blank dates"]])
    assert run(b, on="", monkeypatch=monkeypatch) == 0 and set(kinds(b).values()) == {"PICK"} and pp.TAB not in b.tabs
    assert all("earnings date not on the calendar" in l and "TECHNICAL" not in l for _s, l in picks(b)) and dp.knobs()["evidence"] is False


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
    assert "the forecast record was not whole at the cut and a rule of the plan reads it: the table goes on after a row that ends it" in got["sources"]["primary"]["faults"]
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
    assert pp.technical(dict(lost, quality="VERIFIED"))["rebound_list"] == "it is bought from with the seats that the main list leaves, and that list's evidence was not whole"      # and the plan says so at the cut
    calm = dict(lost, sources={"primary": dict(T.WHOLE), "rebound_list": {"mode": "on", "whole": True, "why": "", "said": "the market's state does not buy the list"}})
    assert day(calm)[0] == {"primary": "technical", "rebound_list": "NO BUY"}      # a list that was not asked depended on no seat


def test_s5_a_cut_that_does_not_say_is_held_as_one_that_needed_it():
    assert day({"evidence": None})[0] == {"primary": "technical", "rebound_list": "technical"}      # a cut of daily_plan 1.37.0
    assert "the cut does not say what its forecast record was" in day({"evidence": {"calendar": {"said": True}}})[1]["sources"]["primary"]["faults"]


def test_s5_the_earnings_evidence_of_the_main_list():
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "earn": "CLEAR", "earn_failed": False, "earn_needed": True}
    seen = lambda **x: {"considered": {"primary": {"QQA.US": ok, "QQZ.US": dict(ok, **x)}, "rebound_list": {"QQF.US": {"price": 30.0, "quote_at": "2027-01-04T07:55:00Z"}}}}  # noqa: E731
    assert day(seen())[0] == day(seen(earn="UNKNOWN"))[0] == day(seen(earn="BLOCK"))[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    assert day(seen(earn="UNKNOWN", earn_failed=True, earn_needed=False))[0] == {"primary": "BUY", "rebound_list": "NO BUY"}      # another rule had turned the name away
    word = "a name was to be judged on an earnings calendar that gave no answer for it: no clearance and no turning away rests on that"
    for needed in (True, None):                                               # a cut that does not say whether it was needed is held as one that needed it
        cut_ = seen(earn="UNKNOWN", earn_failed=True, earn_needed=needed)
        if needed is None:
            del cut_["considered"]["primary"]["QQZ.US"]["earn_needed"]
        days, got = day(cut_)
        assert days == {"primary": "technical", "rebound_list": "NO BUY"} and word in got["sources"]["primary"]["faults"], needed
    for odd in ({"earn": None}, {"earn": "clear"}, {"earn": ""}):
        assert "the cut does not say what the earnings evidence of a candidate was" in day(seen(**odd))[1]["sources"]["primary"]["faults"], odd
    assert R.EARN_STATES == dp.EARN_STATES


def test_s5_the_receipt_and_the_plan_are_one_word_on_a_technical_list():
    why = "the forecast record was not whole at the cut and a rule of the plan reads it: x"
    lost = evidence(whole=False, why="x", required={"primary": True, "rebound_list": False})
    label = pp.technical_label("primary", why)
    shown = [T.row("QQA.US", kind=DIAG, status="", labels=label, Qty=""), T.row("QQP.US", "PIPELINE", "", labels=label)]
    days, got = day(dict(lost, disposition={"primary": why, "rebound_list": ""}), shown)
    assert days == {"primary": "technical", "rebound_list": "NO BUY"} and got["sources"]["primary"]["bought"] == 0
    assert [x["decision"] for x in got["sources"]["primary"]["decisions"]] == ["NO DECISION", "NO BUY"]
    faults = got["sources"]["primary"]["faults"]
    assert why in faults and any(w.startswith("the plan made no recommendation of this list") for w in faults) and not any("the cut's own word" in w or "a row says" in w for w in faults)
    # a diagnostic row on a cut whose evidence gives no reason: still no NO BUY, and the two do not agree
    days, got = day({"disposition": {"primary": "", "rebound_list": ""}}, [T.row("QQA.US", kind=DIAG, status="", labels=label, Qty=""), T.row("QQP.US", "PIPELINE", "")])
    assert days["primary"] == "technical" and any(w.startswith("the plan made no recommendation of this list") for w in got["sources"]["primary"]["faults"])
    # the cut's own word against its evidence, a label on a row of a list that was whole, a diagnostic row with a status
    assert any("the cut's own word on which list was technical" in w for w in day({"disposition": {"primary": "x", "rebound_list": ""}})[1]["faults"])
    assert any("a row says that its list's day is technical" in w for w in day(None, [T.row(), T.row("QQP.US", "PIPELINE", "", labels=label)])[1]["sources"]["primary"]["faults"])
    odd = day(dict(lost, disposition={"primary": why, "rebound_list": ""}), [T.row("QQA.US", kind=DIAG, status="OPEN", labels=label, Qty=""), T.row("QQP.US", "PIPELINE", "", labels=label)])[1]
    assert any("a diagnostic row carries a status" in w for w in odd["sources"]["primary"]["faults"])
    second = T.row("QQF.US", kind=DIAG, status="", labels=pp.technical_label("rebound_list", "y") + " \u00b7 " + T.SECOND, Rank=901, Qty="")
    assert R.source_of(second["Labels"]) == "rebound_list"                    # a diagnostic row of the second list is held against that list


# ----------------------------------------------------------------------------- T1
def two_days(monkeypatch, first_record, day1=(77, 80), day2=(68, 80)):
    """ChatGPT's two days on one seat: QQA and QQB at `day1` scores, then at `day2`; the record of day one is `first_record`."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    qual = lambda a, b_: [scored(a), scored(b_, "QQB.US", 2, "Energy")]  # noqa: E731
    b = tabs(qual=qual(*day1), forecast=first_record)
    assert run(b, monkeypatch=monkeypatch) == 0
    next_ = NOW + dt.timedelta(days=1)
    b.tabs["Top_10_Investments"] = Sheet(board(line=OK_LINE.replace("2026-11-10", "2026-11-11"), qual=qual(*day2)))
    b.tabs["Forecast_Record"] = Sheet(page(view(through="2026-11-10"), stamp="2026-11-11 03:10"))
    b.tabs["Global_Markets"] = Sheet([HEAD] + [[c.replace("2026-11-10 06:30:00", "2026-11-11 06:30:00") for c in r] for r in SOURCES[1:]])
    b.tabs["Calendar_Events"] = Sheet([CAL_HEAD] + [[c.replace("2026-11-09 15:16", "2026-11-10 15:16") if isinstance(c, str) else c for c in r] for r in CAL_TWO[1:]])
    assert run(b, now=next_, monkeypatch=monkeypatch) == 0
    return b, next_


def test_t1_a_technical_pick_is_no_kept_pick_the_next_day(monkeypatch):
    """P1-1 of fa11e129. 10 Nov: 77 and 80, the record missing - QQA, technical. 11 Nov: 68 and 80, the record whole - QQA took the seat as
    an economic BUY, kept at the lower level by a day that had recommended nothing. With the day before whole, QQB had it."""
    b, next_ = two_days(monkeypatch, False)
    assert kinds(b, "2026-11-10") == {"QQA.US": DIAG, "QQB.US": "PIPELINE"}
    assert kinds(b, "2026-11-11") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}
    waits = {r["Symbol"]: r["Waiting For"] for r in ledger(b, "2026-11-11")}
    assert "under the entry level 72" in waits["QQA.US"]                      # a new name at 68: not the 67 of a pick that stays
    assert record(b)["cut"]["disposition"] == {"primary": ""} and held(b, next_, TODAY + dt.timedelta(days=1)) == {"primary": []}
    control, _n = two_days(monkeypatch, None)                                 # the day before whole: QQB on both days, and day two is the same decision
    assert kinds(control, "2026-11-10") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"} and kinds(control, "2026-11-11") == kinds(b, "2026-11-11")
    kept, _n = two_days(monkeypatch, None, day1=(60, 80), day2=(60, 68))      # and a pick of a whole day does stay down to 67, as it did
    assert kinds(kept, "2026-11-11")["QQB.US"] == "PICK"
    lost, _n = two_days(monkeypatch, False, day1=(60, 80), day2=(60, 68))     # the same two days with day one technical: 68 is a new name under 72
    assert kinds(lost, "2026-11-10")["QQB.US"] == DIAG and kinds(lost, "2026-11-11") == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"}


def older(label=""):
    """Yesterday's ledger rows: QQA as it would have been picked, QQB waiting - with or without the technical label."""
    base = dict(dict.fromkeys(dp.LEDGER_HEADERS, ""), **{"Plan Date": "2026-11-09", "Cut At (Riyadh)": "2026-11-09 10:00", "Source Render": "2026-11-09 09:38", "Cut Quality": "VERIFIED"})
    pick = dict(base, Kind=DIAG if label else "PICK", Rank=1, Symbol="QQA.US", Ccy="USD", Entry=50.0, Stop=46.0, Qty="" if label else 33, Labels=label, Status="" if label else "OPEN")
    wait = dict(base, Kind="PIPELINE", Rank=2, Symbol="QQB.US", Ccy="USD", Entry=50.0, Labels=label, **{"Waiting For": "the day's seats are taken"})
    return [list(dp.LEDGER_HEADERS)] + [[d[h] for h in dp.LEDGER_HEADERS] for d in (pick, wait)]


def test_t1_nothing_of_a_technical_day_reaches_the_next_cut(monkeypatch, capsys):
    """The kept pick, the kept size and the days of the confirm history all read the ledger: none of them takes a row of a technical list."""
    label = pp.technical_label("primary", "the forecast record was not whole at the cut and a rule of the plan reads it: x")
    seen = {}

    def spy(qualified, sources, cal, lots_, cash, mps, k, prior_picks=()):
        if not seen:                                                          # the cut's own call: a later pass of the same run is another question
            seen.update(prior=list(prior_picks), sizes=dict(k.get("prior_sizes") or {}), history={d: sorted(n) for d, n in (k.get("confirm_history") or {}).items()})
        return real(qualified, sources, cal, lots_, cash, mps, k, prior_picks=prior_picks)
    real = dp.decide
    monkeypatch.setattr(dp, "decide", spy)
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    for rows, want in ((older(), {"prior": ["QQA.US"], "sizes": {"QQA.US": 33.0}, "history": {"2026-11-09": ["QQA.US", "QQB.US"]}}),
                       (older(label), {"prior": [], "sizes": {}, "history": {"2026-11-09": []}})):      # the day stands in the history as one on which no name was listed
        seen.clear()
        b = tabs(forecast=False, _Daily_Plan=Sheet(rows))
        assert run(b, monkeypatch=monkeypatch) == 0 and seen == want, rows[1][4]
    assert dp.confirm_read("QQB.US", "USD", {"2026-11-09": []}, TODAY, 1) == (0, 1) and dp.confirm_read("QQB.US", "USD", {"2026-11-09": ["QQB.US"]}, TODAY, 1) == (1, 1)
    assert dp.entry_reads(ledger_dicts(older(label))) == {}                   # and what a profit test reads of an earlier entry is a bought PICK's alone


def ledger_dicts(grid):
    return [dict(zip(grid[0], r)) for r in grid[1:]]


def test_t1_no_reader_of_the_ledger_takes_a_diagnostic_row_for_a_pick():
    label = pp.technical_label("primary", "x")
    grid = older(label)
    grid[1][0] = grid[2][0] = TODAY.isoformat()
    plan = tap.read_plan(grid, TODAY)
    assert plan["picks"] == [] and [p["symbol"] for p in plan["pipeline"]] == ["QQB.US"] and plan["is_today"]      # the action page: no step to buy it
    assert [(r["symbol"], r["kind"]) for r in paper_book.parse_ledger(grid)] == [("QQB.US", "PIPELINE")]      # the paper book: no recommendation to follow
    rows = ledger_dicts(grid)
    assert dp.money_line(rows, "x").startswith("Planned 0 SAR over the picks")
    dp.refresh_status(rows, {"QQA.US": {"price": 50.0}}, {}, {}, TODAY, 7, "2026-11-10 10:05")
    assert rows[0]["Status"] == "" and dp.fill_notes(rows, {("QQA.US", TODAY.isoformat()): {"price": 50.0}}) == 0      # no status, no fill note: the broker's own lots are read elsewhere
    src_ = (ROOT / "scripts").glob("*.py")
    readers = {p.name for p in src_ if '"PICK"' in p.read_text(encoding="utf-8") and "_Daily_Plan" in p.read_text(encoding="utf-8")}
    assert {"exit_plan.py", "today_action_plan.py", "paper_book.py", "consistency_check.py", "pre_open_check.py", "decision_receipt.py"} <= readers      # each reads Kind PICK by name
    assert pp.DIAGNOSTIC not in ("PICK", "PIPELINE") and pp.is_technical(label) and not pp.is_technical("SECOND SOURCE - x") and not pp.is_technical("")
    assert pp.is_technical(pp.technical_label("rebound_list", "a \u00b7 b")) and " \u00b7 " not in pp.technical_label("rebound_list", "a \u00b7 b")      # one label, whatever the reason holds


def test_t1_the_second_list_is_technical_with_the_first_and_alone(monkeypatch):
    """The rebound list buys with the seats that the main list leaves: a main list without its evidence leaves it none to decide on. A
    rebound list that alone was not whole takes nothing from the main list."""
    whole = {"quality": "VERIFIED", "sources": {"primary": dict(T.WHOLE), "rebound_list": dict(T.listed(), read=1)}, "evidence": copy.deepcopy(T.EVIDENCE)}
    assert pp.technical(whole) == {"primary": "", "rebound_list": ""}
    first = copy.deepcopy(whole)
    first["evidence"]["forecast_record"].update(whole=False, why="x", required={"primary": True, "rebound_list": False})
    assert pp.technical(first)["rebound_list"].startswith("it is bought from with the seats that the main list leaves") and pp.technical(first)["primary"]
    second = copy.deepcopy(whole)
    second["sources"]["rebound_list"].update(whole=False, why="its table is damaged")
    assert pp.technical(second) == {"primary": "", "rebound_list": "the rebound list was not whole at the cut: its table is damaged"}
    assert pp.technical(dict(whole, quality="UNVERIFIED")) == dict.fromkeys(("primary", "rebound_list"), "the main page's source pages were not verified at the cut")
    assert "Market_Leaders" in pp.technical(dict(whole, tables={"Global_Markets": {"whole": True}}))["primary"]      # a table that the plan reads was not whole
    off = dict(whole, sources={"primary": dict(T.WHOLE, whole=False), "rebound_list": {"mode": "off"}})
    assert pp.technical(off) == {"primary": "the main page's table was not whole at the cut"}      # a list that is switched off is not in it
    rows = dp.ledger_rows({"picks": [pick_("QQA.US", 1), pick_("QQF.US", 901, rebound=True)], "pipeline": [dict(pick_("QQP.US", 2), waiting="cash")]}, "2026-11-10", "c", "r", "VERIFIED",
                          {"rebound_list": "its table is damaged"})
    assert [(r[6], r[4], pp.is_technical(r[22]), r[14]) for r in rows] == [("QQA.US", "PICK", False, 10), ("QQF.US", DIAG, True, ""), ("QQP.US", "PIPELINE", False, "")]
    assert R.source_of(rows[1][22]) == "rebound_list" and rows[1][22].startswith("TECHNICAL DAY of the rebound list")
    both = dp.ledger_rows({"picks": [pick_("QQA.US", 1)], "pipeline": [dict(pick_("QQP.US", 2), waiting="cash")]}, "2026-11-10", "c", "r", "VERIFIED", {"primary": "x"})
    assert [(r[4], pp.is_technical(r[22])) for r in both] == [(DIAG, True), ("PIPELINE", True)]
    assert dp.ledger_rows({"picks": [pick_("QQA.US", 1)], "pipeline": []}, "2026-11-10", "c", "r", "VERIFIED")[0][4] == "PICK"      # without a reason: as it was


def pick_(sym, rank, rebound=False):
    c = {"rank": rank, "symbol": sym, "entry": 50.0, "price": 50.0, "zone_low": 48.5, "zone_high": 50.5, "qty": 10, "alloc_sar": 1875.0, "stop": 46.0, "tp1": 55.0, "tp2": 60.0,
         "risk_sar": 150.0, "labels": ["SECOND SOURCE - the rebound list of 2026-11-09, place 1"] if rebound else []}
    return dict(c, rebound={"list": 1}) if rebound else c


# ----------------------------------------------------------------------------- T2
def provider(monkeypatch, respond):
    """calendar_provider with its HTTP answered by `respond`: the real requests, batches and error handling."""
    monkeypatch.setattr(cp, "_client", lambda: httpx.AsyncClient(transport=httpx.MockTransport(respond)))
    monkeypatch.setattr(cp, "is_enabled", lambda: True)
    monkeypatch.setattr(cp, "_flag_enabled", lambda: True)
    monkeypatch.setattr(cp, "_api_key", lambda: "synthetic")
    monkeypatch.setattr(cp, "_today", lambda: TODAY)
    monkeypatch.setattr(cp, "_yahoo_fallback_enabled", lambda: False)

    async def no_dividends(_symbols, *a, **k):
        return {}
    monkeypatch.setattr(cp, "fetch_next_exdiv_map", no_dividends)


class CalBook:
    """The workbook as run_calendar_sync.main() uses it: two decision pages and the calendar's tab."""

    class Tab:
        def __init__(self, values, fail=None):
            self.values, self.fail, self.row_count, self.col_count, self.writes = values, fail, 1000, 7, 0

        def get(self, _range):
            if self.fail:
                raise self.fail
            return [list(r) for r in self.values]

        def update(self, values, range_name, value_input_option):
            self.values, self.writes = [list(r) for r in values], self.writes + 1

        def freeze(self, rows):
            pass

        def resize(self, **kw):
            pass

    def __init__(self, main=("QQA.US", "QQB.US"), held_=("QQH.US",), calendar=None, fail=None):
        self.tabs = {"Top_10_Investments": self.Tab([["Symbol"]] + [[s] for s in main], fail), "My_Portfolio": self.Tab([["Symbol"]] + [[s] for s in held_]),
                     "Calendar_Events": self.Tab(calendar if calendar is not None else [list(sync.HEADERS)])}

    def worksheet(self, name):
        return self.tabs[name]


def synced(monkeypatch, respond, capsys=None, **kw):
    """One run of the calendar's sync on the provider's real code: (exit code, the tab as the plan will read it, its writes). The time that
    a run stamps is the machine's own: it is set to the evening before the cut."""
    provider(monkeypatch, respond)
    wb = CalBook(**kw)
    monkeypatch.setattr(sync, "_open_book", lambda: wb)
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY - dt.timedelta(days=1))
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.delenv("TFB_CALENDAR_PAGES", raising=False)
    code = sync.main(["--write"])
    tab = wb.tabs["Calendar_Events"]
    eve = lambda c: re.sub(r"20\d\d-\d\d-\d\d \d\d:\d\d", lambda m: "2026-11-09 15:16" if m.group(0) > "2026-11-11" else m.group(0), c) if isinstance(c, str) else c  # noqa: E731
    grid = [[eve(c) for c in r] for r in tab.values if any(r)]
    return code, grid, tab.writes


def earnings(payload=None, status=200, error=None):
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        if error:
            raise error("synthetic", request=request)
        return httpx.Response(status, json=payload, request=request)
    return respond


DATES = {"type": "Earnings", "earnings": [{"code": "QQA.US", "report_date": "2026-12-24"}, {"code": "QQH.US", "report_date": "2026-12-01"}]}


@pytest.mark.parametrize("name,respond,answer,day_", [
    ("an honest empty list", earnings({"type": "Earnings", "earnings": []}), "answered", "economic"),
    ("a list that names QQA alone", earnings(DATES), "answered", "economic"),
    ("a timeout", earnings(error=httpx.ReadTimeout), "failed - timeout", "technical"),
    ("an error object in a 200", earnings({"error": "synthetic limit"}), "failed - not an earnings list", "technical"),
    ("a 200 that is null", earnings(None), "failed - not an earnings list", "technical"),
    ("a 503", earnings({"x": 1}, status=503), "failed - HTTP 503", "technical")])
def test_t2_the_provider_the_sync_the_plan_and_the_receipt_together(name, respond, answer, day_, monkeypatch):
    """P1-2 of fa11e129: a timeout and an error object gave the same economic BUY as an honest empty answer. The provider absorbed the
    failure before the sync could mark it."""
    code, grid, writes = synced(monkeypatch, respond)
    assert code == 0 and writes == 1 and [r[0] for r in grid[1:]] == ["QQA.US", "QQB.US", "QQH.US"]
    notes = {r[0]: pp.earnings_answer(r[6]) for r in grid[1:]}
    assert all(("%s - %s" % (n["outcome"], n["why"]) if n["why"] else n["outcome"]) == answer for n in notes.values()), notes
    dated = name == "a list that names QQA alone"
    assert grid[1][1:3] == (["2026-12-24", 45] if dated else ["", ""]) and grid[2][1] == ""
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]
    if day_ == "economic":
        assert kinds(b) == {"QQA.US": "PICK", "QQB.US": "PICK"} and held(b) == {"primary": []} and record(b)["cut"]["disposition"] == {"primary": ""}
        assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_answer"]) == ("UNKNOWN", False, "answered") and seen["QQA.US"]["earn"] == ("CLEAR" if dated else "UNKNOWN")
        assert "eligible on paper only, never for a funded purchase" in dict(picks(b))["QQB.US"]
    else:
        assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"} and picks(b) == []
        assert all((seen[s]["earn"], seen[s]["earn_failed"], seen[s]["earn_needed"]) == ("UNKNOWN", True, True) for s in seen)
        word = "a name was to be judged on an earnings calendar that gave no answer for it: no clearance and no turning away rests on that"
        assert record(b)["cut"]["disposition"] == {"primary": word} and word in held(b)["primary"] and all(pp.is_technical(r["Labels"]) for r in ledger(b))


def test_t2_a_code_that_the_provider_does_not_know_is_turned_away_by_rule(monkeypatch):
    """With the 404 split on, one unknown code is found and named: the provider cannot answer for it. The others of its batch were answered."""
    async def respond(request):
        if "/calendar/earnings" not in str(request.url.path):
            return httpx.Response(200, json=[], request=request)
        codes = str(request.url.params.get("symbols")).split(",")
        return httpx.Response(404, json={}, request=request) if "QQB.US" in codes else httpx.Response(200, json=DATES, request=request)
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "on")
    code, grid, _w = synced(monkeypatch, respond)
    notes = {r[0]: pp.earnings_answer(r[6])["outcome"] for r in grid[1:]}
    assert code == 0 and notes == {"QQA.US": "answered", "QQB.US": "rejected", "QQH.US": "answered"}
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)
    assert kinds(b) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(b) == {"primary": []}
    monkeypatch.setenv("TFB_CALENDAR_SPLIT_404", "off")                       # without the split a 404 names nobody: the whole batch has no answer
    _c, whole_batch, _w = synced(monkeypatch, respond)
    assert {pp.earnings_answer(r[6])["outcome"] + pp.earnings_answer(r[6])["why"] for r in whole_batch[1:]} == {"failedHTTP 404"}


def test_t2_a_page_of_the_calendar_that_cannot_be_read_stops_its_run(monkeypatch, capsys):
    """P1-2, the fourth case: the main page's harvest failed, the portfolio's succeeded, and the tab was replaced by the calendar of the
    portfolio alone - an economic BUY of the main page's names on no answer at all."""
    yesterday = [list(sync.HEADERS), ["QQA.US", "2026-12-24", 46, "", "", OLD, ANSWERED.replace(EVE, OLD)], ["QQB.US", "", "", "", "", "", NO_DATE.replace(EVE, OLD)]]
    code, grid, writes = synced(monkeypatch, earnings(DATES), calendar=[list(r) for r in yesterday], fail=RuntimeError("synthetic"))
    err = capsys.readouterr().err
    assert code == 2 and writes == 0 and grid == yesterday                    # nothing fetched, nothing written: the last whole run stands, with its own times
    assert "ERROR: cannot read page Top_10_Investments (RuntimeError)" in err and "try 2 of 3" in err and "the tab is left as the last whole run wrote it" in err
    b = earn_cut([CAL_HEAD] + [list(r) for r in grid[1:]], monkeypatch)       # the next cut, 42.7 hours after that run
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"]) == ("CLEAR", False)      # its date is an answer that was seen, with its time and its source
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"]) == ("UNKNOWN", True, True) and "42.7 hours before the cut" in seen["QQB.US"]["earn_why"]
    assert kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and held(b)["primary"]      # technical for the names it covers no longer
    none = earn_cut([CAL_HEAD], monkeypatch)                                  # and a calendar that was never written: nobody was answered
    assert set(kinds(none).values()) == {"PIPELINE"} and "Calendar_Events" in record(none)["cut"]["disposition"]["primary"] and held(none)["primary"]
    missing = CalBook()
    missing.tabs["Top_10_Investments"].fail = type("WorksheetNotFound", (Exception,), {})("gone")
    monkeypatch.setattr(sync, "_open_book", lambda: missing)
    assert sync.main(["--write"]) == 2 and "try 2 of 3" not in capsys.readouterr().err      # a page that is not there is not tried again


def test_t2_what_the_provider_says_of_each_request(monkeypatch):
    provider(monkeypatch, earnings(DATES))
    dates, asked = cp._run_sync(cp.fetch_earnings_report(["QQA.US", "qqb.us", "2222.SR", ""]))
    assert dates == {"QQA.US": "2026-12-24"} == cp._run_sync(cp.fetch_earnings_map(["QQA.US", "qqb.us", "2222.SR", ""]))      # the dates are fetch_earnings_map's own
    assert asked == {"QQA.US": {"outcome": "answered", "why": ""}, "QQB.US": {"outcome": "answered", "why": ""},
                     "2222.SR": {"outcome": "not covered", "why": "the provider does not cover the Saudi market"}}
    ctx, said = cp.fetch_event_context_report_sync(["QQA.US", "QQB.US"])
    assert ctx == cp.fetch_event_context_sync(["QQA.US", "QQB.US"]) and said == {"earnings": {s: {"outcome": "answered", "why": ""} for s in ("QQA.US", "QQB.US")}}
    monkeypatch.setattr(cp, "is_enabled", lambda: False)
    assert cp._run_sync(cp.fetch_earnings_report(["QQA.US"])) == ({}, {"QQA.US": {"outcome": "not asked", "why": "the provider is switched off or has no key"}})
    monkeypatch.setattr(cp, "_flag_enabled", lambda: False)
    assert cp.fetch_event_context_report_sync(["QQA.US"])[1] == {"earnings": {"QQA.US": {"outcome": "not asked", "why": "the calendar is switched off"}}}
    for exc, want in ((httpx.ReadTimeout("x"), "timeout"), (httpx.ConnectTimeout("x"), "timeout"), (ValueError("x"), "not an earnings list"), (RuntimeError("secret=abc"), "RuntimeError")):
        assert cp._why_failed(exc) == want                                    # never the error's own text: it can hold an address
    assert cp._earnings_items({"earnings": []}) == [] and cp._earnings_items([1]) == [1]
    for odd in ({"error": "x"}, {"earnings": None}, None, "text", 5):
        with pytest.raises(ValueError):
            cp._earnings_items(odd)


# ----------------------------------------------------------------------------- T3 (the six changes are in LOST above: each is now a technical day)
def test_t3_the_producer_binds_the_rows_it_wrote(monkeypatch):
    rows = fr.order_rows(view())
    keys = fr.table_keys(rows)
    assert keys == pp.record_keys([(r["market"], r["horizon"], r["band"], r["period"], r["calls"]) for r in rows]) and keys != fr.table_keys(rows[:-1]) != fr.table_keys(list(reversed(rows)))
    assert keys != fr.table_keys([dict(r, calls=r["calls"] + 1) if n == 0 else r for n, r in enumerate(rows)])      # a count is in it
    assert keys == fr.table_keys([dict(r, delivered_pp=9.9, reading="x") for r in rows])      # a result is not: the page's own digest holds every cell
    line = page()[1][0]
    m = pp._BUILT.match(line)
    assert m and (m.group(4), m.group(5)) == ("8", keys) and fr.__version__ == "1.0.2" and "forecast_record 1.0.2" in line
    old = pp._BUILT.match("Built 2026-11-10 03:10 Riyadh | forecast_record 1.0.1 | v_forecast_record | 1 market(s), calls scored through 2026-11-09 | the Daily Plan reads")
    assert old and old.group(4) is None                                       # a page of 1.0.1 is read, and says nothing of its rows: no record for a rule
    many = fr.page_rows([dict(r, market="M%03d" % n) for n in range(60) for r in view()], "2026-11-10 03:10")      # more rows than the page takes
    assert "| %d row(s), keys " % fr.MAX_ROWS in many[1][0] and pp._BUILT.match(many[1][0]).group(5) == fr.table_keys(fr.order_rows([dict(r, market="M%03d" % n) for n in range(60) for r in view()])[:fr.MAX_ROWS])


# ----------------------------------------------------------------------------- T4
ENTRY = {"date": "2026-09-01", "rose": 50.0, "beat": 50.0, "calls": 90}


def reading(rose=55.0, beat=52.0, calls=120, reading_=BEHIND, honest=0.5):
    return {"h": "1M", "market": "US", "promise": 2.0, "honest": honest, "band": "low", "why": "",
            "row": {"market": "US", "horizon": "1M", "band": "low", "calls": calls, "days": 40, "delivered": honest, "promised": 4.0, "rose": rose, "beat": beat, "index": "SPY", "reading": reading_}}


@pytest.mark.parametrize("name,now,then,verdict,fault,words", [
    ("ChatGPT's first row: 55 and 52 at or below the last buy, needs 65", reading(), None, "FAIL", "", "only 55% of buy calls like it rose (needs 65%)"),
    ("the share that rose is not there", reading(rose=None), None, "FAIL", "has no share that rose", "the test could not be made"),
    ("the share that beat is not there", reading(beat=None), None, "FAIL", "has no share that beat its index", "the test could not be made"),
    ("the share that rose is 110", reading(rose=110.0), None, "FAIL", "is not between 0 and 100", "the test could not be made"),
    ("the share that beat is -3", reading(rose=70.0, beat=-3.0), None, "FAIL", "is not between 0 and 100", "the test could not be made"),
    ("the share of the losing entry is 400", reading(rose=70.0), dict(ENTRY, rose=400.0), "FAIL", "kept from the losing entry is not between 0 and 100", "the test could not be made"),
    ("no index to beat: a whole row that says so", reading(rose=70.0, beat=None, reading_=NO_INDEX), None, "FAIL", "", "the record has no index to set buy calls like it against"),
    ("a name that the record does not measure", dict(reading(), honest=None, row=None, why="too few scored US 1M buy calls"), None, "UNREAD", "", "does not measure buy calls like it"),
    ("no record at all", None, None, "UNREAD", "", "does not measure buy calls like it"),
    ("too few calls for the test", reading(rose=70.0, calls=12), None, "UNREAD", "", "holds only 12 buy call(s) like it (needs 20)"),
    ("70 and 52 pass", reading(rose=70.0), None, "PASS", "", "70% of 120 buy calls like it rose and 52% beat SPY")])
def test_t4_a_number_of_the_profit_test_that_is_not_there_is_no_pass(name, now, then, verdict, fault, words):
    """P1-4 of fa11e129: bought at 60, sold at a loss, now 50, a third of 120 calls. 55 and 52 failed as it should; a blank share that rose, a
    blank share that beat and a share of 110 each read 'not read' and bought."""
    k = K(reentry_test="on", reentry_basis="profit")
    got = dp.profit_reading(now, then, 50.0, 60.0, "", k)
    assert (got["verdict"], fault in got["fault"], bool(got["fault"]) == bool(fault)) == (verdict, True, True) and words in got["words"], got
    assert dp.profit_test(now, then, 50.0, 60.0, "", k) == (got["verdict"], got["words"])      # the old pair is the reading's own
    assert (got["floor"], got["beat_min"], got["margin"], got["low"]) == (65.0 if not then else 55.0, 50.0, 10.0, True)      # the level that applied, whatever became of it
    assert (got["rose"], got["beat"], got["calls"]) == (((now or {}).get("row") or {}).get("rose"), ((now or {}).get("row") or {}).get("beat"), ((now or {}).get("row") or {}).get("calls") or 0)


def back_after_a_loss(monkeypatch, forecast, mode="on", honest="off"):
    """QQA alone on the main page: bought at 60 on 1 Sep, sold at a loss on 1 Oct, now 50 with a one-month forecast of 51 - the low third."""
    for name, v in (("TFB_PLAN_PICKS", "1"), ("TFB_PLAN_HONEST", honest), ("TFB_PLAN_REENTRY", "observe"), ("TFB_PLAN_REENTRY_TEST", mode), ("TFB_PLAN_REENTRY_BASIS", "profit"),
                    ("GITHUB_SHA", "c0ffee")):
        monkeypatch.setenv(name, v)
    head = list(pp.TABLES["_Portfolio_CostBasis"])
    sold = dict(dict.fromkeys(head, ""), **{"Symbol": "QQA.US", "Ccy": "USD", "Status": "Inactive", "Buy Date": "2026-09-01", "Buy Price": 60, "Shares": 10, "Sell Date": "2026-10-01",
                                           "Realized G/L SAR": -375, "FX\u2192SAR": 3.75})
    b = tabs(qual=[TWO[0]], forecast=forecast, cal=[CAL_TWO[0], CAL_TWO[1]], _Portfolio_CostBasis=Sheet([head, [sold[h] for h in head]]),
             Global_Markets=Sheet([HEAD, SOURCES[1]]))
    assert run(b, monkeypatch=monkeypatch) == 0
    return b


def low_third(**change):
    return page([dict(r, **change) if (r["horizon"], r["band"]) == ("1M", "low") else r for r in view()])


def test_t4_the_test_on_the_page_and_in_the_record_of_the_cut(monkeypatch):
    b = back_after_a_loss(monkeypatch, None)                                  # 55 and 52: it needs 65 - NO BUY, on whole evidence
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]["retest"]
    assert kinds(b) == {"QQA.US": "PIPELINE"} and held(b) == {"primary": []} and record(b)["cut"]["disposition"] == {"primary": ""}
    assert seen == {"verdict": "FAIL", "rose": 55.0, "beat": 52.0, "calls": 40, "reading": BEHIND, "floor": 65.0, "beat_min": 50.0, "margin": 10.0, "then_rose": None, "then_date": None,
                    "low": True, "fault": "", "decides": True}
    assert "re-entry test: the chance of profit is not clearly higher - only 55% of buy calls like it rose (needs 65%)" in ledger(b)[0]["Waiting For"]
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["required"]["primary"] is True and ev["profit_test"] == "on" and ev["mode"] == "off"      # the test reads the record with the labels off
    passed = back_after_a_loss(monkeypatch, low_third(rose_pct=70.0))
    assert kinds(passed) == {"QQA.US": "PICK"} and record(passed)["cut"]["considered"]["primary"]["QQA.US"]["retest"]["verdict"] == "PASS" and held(passed) == {"primary": []}


@pytest.mark.parametrize("name,change", [("the share that rose is blank", {"rose_pct": None}), ("the share that beat is blank", {"beat_pct": None}), ("the share that rose is 110", {"rose_pct": 110.0})])
def test_t4_the_three_damaged_cases_are_technical(name, change, monkeypatch, capsys):
    b = back_after_a_loss(monkeypatch, low_third(**change))
    assert kinds(b) == {"QQA.US": DIAG} and picks(b) == [] and "FORECAST RECORD NOT WHOLE" in capsys.readouterr().out      # the table that holds the share is not whole: no pick
    said = record(b)["cut"]["disposition"]["primary"]
    assert said.startswith("the forecast record was not whole at the cut and a rule of the plan reads it: ") and said in held(b)["primary"] and pp.is_technical(ledger(b)[0]["Labels"])
    assert record(b)["cut"]["considered"]["primary"]["QQA.US"]["retest"]["verdict"] == "UNREAD"      # no number of a damaged record was used


def test_t4_a_fault_of_the_test_itself_is_a_fault_of_the_day_only_when_the_test_decides():
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "earn": "CLEAR", "earn_failed": False, "earn_needed": True}
    test = {"verdict": "FAIL", "rose": None, "beat": 52.0, "calls": 120, "fault": "the record's row of calls like it has no share that rose", "decides": True}
    seen = lambda t, list_=None: {"considered": {"primary": {"QQA.US": dict(ok, retest=t)}, "rebound_list": list_ or {}}}  # noqa: E731
    word = "a name back after a loss was to be judged by a profit test whose numbers were not there"
    days, got = day(seen(test))
    assert days == {"primary": "technical", "rebound_list": "NO BUY"} and word in got["sources"]["primary"]["faults"]
    assert day(seen(dict(test, fault="")))[0]["primary"] == "BUY" and day(seen(None))[0]["primary"] == "BUY"
    assert pp.names_fault(seen(dict(test, decides=False)), "primary") == "" and pp.names_fault(seen(test), "primary") == word      # P2-2: a test that observes binds nothing
    second = T.row("QQF.US", labels=T.SECOND, Rank=901)                       # and on the second pass: the rebound list's own day
    list_ = {"QQF.US": {"price": 30.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "retest": test}}
    cut_ = dict(seen(None, list_), sources={"primary": dict(T.WHOLE), "rebound_list": dict(T.listed(), read=1)})
    assert day(cut_, [T.row(), second])[0] == {"primary": "BUY", "rebound_list": "technical"}
    got = dp.evidence_of(["QQA.US"], {}, {}, {"QQA.US": {"retest_read": dict(dp.profit_reading(reading(rose=None), None, 50.0, 60.0, "", K()))}}, {"reentry_test": "observe"})
    assert got["QQA.US"]["retest"]["decides"] is False and got["QQA.US"]["retest"]["fault"] and dp.evidence_of(["QQA.US"], {}, {}, {"QQA.US": {}}, {})["QQA.US"]["retest"] is None


def test_t4_an_observing_test_on_a_missing_record_binds_nothing(monkeypatch):
    """P2-2 of fa11e129: with the labels off and the profit test observing, a missing record made the main list's day technical."""
    b = back_after_a_loss(monkeypatch, False, mode="observe")
    ev = record(b)["cut"]["evidence"]["forecast_record"]
    assert ev["required"] == {"primary": False, "rebound_list": False} and ev["profit_test"] == "observe" and ev["whole"] is False
    assert kinds(b) == {"QQA.US": "PICK"} and held(b) == {"primary": []} and "[observe] re-entry test: not read" in picks(b)[0][1]
    decides = back_after_a_loss(monkeypatch, False, mode="on")                # the same record under a test that decides: no decision
    assert kinds(decides) == {"QQA.US": DIAG} and held(decides)["primary"]


# ----------------------------------------------------------------------------- T5
@pytest.mark.parametrize("name,seen_at,source,want", [
    ("seen the evening before, from a named source", "2026-11-09 15:16", "eodhd via calendar_provider v1.5.0 [sync failed: provider disabled] +carried", "CLEAR"),
    ("seen a minute after the cut", "2026-11-10 10:01", "eodhd via calendar_provider v1.5.0 [sync failed: provider disabled] +carried", "technical"),
    ("no time of when it was seen", "", "eodhd via calendar_provider v1.5.0 [sync failed: provider disabled] +carried", "technical"),
    ("a time that is no time", "9 Nov", "eodhd via calendar_provider v1.5.0 [sync failed: provider disabled] +carried", "technical"),
    ("a time, and no source that can be named", "2026-11-09 15:16", "prior source unknown [sync failed: provider disabled] +carried", "technical"),
    ("a time, and the words of a run that fetched nothing for a source", "2026-11-09 15:16", "provider disabled \u2014 blank dates +carried", "technical")])
def test_t5_a_kept_date_clears_only_with_its_time_and_its_source(name, seen_at, source, want, monkeypatch):
    """P1-5 of fa11e129: the provider switched off, a cut at 10:00 on 10 Nov, a kept date of 10 Dec. Seen at 10:01 that day, seen at no time,
    and from no source that could be named, it read CLEAR and bought."""
    cal = [CAL_HEAD, ["QQA.US", "2026-12-10", 30, "", "", seen_at, source], ["QQB.US", "2026-12-28", 48, "", "", "2026-11-09 15:16", ANSWERED]]
    b = earn_cut(cal, monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    if want == "CLEAR":
        assert (seen["earn"], seen["earn_failed"], seen["earn_seen"]) == ("CLEAR", False, "2026-11-09T12:16:00Z") and kinds(b)["QQA.US"] == "PICK" and held(b) == {"primary": []}
    else:
        assert (seen["earn"], seen["earn_failed"], seen["earn_needed"]) == ("UNKNOWN", True, True) and "has no time before the cut, or no source: it clears nothing" in seen["earn_why"]
        assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": DIAG} and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]


def test_t5_a_near_date_blocks_whatever_stands_behind_it(monkeypatch):
    cal = [CAL_HEAD, ["QQA.US", "2026-11-14", 4, "", "", "", "prior source unknown [sync failed: provider disabled] +carried"], ["QQB.US", "2026-12-28", 48, "", "", "2026-11-09 15:16", ANSWERED]]
    b = earn_cut(cal, monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_failed"]) == ("BLOCK", False) and "it blocks, it could not clear" in seen["earn_why"]
    assert {r["Symbol"]: r["Waiting For"] for r in ledger(b)}["QQA.US"] == "earnings in 4 day(s)" and kinds(b)["QQB.US"] == "PICK" and held(b) == {"primary": []}


# ----------------------------------------------------------------------------- S6
def test_s6_pins_and_ci():
    assert (dp.__version__, pp.__version__, R.__version__, sync.__version__, cp.__version__, fr.__version__) == ("1.38.0", "1.1.0", "1.0.2", "1.3.4", "1.5.0", "1.0.2")
    assert "[SELECTION-EVIDENCE]" in dp.__doc__ and "fa11e129" in dp.__doc__ and "fa11e129" in pp.__doc__ and "fa11e129" in R.__doc__
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert all(p in pins for p in ('("daily_plan", "1.38.0", ', '("plan_publication", "1.1.0", ', '("decision_receipt", "1.0.2", ', '("run_calendar_sync", "1.3.4", ',
                                   '("forecast_record", "1.0.2", ', '("core.providers.calendar_provider", "__version__", "1.5.0",'))
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_evidence.py" in ci and "VERSION 1.1.234" in ci
    workflow = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_SELECTION" not in workflow and "TFB_PLAN_PUBLICATION: ${{ vars.TFB_PLAN_PUBLICATION || 'on' }}" in workflow      # no setting was added: the record of the cut is the switch
    sheet = (ROOT / "docs/evidence/TFB_Commit_Sheet_daily_plan_1.38.0_selection_evidence_2026-12-23.md").read_text(encoding="utf-8")
    assert "1.38.0" in sheet and "Rollback" in sheet and "fa11e129" in sheet
