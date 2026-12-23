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
  T2 the provider, the calendar's run, the plan and the receipt together: tests/test_calendar_request_outcomes.py (it needs the HTTP
     library that the provider imports, which this suite's job does not install)
  T3 the forecast table: ChatGPT's six changes that each gave the seat to the other name, and what its producer says of its own rows
  T4 the profit test: a share that is not there or is no share is no pass; the numbers it was read on are in the record of the cut;
     a test that only observes binds nothing
  T5 a date that an earlier run saw: its time not after the cut, its source named - or it clears nothing
  S6 pins and CI
After ChatGPT's review of that correction (5b57d31b: the five passed; ten more cases and its rulings g to o), in the same sections:
  T1 P1-1, P1-2 a kept pick needs the day before's ACCEPTED decision - an empty or technical day in between, a PICK row that the day's
     decision does not hold and a day that the receipt holds technical give nothing; what the tab holds of the day before; the receipt
     holds the cut to the right it kept on.  P1-3 a row of a technical day is no order of any paper arm
  T3 P1-8 the producer's digest binds every cell that the plan reads; a suffix belongs to one market.  P1-10 one instant for the cut
  T4 P1-9 a row that says "no index read" never passes, and one that contradicts itself is a fault of the record
  S4, T5 P1-6, P1-7, P2, rulings i to k: a page is read whole or not at all; the earnings date has its own time (36 hours, the last
     included; carrying renews nothing); a time that is no time; a name without a row waits by rule only on a calendar that is shown
     to be the whole work of one run (P1-4, P1-5 and that record end to end: tests/test_calendar_request_outcomes.py)
"""
from __future__ import annotations

import copy
import datetime as dt
import re

import pytest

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


RUN_TAB = pp.producer_tab("calendar_sync")


def made(cal, at="2026-11-09T12:17:00Z", pages=("Top_10_Investments", "My_Portfolio"), reports=True, **change):
    """The record that the calendar's run leaves of the page `cal` (_Run_calendar_sync): written a minute after its notes' time, 9 Nov
    15:16 Riyadh - 18.7 hours before the cut."""
    when = dt.datetime.strptime(at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
    said = dict({"harvest": {"at": "2026-11-09 15:16", "pages": {p: 2 for p in pages}, "symbols": 2, "keys": "ab" * 32, "reports": reports}}, **change)
    return pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, when, cal, said)


def tabs(qual=TWO, forecast=None, cal=CAL_TWO, run_of=True, **over):
    """run_of: the calendar's run left its record of the page (the default); False: it left none; a grid: that record."""
    all_ = {"Top_10_Investments": Sheet(board(qual=qual)), "Global_Markets": Sheet(SOURCES), "Market_Leaders": Sheet(LEADERS), "Calendar_Events": Sheet(cal),
            "Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"])]), "_Portfolio_CostBasis": Sheet([list(pp.TABLES["_Portfolio_CostBasis"])])}
    if forecast is not False:
        all_["Forecast_Record"] = Sheet(page() if forecast is None else forecast)
    if run_of is not False:
        all_[RUN_TAB] = Sheet(made(cal) if run_of is True else run_of)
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
    bad = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", "eodhd via calendar_provider v1.4.0 [sync failed: provider error] +carried"],
           ["QQB.US", "", "", "", "", "", "provider error \u2014 blank dates [events unknown:earnings/ex-div]"], ["QQC.US", "", "", "", "", "", "provider disabled \u2014 blank dates"]]
    old = pp.calendar_state(bad, NOW)
    assert (old["rows"], old["failed"], old["answers"], old["fresh"]) == (3, 3, {"not said": 3}, False) and "42.7 hours before the cut: more than the 36" in old["why"]
    late = pp.calendar_state([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-10 10:01", ANSWERED]], NOW)
    assert late["fresh"] is False and late["why"] == "the calendar: its newest time is after the cut"
    only = pp.calendar_state([CAL_HEAD, ["QQA.US", "", "", "", "", "", NO_DATE]], NOW)      # a run in which no date came still has its time: each row says when it was asked
    assert (only["newest"], only["fresh"]) == ("2026-11-09 15:16", True)
    assert pp.calendar_state([CAL_HEAD, ["QQA.US", "", "", "", "", "", "eodhd via calendar_provider v1.5.0 [earnings: answered]"]], NOW)["why"] == "the calendar: it holds no time of its last run"
    for odd in ("2026-11-31 15:16", "2026-11-09 18:60"):                      # P2 of 5b57d31b: a time that is no time is a fault, not an error
        st = pp.calendar_state([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", odd, ANSWERED], ["QQB.US", "", "", "", "", "", NO_DATE.replace("2026-11-09 15:16", odd)]], NOW)
        assert (st["fresh"], st["why"], st["newest"]) == (False, "the calendar: it holds 2 time(s) that are no time", "2026-11-09 15:16"), odd
        assert pp.answer_age(odd, NOW) == "its time is no time" and pp.when_riyadh(odd) is None
    kept = pp.calendar_state([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "x", ANSWERED.replace("]", "; date kept from 2026-11-31 15:16]")]], NOW)
    assert kept["fresh"] is False and "1 time(s) that are no time" in kept["why"]      # the time a date was kept from is a time of the page too
    assert pp.calendar_state([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]], NOW)["said"] is False and pp.calendar_state([], NOW)["fresh"] is False
    assert {"Source", "Updated At (Riyadh)"} <= set(pp.TABLES["Calendar_Events"]) and pp.table_state("Calendar_Events", ok)["whole"]
    assert pp.table_state("Calendar_Events", [CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""]])["missing"] == ["Updated At (Riyadh)", "Source"]      # a page that cannot say is not whole
    t, t0 = "2026-11-09 15:16", "2026-11-08 15:16"
    for source, want in ((ANSWERED, ("answered", t, "", False, None)), ("x [earnings: failed at %s - timeout]" % t, ("failed", t, "timeout", False, None)), ("x [earnings: rejected at %s]" % t, ("rejected", t, "", False, None)),
                         ("x [earnings: not covered at %s - the provider does not cover the Saudi market] +carried" % t, ("not covered", t, "the provider does not cover the Saudi market", False, None)),
                         ("x [earnings: failed at %s - HTTP 503; date kept] +carried" % t, ("failed", t, "HTTP 503", True, None)), ("x [earnings: answered at %s; date kept] +carried" % t, ("answered", t, "", True, None)),
                         ("x [earnings: failed at %s - HTTP 503; date kept from %s] +carried" % (t, t0), ("failed", t, "HTTP 503", True, t0)),      # the time of the answer that first gave the date
                         ("x [earnings: not listed at %s; date kept from %s] +carried" % (t, t0), ("not listed", t, "", True, t0)), ("x [earnings: not listed at %s]" % t, ("not listed", t, "", False, None)),
                         ("x [earnings: answered]", ("answered", None, "", False, None)), ("x [earnings: answered at 9 Nov]", ("not said", None, "", False, None)),      # a time that is none
                         ("x [earnings: failed at %s; date kept from 8 Nov]" % t, ("not said", None, "", False, None)),
                         ("x", ("not said", None, "", False, None)), ("", ("not said", None, "", False, None)), (None, ("not said", None, "", False, None)), ("x [earnings: won]", ("not said", None, "", False, None)),
                         ("x [earnings: answered at %s] [earnings: failed at %s - timeout]" % (t, t), ("not said", None, "", False, None))):      # two notes say nothing
        got = pp.earnings_answer(source)
        assert (got["outcome"], got["at"], got["why"], got["kept"], got["kept_from"]) == want, source
    # P1-7 of 5b57d31b: when a row's EARNINGS date was seen is said by its earnings note alone - never by the row's one time for two dates
    for source, seen in ((ANSWERED, t), ("x [earnings: failed at %s - HTTP 503; date kept from %s]" % (t, t0), t0), ("x [earnings: answered at %s; date kept from %s]" % (t, t0), t0),
                         ("x [earnings: failed at %s - HTTP 503; date kept]" % t, None), ("x [earnings: failed at %s - a damaged entry]" % t, None), ("x [earnings: rejected at %s]" % t, None), ("x", None)):
        assert pp.earnings_seen(pp.earnings_answer(source)) == seen, source
    assert pp.answer_age(t, NOW) == "" and pp.answer_age("2026-11-08 22:00", NOW) == "" and "36.0 hours before the cut" in pp.answer_age("2026-11-08 21:59", NOW)      # 36 hours: the last of them is inside
    assert pp.answer_age("2026-11-10 10:01", NOW) == "its newest time is after the cut" and pp.answer_age(None, NOW) == pp.answer_age("", NOW) == pp.answer_age(t, None) == "it holds no time of its last run"
    assert pp.answer_age("9 Nov", NOW) == "its time is no time"
    new_, old_ = "eodhd via calendar_provider v1.5.0", "eodhd via calendar_provider v1.4.0"
    for source, want in ((ANSWERED, new_), (old_ + " [events unknown:ex-div] [sync failed: provider error] +carried", old_),
                         ("fresh earnings: %s; carried ex-div: %s +carried" % (new_, old_), new_), ("fresh ex-div: %s; carried earnings: %s +carried" % (new_, old_), old_),
                         ("eodhd calendar via calendar_provider", "eodhd calendar via calendar_provider"),
                         ("prior source unknown +carried", ""), ("provider error \u2014 blank dates", ""), ("Provider disabled \u2014 blank dates [events unknown:earnings]", ""), ("", ""), (None, ""),
                         ("N/A", ""), ("-", ""), ("n/a [earnings: answered at %s]" % t, ""), ("unknown", ""), ("eodhd", ""), ("fresh earnings: N/A; carried ex-div: %s +carried" % old_, "")):      # P1-7: the word of nobody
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
WHOLE_RUN = pp.read_producer(made(CAL_TWO), "calendar_sync")              # the calendar's run left its record of the page: 9 Nov 15:17 Riyadh
FRESH = pp.calendar_state(CAL_TWO, NOW, WHOLE_RUN, "Top_10_Investments")  # last run 9 Nov 15:16: 18.7 hours before the cut, and shown whole
BARE = pp.calendar_state(CAL_TWO, NOW, None, "Top_10_Investments")        # the same page, and nothing that shows whose work it is
_OLD_PAGE = [CAL_HEAD, ["QQZ.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED.replace("2026-11-09 15:16", "2026-11-08 15:16")]]
STALE = pp.calendar_state(_OLD_PAGE, NOW, pp.read_producer(made(_OLD_PAGE, at="2026-11-08T12:17:00Z"), "calendar_sync"), "Top_10_Investments")      # 42.7 hours
SEEN = dt.datetime(2026, 11, 9, 15, 16, tzinfo=dp.RIYADH)
EVE, OLD = "2026-11-09 15:16", "2026-11-08 15:16"                         # 18.7 and 42.7 hours before the cut
DATE = D(2026, 12, 24)
NOT_WHOLE = "the calendar says nothing of it, and it is not shown to be the whole work of a run that read the plan's page"
OLD_WORD = "it last ran 42.7 hours before the cut: more than the 36 that an answer may be old"
NOTHING = "the calendar's date for it (2026-12-24) clears nothing: "


def erow(date=None, count=None, outcome="answered", why="", kept=False, seen=SEEN, source="eodhd via calendar_provider v1.5.0", failed=False, at=EVE, kept_from=None):
    """A calendar row as daily_plan.read_earnings() gives it. seen: the row's Updated At - one time for its two dates, read by no rule."""
    return {"date": date, "count": count, "failed": failed, "answer": {"outcome": outcome, "at": at, "why": why, "kept": kept, "kept_from": kept_from}, "seen": seen, "source": source}


@pytest.mark.parametrize("row,cal,state,eligible,failed,why", [
    (erow(DATE, 44.0), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),
    (erow(D(2026, 11, 18)), FRESH, "CLEAR", True, False, "its next report is on 2026-11-18"),                     # 8 days: outside 0 to 7
    (erow(D(2026, 11, 17), 99.0), FRESH, "BLOCK", False, False, "its next report is on 2026-11-17"),               # the date speaks, not the count
    (erow(D(2026, 11, 10)), FRESH, "BLOCK", False, False, "its next report is on 2026-11-10"),
    (erow(None, 3.0), FRESH, "BLOCK", False, False, "the calendar counts 3 day(s) to its report"),                  # the 1.0.1 rule
    (erow(None, 0.0), FRESH, "BLOCK", False, False, "the calendar counts 0 day(s) to its report"),
    # a date that a later run kept: by the time of the answer that FIRST gave it (rulings j and k on 5b57d31b) - never by the row's time, never renewed
    (erow(DATE, outcome="failed", why="timeout", kept=True, kept_from=EVE), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),
    (erow(DATE, outcome="failed", why="timeout", kept=True, kept_from="2026-11-08 22:00"), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),      # 36 hours to the minute: inside
    (erow(DATE, outcome="failed", why="timeout", kept=True, kept_from="2026-11-08 21:59"), FRESH, "UNKNOWN", False, True,
     "the calendar's request for it gave no answer (failed: timeout); " + NOTHING + "it last ran 36.0 hours before the cut: more than the 36 that an answer may be old"),
    (erow(DATE, outcome="failed", why="timeout", kept=True, kept_from=OLD), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (failed: timeout); " + NOTHING + OLD_WORD),
    (erow(DATE, outcome="failed", why="timeout", kept=True), FRESH, "UNKNOWN", False, True,
     "the calendar's request for it gave no answer (failed: timeout); " + NOTHING + "its note does not say when it was seen"),      # kept, and no word of when it was first seen
    (erow(DATE, outcome="failed", why="its report date is not a date"), FRESH, "UNKNOWN", False, True,
     "the calendar's request for it gave no answer (failed: its report date is not a date); " + NOTHING + "its note does not say when it was seen"),      # a date read from a damaged answer
    (erow(DATE, kept=True, kept_from=OLD), FRESH, "UNKNOWN", True, False,
     "the calendar's provider was asked and names no report ahead - the date 2026-12-24 on its row is an earlier answer's and clears nothing by itself"),      # cleared by the fresh answer, not by the old date
    (erow(DATE, at="2026-11-10 10:01"), FRESH, "UNKNOWN", False, True,
     "the calendar's word on it (answered) does not stand: its newest time is after the cut; " + NOTHING + "its newest time is after the cut"),      # P1-7: a minute after the cut
    (erow(DATE, at=OLD), FRESH, "UNKNOWN", False, True, "the calendar's word on it (answered) does not stand: " + OLD_WORD + "; " + NOTHING + OLD_WORD),
    (erow(DATE, at="2026-11-31 15:16"), FRESH, "UNKNOWN", False, True, "the calendar's word on it (answered) does not stand: its time is no time; " + NOTHING + "its time is no time"),      # P2
    (erow(DATE, source=""), FRESH, "UNKNOWN", False, True, "the calendar's word on it names no provider: it is the answer of nobody; " + NOTHING + "no source is named for it"),
    (erow(D(2026, 11, 14), source="", at=None), FRESH, "BLOCK", False, False, "its next report is on 2026-11-14 - a date that could not clear (no source is named for it): it blocks"),
    (erow(D(2026, 11, 14), outcome="failed", why="HTTP 503", kept=True, kept_from="2026-10-01 15:16"), FRESH, "BLOCK", False, False,
     "its next report is on 2026-11-14 - a date that could not clear (it last ran 954.7 hours before the cut: more than the 36 that an answer may be old): it blocks"),      # an approaching date blocks however old
    (erow(None), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report ahead"),     # an honest empty answer: on paper only
    (erow(D(2026, 11, 9), 3.0), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report after 2026-11-09"),
    (erow(None, 44.0), FRESH, "UNKNOWN", True, False, "the calendar's provider was asked and names no report ahead"),      # a count cannot clear, and blocks nothing at 44
    (erow(None, source=""), FRESH, "UNKNOWN", False, True, "the calendar's word on it names no provider: it is the answer of nobody"),      # "N/A", "-": read_earnings gives ''
    (erow(None, outcome="rejected"), FRESH, "UNKNOWN", False, False, "the calendar's provider cannot answer for it (rejected)"),
    (erow(None, outcome="not covered", why="the provider does not cover the Saudi market"), FRESH, "UNKNOWN", False, False,
     "the calendar's provider cannot answer for it (not covered: the provider does not cover the Saudi market)"),
    # a name that the calendar was not asked about (ruling i): it waits by rule only on a calendar that is SHOWN to be the whole work of a run
    (None, FRESH, "UNKNOWN", False, False, "the calendar was not asked about it: it was not on the calendar's pages when it last ran"),
    (erow(None, outcome="not listed"), FRESH, "UNKNOWN", False, False, "the calendar was not asked about it: it was not on the calendar's pages when it last ran"),
    (erow(DATE, outcome="not listed", kept=True, kept_from=OLD), FRESH, "UNKNOWN", False, False,
     "the calendar was not asked about it: it was not on the calendar's pages when it last ran; " + NOTHING + OLD_WORD),
    (erow(DATE, outcome="not listed", kept=True, kept_from=EVE), FRESH, "CLEAR", True, False, "its next report is on 2026-12-24"),
    (None, BARE, "UNKNOWN", False, True, NOT_WHOLE + " (the run that made the calendar left no record)"),          # a recent time alone shows nothing
    (erow(None, outcome="not listed"), BARE, "UNKNOWN", False, True, NOT_WHOLE + " (the run that made the calendar left no record)"),
    (None, STALE, "UNKNOWN", False, True, NOT_WHOLE + " (the calendar: " + OLD_WORD + ")"),
    (None, {}, "UNKNOWN", False, True, NOT_WHOLE + " (its run left no record)"),
    (erow(None, outcome="failed", why="timeout"), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (failed: timeout)"),
    (erow(None, outcome="not asked", why="the run's request limit was reached"), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (not asked: the run's request limit was reached)"),
    (erow(None, outcome="not said", at=None), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (not said)"),      # a row of a run before 1.3.4
    (erow(None, failed=True, outcome="not said", at=None), FRESH, "UNKNOWN", False, True, "the calendar's request for it gave no answer (the run fetched nothing)"),
    (erow(None, at=OLD), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: " + OLD_WORD),
    (erow(None, at="2026-11-10 10:01"), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: its newest time is after the cut"),
    (erow(None, at=None), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: it holds no time of its last run"),
    (erow(None, at="2026-11-09 18:60"), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (answered) does not stand: its time is no time"),
    (erow(None, outcome="rejected", at=OLD), FRESH, "UNKNOWN", False, True, "no date is known for it, and the calendar's word on it (rejected) does not stand: " + OLD_WORD)])
def test_s4_the_evidence_of_one_name(row, cal, state, eligible, failed, why):
    got = dp.earnings_evidence(row, TODAY, 7, cal, NOW)
    assert (got["state"], got["eligible"], got["failed"], got["why"]) == (state, eligible, failed, why)
    assert got["answer"] == (row or {"answer": {"outcome": "not said"}})["answer"]["outcome"] and got["state"] in dp.EARN_STATES == R.EARN_STATES
    assert got["asked"] == ((row or {}).get("answer") or {}).get("at") and got["seen"] == pp.earnings_seen((row or {}).get("answer"))
    assert got["absent"] == (why.startswith("the calendar was not asked about it")) and not (got["eligible"] and got["failed"])


def test_s4_the_rows_one_time_for_two_dates_clears_nothing():
    """P1-7 of 5b57d31b: an ex-dividend date kept from 1 Nov and an earnings answer of 10:01, a minute after the cut of 10:00 - the row's time
    is 1 Nov, the earlier of the two, and the name was cleared on it. The earnings date has its own time, in its own note."""
    for updated in (dt.datetime(2026, 11, 1, 15, 16, tzinfo=dp.RIYADH), SEEN, None):      # whatever the row's one time says
        late = dp.earnings_evidence(erow(DATE, seen=updated, at="2026-11-10 10:01"), TODAY, 7, FRESH, NOW)
        assert (late["state"], late["eligible"], late["failed"], late["seen"]) == ("UNKNOWN", False, True, "2026-11-10 10:01")
        good = dp.earnings_evidence(erow(DATE, seen=updated), TODAY, 7, FRESH, NOW)
        assert (good["state"], good["seen"]) == ("CLEAR", EVE)
    grid = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "2026-11-20", 10, "2026-11-01 15:16",
                       "fresh earnings: eodhd via calendar_provider v1.5.0; carried ex-div: eodhd via calendar_provider v1.4.0 [earnings: answered at 2026-11-10 10:01] +carried"]]
    got = dp.earnings_evidence(dp.read_earnings(grid)["QQA.US"], TODAY, 7, FRESH, NOW)
    assert (got["state"], got["failed"], got["seen"]) == ("UNKNOWN", True, "2026-11-10 10:01") and dp.read_earnings(grid)["QQA.US"]["seen"].day == 1


def test_s4_the_calendar_reader_takes_the_time_the_source_and_the_answer():
    grid = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["qqb.us", "", 3, "", "", "", "Provider error \u2014 blank dates"],
            ["QQA.US", "2026-11-11", 1, "", "", "x", ANSWERED], ["QQC.US", "2026-12-01", 21, "", "", "9 Nov", "prior source unknown [earnings: failed - HTTP 503; date kept] +carried"]]
    got = dp.read_earnings(grid)
    assert got["QQA.US"] == erow(D(2026, 12, 24), 44.0) and got["QQB.US"] == erow(None, 3.0, outcome="not said", seen=None, source="", failed=True, at=None)      # the first row of a symbol speaks
    assert got["QQC.US"] == erow(D(2026, 12, 1), 21.0, outcome="failed", why="HTTP 503", kept=True, seen=None, source="", at=None)
    kept = dp.read_earnings([CAL_HEAD, ["QQD.US", "2026-12-01", 21, "", "", "2026-11-08 15:16", "eodhd via calendar_provider v1.5.0 [earnings: failed at %s - HTTP 503; date kept from %s] +carried" % (EVE, OLD)]])
    assert kept["QQD.US"]["answer"] == {"outcome": "failed", "at": EVE, "why": "HTTP 503", "kept": True, "kept_from": OLD}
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
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQA.US"]["earn_needed"], seen["QQA.US"]["earn_seen"]) == ("BLOCK", False, True, EVE)
    assert (seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"], seen["QQB.US"]["earn_answer"], seen["QQB.US"]["earn_asked"], seen["QQB.US"]["earn_kept"]) == (
        "UNKNOWN", False, True, "answered", EVE, False)
    assert (seen["QQB.US"]["earn_eligible"], seen["QQB.US"]["earn_absent"], seen["QQA.US"]["earn_eligible"]) == (True, False, False)
    cal_ev = record(b)["cut"]["evidence"]["calendar"]
    assert (cal_ev["fresh"], cal_ev["newest"], cal_ev["answers"], cal_ev["max_age_h"]) == (True, "2026-11-09 15:16", {"answered": 2}, 36.0)
    assert (cal_ev["complete"], cal_ev["complete_why"], cal_ev["page"], cal_ev["page_sha256"]) == (True, "", "Top_10_Investments", pp.page_sha(cal, "calendar_sync"))
    assert cal_ev["producer"]["harvest"]["pages"] == {"Top_10_Investments": 2, "My_Portfolio": 2} and cal_ev["producer"]["page_sha256"] == cal_ev["page_sha256"]
    assert ("earnings evidence: calendar 2 row(s), last run 2026-11-09 15:16 (fresh; shown to be the whole work of one run); of 2 name(s) of the main list 0 CLEAR, 1 BLOCK, 1 UNKNOWN; 0 not eligible by rule, "
            "0 without an answer that was due (0 of them had to be judged)") in capsys.readouterr().out
    assert held(b) == {"primary": []}                                         # an unknown date on a calendar that answered is an observation


def test_s4_a_clear_date_says_nothing_and_a_name_nobody_asked_about_waits_by_rule(monkeypatch):
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED]]      # QQB came to the main page after the calendar ran
    b = earn_cut(cal, monkeypatch)
    rows = {r["Symbol"]: r for r in ledger(b)}
    assert rows["QQA.US"]["Kind"] == "PICK" and "earnings" not in rows["QQA.US"]["Labels"] and record(b)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "CLEAR"
    want = "not ready: its next report is not known - the calendar was not asked about it: it was not on the calendar's pages when it last ran"
    assert (rows["QQB.US"]["Kind"], rows["QQB.US"]["Waiting For"]) == ("PIPELINE", want) and tap.reason_class(want)[0] == tap.STRONG
    assert held(b) == {"primary": []} and record(b)["cut"]["disposition"] == {"primary": ""}      # a rule that turned a name away: the day stands
    assert record(b)["cut"]["considered"]["primary"]["QQB.US"]["earn_absent"] is True and record(b)["cut"]["evidence"]["calendar"]["complete"] is True
    turned = earn_cut([*cal, ["QQB.US", "", "", "", "", "", "eodhd via calendar_provider v1.5.0 [earnings: rejected at %s]" % EVE]], monkeypatch)
    assert kinds(turned) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(turned) == {"primary": []}
    assert "the calendar's provider cannot answer for it (rejected)" in {r["Symbol"]: r for r in ledger(turned)}["QQB.US"]["Waiting For"]
    listed = earn_cut([*cal, ["QQB.US", "", "", "", "", "", "eodhd via calendar_provider v1.5.0 [events unknown:earnings/ex-div] [earnings: not listed at %s]" % EVE]], monkeypatch)
    assert kinds(listed) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(listed) == {"primary": []}      # a row that says "it was not on my pages" is the same word


NOT_SHOWN = {
    "its run left no record": lambda cal: False,
    "the record is of another page": lambda cal: made([*cal, ["QQZ.US", "", "", "", "", "", NO_DATE]]),
    "the record is of a run 36 hours and a minute before the cut": lambda cal: made(cal, at="2026-11-08T18:59:00Z"),
    "the record is of a run after the cut": lambda cal: made(cal, at="2026-11-10T07:01:00Z"),
    "the run did not read the plan's page": lambda cal: made(cal, pages=("My_Portfolio",)),
    "the run could not say how each request went": lambda cal: made(cal, reports=False),
    "the run says nothing of its harvest": lambda cal: made(cal, harvest=None),
    "the record is torn": lambda cal: [r[:2] + ["0" * 64] for r in made(cal)[:1]] + made(cal)[1:],
}


@pytest.mark.parametrize("name", sorted(NOT_SHOWN))
def test_s4_a_recent_time_alone_does_not_show_that_the_calendar_is_whole(name, monkeypatch, capsys):
    """Ruling i on 5b57d31b: a name WITHOUT a calendar row waited "by rule" on any calendar whose newest time was recent. A time shows that
    something ran. Only the run's own record - of this very page, inside 36 hours, from a harvest of the plan's page - shows that the name
    was not there to be asked about; without it nothing can be said of the name, and the list that had to judge it has decided nothing."""
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED]]
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(forecast=False, cal=cal, run_of=NOT_SHOWN[name](cal))
    assert run(b, monkeypatch=monkeypatch) == 0
    said = record(b)["cut"]["evidence"]["calendar"]
    assert said["fresh"] is True and said["complete"] is False and said["complete_why"], name      # the page's own times are recent in every case
    seen = record(b)["cut"]["considered"]["primary"]["QQB.US"]
    assert (seen["earn"], seen["earn_failed"], seen["earn_needed"], seen["earn_absent"]) == ("UNKNOWN", True, True, False)
    assert "it is not shown to be the whole work of a run that read the plan's page" in seen["earn_why"] and said["complete_why"] in seen["earn_why"]
    assert kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]
    whole = tabs(forecast=False, cal=cal)                                     # the same page with its run's record: QQB waits by rule, QQA is bought
    assert run(whole, monkeypatch=monkeypatch) == 0 and kinds(whole) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"} and held(whole) == {"primary": []}


def test_s4_the_receipt_measures_the_absence_again(monkeypatch):
    """The receipt does not take the plan's word for "the calendar was whole": it holds the record and the digest that the cut kept against
    the cut's own time (plan_publication.harvest_fault)."""
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED]]
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(forecast=False, cal=cal)
    assert run(b, monkeypatch=monkeypatch) == 0 and held(b) == {"primary": []}
    word = "a name waited as one the calendar was not asked about, and the calendar is not shown to be the whole work of a run that read the plan's page"
    for change in (lambda c: c.update(producer=None), lambda c: c.update(page_sha256="0" * 64), lambda c: c["producer"].update(at="2026-11-08T18:59:00Z"),
                   lambda c: c["producer"]["harvest"].update(pages={"My_Portfolio": 2}), lambda c: c["producer"]["files"].update({"scripts/run_calendar_sync.py": None}), lambda c: c.update(page="")):
        cut = copy.deepcopy(record(b)["cut"])
        change(cut["evidence"]["calendar"])
        assert pp.technical(cut) == {"primary": word}
    cut = copy.deepcopy(record(b)["cut"])
    cut["considered"]["primary"]["QQB.US"]["earn_needed"] = False              # a name that another rule had turned away rests on nothing of the calendar
    cut["evidence"]["calendar"]["producer"] = None
    assert pp.technical(cut) == {"primary": ""}


def test_s4_an_answer_that_is_not_needed_spoils_no_day(monkeypatch):
    """The earnings answer of a name that another rule had already turned away changes nothing: a list is technical for what it had to judge."""
    monkeypatch.setenv("TFB_PLAN_FUNDABLE_CCY", "USD")
    sar = src("2222.SR", "30", "40", "31", "Energy")
    sar[HEAD.index("Currency")] = "SAR"
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["2222.SR", "", "", "", "", "", "eodhd via calendar_provider v1.5.0 [earnings: failed at %s - timeout]" % EVE]]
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
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", "eodhd via calendar_provider v1.4.0 [sync failed: provider error] +carried"], ["QQB.US", "", "", "", "", "", failed]]
    b = earn_cut(cal, monkeypatch)
    rows = {r["Symbol"]: r for r in ledger(b)}
    assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"}          # rulings j and k on 5b57d31b: a date that a failed run carries says nothing of when it was seen
    assert rows["QQB.US"]["Waiting For"] == "not ready: its next report is not known - the calendar's request for it gave no answer (the run fetched nothing)"
    assert "the calendar's date for it (2026-12-24) clears nothing: its note does not say when it was seen" in rows["QQA.US"]["Waiting For"]
    seen = record(b)["cut"]["considered"]["primary"]
    assert (seen["QQA.US"]["earn"], seen["QQA.US"]["earn_failed"], seen["QQB.US"]["earn"], seen["QQB.US"]["earn_failed"], seen["QQB.US"]["earn_needed"]) == ("UNKNOWN", True, "UNKNOWN", True, True)
    assert record(b)["cut"]["evidence"]["calendar"]["failed"] == 2 and "2 without an answer that was due (2 of them had to be judged)" in capsys.readouterr().out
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
        new + " [events unknown:ex-div] [earnings: failed at T - timeout; date kept from 2026-11-08 15:16] +carried",      # an earlier answer's date with the time IT was seen: this run's request failed
        new + " [events unknown:ex-div] [earnings: answered at T]",
        new + " [events unknown:earnings/ex-div] [earnings: rejected at T]",
        new + " [events unknown:earnings/ex-div] [earnings: not asked at T - the run's request limit was reached]",
        new + " [events unknown:earnings/ex-div] [earnings: not covered at T - it has no code, at the provider]",      # no bracket and no semicolon of another's reaches the note
        new + " [events unknown:earnings/ex-div] [earnings: not said at T]",
        new + " [events unknown:earnings/ex-div] [earnings: not listed at T]"]      # it is not on the pages of this run
    said = pp.earnings_answer(got[1][6])
    assert got[1][5] == "2026-11-08 15:16" and (said["outcome"], said["why"], said["kept"], said["kept_from"]) == ("failed", "timeout", True, "2026-11-08 15:16") and pp.earnings_source(got[1][6]) == new
    # rulings j and k on 5b57d31b: CARRYING RENEWS NOTHING. A second and a third failed run keep the date with the time of the answer that first gave it
    twice = _synced([list(r) for r in got[1:2]], new, symbols=("QQA.US",), asked={"QQA.US": {"outcome": "failed", "why": "HTTP 503"}})
    thrice = _synced([list(r) for r in twice[1:]], new, symbols=("QQA.US",), asked={"QQA.US": {"outcome": "answered", "why": ""}})      # answered, and no date in the answer: the old one stays, as old as it is
    assert plain(twice[1][6]) == new + " [events unknown:ex-div] [earnings: failed at T - HTTP 503; date kept from 2026-11-08 15:16] +carried"
    assert plain(thrice[1][6]) == new + " [events unknown:ex-div] [earnings: answered at T; date kept from 2026-11-08 15:16] +carried"
    gone = _synced([list(r) for r in got[1:2]], new, symbols=("QQZ.US",), asked={"QQZ.US": {"outcome": "answered", "why": ""}})      # the name left the pages: its row stays for its date
    assert plain(gone[2][6]) == new + " [events unknown:ex-div] [earnings: not listed at T; date kept from 2026-11-08 15:16] +carried"
    bare = _synced([["QQA.US", far, 40, "", "", "2026-11-08 15:16", new + " [events unknown:ex-div]"]], new, symbols=("QQA.US",), asked={"QQA.US": {"outcome": "failed", "why": "timeout"}})
    assert plain(bare[1][6]) == new + " [events unknown:ex-div] [earnings: failed at T - timeout; date kept] +carried"      # a row of 1.3.3: nobody says when its date was seen
    damaged = _synced([], new, symbols=("QQA.US",), fresh={"QQA.US": {"next_earnings_date": far}}, asked={"QQA.US": {"outcome": "failed", "why": "the answer carries an error"}})
    assert plain(damaged[1][6]) == new + " [events unknown:ex-div] [earnings: failed at T - the answer carries an error]"      # a date read from an answer that failed: fresh, and no clearance
    later = _synced([list(r) for r in damaged[1:]], new, symbols=("QQA.US",), asked={"QQA.US": {"outcome": "failed", "why": "timeout"}})
    assert plain(later[1][6]).endswith("[earnings: failed at T - timeout; date kept] +carried")      # and carried on it has no first time either
    for note, seen in (("x [earnings: answered at 2026-11-08 15:16]", "2026-11-08 15:16"), ("x [earnings: failed at 2026-11-09 15:16 - t; date kept from 2026-11-07 15:16]", "2026-11-07 15:16"),
                       ("x [earnings: answered at 2026-11-09 15:16; date kept from 2026-11-07 15:16]", "2026-11-07 15:16"), ("x [earnings: answered at 2026-11-09 15:16; date kept]", ""),
                       ("x [earnings: failed at 2026-11-09 15:16 - t]", ""), ("x [earnings: not listed at 2026-11-09 15:16; date kept from 2026-11-07 15:16]", "2026-11-07 15:16"), ("x", ""), (None, "")):
        assert sync._prior_earnings_seen(note) == seen, note
    assert said["at"] == got[2][5] and dt.datetime.strptime(said["at"], "%Y-%m-%d %H:%M")      # the time of the run: the one its dated rows are stamped with
    again = _synced([list(r) for r in got[1:]], new, symbols=("QQA.US",), fresh={"QQA.US": {"next_earnings_date": far}}, asked={"QQA.US": {"outcome": "answered", "why": ""}})
    assert plain(again[1][6]) == new + " [events unknown:ex-div] [earnings: answered at T]"      # one note, this run's own
    assert _synced(before, new, symbols=("QQA.US",))[1][6] == new + " [events unknown:ex-div] +carried"      # a run that cannot say per symbol writes 1.3.3's rows
    for said, kept, want in ((None, False, " [earnings: not said at 2026-11-09 15:16]"), ({"outcome": "answered", "why": "by the Yahoo fallback"}, True, " [earnings: answered at 2026-11-09 15:16; date kept]"),
                             ({"outcome": "FAILED", "why": "HTTP 503"}, False, " [earnings: failed at 2026-11-09 15:16 - HTTP 503]"), ({"outcome": "failed"}, False, " [earnings: failed at 2026-11-09 15:16]"),
                             ({"outcome": "not listed", "why": "said"}, False, " [earnings: not listed at 2026-11-09 15:16]")):
        assert sync._earnings_note(said, kept, "2026-11-09 15:16") == want
    assert sync._earnings_note({"outcome": "answered"}, False) == " [earnings: answered]"      # without a time it gives none: a reader holds that for no answer that stands
    assert sync._earnings_note({"outcome": "failed"}, True, "2026-11-09 15:16", "2026-11-08 15:16") == " [earnings: failed at 2026-11-09 15:16; date kept from 2026-11-08 15:16]"
    assert sync._earnings_note({"outcome": "failed"}, True, "2026-11-09 15:16", "8 Nov") == " [earnings: failed at 2026-11-09 15:16; date kept]"      # a time that is none is not written
    assert sync._earnings_note({"outcome": "failed"}, False, "2026-11-09 15:16", "2026-11-08 15:16") == " [earnings: failed at 2026-11-09 15:16]"      # a date that is this run's own was not kept
    assert all(pp.earnings_answer("x" + sync._earnings_note({"outcome": o}, False, "2026-11-09 15:16"))["outcome"] == o for o in pp.EARNINGS_OUTCOMES if o != "not said")      # the reader knows every word the writer has


def test_s4_a_page_of_the_calendar_is_read_whole_or_not_at_all():
    """P1-6 of 5b57d31b: a decision page that came back empty, or with its Symbol header renamed, was harvested as "no symbols": the tab was
    replaced by the calendar of the other page, and the names of the page that was not read lost their rows without a word."""
    table = [["Top 10"], ["Rank", "Symbol", "Name"], [1, "QQA.US", "a"]]
    assert sync.page_fault(table) == "" and sync.page_fault([["Rank", "symbol"]]) == "" and sync.page_fault([["x"], ["SYMBOL", "Name"]]) == ""      # a table that lists no name is whole
    for grid in ([], None, [[]], [[""], [None, "  "]]):
        assert sync.page_fault(grid) == "it came back empty", grid
    for grid in ([["Rank", "Ticker", "Name"], [1, "QQA.US", "a"]], [["Top 10"], ["Symbols"], ["QQA.US"]], [["QQA.US"]]):
        assert sync.page_fault(grid) == "it holds no table with a Symbol column", grid
    took = sync.harvest_record([("Top_10_Investments", 2), ("My_Portfolio", 1)], ["qqb.us", "QQA.US", "QQA.US", ""], "2026-11-09 15:16", True)["harvest"]
    assert took == {"at": "2026-11-09 15:16", "pages": {"Top_10_Investments": 2, "My_Portfolio": 1}, "symbols": 2, "reports": True,
                    "keys": __import__("hashlib").sha256(b"QQA.US\nQQB.US").hexdigest()}
    assert sync.harvest_record([], [], "", False)["harvest"]["reports"] is False


def test_s4_a_calendar_without_its_source_column_is_not_whole(monkeypatch):
    b = earn_cut([CAL_HEAD[:5], ["QQA.US", "2026-12-24", 44, "", ""], ["QQB.US", "2026-12-28", 48, "", ""]], monkeypatch)
    assert record(b)["cut"]["evidence"]["calendar"]["said"] is False and "Calendar_Events" in pp.tables_fault(record(b)["cut"]["tables"])
    assert set(kinds(b).values()) == {"PIPELINE"} and picks(b) == [] and "Calendar_Events" in record(b)["cut"]["disposition"]["primary"]      # a table that is not whole: no pick of the list
    assert all("clears nothing: no source is named for it" in r["Waiting For"] and pp.is_technical(r["Labels"]) for r in ledger(b))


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
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "earn": "CLEAR", "earn_failed": False, "earn_needed": True, "earn_seen": "2027-01-03 15:16", "earn_asked": "2027-01-03 15:16"}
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
    b = tabs(qual=both(*day1), forecast=first_record)
    assert run(b, monkeypatch=monkeypatch) == 0 and look(b, NOW, monkeypatch) == 0
    next_ = shift(b, 1, both(*day2))
    assert run(b, now=next_, monkeypatch=monkeypatch) == 0
    return b, next_


def look(b, cut_at, monkeypatch):
    """The plan's look of 14:00 Riyadh - 11:00 UTC, inside the window of the four hours before the open - on the day that was cut at `cut_at`:
    a decision of a session day is taken there, not at the cut of the morning."""
    return run(b, now=cut_at + dt.timedelta(hours=4), monkeypatch=monkeypatch)


def both(a, b_):
    return [scored(a), scored(b_, "QQB.US", 2, "Energy")]


def shift(b, n, qual, cal_whole=True):
    """The workbook `n` days after 10 Nov: the main page with `qual`, the forecast record, the prices and the calendar of that morning, each
    with its own day's times. cal_whole False: the calendar came without its Source column - a table that is not whole."""
    d, eve = "2026-11-%02d" % (10 + n), "2026-11-%02d" % (9 + n)
    b.tabs["Top_10_Investments"] = Sheet(board(line=OK_LINE.replace("2026-11-10", d), qual=qual))
    b.tabs["Forecast_Record"] = Sheet(page(view(through=eve), stamp=d + " 03:10"))
    b.tabs["Global_Markets"] = Sheet([HEAD] + [[c.replace("2026-11-10 06:30:00", d + " 06:30:00") for c in r] for r in SOURCES[1:]])
    cal = [CAL_HEAD] + [[c.replace("2026-11-09 15:16", eve + " 15:16") if isinstance(c, str) else c for c in r] for r in CAL_TWO[1:]]
    b.tabs["Calendar_Events"] = Sheet(cal if cal_whole else [r[:5] for r in cal])
    b.tabs[RUN_TAB] = Sheet(made(cal, at=eve + "T12:17:00Z"))
    return NOW + dt.timedelta(days=n)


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


def the_day_before(sources, day="2026-11-09", **more):
    """The publication record that the plan day before left in the tab: what each list had decided (decision_receipt.accepted)."""
    return Sheet(pp.cells(dict({"format": "1", "plan_date": day, "cut": None, "status": {}, "accepted": {"rule": "1.0.2", "at": day + "T12:20:00Z", "taken": True, "sources": sources}}, **more)))


BUY_QQA = {"primary": {"day": "BUY", "picks": ["QQA.US"], "why": []}}


def test_t1_nothing_of_a_technical_day_reaches_the_next_cut(monkeypatch, capsys):
    """The kept pick, the kept size and the days of the confirm history: none of them takes a row of a technical list - and (P1-2 of 5b57d31b)
    none takes a PICK row whose list's accepted decision does not hold it."""
    label = pp.technical_label("primary", "the forecast record was not whole at the cut and a rule of the plan reads it: x")
    seen = {}

    def spy(qualified, sources, cal, lots_, cash, mps, k, prior_picks=()):
        if not seen:                                                          # the cut's own call: a later pass of the same run is another question
            seen.update(prior=list(prior_picks), sizes=dict(k.get("prior_sizes") or {}), history={d: sorted(n) for d, n in (k.get("confirm_history") or {}).items()})
        return real(qualified, sources, cal, lots_, cash, mps, k, prior_picks=prior_picks)
    real = dp.decide
    monkeypatch.setattr(dp, "decide", spy)
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    kept_, none = {"prior": ["QQA.US"], "sizes": {"QQA.US": 33.0}, "history": {"2026-11-09": ["QQA.US", "QQB.US"]}}, {"prior": [], "sizes": {}, "history": {"2026-11-09": ["QQA.US", "QQB.US"]}}
    for name, rows, before, want in (
            ("a pick of a list that decided on whole evidence", older(), the_day_before(BUY_QQA), kept_),
            ("a day of the list on whole evidence that bought nothing (its pick waited)", older(), the_day_before({"primary": {"day": "NO BUY", "picks": ["QQA.US"], "why": []}}), kept_),
            ("a PICK row, and no record of the day before", older(), None, none),
            ("a PICK row, and a record of two days before", older(), the_day_before(BUY_QQA, day="2026-11-08"), none),
            ("a PICK row, and a record that says nothing of what was accepted", older(), Sheet(pp.cells({"format": "1", "plan_date": "2026-11-09", "cut": None, "status": {}})), none),
            ("a PICK row of a list whose day was technical", older(), the_day_before({"primary": {"day": "technical", "picks": [], "why": ["x"]}}), none),
            ("a PICK row that the accepted decision does not hold (it had decided NO BUY on an earlier cut)", older(), the_day_before({"primary": {"day": "NO BUY", "picks": [], "why": []}}), none),
            ("a PICK row of another name than the accepted one", older(), the_day_before({"primary": {"day": "BUY", "picks": ["QQB.US"], "why": []}}), none),
            ("a PICK row of a day that was judged before its window alone", older(),
             Sheet(pp.cells({"format": "1", "plan_date": "2026-11-09", "cut": None, "status": {}, "accepted": {"rule": "1.0.2", "at": "2026-11-09T07:00:00Z", "taken": False, "sources": BUY_QQA}})), none),
            ("a PICK row of a day whose chain broke", older(), the_day_before(BUY_QQA, broken="the day's rows were changed between two looks"), none),
            ("a technical day's rows, whatever the record says", older(label), the_day_before(BUY_QQA), dict(none, history={"2026-11-09": []}))):
        seen.clear()
        b = tabs(forecast=False, _Daily_Plan=Sheet(rows), **({pp.TAB: before} if before is not None else {}))
        assert run(b, monkeypatch=monkeypatch) == 0 and seen == want, name
        said = record(b)["cut"]["evidence"]["retention"]
        assert (said["from"], said["names"]) == ("2026-11-09", sorted(want["prior"])) and (not said["why"] or not want["prior"]), name      # a reason only where nothing was kept
        assert held(b) == {"primary": []}, name                              # and the receipt finds the right that the cut kept on in the record's own "previous"
    assert dp.confirm_read("QQB.US", "USD", {"2026-11-09": []}, TODAY, 1) == (0, 1) and dp.confirm_read("QQB.US", "USD", {"2026-11-09": ["QQB.US"]}, TODAY, 1) == (1, 1)
    assert dp.entry_reads(ledger_dicts(older(label))) == {}                   # and what a profit test reads of an earlier entry is a bought PICK's alone
    seen.clear()                                                              # a day before that was cut and listed NOTHING stands in the history as a day without a name
    b = tabs(forecast=False, **{pp.TAB: the_day_before({"primary": {"day": "NO BUY", "picks": [], "why": []}})})
    assert run(b, monkeypatch=monkeypatch) == 0 and seen == {"prior": [], "sizes": {}, "history": {"2026-11-09": []}}
    seen.clear()                                                              # without the record of the cut (TFB_PLAN_PUBLICATION off) the rule is the ledger's last day, as it was
    off = tabs(forecast=False, _Daily_Plan=Sheet([[c.replace("2026-11-09", "2026-11-05") if isinstance(c, str) else c for c in r] for r in older()]))
    monkeypatch.delenv("TFB_PLAN_PUBLICATION")
    assert run(off, on="", monkeypatch=monkeypatch) == 0 and seen["prior"] == ["QQA.US"] and seen["sizes"] == {"QQA.US": 33.0} and pp.TAB not in off.tabs


TAKEN = {"taken": True, "sources": BUY_QQA}


@pytest.mark.parametrize("before,day,names,why", [
    (None, "2026-11-10", [], "the record of the plan day before is not there"),
    ("x", "2026-11-10", [], "the record of the plan day before is not there"),
    ({"plan_date": "2026-11-08", "accepted": TAKEN}, "2026-11-10", [], "the last recorded plan day is not the day before"),
    ({"plan_date": "2026-11-10", "accepted": TAKEN}, "2026-11-10", [], "the last recorded plan day is not the day before"),
    ({"plan_date": "2026-11-09"}, "2026-11-10", [], "the day before left no accepted decision"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": True, "sources": {}}}, "2026-11-10", [], "the day before left no accepted decision"),
    ({"plan_date": "2026-11-09", "accepted": "BUY"}, "2026-11-10", [], "the day before left no accepted decision"),
    ({"plan_date": "2026-11-09", "accepted": {"sources": BUY_QQA}}, "2026-11-10", [], "the day before's decision was not taken inside the window before its session's open"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": False, "sources": BUY_QQA}}, "2026-11-10", [], "the day before's decision was not taken inside the window before its session's open"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": "yes", "sources": BUY_QQA}}, "2026-11-10", [], "the day before's decision was not taken inside the window before its session's open"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": True, "sources": {"primary": {"day": "technical", "picks": ["QQA.US"]}}}}, "2026-11-10", [], "the day before was technical for every list"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": True, "sources": {"primary": {"day": "NO BUY", "picks": []}}}}, "2026-11-10", [], "no list accepted a pick the day before"),
    ({"plan_date": "2026-11-09", "accepted": TAKEN}, "2026-11-10", ["QQA.US"], ""),
    ({"plan_date": "2026-11-09", "accepted": TAKEN, "broken": ""}, "2026-11-10", ["QQA.US"], ""),
    ({"plan_date": "2026-11-09", "accepted": TAKEN, "broken": "the day's rows were changed between two looks"}, "2026-11-10", [], "the day before's record says that its chain was broken"),
    ({"plan_date": "2026-11-09", "accepted": {"taken": True, "sources": {"primary": {"day": "technical", "picks": ["QQA.US"]}, "rebound_list": {"day": "BUY", "picks": ["qqf.us", ""]}}}}, "2026-11-10", ["QQF.US"], ""),
    ({"plan_date": "2026-10-31", "accepted": TAKEN}, "2026-11-01", ["QQA.US"], ""),      # the calendar day before, across a month
    ({"plan_date": "2026-11-09", "accepted": TAKEN}, "x", [], "the plan day is not a date")])
def test_t1_the_right_to_a_kept_pick(before, day, names, why):
    assert pp.kept(before, day) == (names, why)


def test_t1_what_the_tab_holds_of_the_day_before():
    yesterday = {"format": "1", "plan_date": "2026-11-09", "accepted": TAKEN}
    assert pp.prior(pp.cells(yesterday), "2026-11-10") == {"plan_date": "2026-11-09", "accepted": TAKEN, "broken": ""}      # while that day's own record stands in the tab
    assert pp.prior(pp.cells(dict(yesterday, broken="the day was cut more than once")), "2026-11-10")["broken"] == "the day was cut more than once"      # also when it broke after the open
    today = {"format": "1", "plan_date": "2026-11-10", "previous": {"plan_date": "2026-11-09", "accepted": TAKEN}}
    assert pp.prior(pp.cells(today), "2026-11-10") == today["previous"]      # and after a look of today has replaced it
    assert pp.prior(pp.cells({"format": "1", "plan_date": "2026-11-10"}), "2026-11-10") is None and pp.prior([], "2026-11-10") is None and pp.prior([["torn"]], "2026-11-10") is None


def test_t1_an_empty_day_in_between_ends_the_right(monkeypatch):
    """P1-1 of 5b57d31b: 10 Nov QQA picked. 11 Nov a day that listed no name. 12 Nov QQA 68, QQB 80 - QQA kept its place at the lower level,
    because the plan reached back to the last day on which the ledger held a row. The day in between ends it: technical, or whole and empty."""
    for name, whole in (("an empty day whose evidence was not whole", False), ("an empty day on whole evidence", True)):
        one_seat(monkeypatch)
        monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
        b = tabs(qual=both(80, 60))
        assert run(b, monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-10") == {"QQA.US": "PICK", "QQB.US": "PIPELINE"}
        assert record(b)["accepted"]["taken"] is False and look(b, NOW, monkeypatch) == 0      # the cut of the morning is a look; the decision is taken inside the window
        assert record(b)["accepted"] == {"rule": R.__version__, "at": "2026-11-10T11:00:00Z", "taken": True, "sources": {"primary": {"day": "BUY", "picks": ["QQA.US"], "why": []}}}
        second = shift(b, 1, [], cal_whole=whole)
        assert run(b, now=second, monkeypatch=monkeypatch) == 0 and look(b, second, monkeypatch) == 0 and ledger(b, "2026-11-11") == [], name
        said = record(b)
        assert (said["cut"]["state"], said["previous"]["plan_date"], said["previous"]["accepted"]["sources"]["primary"]["picks"]) == ("empty", "2026-11-10", ["QQA.US"])
        assert said["accepted"]["sources"]["primary"]["day"] == ("NO BUY" if whole else "technical") and said["accepted"]["sources"]["primary"]["picks"] == [] and said["accepted"]["taken"], name
        third = shift(b, 2, both(68, 80))
        assert run(b, now=third, monkeypatch=monkeypatch) == 0
        assert kinds(b, "2026-11-12") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}, name      # 68 is a new name under 72: QQB has the seat
        assert "under the entry level 72" in {r["Symbol"]: r["Waiting For"] for r in ledger(b, "2026-11-12")}["QQA.US"]
        assert record(b)["cut"]["evidence"]["retention"] == {"from": "2026-11-11", "why": "no list accepted a pick the day before" if whole else "the day before was technical for every list",
                                                             "names": []}
    one_seat(monkeypatch)                                                     # a day on which the plan did not run at all: the same
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    b = tabs(qual=both(80, 60))
    assert run(b, monkeypatch=monkeypatch) == 0 and look(b, NOW, monkeypatch) == 0
    third = shift(b, 2, both(68, 80))
    assert run(b, now=third, monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-12") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}
    assert record(b)["cut"]["evidence"]["retention"]["why"] == "the last recorded plan day is not the day before"
    control = tabs(qual=both(80, 60))                                         # and from one day to the next the pick does stay down to 67, as it did
    assert run(control, monkeypatch=monkeypatch) == 0 and look(control, NOW, monkeypatch) == 0
    assert run(control, now=shift(control, 1, both(68, 80)), monkeypatch=monkeypatch) == 0 and kinds(control, "2026-11-11") == {"QQA.US": "PICK", "QQB.US": "PIPELINE"}
    assert record(control)["cut"]["evidence"]["retention"] == {"from": "2026-11-10", "why": "", "names": ["QQA.US"]} and held(control, NOW + dt.timedelta(days=1), TODAY + dt.timedelta(days=1)) == {"primary": []}
    early = tabs(qual=both(80, 60))                                           # a day whose only look was the cut of the morning: a look, and no decision (the receipt needs a look of the last three hours)
    assert run(early, monkeypatch=monkeypatch) == 0
    assert run(early, now=shift(early, 1, both(68, 80)), monkeypatch=monkeypatch) == 0 and kinds(early, "2026-11-11") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}
    assert record(early)["cut"]["evidence"]["retention"]["why"] == "the day before's decision was not taken inside the window before its session's open"
    after = tabs(qual=both(80, 60))                                           # and a look after the open (14:30 UTC) takes nothing back from the decision of the window
    assert run(after, monkeypatch=monkeypatch) == 0 and look(after, NOW, monkeypatch) == 0
    inside = record(after)["accepted"]
    assert run(after, now=NOW + dt.timedelta(hours=8), monkeypatch=monkeypatch) == 0 and record(after)["accepted"] == inside and len(record(after)["looks"]) == 3
    assert run(after, now=shift(after, 1, both(68, 80)), monkeypatch=monkeypatch) == 0 and kinds(after, "2026-11-11")["QQA.US"] == "PICK"


def test_t1_a_quota_answer_on_the_day_befores_record_is_waited_out_and_another_error_gives_no_right(monkeypatch):
    """The cut reads the record of the day before once. The per-minute quota answer of the workbook is waited out, as for every read of
    that tab, so a busy minute does not decide which name has the seat; a read that fails otherwise gives no right, and the cut says so."""
    class Quota(Exception):
        pass

    for name, error, naps_, keeps in (("the quota answer, once", Quota("APIError: [429]: Quota exceeded for quota metric 'Read requests'"), [65], True),
                                      ("another error", RuntimeError("the tab could not be read"), [], False)):
        one_seat(monkeypatch)
        monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
        naps = []
        monkeypatch.setattr(dp, "_SLEEP", naps.append)
        b = tabs(qual=both(80, 60))
        assert run(b, monkeypatch=monkeypatch) == 0 and look(b, NOW, monkeypatch) == 0
        second, tab, calls = shift(b, 1, both(68, 80)), b.tabs[pp.TAB], []
        real = tab.get

        def get(range_name, real=real, calls=calls, error=error):
            calls.append(range_name)
            if len(calls) == 1:
                raise error
            return real(range_name)
        monkeypatch.setattr(tab, "get", get)
        assert run(b, now=second, monkeypatch=monkeypatch) == 0 and naps == naps_, name
        kept_ = record(b)["cut"]["evidence"]["retention"]
        assert kinds(b, "2026-11-11") == ({"QQA.US": "PICK", "QQB.US": "PIPELINE"} if keeps else {"QQB.US": "PICK", "QQA.US": "PIPELINE"}), name
        assert kept_ == ({"from": "2026-11-10", "why": "", "names": ["QQA.US"]} if keeps else
                         {"from": "2026-11-10", "why": "the publication record was not read (RuntimeError)", "names": []}), name


def test_t1_a_pick_that_the_days_decision_does_not_hold_keeps_nothing(monkeypatch):
    """P1-2 of 5b57d31b, its first case: at 11:00 UTC, inside the window, a whole cut lists no name - the list's decision of the day is NO BUY.
    At 11:05 QQA is on the page and becomes a PICK row. The receipt stays NO BUY; the next cut kept QQA at the lower level on the row."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    b = tabs(qual=[])
    assert run(b, now=NOW + dt.timedelta(hours=4), monkeypatch=monkeypatch) == 0 and record(b)["cut"]["state"] == "empty"
    assert record(b)["accepted"]["sources"]["primary"] == {"day": "NO BUY", "picks": [], "why": []}
    b.tabs["Top_10_Investments"] = Sheet(board(qual=both(80, 60)))
    assert run(b, now=NOW + dt.timedelta(hours=4, minutes=5), monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-10") == {"QQA.US": "PICK", "QQB.US": "PIPELINE"}
    said = record(b)
    assert R.settled(said, TODAY, {}) == {"primary": pp.stamp(NOW + dt.timedelta(hours=4))} and len(said["earlier"]) == 1
    assert said["accepted"]["sources"]["primary"] == {"day": "NO BUY", "picks": [], "why": []}      # the row is published; the decision of the day does not hold it
    third = shift(b, 1, both(68, 80))
    assert run(b, now=third, monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-11") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}
    assert record(b)["cut"]["evidence"]["retention"] == {"from": "2026-11-10", "why": "no list accepted a pick the day before", "names": []}
    assert [r["Kind"] for r in ledger(b, "2026-11-10")] == ["PICK", "PIPELINE"]      # the recommendation as it was published stays, for audit


def test_t1_a_pick_of_a_day_that_the_receipt_holds_technical_keeps_nothing(monkeypatch):
    """P1-2 of 5b57d31b, its second case: a pick sized on a price stamped a minute after the cut. The receipt holds the day technical (a fault
    that only it could see, ruling l); the row stays a PICK, and gives no right the next day."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    b = tabs(qual=both(80, 60))
    b.tabs["Global_Markets"] = Sheet([HEAD] + [[c.replace("2026-11-10 06:30:00", "2026-11-10 07:01:00") for c in r] for r in SOURCES[1:]])
    assert run(b, monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-10")["QQA.US"] == "PICK" and look(b, NOW, monkeypatch) == 0
    assert record(b)["accepted"]["taken"] is True
    said = record(b)["accepted"]["sources"]["primary"]
    assert (said["day"], said["picks"]) == ("technical", []) and any("later time than the cut" in w for w in said["why"]) and held(b)["primary"]
    assert run(b, now=shift(b, 1, both(68, 80)), monkeypatch=monkeypatch) == 0 and kinds(b, "2026-11-11") == {"QQB.US": "PICK", "QQA.US": "PIPELINE"}
    assert record(b)["cut"]["evidence"]["retention"]["why"] == "the day before was technical for every list"


def test_t1_the_accepted_decision_is_the_receipts_rule_and_stands_from_the_open_on(monkeypatch):
    rows = [T.row(), T.row("QQP.US", "PIPELINE", "")]
    grid, day_ = T.grid_of(rows), dt.date(2027, 1, 4)
    whole = T.record(rows)
    got = R.judged(whole, grid, day_, {})
    assert got == {"rule": R.__version__, "at": "2027-01-04T12:40:00Z", "sources": {"primary": {"day": "BUY", "picks": ["QQA.US"], "why": []}, "rebound_list": {"day": "NO BUY", "picks": [], "why": []}}}
    taken = dict(got, taken=True)                                             # 12:40 UTC on 4 Jan 2027: inside the window that opens at 10:30
    assert {s: x["day"] for s, x in got["sources"].items()} == {s: x["day"] for s, x in T.receipt(T.run(rows, pub=pp.cells(whole)))["sources"].items()}      # the receipt of that record says the same
    waits = [T.row(status="WAIT"), rows[1]]
    assert R.judged(T.record(waits), T.grid_of(waits), day_, {})["sources"]["primary"] == {"day": "NO BUY", "picks": ["QQA.US"], "why": []}      # whole, nothing to buy yet: the pick is the day's
    broken = R.judged(dict(whole, broken="the day's rows were changed between two looks"), grid, day_, {})
    assert {x["day"] for x in broken["sources"].values()} == {"technical"} and all(x["picks"] == [] and x["why"] for x in broken["sources"].values())
    assert R.judged(dict(whole, status=dict(whole["status"], at=None)), grid, day_, {})["sources"]["primary"]["why"] == ["the record's last look has no time"]
    assert R.judged({"status": {"at": "2027-01-04T12:40:00Z"}, "cut": {"evidence": 7}}, grid, day_, {})["sources"]["primary"]["day"] == "technical"      # whatever the record holds, no error
    # before the open every look judges; from the open on the day's decision stands as the last look before it left it
    assert R.accepted(whole, grid, day_, {}, None) == taken and R.accepted(whole, grid, day_, {}, {"sources": {"primary": {"day": "technical"}}}) == taken
    for at, inside in (("2027-01-04T10:29:59Z", False), ("2027-01-04T10:30:00Z", True), ("2027-01-04T14:29:59Z", True)):      # the window: four hours before the open of 14:30 UTC
        early = dict(whole, status=dict(whole["status"], at=at), looks=[dict(whole["looks"][0], at=at)], transitions=[dict(m, at=at, quote_at="2027-01-04T08:19:00Z") for m in whole["transitions"]])
        assert R.accepted(early, grid, day_, {}, None) == dict(got, at=at, taken=inside), at
    opened = dict(whole, status=dict(whole["status"], at="2027-01-04T14:30:00Z"))      # the open of 4 Jan 2027: 14:30 UTC
    assert R.accepted(opened, grid, day_, {}, taken) is taken
    late = R.accepted(opened, grid, day_, {}, None)
    assert {x["day"] for x in late["sources"].values()} == {"technical"} and late["sources"]["primary"]["why"] == ["no look of the day was judged before the open"] and late["taken"] is False
    assert R.accepted(opened, grid, day_, {}, {"sources": {}}) == late
    # a plan day that is no session (Saturday 2 Jan 2027) has no open of its own: every look of it judges, against the next session's open
    json_ = __import__("json")
    sat = [[c.replace("2027-01-04", "2027-01-02") if isinstance(c, str) else c for c in r] for r in grid]      # the same day's rows and record, two days earlier
    weekend = json_.loads(json_.dumps(whole).replace("2027-01-04", "2027-01-02"))
    weekend["status"]["rows_sha256"] = pp.digest(pp.day_rows(sat, "2027-01-02"))
    assert R.session_open(dt.date(2027, 1, 2)) is None and R.next_open(dt.date(2027, 1, 2)) == R.session_open(day_) and R.next_open(day_) == R.session_open(day_)
    late_look = dict(weekend, status=dict(weekend["status"], at="2027-01-02T20:20:00Z"), looks=[dict(weekend["looks"][0], at="2027-01-02T20:20:00Z")],
                     transitions=[dict(m, at="2027-01-02T20:20:00Z") for m in weekend["transitions"]])
    for rec in (weekend, late_look):                                          # 12:40 and 20:20 UTC: on a Monday the second would be after the open
        assert R.accepted(rec, sat, dt.date(2027, 1, 2), {}, None)["sources"]["primary"] == {"day": "BUY", "picks": ["QQA.US"], "why": []}, rec["status"]["at"]
        assert R.accepted(rec, sat, dt.date(2027, 1, 2), {}, None)["taken"] is True      # a day without a session has no window: its last look speaks for it
    assert R.settled(weekend, dt.date(2027, 1, 2), {}) == {}                  # no window, so nothing stood in one
    assert R.next_open(dt.date(2099, 1, 1)) is None and R.judged(weekend, sat, dt.date(2099, 1, 1), {})["sources"]["primary"]["why"] == ["no session of the calendar follows the plan day"]


def test_t1_the_receipt_holds_the_cut_to_the_right_it_kept_on():
    assert day()[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    ev = lambda **r: {"evidence": dict(copy.deepcopy(T.EVIDENCE), retention=dict({"from": "2027-01-03", "names": [], "why": ""}, **r))}  # noqa: E731
    word = "the cut kept a pick that the day before had not accepted"
    days, got = day(ev(names=["QQA.US"]))                                     # kept, and the record carries nothing of the day before
    assert days == {"primary": "technical", "rebound_list": "technical"} and word in got["faults"]
    silent = copy.deepcopy(T.EVIDENCE)
    del silent["retention"]
    assert "the cut does not say which picks it kept from the day before" in day({"evidence": silent})[1]["faults"]
    assert "the cut does not say which picks it kept from the day before" in day(ev(names="QQA.US"))[1]["faults"]
    rows = [T.row(), T.row("QQP.US", "PIPELINE", "")]
    right = {"plan_date": "2027-01-03", "accepted": TAKEN}
    held_ = lambda previous, **r: R.record_faults(dict(T.record(rows, cut=ev(**r)), previous=previous), T.grid_of(rows), dt.date(2027, 1, 4), T.NOW, {}, [])  # noqa: E731
    assert held_(right, names=["QQA.US"]) == {"primary": [], "rebound_list": []}
    for previous in (None, dict(right, plan_date="2027-01-02"), {"plan_date": "2027-01-03", "accepted": {"taken": True, "sources": {"primary": {"day": "technical", "picks": ["QQA.US"]}}}},
                     {"plan_date": "2027-01-03", "accepted": {"taken": True, "sources": {"primary": {"day": "BUY", "picks": ["QQB.US"]}}}}, {"plan_date": "2027-01-03", "accepted": {"sources": BUY_QQA}},
                     dict(right, broken="the day was cut more than once")):
        assert word in held_(previous, names=["QQA.US"])["primary"], previous
    assert R.retention_fault({"cut": {"evidence": {"retention": {"names": []}}}}, dt.date(2027, 1, 4)) == ""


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


def test_t1_a_row_of_a_technical_day_is_no_order_of_any_paper_arm(monkeypatch):
    """P1-3 of 5b57d31b: the forecast record missing under the record rule, the evidence rule on at 30 % analyst upside, the trial observing.
    QQB - price 50, target 60 - waits in the pipeline of a technical day, and its row still said "[observe] trial 15: 22 share(s), limit
    50.5, stop 46": arm L of the paper book bought it."""
    for name, v in (("TFB_PLAN_PICKS", "2"), ("TFB_PLAN_HONEST", "enforce"), ("TFB_PLAN_TRIAL", "observe"), ("TFB_PLAN_EVIDENCE", "on"), ("TFB_PLAN_EV_UPSIDE_MIN", "30"),
                    ("GITHUB_SHA", "c0ffee")):
        monkeypatch.setenv(name, v)
    orders = lambda b: {a: [(x["symbol"], x["qty"], x["limit"], x["stop"]) for x in v if not x["why"]] for a, v in paper_book.arm_orders(paper_book.parse_ledger(b.tabs["_Daily_Plan"].values), 8.0).items() if v}  # noqa: E731
    whole = tabs()                                                            # with the record whole: the plan buys QQA, the trial at 15 % buys QQB too
    assert run(whole, monkeypatch=monkeypatch) == 0 and kinds(whole) == {"QQA.US": "PICK", "QQB.US": "PIPELINE"}
    assert "[observe] trial 15: 22 share(s), limit 50.5, stop 46" in ledger(whole)[1]["Labels"]
    assert orders(whole)["L"] == [("QQA.US", 22, 50.5, 46.0), ("QQB.US", 22, 50.5, 46.0)] and orders(whole)["M"] == orders(whole)["A"] == [("QQA.US", 22, 50.5, 46.0)]
    b = tabs(forecast=False)
    assert run(b, monkeypatch=monkeypatch) == 0 and kinds(b) == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and all(pp.is_technical(r["Labels"]) for r in ledger(b))
    assert not any(x in r["Labels"] for r in ledger(b) for x in dp.ARM_LABELS) and all("evidence rule" in r["Labels"] for r in ledger(b))      # no order label; every other label stays for a reader
    assert orders(b) == {}                                                    # no arm has an order: not the plan's, not the upside arm's, not the trial's
    # and the paper book refuses the row by itself: a ledger written before this correction carries the label on a technical row
    label = pp.technical_label("primary", "x")
    base = {"plan_date": "2026-11-10", "cut_at": "2026-11-10 10:00", "cut_quality": "VERIFIED", "rank": 2, "symbol": "QQB.US", "ccy": "USD", "entry": 50.0, "zone_low": 48.5,
            "zone_high": 50.5, "qty": 22, "stop": 46.0, "status": "OPEN", "status_reason": "", "status_at": ""}
    arm = "[observe] trial 15: 22 share(s), limit 50.5, stop 46 \u00b7 [observe] trial 30: 22 share(s), limit 50.5, stop 46 \u00b7 [observe] upside arm: 22 share(s) at 50"
    for kind in ("PIPELINE", "PICK"):
        assert {a for a, v in paper_book.arm_orders([dict(base, kind=kind, labels=arm)], 8.0).items() if v} >= {"B", "L", "M"}
        assert not any(paper_book.arm_orders([dict(base, kind=kind, labels=label + " \u00b7 " + arm)], 8.0).values()), kind
    assert paper_book.TECHNICAL == pp.TECHNICAL and label.startswith(paper_book.TECHNICAL) and paper_book.__version__ == "1.9.1"
    assert all(paper_book.TRIAL_RE.search(x + "15: 1 share(s), limit 2, stop 1") or paper_book.UPSIDE_RE.search(x + " 1 share(s) at 2") for x in dp.ARM_LABELS)      # the labels the plan leaves out are the ones the book reads


def test_t3_one_instant_for_the_cut(monkeypatch, capsys):
    """P1-10 of 5b57d31b: the record was 36 hours old to the minute when the run began; the cut that the record keeps came 90 seconds later.
    The plan had measured at the run's start, so the day was whole - and measured again at its own recorded time it was not. The age of
    the record, of the calendar and of each answer is measured at the ONE time that the cut keeps."""
    one_seat(monkeypatch)
    began, cut_at = NOW, NOW + dt.timedelta(seconds=90)                       # 10:00:00 and 10:01:30 Riyadh
    calls = []
    monkeypatch.setattr(dp, "_NOW", lambda: (calls.append(1), began if len(calls) == 1 else cut_at)[1])
    go = lambda b: (calls.clear(), monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on"), dp.run_once(False, book=b)[0])[2]  # noqa: E731
    old = tabs(forecast=page(view(through="2026-11-07"), stamp="2026-11-08 22:00"))                       # built 36 hours before the run began
    assert go(old) == 0 and record(old)["cut"]["at"] == "2026-11-10T07:01:30Z"
    ev = record(old)["cut"]["evidence"]["forecast_record"]
    assert (ev["whole"], ev["age_h"], ev["built"]) == (False, 36.02, "2026-11-08T19:00:00Z") and "36.0 hours before the cut: more than the 36" in ev["why"]
    assert DIAG in kinds(old).values() and picks(old) == [] and held(old, cut_at)["primary"] and "FORECAST RECORD NOT WHOLE" in capsys.readouterr().out
    edge = tabs(forecast=page(view(through="2026-11-07"), stamp="2026-11-08 22:02"))                      # 35 hours 59 minutes and 30 seconds before the cut
    assert go(edge) == 0 and record(edge)["cut"]["evidence"]["forecast_record"]["whole"] is True and "PICK" in kinds(edge).values() and held(edge, cut_at) == {"primary": []}
    assert record(edge)["cut"]["evidence"]["calendar"]["age_h"] == 18.76      # the calendar's age is taken at the same instant: 15:16 to 10:01:30
    # and the receipt measures it again, at the cut's own time (plan_publication.record_age_fault)
    cut = copy.deepcopy(record(edge)["cut"])
    word = "the forecast record was built after the cut's own time, or more than 36 hours before it"
    for at, want in (("2026-11-10T07:02:00Z", ""), ("2026-11-10T07:02:01Z", word), ("2026-11-08T19:01:59Z", word), ("2026-11-08T19:02:00Z", "")):      # 36 hours to the second, and the second after
        assert pp.record_age_fault(dict(cut, at=at), "primary") == want, at
    assert pp.technical(dict(cut, at="2026-11-10T07:02:01Z"))["primary"] == word
    silent = copy.deepcopy(cut)
    silent["evidence"]["forecast_record"]["built"] = None
    assert pp.record_age_fault(silent, "primary") == "the cut does not say when its forecast record was built" and pp.record_age_fault(dict(cut, at=None), "primary") == ""
    free = copy.deepcopy(cut)
    free["evidence"]["forecast_record"]["required"]["primary"] = False
    assert pp.record_age_fault(dict(free, at="2026-11-12T07:02:01Z"), "primary") == ""      # a list that did not need the record is not held to its age
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "plan_publication.record_state(rec_grid or [], cut_moment)" in src and "plan_publication.calendar_state(events[0], cut_moment" in src and '"at": plan_publication.stamp(cut_moment)' in src


def pick_(sym, rank, rebound=False):
    c = {"rank": rank, "symbol": sym, "entry": 50.0, "price": 50.0, "zone_low": 48.5, "zone_high": 50.5, "qty": 10, "alloc_sar": 1875.0, "stop": 46.0, "tp1": 55.0, "tp2": 60.0,
         "risk_sar": 150.0, "labels": ["SECOND SOURCE - the rebound list of 2026-11-09, place 1"] if rebound else []}
    return dict(c, rebound={"list": 1}) if rebound else c


# ----------------------------------------------------------------------------- T3 (the six changes are in LOST above: each is now a technical day)
def test_t3_the_producer_binds_the_rows_it_wrote(monkeypatch):
    rows = fr.order_rows(view())
    keys = fr.table_keys(rows)
    assert keys != fr.table_keys(rows[:-1]) != fr.table_keys(list(reversed(rows)))
    assert keys != fr.table_keys([dict(r, calls=r["calls"] + 1) if n == 0 else r for n, r in enumerate(rows)])      # a count is in it
    line = page()[1][0]
    m = pp._BUILT.match(line)
    assert m and (m.group(4), m.group(5)) == ("8", keys) and fr.__version__ == "1.0.2" and "forecast_record 1.0.2" in line
    old = pp._BUILT.match("Built 2026-11-10 03:10 Riyadh | forecast_record 1.0.1 | v_forecast_record | 1 market(s), calls scored through 2026-11-09 | the Daily Plan reads")
    assert old and old.group(4) is None                                       # a page of 1.0.1 is read, and says nothing of its rows: no record for a rule
    many = fr.page_rows([dict(r, market="M%03d" % n) for n in range(60) for r in view()], "2026-11-10 03:10")      # more rows than the page takes
    assert "| %d row(s), keys " % fr.MAX_ROWS in many[1][0] and pp._BUILT.match(many[1][0]).group(5) == fr.table_keys(fr.order_rows([dict(r, market="M%03d" % n) for n in range(60) for r in view()])[:fr.MAX_ROWS])


BOUND = {"low_to_pp": 2.7, "mid_to_pp": 4.3, "calls": 121, "days": 41, "scored_through": "2026-11-08", "promised_pp": 4.1, "delivered_pp": 2.1, "rose_pct": 70.0, "index_symbol": "QQQ",
         "beat_pct": 53.0, "reading": pp.READINGS[3], "suffixes": "US L", "market": "UK", "horizon": "2W", "band": "mid", "period": "forward"}


def test_t3_the_digest_binds_every_cell_that_the_plan_decides_on():
    """P1-8 of 5b57d31b: Rose 55 changed to 70 beside Beat 52 left the producer's digest as it was - it held a row's name and its calls - and
    a name back after a loss passed its test. Every column that the plan reads is in it now, as the producer writes it and as a reader is
    given it back."""
    rows = fr.order_rows(view())
    keys = fr.table_keys(rows)
    assert set(BOUND) == {col for h, col, _k in fr.COLUMNS if h in pp.RECORD_COLUMNS} and len(BOUND) == len(pp.RECORD_COLUMNS)      # each of them, by its view column
    for col, other in BOUND.items():
        assert fr.table_keys([dict(r, **{col: other}) if n == 0 else r for n, r in enumerate(rows)]) != keys, col
    assert fr.table_keys([dict(r, symbols=99, first_call="x", index_pp=9.9, excess_pp=9.9, share_of_promise=0.9, promise_to_pp=99.0) for r in rows]) == keys      # what the plan does not read is not bound
    # the producer's number and the text that the workbook gives back are one word
    for a_, b_ in ((55.0, "55"), (55.0, "55.0"), (2.6724, "2.6724"), (-0.69, "-0.69"), (0.0, "0"), (-0.0, "0"), (120, "120"), (1234.5, "1,234.5"), ("", ""), (None, "")):
        assert pp.record_cell("Rose %", a_) == pp.record_cell("Rose %", b_), (a_, b_)
    assert pp.record_cell("Rose %", 55.0) != pp.record_cell("Rose %", 70.0) and pp.record_cell("Rose %", "x") == "?x" and pp.record_cell("Beat %", "") != pp.record_cell("Beat %", 0)
    assert (pp.record_cell("Horizon", "1m"), pp.record_cell("Band", "LOW "), pp.record_cell("Reading", " lost money "), pp.record_cell("Suffixes", "US")) == ("1M", "low", "lost money", "US")
    grid = page()
    assert pp.record_state(grid, NOW)["whole"] and pp.record_state(grid, NOW)["keys"] == keys == pp._BUILT.match(grid[1][0]).group(5)
    head = grid[5]
    for column in pp.RECORD_COLUMNS:                                          # any one cell of the table changed on the page: not the rows that its producer wrote
        other = copy.deepcopy(grid)
        cell = other[6][head.index(column)]
        other[6][head.index(column)] = {"Rose %": "70.0", "Beat %": "53.0", "Calls": "121", "Days": "41", "Delivered %": "2.1", "Promised %": "4.1", "Low To %": "2.7", "Mid To %": "4.3"}.get(column, cell + "x")
        st = pp.record_state(other, NOW)
        assert st["whole"] is False and any("another digest" in f for f in st["faults"]), column
    seventy = copy.deepcopy(grid)                                             # ChatGPT's case: every relation of the table still holds, and only the digest knows
    for r in seventy[6:14]:
        r[head.index("Rose %")] = "70.0"
    st = pp.record_state(seventy, NOW)
    assert st["faults"] == ["the page's producer wrote 8 row(s) with another digest than the 8 that stand there"] and st["table"] == {}


def test_t3_a_suffix_belongs_to_one_market(monkeypatch):
    """P1-8 of 5b57d31b: another market's row named the suffix US, and a US name was read against that market's thirds."""
    two = fr.page_rows(view() + view(market="UK", suffix="L"), "2026-11-10 03:10")
    assert pp.record_state([[str(c) for c in r] for r in two], NOW)["whole"]
    for clash in ("US", "L US", "us"):
        st = pp.record_state([[str(c) for c in r] for r in fr.page_rows(view() + view(market="UK", suffix=clash), "2026-11-10 03:10")], NOW)
        assert st["whole"] is False and st["table"] == {} and "1 listing suffix(es) that the rows of two markets name: no name can be read against two markets" in st["faults"], clash
    one = fr.page_rows(view() + [dict(r, suffixes="L" if r["horizon"] == "1M" else "US") for r in view(market="UK", suffix="L")], "2026-11-10 03:10")      # at one horizon alone
    assert "1 listing suffix(es) that the rows of two markets name: no name can be read against two markets" in pp.record_state([[str(c) for c in r] for r in one], NOW)["faults"]
    one_seat(monkeypatch)                                                     # and at the cut: the day of a list that reads the record is technical
    b = tabs(forecast=[[str(c) for c in r] for r in fr.page_rows(view() + view(market="UK", suffix="US"), "2026-11-10 03:10")])
    assert run(b, monkeypatch=monkeypatch) == 0 and DIAG in kinds(b).values() and "listing suffix" in record(b)["cut"]["disposition"]["primary"]


ENTRY = {"date": "2026-09-01", "rose": 50.0, "beat": 50.0, "calls": 90}


def reading(rose=55.0, beat=52.0, calls=120, reading_=BEHIND, honest=0.5):
    return {"h": "1M", "market": "US", "promise": 2.0, "honest": honest, "band": "low", "why": "",
            "row": {"market": "US", "horizon": "1M", "band": "low", "calls": calls, "days": 40, "delivered": honest, "promised": 4.0, "rose": rose, "beat": beat, "index": "SPY", "reading": reading_}}


@pytest.mark.parametrize("name,now,then,verdict,fault,words", [
    ("ChatGPT's first row: 55 and 52 at or below the last buy, needs 65", reading(), None, "FAIL", "", "only 55% of buy calls like it rose (needs 65%)"),
    ("the share that rose is not there", reading(rose=None), None, "FAIL", "has no share that rose", "the test could not be made"),
    ("the share that beat is not there", reading(beat=None), None, "FAIL", "has no share that beat its index, and its reading speaks of one", "the test could not be made"),
    ("the share that rose is 110", reading(rose=110.0), None, "FAIL", "is not between 0 and 100", "the test could not be made"),
    ("the share that beat is -3", reading(rose=70.0, beat=-3.0), None, "FAIL", "is not between 0 and 100", "the test could not be made"),
    ("the share of the losing entry is 400", reading(rose=70.0), dict(ENTRY, rose=400.0), "FAIL", "kept from the losing entry is not between 0 and 100", "the test could not be made"),
    ("no index to beat: a whole row that says so", reading(rose=70.0, beat=None, reading_=NO_INDEX), None, "FAIL", "", "the record has no index to set buy calls like it against"),
    # P1-9 of 5b57d31b: a row that says "no index read" can never pass, and one that holds a share against an index beside those words contradicts itself
    ("no index was read, and a share that beat one stands beside it", reading(rose=70.0, beat=52.0, reading_=NO_INDEX), None, "FAIL", "says that no index was read, and holds a share that beat one",
     "the test could not be made"),
    ("calls that lost money, and no index beside them", reading(rose=70.0, beat=None, reading_=LOST_MONEY, honest=-1.2), None, "FAIL", "", "the record has no index to set buy calls like it against"),
    ("calls that lost money, with their index", reading(rose=40.0, beat=45.0, reading_=LOST_MONEY, honest=-1.2), None, "FAIL", "", "only 40% of buy calls like it rose (needs 65%)"),
    ("a reading that speaks of the index, and no share against it", reading(rose=70.0, beat=None, reading_=BEAT), None, "FAIL", "has no share that beat its index, and its reading speaks of one",
     "the test could not be made"),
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


def test_t4_a_reading_without_an_index_is_an_answer_and_one_that_contradicts_itself_is_none(monkeypatch, capsys):
    """P1-9 of 5b57d31b. "no index read" with Rose 70 and no share against an index: FAIL, on whole evidence - there is nothing to beat. The
    same row with Beat 52 written beside it: PASS and BUY. And calls that lost money may have no index beside them: the view reads the loss
    first, so that row is whole, and the name is not bought - a decision, not a fault."""
    none = back_after_a_loss(monkeypatch, low_third(rose_pct=70.0, beat_pct=None, reading=NO_INDEX))
    seen = record(none)["cut"]["considered"]["primary"]["QQA.US"]["retest"]
    assert (seen["verdict"], seen["fault"], seen["reading"], seen["beat"]) == ("FAIL", "", NO_INDEX, None) and kinds(none) == {"QQA.US": "PIPELINE"}
    assert held(none) == {"primary": []} and record(none)["cut"]["disposition"] == {"primary": ""} and "the record has no index to set buy calls like it against" in ledger(none)[0]["Waiting For"]
    both = back_after_a_loss(monkeypatch, low_third(rose_pct=70.0, beat_pct=52.0, reading=NO_INDEX))
    assert kinds(both) == {"QQA.US": DIAG} and picks(both) == [] and "FORECAST RECORD NOT WHOLE" in capsys.readouterr().out
    assert "1 row(s) without their result or their share, or with a reading that their result does not give" in record(both)["cut"]["evidence"]["forecast_record"]["faults"]
    assert held(both)["primary"] and record(both)["cut"]["disposition"]["primary"].startswith("the forecast record was not whole at the cut")
    lost = back_after_a_loss(monkeypatch, low_third(rose_pct=70.0, beat_pct=None, delivered_pp=-1.2, reading=LOST_MONEY))
    seen = record(lost)["cut"]["considered"]["primary"]["QQA.US"]["retest"]
    assert (seen["verdict"], seen["fault"], seen["reading"]) == ("FAIL", "", LOST_MONEY) and kinds(lost) == {"QQA.US": "PIPELINE"} and held(lost) == {"primary": []}
    assert pp.record_state(low_third(rose_pct=70.0, beat_pct=None, delivered_pp=-1.2, reading=LOST_MONEY), NOW)["whole"]
    assert pp.record_state(low_third(beat_pct=None, reading=NO_INDEX), NOW)["whole"] and not pp.record_state(low_third(beat_pct=0.0, reading=NO_INDEX), NOW)["whole"]
    assert not pp.record_state(low_third(beat_pct=None, reading=BEHIND), NOW)["whole"]      # a reading that speaks of the index needs the share, as before


def test_t4_a_fault_of_the_test_itself_is_a_fault_of_the_day_only_when_the_test_decides():
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "earn": "CLEAR", "earn_failed": False, "earn_needed": True, "earn_seen": "2027-01-03 15:16", "earn_asked": "2027-01-03 15:16"}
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
KEPT = "eodhd via calendar_provider v1.5.0 [sync failed: provider disabled] [earnings: not asked at 2026-11-09 15:16 - the provider is switched off or has no key; date kept%s] +carried"


@pytest.mark.parametrize("name,source,want", [
    ("first seen the evening before, by a named source", KEPT % " from 2026-11-09 15:16", "CLEAR"),
    ("first seen 36 hours before the cut, to the minute", KEPT % " from 2026-11-08 22:00", "CLEAR"),
    ("first seen 36 hours and a minute before the cut", KEPT % " from 2026-11-08 21:59", "technical"),
    ("first seen a minute after the cut", KEPT % " from 2026-11-10 10:01", "technical"),
    ("no word of when it was first seen", KEPT % "", "technical"),
    ("a time that is no time", KEPT % " from 9 Nov", "technical"),
    ("a time that looks like one", KEPT % " from 2026-11-31 15:16", "technical"),
    ("the row's own time and no earnings note (a row of 1.3.3)", "eodhd via calendar_provider v1.4.0 [sync failed: provider disabled] +carried", "technical"),
    ("a time, and no source that can be named", (KEPT % " from 2026-11-09 15:16").replace("eodhd via calendar_provider v1.5.0", "prior source unknown"), "technical"),
    ("a time, and a placeholder for a source", (KEPT % " from 2026-11-09 15:16").replace("eodhd via calendar_provider v1.5.0", "N/A"), "technical"),
    ("a time, and the words of a run that fetched nothing for a source", (KEPT % " from 2026-11-09 15:16").replace("eodhd via calendar_provider v1.5.0 [sync failed: provider disabled]", "provider disabled \u2014 blank dates"),
     "technical")])
def test_t5_a_kept_date_clears_only_with_its_own_time_and_its_source(name, source, want, monkeypatch):
    """P1-5 of fa11e129 and rulings j and k on 5b57d31b: the provider switched off, a cut at 10:00 on 10 Nov, a kept date of 10 Dec. The
    date clears only as the answer that FIRST gave it: seen - by the row's own earnings note - not after the cut and not more than 36
    hours before it, from the calendar's named provider. The row's Updated At says 9 Nov 15:16 in every case here and decides nothing."""
    cal = [CAL_HEAD, ["QQA.US", "2026-12-10", 30, "", "", "2026-11-09 15:16", source], ["QQB.US", "2026-12-28", 48, "", "", "2026-11-09 15:16", ANSWERED]]
    b = earn_cut(cal, monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    if want == "CLEAR":
        assert (seen["earn"], seen["earn_failed"], seen["earn_kept"]) == ("CLEAR", False, True) and kinds(b)["QQA.US"] == "PICK" and held(b) == {"primary": []}, name
        assert seen["earn_seen"] in ("2026-11-09 15:16", "2026-11-08 22:00")
    else:
        assert (seen["earn"], seen["earn_failed"], seen["earn_needed"]) == ("UNKNOWN", True, True) and "the calendar's date for it (2026-12-10) clears nothing" in seen["earn_why"], name
        assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": DIAG} and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]


def test_t5_a_near_date_blocks_whatever_stands_behind_it(monkeypatch):
    cal = [CAL_HEAD, ["QQA.US", "2026-11-14", 4, "", "", "", "prior source unknown [sync failed: provider disabled] +carried"], ["QQB.US", "2026-12-28", 48, "", "", "2026-11-09 15:16", ANSWERED]]
    b = earn_cut(cal, monkeypatch)
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert (seen["earn"], seen["earn_failed"]) == ("BLOCK", False) and "a date that could not clear (no source is named for it): it blocks" in seen["earn_why"]
    assert {r["Symbol"]: r["Waiting For"] for r in ledger(b)}["QQA.US"] == "earnings in 4 day(s)" and kinds(b)["QQB.US"] == "PICK" and held(b) == {"primary": []}
    old = [CAL_HEAD, ["QQA.US", "2026-11-14", 4, "", "", "2026-10-01 15:16", KEPT % " from 2026-10-01 15:16"], cal[2]]      # ruling j: an approaching date blocks however old its word is
    aged = earn_cut(old, monkeypatch)
    assert record(aged)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK" and kinds(aged) == {"QQA.US": "PIPELINE", "QQB.US": "PICK"} and held(aged) == {"primary": []}


def test_t5_the_receipt_measures_every_clearance_again_at_the_cuts_own_time(monkeypatch):
    """P1-10 of 5b57d31b, for the calendar: what cleared a name is held against the ONE time that the cut keeps as its own."""
    b = earn_cut([CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "", "", "", "", "", NO_DATE]], monkeypatch)
    assert held(b) == {"primary": []} and kinds(b) == {"QQA.US": "PICK", "QQB.US": "PICK"}
    date_word = "a name was cleared by an earnings date whose time does not stand at the cut's own time"
    answer_word = "a name was cleared by an earnings answer whose time does not stand at the cut's own time"
    for name, key, value, word in (("QQA.US", "earn_seen", "2026-11-08 21:59", date_word), ("QQA.US", "earn_seen", "2026-11-10 10:01", date_word), ("QQA.US", "earn_seen", None, date_word),
                                   ("QQA.US", "earn_seen", "2026-11-31 15:16", date_word), ("QQB.US", "earn_asked", "2026-11-08 21:59", answer_word), ("QQB.US", "earn_asked", None, answer_word)):
        cut = copy.deepcopy(record(b)["cut"])
        cut["considered"]["primary"][name][key] = value
        assert pp.technical(cut) == {"primary": word}, (name, value)
    late = copy.deepcopy(record(b)["cut"])
    late["at"] = "2026-11-11T00:17:00Z"                                        # the same answers, and a cut 36 hours and a minute after them
    assert pp.technical(late) == {"primary": date_word}
    edge = copy.deepcopy(record(b)["cut"])
    edge["at"] = "2026-11-11T00:16:00Z"                                        # 36 hours to the minute: the last of them is inside
    assert pp.technical(edge) == {"primary": ""}


# ----------------------------------------------------------------------------- S6
def test_s6_pins_and_ci():
    assert (dp.__version__, pp.__version__, R.__version__, sync.__version__, fr.__version__) == ("1.38.0", "1.1.0", "1.0.2", "1.3.4", "1.0.2")
    assert '__version__ = "1.5.0"' in (ROOT / "core/providers/calendar_provider.py").read_text(encoding="utf-8")      # read, not imported: this suite runs without an HTTP library
    assert "[SELECTION-EVIDENCE]" in dp.__doc__ and "fa11e129" in dp.__doc__ and "fa11e129" in pp.__doc__ and "fa11e129" in R.__doc__
    assert all("5b57d31b" in (m.__doc__ or "") for m in (dp, pp, R, fr, paper_book)) and "5b57d31b" in (ROOT / "scripts/run_calendar_sync.py").read_text(encoding="utf-8")
    assert "5b57d31b" in (ROOT / "core/providers/calendar_provider.py").read_text(encoding="utf-8") and paper_book.__version__ == "1.9.1"
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert all(p in pins for p in ('("daily_plan", "1.38.0", ', '("plan_publication", "1.1.0", ', '("decision_receipt", "1.0.2", ', '("run_calendar_sync", "1.3.4", ',
                                   '("forecast_record", "1.0.2", ', '("core.providers.calendar_provider", "__version__", "1.5.0",', '("paper_book", "1.9.1", '))
    cal_wf = (ROOT / ".github/workflows/calendar_sync.yml").read_text(encoding="utf-8")      # the calendar's run leaves its record: one command, after a run that wrote
    assert 'if [[ "$MODE" == "--write" ]]; then python scripts/plan_publication.py --producer calendar_sync; fi' in cal_wf and cal_wf.index("python scripts/run_calendar_sync.py $MODE") < cal_wf.index("--producer calendar_sync; fi")
    assert "scripts/decision_receipt.py" in pp.FILES and set(pp.PRODUCERS) == {"exit_plan", "rebound_watch", "calendar_sync"} and R.PRODUCERS == ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_evidence.py" in ci and "tests/test_calendar_request_outcomes.py" in ci and "VERSION 1.1.234" in ci
    workflow = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_SELECTION" not in workflow and "TFB_PLAN_PUBLICATION: ${{ vars.TFB_PLAN_PUBLICATION || 'on' }}" in workflow      # no setting was added: the record of the cut is the switch
    sheet = (ROOT / "docs/evidence/TFB_Commit_Sheet_daily_plan_1.38.0_selection_evidence_2026-12-23.md").read_text(encoding="utf-8")
    assert "1.38.0" in sheet and "Rollback" in sheet and "fa11e129" in sheet and "## After the review of 5b57d31b" in sheet and "not** a rollback to 1.37.0" in sheet
