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
import json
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
from tests.test_daily_plan import K, NOW, OK_LINE, QH, ROOT, Sheet, _env, board, book, lots, qrow  # noqa: F401  (_env: autouse)
from tests.test_plan_publication import ANSWERED, CAL_HEAD, LEADERS, NO_DATE, RAN, div_said, marked, record, run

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


@pytest.fixture(autouse=True)
def _calendar_day(monkeypatch):
    """P2 of ChatGPT's review of da2b4d5e ("failed under UTC and passed under Asia/Riyadh. It expected 40 days and received 39. Freeze the
    calendar date in the fixture"): the calendar's own day (Riyadh) is the plan day of these tests, whatever the machine's clock and zone."""
    monkeypatch.setattr(sync, "_today_riyadh", lambda: TODAY)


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
    said = dict({"harvest": {"at": "2026-11-09 15:16", "pages": {p: 2 for p in pages}, "symbols": 2, "keys": "ab" * 32, "reports": reports, "dividends": div_said([r[0] for r in cal[1:]])}, "attempt": RAN}, **change)
    return pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, when, cal, said)


def tabs(qual=TWO, forecast=None, cal=CAL_TWO, run_of=True, **over):
    """run_of: the calendar's run left its record of the page (the default); False: it left none; a grid: that record."""
    all_ = {"Top_10_Investments": Sheet(board(qual=qual)), "Global_Markets": Sheet(SOURCES), "Market_Leaders": Sheet(LEADERS), "Calendar_Events": Sheet(cal),
            "Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"])]), "_Portfolio_CostBasis": Sheet([list(pp.TABLES["_Portfolio_CostBasis"])])}
    if forecast is not False:
        all_["Forecast_Record"] = Sheet(page() if forecast is None else forecast)
    if run_of is not False:
        all_[RUN_TAB] = Sheet(made(cal) if run_of is True else run_of)
    return book(**marked(dict(all_, **over)))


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
    """What a receipt would hold against each list of the day: {source: [faults]} - [] is a day on whole evidence. What the cut kept is held
    to the workbook's tab of proved decisions (a receipt that writes holds it to its store: receipt_step)."""
    before = R.preceding_session(day)
    tab = pp.proved_entry(pp.proved_read(b.tabs[pp.PROVED_TAB].values) if pp.PROVED_TAB in b.tabs else None, before.isoformat(), "rehearsal")
    seen = R.ledger_facts(pp.by_name(b.tabs["_Daily_Plan"].values, before.isoformat()), pp.rights(tab, "primary")[0])      # the step's own reading of that session's ledger
    return R.record_faults(record(b), b.tabs["_Daily_Plan"].values, day, now + dt.timedelta(minutes=1), {}, [], "rehearsal", {"tab": tab, "ledger": seen})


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


def of_run(grid, at="2026-11-09T12:16:00Z", name=RAN):
    """The record of a calendar's run with the mark of the last run that asked beside it, as a cut reads them (daily_plan.read_calendar_run)."""
    return dict(pp.read_producer(grid, "calendar_sync"), begun={"at": at, "run_id": None, "id": name})


WHOLE_RUN = of_run(made(CAL_TWO))                                             # the calendar's run left its record of the page: 9 Nov 15:17 Riyadh
FRESH = pp.calendar_state(CAL_TWO, NOW, WHOLE_RUN, "Top_10_Investments")  # last run 9 Nov 15:16: 18.7 hours before the cut, and shown whole
BARE = pp.calendar_state(CAL_TWO, NOW, None, "Top_10_Investments")        # the same page, and nothing that shows whose work it is
_OLD_PAGE = [CAL_HEAD, ["QQZ.US", "2026-12-24", 44, "", "", "2026-11-08 15:16", ANSWERED.replace("2026-11-09 15:16", "2026-11-08 15:16")]]
STALE = pp.calendar_state(_OLD_PAGE, NOW, of_run(made(_OLD_PAGE, at="2026-11-08T12:17:00Z"), "2026-11-08T12:16:00Z"), "Top_10_Investments")      # 42.7 hours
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


NO_REPORT = "the calendar's last reading of its report holds something that is no report (%s): what it stood for is not known"
AFTER_ = "; its next report (2026-12-24) is beyond the window and clears nothing by itself"


@pytest.mark.parametrize("row,state,eligible,failed,why", [
    # P1-1 of ChatGPT's review of 91494745: THE EARLIEST REPORT THAT REMAINS AT THE CUT - the row's own date has passed, its note names the one after
    (dict(erow(D(2026, 11, 9), 0.0), then=D(2026, 11, 12)), "BLOCK", False, False, "its next report is on 2026-11-12"),
    (dict(erow(D(2026, 11, 9), 0.0), then=D(2026, 11, 10)), "BLOCK", False, False, "its next report is on 2026-11-10"),
    # the one after is beyond the window: it clears nothing by itself - the name is judged on its own request, which stands or does not
    (dict(erow(D(2026, 11, 9), 0.0), then=DATE), "UNKNOWN", True, False, "the calendar's provider was asked and names no report inside the window - its next one is on 2026-12-24"),
    (dict(erow(D(2026, 11, 9), 0.0, at=OLD), then=DATE), "UNKNOWN", False, True, "the calendar's word on it (answered) does not stand: " + OLD_WORD + AFTER_),
    (dict(erow(D(2026, 11, 9), 0.0, outcome="failed", why="HTTP 503", kept=True, kept_from=EVE), then=DATE), "UNKNOWN", False, True, "the calendar's request for it gave no answer (failed: HTTP 503)" + AFTER_),
    (dict(erow(D(2026, 11, 10)), then=D(2026, 11, 12)), "BLOCK", False, False, "its next report is on 2026-11-10"),      # the row's own date is today: it is the next report
    (dict(erow(DATE), then=D(2027, 2, 10)), "CLEAR", True, False, "its next report is on 2026-12-24"),               # the row's own date is ahead: the one after is not read
    (dict(erow(D(2026, 11, 8), 0.0), then=D(2026, 11, 9)), "UNKNOWN", True, False, "the calendar's provider was asked and names no report after 2026-11-08"),      # both have passed: as a row without one
    (dict(erow(None, 3.0), then=D(2026, 11, 12)), "BLOCK", False, False, "its next report is on 2026-11-12"),       # no date of its own: the one after speaks, not the count
    (dict(erow(D(2026, 11, 9), 0.0, outcome="failed", why="HTTP 503", kept=True, kept_from=EVE), then=D(2026, 11, 12)), "BLOCK", False, False, "its next report is on 2026-11-12"),
    # P1-4 of 91494745: A REPORT THAT WAS READ AND IS NO REPORT ("malformed") - no date clears the name, carried or fresh; a near one still blocks
    (erow(DATE, outcome="malformed", why="x", kept=True, kept_from=EVE), "UNKNOWN", False, True, "the calendar's request for it gave no answer (malformed: x); " + NOTHING + NO_REPORT % "x"),
    (erow(DATE, outcome="malformed", why="its report date is not a date"), "UNKNOWN", False, True,
     "the calendar's request for it gave no answer (malformed: its report date is not a date); " + NOTHING + NO_REPORT % "its report date is not a date"),
    (erow(D(2026, 11, 12), outcome="malformed", why="x", kept=True, kept_from=EVE), "BLOCK", False, False, "its next report is on 2026-11-12 - a date that could not clear (" + NO_REPORT % "x" + "): it blocks"),
    (erow(None, outcome="malformed", why="it has no report date"), "UNKNOWN", False, True, "the calendar's request for it gave no answer (malformed: it has no report date)"),
    (dict(erow(D(2026, 11, 9), 0.0, outcome="malformed", why="x"), then=DATE), "UNKNOWN", False, True, "the calendar's request for it gave no answer (malformed: x)" + AFTER_),
    # the control: an outage is not that - what was known before stands for its time
    (erow(DATE, outcome="failed", why="HTTP 503", kept=True, kept_from=EVE), "CLEAR", True, False, "its next report is on 2026-12-24")])
def test_s4_the_report_after_and_a_report_that_was_no_report(row, state, eligible, failed, why):
    got = dp.earnings_evidence(row, TODAY, 7, FRESH, NOW)
    assert (got["state"], got["eligible"], got["failed"], got["why"]) == (state, eligible, failed, why)
    assert "malformed" in pp.EARNINGS_OUTCOMES and pp.EARNINGS_UNREAD == "malformed"


def test_s4_the_note_names_the_report_after_and_every_reader_takes_it():
    src = "eodhd via calendar_provider v1.5.0"
    note = src + " [earnings: answered at %s; then 2026-11-12]" % EVE
    kept = src + " [earnings: malformed at %s - x; date kept from %s; then 2026-12-24] +carried" % (EVE, OLD)
    assert pp.earnings_answer(note) == {"outcome": "answered", "at": EVE, "why": "", "kept": False, "kept_from": None, "then": "2026-11-12"}
    assert pp.earnings_answer(kept) == {"outcome": "malformed", "at": EVE, "why": "x", "kept": True, "kept_from": OLD, "then": "2026-12-24"}
    assert "then" not in pp.earnings_answer(src + " [earnings: answered at %s]" % EVE) and pp.earnings_answer(src + " [earnings: answered at %s; then soon]" % EVE)["outcome"] == "not said"
    assert pp.earnings_source(note) == pp.earnings_source(kept) == src       # whose answer the date is: without the notes
    grid = [CAL_HEAD, ["QQA.US", "2026-11-09", 0, "", "", EVE, note], ["QQB.US", "2026-12-21", 41, "", "", OLD, kept], ["QQC.US", "", "", "", "", "", src + " [earnings: answered at %s; then 2026-11-12]" % EVE]]
    rows = dp.read_earnings(grid)
    assert (rows["QQA.US"]["date"], rows["QQA.US"]["then"]) == (D(2026, 11, 9), [D(2026, 11, 12)]) and rows["QQB.US"]["then"] == [DATE] and rows["QQC.US"]["then"] == [D(2026, 11, 12)]
    days = dp.read_calendar(grid, [], TODAY)                                  # the count that the block and a pick's status read
    assert (days["QQA.US"]["earn_days"], days["QQB.US"]["earn_days"], days["QQC.US"]["earn_days"]) == (2.0, 41.0, 2.0)
    assert dp.read_calendar(grid, [], D(2026, 11, 9))["QQA.US"]["earn_days"] == 0.0 and dp.read_calendar(grid, [])["QQA.US"]["earn_days"] == 0.0      # its own date while it stands; without a day: the stored count
    assert pp.calendar_state(grid)["answers"] == {"answered": 2, "malformed": 1}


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
    with_row = record(b)["cut"]["considered"]["primary"]["QQA.US"]            # P1-5 of a66133c9: nor does a ROW of such a page clear its name - QQA's date of 24 Dec is the word of nobody
    assert (with_row["earn"], with_row["earn_failed"], with_row["earn_needed"]) == ("UNKNOWN", True, True) and said["complete_why"] in with_row["earn_why"]
    assert "on a page that is not shown to be the whole work of the run its record speaks of" in with_row["earn_why"] and "clears nothing" in with_row["earn_why"]
    assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"} and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]
    near = [CAL_HEAD, ["QQA.US", "2026-11-12", 2, "", "", "2026-11-09 15:16", ANSWERED]]      # a date two days away on such a page still blocks: a BLOCK is the one word it keeps
    blocked = tabs(forecast=False, cal=near, run_of=NOT_SHOWN[name](near))
    assert run(blocked, monkeypatch=monkeypatch) == 0 and record(blocked)["cut"]["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK"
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
    rowed = "a name was cleared, excused or turned away on a calendar page that is not shown to be the whole work of the run its record speaks of"
    old = {"at": "2026-11-08T18:58:00Z", "run_id": None, "id": RAN}
    for change in (lambda c: c.update(producer=None, begun=None), lambda c: c.update(page_sha256="0" * 64), lambda c: (c["producer"].update(at="2026-11-08T18:59:00Z", begun=old), c.update(begun=old)),
                   lambda c: c["producer"]["harvest"].update(pages={"My_Portfolio": 2}), lambda c: c["producer"]["files"].update({"scripts/run_calendar_sync.py": None}), lambda c: c.update(page="")):
        cut = copy.deepcopy(record(b)["cut"])
        change(cut["evidence"]["calendar"])
        assert pp.names_fault(cut, "primary") == rowed and pp.technical(cut)["primary"]      # P1-5 of a66133c9: QQA was cleared by its row's date - on a page that is nobody's
        cut["considered"]["primary"]["QQA.US"]["earn_needed"] = False
        assert pp.names_fault(cut, "primary") == word and pp.technical(cut)["primary"]       # and QQB waited as "not asked"
    cut = copy.deepcopy(record(b)["cut"])
    for sym in ("QQA.US", "QQB.US"):
        cut["considered"]["primary"][sym].update(earn_needed=False, dividend=dict(cut["considered"]["primary"][sym]["dividend"], needed=False))               # a name that another rule had turned away rests on nothing of the calendar
    cut["evidence"]["calendar"].update(producer=None, begun=None)
    assert pp.names_fault(cut, "primary") == "" and pp.technical(cut) == {"primary": "the run that made the calendar left no record"}      # 1.1.2: whom it would have taken instead is another matter
    cut = copy.deepcopy(record(b)["cut"])                                     # a block needs no page of anybody's: it is the one word that stands without
    cut["considered"]["primary"]["QQA.US"].update(earn="BLOCK", earn_eligible=False)
    cut["considered"]["primary"]["QQB.US"]["earn_needed"] = False
    for sym in ("QQA.US", "QQB.US"):
        cut["considered"]["primary"][sym]["dividend"]["needed"] = False        # ... and where the report blocks, nothing rests on the dividend (daily_plan 1.40.0)
    cut["evidence"]["calendar"].update(producer=None, begun=None)
    assert pp.names_fault(cut, "primary") == "" and "left no record" in pp.technical(cut)["primary"]      # of the name; the list's seats are another matter (1.1.2)


def test_s4_a_mark_that_no_record_answers_holds_the_list_whatever_its_names_say(monkeypatch):
    """P1-2 of ChatGPT's review of 0ee57970: "A known unmatched attempt must make the primary technical before seat allocation. The protective
    earnings block can remain." (plan_publication 1.1.2: technical)."""
    b = earn_cut([CAL_HEAD, ["QQA.US", "2026-11-12", 2, "", "", "2026-11-09 15:16", ANSWERED], ["QQB.US", "2026-11-12", 2, "", "", "2026-11-09 15:16", ANSWERED]], monkeypatch)
    made_ = record(b)["cut"]
    assert pp.technical(made_) == {"primary": ""} and {x["earn"] for x in made_["considered"]["primary"].values()} == {"BLOCK"}
    for change, word in ((lambda c: c["begun"].update(id="cd" * 16), "a later run of the calendar"), (lambda c: c["begun"].update(id=None), "the mark of the calendar's last run is not there"),
                         (lambda c: c.update(producer=None), "left no record"), (lambda c: c["producer"].update(attempt=None), "a later run of the calendar"),
                         (lambda c: c.update(begun=None), "the mark of the calendar's last run is not there"), (lambda c: c.update(page_sha256="0" * 64), "not the page that its run's record speaks of"),
                         (lambda c: (c.update(page_sha256=None), c["producer"].update(page_sha256=None)), "not the page that its run's record speaks of"),
                         (lambda c: c["begun"].update(at="2026-11-09T12:18:00Z"), "of an earlier time than the mark of its own run")):
        cut = copy.deepcopy(made_)
        change(cut["evidence"]["calendar"])
        assert word in pp.technical(cut)["primary"] and all(x["earn"] == "BLOCK" for x in cut["considered"]["primary"].values())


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
    far, soon, old = (TODAY + dt.timedelta(days=40)).isoformat(), (TODAY + dt.timedelta(days=12)).isoformat(), "eodhd via calendar_provider v1.4.0"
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
    far, new = (TODAY + dt.timedelta(days=40)).isoformat(), "eodhd via calendar_provider v1.5.0"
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
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "dividend": T.CLEARED, "earn": "CLEAR", "earn_failed": False, "earn_needed": True, "earn_seen": "2027-01-03 15:16", "earn_asked": "2027-01-03 15:16"}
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


def utc(hhmm, n=0):
    """`hhmm` UTC on 10 Nov 2026, or `n` days after it. The US session of those days opens at 14:30 UTC; its receipt is taken from 10:30 on."""
    return dt.datetime(2026, 11, 10, int(hhmm[:2]), int(hhmm[3:]), tzinfo=dt.timezone.utc) + dt.timedelta(days=n)


def receipt_step(b, store, when, tmp_path, **change):
    """The receipt's step at `when`, as its workflow runs it: the action plan's run of a minute before - the plan's publication record and
    its ledger rows of the day, as the workbook holds them - a store that answers at `when`, and the workbook for the tab of the proved
    decisions. change: what that run read otherwise (a ledger it could not read)."""
    day = when.astimezone(dp.RIYADH).date().isoformat()
    grid = b.tabs["_Daily_Plan"].values
    left = dict(T.run(), at=(when - dt.timedelta(minutes=1)).isoformat(), publication=b.tabs[pp.TAB].values if pp.TAB in b.tabs else [],
                ledger_grid=[list(r) for n, r in enumerate(grid) if n == 0 or str(r[0])[:10] == day], capture=dict(T.CAPTURE, as_of=(when - dt.timedelta(minutes=30)).isoformat()))
    left.update(change)
    f = tmp_path / "run.json"
    f.write_text(json.dumps(left))
    store.now = when
    return R.main(["--input", str(f)], now=when, store=store, env={"TFB_RECEIPT_WRITE": "on", "GITHUB_SHA": "c0ffee"}, book=b)


def stored(store, session="2026-11-10"):
    """The store's rows of one session, as its reader gives them."""
    return [r for r in store.data if r["session"] == session]


def proved_of_tab(b, session="2026-11-10"):
    return pp.proved_entry(pp.proved_read(b.tabs[pp.PROVED_TAB].values) if pp.PROVED_TAB in b.tabs else None, session, "rehearsal")


def first_day(monkeypatch, scores=(80, 60), **kw):
    """10 Nov, one seat, strict entry: the cut of 10:00 Riyadh. QQA at 80 is the pick, QQB waits."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    b = tabs(qual=both(*scores), **kw)
    assert run(b, monkeypatch=monkeypatch) == 0
    return b


def second_day(b, monkeypatch, scores=(68, 80), n=1):
    """The cut of the next morning: QQA at 68 is under the entry level of a new name and above the level of a pick that stays."""
    at = shift(b, n, both(*scores))
    assert run(b, now=at, monkeypatch=monkeypatch) == 0
    return at


KEPT_A, NEW_B = {"QQA.US": "PICK", "QQB.US": "PIPELINE"}, {"QQB.US": "PICK", "QQA.US": "PIPELINE"}


def two_days(monkeypatch, tmp_path, first_record, day1=(77, 80), day2=(68, 80)):
    """ChatGPT's two days on one seat: QQA and QQB at `day1` scores, then at `day2`; the record of day one is `first_record`. Between them
    the day's look of 11:00 UTC and its receipt of 11:05, as the store took it."""
    b = first_day(monkeypatch, day1, forecast=first_record)
    store = T.Store()
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
    return b, second_day(b, monkeypatch, day2), store


def test_t1_a_technical_pick_is_no_kept_pick_the_next_day(monkeypatch, tmp_path):
    """P1-1 of fa11e129. 10 Nov: 77 and 80, the record missing - QQA, technical. 11 Nov: 68 and 80, the record whole - QQA took the seat as
    an economic BUY, kept at the lower level by a day that had recommended nothing. With the day before whole, QQB had it."""
    b, next_, store = two_days(monkeypatch, tmp_path, False)
    assert kinds(b, "2026-11-10") == {"QQA.US": DIAG, "QQB.US": "PIPELINE"} and [r["kind"] for r in store.seals()] == ["rehearsal-technical"]
    assert kinds(b, "2026-11-11") == NEW_B and proved_of_tab(b) == {"session": "2026-11-10", "class": "rehearsal", "sources": {}}
    waits = {r["Symbol"]: r["Waiting For"] for r in ledger(b, "2026-11-11")}
    assert "under the entry level 72" in waits["QQA.US"]                      # a new name at 68: not the 67 of a pick that stays
    assert record(b)["cut"]["disposition"] == {"primary": ""} and held(b, next_, TODAY + dt.timedelta(days=1)) == {"primary": []}
    control, _n, _s = two_days(monkeypatch, tmp_path, None)                   # the day before whole: QQB on both days, and day two is the same decision
    assert kinds(control, "2026-11-10") == NEW_B and kinds(control, "2026-11-11") == kinds(b, "2026-11-11")
    kept, _n, _s = two_days(monkeypatch, tmp_path, None, day1=(60, 80), day2=(60, 68))      # and a pick of a whole, sealed day does stay down to 67, as it did
    assert kinds(kept, "2026-11-11")["QQB.US"] == "PICK"
    lost, _n, _s = two_days(monkeypatch, tmp_path, False, day1=(60, 80), day2=(60, 68))     # the same two days with day one technical: 68 is a new name under 72
    assert kinds(lost, "2026-11-10")["QQB.US"] == DIAG and kinds(lost, "2026-11-11") == {"QQA.US": "PIPELINE", "QQB.US": "PIPELINE"}


def damaged_calendar(b):
    b.tabs["Calendar_Events"] = Sheet([r[:5] for r in b.tabs["Calendar_Events"].values])      # its Source column is gone: a table that is not whole


def no_ledger(b):
    return {"ledger_grid": []}


# what happened on 10 Nov after the cut, in order: ("look", UTC) a look of the plan; ("seal", UTC[, what the action plan's run read otherwise]) the
# receipt's step; ("damage", what) the workbook changes. Then which name has the seat on 11 Nov, and what the store sealed for the main list.
PROVED = {
    "a look of 10:20 and an economic seal of 10:35": ([("look", "10:20"), ("seal", "10:35")], KEPT_A, "primary"),                       # ChatGPT's row 1: the window is the receipt's
    "a good look of 11:00, and the receipt cannot read the ledger": ([("look", "11:00"), ("seal", "11:05", no_ledger)], NEW_B, "technical"),      # row 2
    "a last look of 11:00 and a receipt of 14:15": ([("look", "11:00"), ("seal", "14:15")], NEW_B, "technical"),                           # row 3: the look is older than three hours
    "an economic seal of 11:05, then a damaged calendar header at the look of 13:00": (
        [("look", "11:00"), ("seal", "11:05"), ("damage", damaged_calendar), ("look", "13:00"), ("seal", "13:05")], KEPT_A, "primary"),   # row 4: a later technical look erases nothing
    "a technical seal of 10:35 that a whole one of 11:05 follows": ([("look", "10:20"), ("seal", "10:35", no_ledger), ("look", "11:00"), ("seal", "11:05")], KEPT_A, "primary"),
    "looks, and no receipt at all": ([("look", "11:00"), ("look", "12:00")], NEW_B, None),
    "a look of the morning alone and a seal on it": ([("seal", "10:31")], NEW_B, "technical"),                                           # the cut of 07:00 UTC is older than three hours
}


@pytest.mark.parametrize("name", sorted(PROVED))
def test_t1_a_pick_keeps_its_place_by_the_proved_decision_and_by_nothing_else(name, monkeypatch, tmp_path):
    """P1-1 of ChatGPT's review of a66133c9, its rulings A to C: "the plan's accepted decision and the sealed decision can still select
    different stocks tomorrow". 10 Nov: 80 and 60, one seat, strict - QQA. 11 Nov: 68 and 80. QQA keeps the seat exactly when the STORE holds
    an economic decision of the main list for 10 Nov - the first receipt sealed for it - whatever the plan's own looks saw before or after."""
    events, want, sealed = PROVED[name]
    b, store = first_day(monkeypatch), T.Store()
    assert kinds(b, "2026-11-10") == KEPT_A
    for what, x, *more in events:
        if what == "look":
            assert run(b, now=utc(x), monkeypatch=monkeypatch) == 0
        elif what == "seal":
            assert receipt_step(b, store, utc(x), tmp_path, **(more[0](b) if more else {})) == 0
        else:
            x(b)
    said = R.decision_of(stored(store), "2026-11-10", True)
    assert (said and ("primary" if said["sources"]["primary"]["day"] in R.WHOLE_DAYS else "technical")) == sealed, name
    qty = ledger(b, "2026-11-10")[0]["Qty"]
    next_ = second_day(b, monkeypatch)
    assert kinds(b, "2026-11-11") == want, name
    kept_ = record(b)["cut"]["evidence"]["retention"]
    assert (kept_["session"], kept_["class"], kept_["source"]) == ("2026-11-10", "rehearsal", "primary")
    if want is KEPT_A:
        seal = R.seal_of(stored(store), "rehearsal-primary")
        assert proved_of_tab(b)["sources"]["primary"] == {"day": "BUY", "receipt_id": seal["receipt_id"], "sha256": seal["sha256"], "built_at": proved_of_tab(b)["sources"]["primary"]["built_at"],
                                                         "picks": [{"row": 0, "symbol": "QQA.US", "decision": "BUY", "qty": str(qty)}], "withdrawn": {}}      # the sealed row's own cell
        assert kept_ == {"session": "2026-11-10", "class": "rehearsal", "source": "primary", "receipt_id": seal["receipt_id"], "sha256": seal["sha256"], "why": "",
                         "rights": {"QQA.US": float(qty)}, "names": {"QQA.US": float(qty)}, "dropped": {}, "ledger_differs": [], "fault": "",
                         "rows": {"QQA.US": {"count": 1, "kind": "PICK", "source": "primary", "status": "OPEN"}}}      # the grounds: one row, a pick of the main list, still open
    else:
        assert (kept_["rights"], kept_["names"], kept_["dropped"]) == ({}, {}, {}) and kept_["why"] in (
            "the session before left no proved decision", "no decision of this list was proved in the session before"), name
    assert run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05", 1), tmp_path) == 0      # and the day's own receipt holds the cut to the store
    assert R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)["sources"]["primary"]["day"] == "BUY", name
    assert held(b, utc("11:00", 1), next_.date()) == {"primary": []}


def _other_day(e):
    """ChatGPT's forgery of da2b4d5e: "I changed the receipt ID to the preceding date and rebuilt the tab digest"."""
    e["sources"]["primary"]["receipt_id"] = "2026-11-09-" + e["sources"]["primary"]["sha256"][:32]


NOT_ITS_RECEIPT = "the proved decision of the session before names a receipt that is not of its session and its digest"
NO_ROW = "the ledger of the session before does not hold 1 pick(s) of its proved decision as one row of the main list with a status that is known"


def test_t1_the_receipt_holds_what_the_cut_kept_to_the_store_and_not_to_the_tab(monkeypatch, tmp_path):
    """Ruling B: the tab is a copy for the cut; the proof is the store's. A tab that gives a name a right the store does not hold, or one
    that lost the right the store holds, makes a cut that the day's receipt does not accept - whichever name it picked. Ruling 2 on
    da2b4d5e: and what the cut can see for itself it refuses at once - a receipt that is not named by its session and its digest, a
    digest that is none - so a tab that was rewritten with its line's digest rebuilt gives no right."""
    for name, change, picked, why in (
            ("the tab gives QQB the right", lambda e: e["sources"]["primary"]["picks"][0].update(symbol="QQB.US"), None, ""),      # QQB's row of that session is no pick: the ledger is against it
            ("the tab was lost", None, NEW_B, "the session before left no proved decision"),
            ("the tab holds another quantity", lambda e: e["sources"]["primary"]["picks"][0].update(qty=3), KEPT_A, ""),
            ("the receipt's id is of the day before, the tab's digest rebuilt", _other_day, NEW_B, NOT_ITS_RECEIPT),
            ("the receipt's id is of another digest", lambda e: e["sources"]["primary"].update(receipt_id="2026-11-10-" + "a" * 32), NEW_B, NOT_ITS_RECEIPT),
            ("a digest that is none", lambda e: e["sources"]["primary"].update(sha256="z" * 64, receipt_id="2026-11-10-" + "z" * 32), NEW_B, NOT_ITS_RECEIPT),
            ("a digest in capitals", lambda e: e["sources"]["primary"].update(sha256=e["sources"]["primary"]["sha256"].upper()), NEW_B, NOT_ITS_RECEIPT),
            ("the decision moved to the rebound list", lambda e: e["sources"].update(rebound_list=e["sources"].pop("primary")), NEW_B, "no decision of this list was proved in the session before"),
            ("the entry is of record (this run is a rehearsal)", lambda e: e.update({"class": "of record"}), NEW_B, "the session before left no proved decision"),
            ("the entry is of the session before that one", lambda e: e.update(session="2026-11-09"), NEW_B, "the session before left no proved decision")):
        b, store = first_day(monkeypatch), T.Store()
        assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
        entry = copy.deepcopy(proved_of_tab(b))
        if change is None:
            del b.tabs[pp.PROVED_TAB]
        else:
            change(entry)
            b.tabs[pp.PROVED_TAB] = Sheet(pp.proved_cells([entry]))
            assert pp.proved_read(b.tabs[pp.PROVED_TAB].values) == [entry], name      # the tab's own line and digest are whole: nothing there gives the change away
        second_day(b, monkeypatch)
        kept_ = record(b)["cut"]["evidence"]["retention"]
        if picked is None:
            assert "PICK" not in kinds(b, "2026-11-11").values() and record(b)["cut"]["disposition"]["primary"] == kept_["fault"] == NO_ROW, name
        else:
            assert kinds(b, "2026-11-11") == picked and kept_["why"] == why and kept_["fault"] == "", name
        assert run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05", 1), tmp_path) == 0
        got = R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)
        assert got["sources"]["primary"]["day"] == "technical" and any("proved decision" in w for w in got["faults"]), name


def priced(b, price, at):
    """QQA's price on the sources page of 10 Nov: `price` as of `at` UTC."""
    b.tabs["Global_Markets"] = Sheet([HEAD] + [[(price if c == "50" and r[0] == "QQA.US" else c.replace("2026-11-10 06:30:00", "2026-11-10 %s:00" % at) if r[0] == "QQA.US" else c)
                                               for c in r] for r in SOURCES[1:]])


def test_t1_a_pick_whose_plan_was_invalidated_keeps_no_place_and_its_sealed_decision_stands(monkeypatch, tmp_path):
    """P1-1 of ChatGPT's review of da2b4d5e, both of its rows. "QQA sealed WAIT at 11:05, invalidated at 12:00. Separately, QQA sealed BUY at
    11:05, invalidated at 15:00. Next morning QQA 68, QQB 80, one seat. Observed: both give QQA an economic BUY of 22 shares. Required:
    both must drop its retention right and select QQB. Preserve the original sealed decision." Neither is a withdrawal that the store
    proves (a wait is no purchase; 15:00 is after the open): the ground is the ledger's own word for that session, and it is recorded."""
    for name, sealed_at, sealed, after in (("sealed WAIT at 11:05, invalidated at 12:00", ("58", "10:55"), ("NO BUY", "WAIT"), ("40", "11:55", "12:00")),
                                           ("sealed BUY at 11:05, invalidated at 15:00", None, ("BUY", "BUY"), ("40", "14:55", "15:00"))):
        b, store = first_day(monkeypatch), T.Store()
        if sealed_at:
            priced(b, *sealed_at)                                             # above its entry zone (48.50 to 50.50) at the look that is sealed
        assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
        was = copy.deepcopy(proved_of_tab(b))
        assert (was["sources"]["primary"]["day"], was["sources"]["primary"]["picks"][0]["decision"]) == sealed, name
        priced(b, *after[:2])                                                 # 40: under its stop of 46
        assert run(b, now=utc(after[2]), monkeypatch=monkeypatch) == 0 and ledger(b, "2026-11-10")[0]["Status"] == "INVALIDATED", name
        assert receipt_step(b, store, utc(after[2][:3] + "05"), tmp_path) == 0
        assert proved_of_tab(b) == was and R.withdrawals_of(stored(store), "2026-11-10", True) == {}, name      # yesterday's decision is as it was sealed; nothing is proved withdrawn
        second_day(b, monkeypatch)
        kept_ = record(b)["cut"]["evidence"]["retention"]
        assert kinds(b, "2026-11-11") == NEW_B, name                           # QQA at 68 is a new name under 72; QQB has the seat
        assert (kept_["rights"], kept_["names"], kept_["dropped"], kept_["fault"]) == ({"QQA.US": 22.0}, {}, {"QQA.US": "its plan was invalidated since"}, ""), name
        assert kept_["rows"] == {"QQA.US": {"count": 1, "kind": "PICK", "source": "primary", "status": "INVALIDATED"}}, name
        assert run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05", 1), tmp_path) == 0
        got = R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)   # and the day's receipt, on its own reading of the store and of the ledger, takes the cut
        assert (got["sources"]["primary"]["day"], got["faults"]) == ("BUY", []), name
        assert proved_of_tab(b) == was, name


def _row(b, n=1):
    return b.tabs["_Daily_Plan"].values[n]


def _cell(b, column, value, n=1):
    _row(b, n)[b.tabs["_Daily_Plan"].values[0].index(column)] = value


def _twice(b):
    b.tabs["_Daily_Plan"].values.insert(2, list(_row(b)))                     # two rows of the name in that session: OPEN and EXECUTED
    _cell(b, "Status", "EXECUTED", 2)


# what became of QQA's row of 10 Nov in the ledger after its purchase was proved: (the change, who has the seat on 11 Nov - None: nobody, the day is
# technical -, the status that the cut read, why the right is dropped)
LEDGER_AFTER = {
    "as the plan left it": (lambda b: None, KEPT_A, "OPEN", None),
    "its PICK row is deleted": (lambda b: b.tabs["_Daily_Plan"].values.pop(1), None, None, None),                          # ChatGPT's first pair
    "its label says SECOND SOURCE": (lambda b: _cell(b, "Labels", "SECOND SOURCE - the rebound list of 2026-11-09, place 1"), None, "OPEN", None),
    "its status is blank": (lambda b: _cell(b, "Status", ""), None, "", None),                                              # its second pair
    "two rows, OPEN and EXECUTED": (_twice, None, None, None),
    "its kind is no pick": (lambda b: _cell(b, "Kind", "PIPELINE"), None, "OPEN", None),
    "it stands under the technical day's label": (lambda b: _cell(b, "Labels", pp.technical_label("primary", "the forecast record was not whole")), None, "OPEN", None),      # ChatGPT, on 91494745
    "a status that the plan does not write": (lambda b: _cell(b, "Status", "DONE"), None, "DONE", None),
    "it was bought": (lambda b: _cell(b, "Status", "EXECUTED"), NEW_B, "EXECUTED", "it was bought since"),
    "its last look could not say where it stood": (lambda b: _cell(b, "Status", "CHECK"), NEW_B, "CHECK", "its state at the last look of that session was not known"),
    "it waits above its zone": (lambda b: _cell(b, "Status", "WAIT"), KEPT_A, "WAIT", None),
}


@pytest.mark.parametrize("name", sorted(LEDGER_AFTER))
def test_t1_a_right_needs_one_row_of_the_main_list_with_a_known_status(name, monkeypatch, tmp_path):
    """P1-2 of ChatGPT's review of da2b4d5e. "After a proved QQA purchase, delete its previous PICK or change its label to SECOND SOURCE.
    Separately, leave its status blank or supply two rows, OPEN and EXECUTED. The first pair gives QQB an economic BUY. The second gives QQA
    an economic BUY. All four require technical treatment. Require one matching primary row and a supported status. Record and verify the
    grounds for dropping a right." """
    change, want, status, dropped_why = LEDGER_AFTER[name]
    b, store = first_day(monkeypatch), T.Store()
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
    assert _row(b)[b.tabs["_Daily_Plan"].values[0].index("Symbol")] == "QQA.US"
    change(b)
    second_day(b, monkeypatch)
    kept_, made = record(b)["cut"]["evidence"]["retention"], record(b)["cut"]
    assert kept_["rights"] == {"QQA.US": 22.0} and (kept_["rows"]["QQA.US"]["status"] == status or kept_["rows"]["QQA.US"]["count"] != 1), name
    if want is None:                                                          # the ledger is against the proved decision: no list decides anything today
        assert (kept_["names"], kept_["dropped"], kept_["fault"]) == ({}, {}, NO_ROW) and made["disposition"] == {"primary": NO_ROW}, name
        assert "PICK" not in kinds(b, "2026-11-11").values() and all(pp.is_technical(r["Labels"]) for r in ledger(b, "2026-11-11") if r["Kind"] == DIAG), name
    else:
        assert kinds(b, "2026-11-11") == want and kept_["fault"] == "" and made["disposition"] == {"primary": ""}, name
        assert (kept_["names"], kept_["dropped"]) == (({"QQA.US": 22.0}, {}) if want is KEPT_A else ({}, {"QQA.US": dropped_why})), name
    assert run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05", 1), tmp_path) == 0
    got = R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)
    assert got["sources"]["primary"]["day"] == ("technical" if want is None else "BUY") and (NO_ROW in got["faults"]) is (want is None), name


def test_t1_the_receipt_reads_the_grounds_in_the_ledger_for_itself(monkeypatch, tmp_path):
    """"Record and verify the grounds for dropping a right." The cut says what it read of the session before; the day's receipt reads
    that ledger again and takes the cut's word only when it is the ledger's. A row that says otherwise by then, or a ledger that cannot
    be read, leaves a cut that kept or dropped on grounds nobody can show."""
    differs = "what the cut says it read of the ledger of the session before is not what that ledger holds"
    unread = "the ledger of the session before could not be read, so the grounds on which the cut kept or dropped a pick cannot be held to it"
    for name, after_cut, fail, want in (("as it was read", None, False, None), ("the row says EXECUTED by the receipt's time", lambda b: _cell(b, "Status", "EXECUTED"), False, differs),
                                        ("the row is gone by the receipt's time", lambda b: b.tabs["_Daily_Plan"].values.pop(1), False, differs),
                                        ("the ledger cannot be read", None, True, unread)):
        b, store = first_day(monkeypatch), T.Store()
        assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
        second_day(b, monkeypatch)
        assert kinds(b, "2026-11-11") == KEPT_A and run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0
        if after_cut:
            after_cut(b)                                                      # row 1 is still QQA's of 10 Nov: the plan writes the older days first
        if fail:
            monkeypatch.setattr(R, "read_ledger", lambda session, book=None: (_ for _ in ()).throw(RuntimeError("no workbook")))
        assert receipt_step(b, store, utc("11:05", 1), tmp_path) == 0
        monkeypatch.undo() if fail else None
        got = R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)
        assert (got["sources"]["primary"]["day"], [w for w in got["faults"] if "ledger" in w]) == (("technical", [want]) if want else ("BUY", [])), name


def test_t1_a_withdrawn_purchase_and_the_sealed_quantity(monkeypatch, tmp_path, capsys):
    """P1-3 of a66133c9. A purchase that the plan withdrew before the open - proved in the store - keeps no place. And the size that is kept
    is the sealed one: a ledger whose quantity was changed since decides nothing."""
    b, store = first_day(monkeypatch), T.Store()
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
    b.tabs["Global_Markets"] = Sheet([HEAD] + [[("40" if c == "50" and r[0] == "QQA.US" else c.replace("2026-11-10 06:30:00", "2026-11-10 11:55:00") if r[0] == "QQA.US" else c) for c in r] for r in SOURCES[1:]])
    assert run(b, now=utc("12:00"), monkeypatch=monkeypatch) == 0 and ledger(b, "2026-11-10")[0]["Status"] == "INVALIDATED"      # 50 fell to 40, under its stop
    assert receipt_step(b, store, utc("12:05"), tmp_path) == 0 and list(R.withdrawals_of(stored(store), "2026-11-10", True)) == [("primary", "QQA.US")]
    assert list(proved_of_tab(b)["sources"]["primary"]["withdrawn"]) == ["QQA.US"]
    second_day(b, monkeypatch)
    assert kinds(b, "2026-11-11") == NEW_B and record(b)["cut"]["evidence"]["retention"]["why"] == "the proved decision of the session before holds no pick that keeps its place"
    capsys.readouterr()
    monkeypatch.setenv("TFB_PLAN_KEEP_SIZE", "on")                             # the quantity: sealed for what the cut sized, the ledger changed to 15 after the last look
    b, store = first_day(monkeypatch), T.Store()
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
    head, sealed = b.tabs["_Daily_Plan"].values[0], float(ledger(b, "2026-11-10")[0]["Qty"])
    assert sealed > 15
    b.tabs["_Daily_Plan"].values[1][head.index("Qty")] = 15
    seen = {}
    real = dp.decide

    def spy(qualified, sources, cal, lots_, cash, mps, k, prior_picks=()):
        if not seen:
            seen.update(prior=list(prior_picks), sizes=dict(k.get("prior_sizes") or {}))
        return real(qualified, sources, cal, lots_, cash, mps, k, prior_picks=prior_picks)
    monkeypatch.setattr(dp, "decide", spy)
    second_day(b, monkeypatch)
    kept_ = record(b)["cut"]["evidence"]["retention"]
    assert seen == {"prior": ["QQA.US"], "sizes": {"QQA.US": sealed}} and kept_["names"] == {"QQA.US": sealed} and kept_["ledger_differs"] == ["QQA.US"]
    assert "the ledger's quantity of 1 of them is not the sealed one" in capsys.readouterr().out
    assert float(ledger(b, "2026-11-11")[0]["Qty"]) == sealed and kinds(b, "2026-11-11") == KEPT_A


def test_t1_a_session_that_was_missed_is_not_bridged_and_a_weekend_gives_nothing(monkeypatch, tmp_path):
    """Ruling A: the right is the proved decision of the scheduled session before the plan day, and of no other day."""
    D_ = dt.date
    for day_, before in ((D_(2026, 11, 11), D_(2026, 11, 10)), (D_(2026, 11, 16), D_(2026, 11, 13)), (D_(2026, 11, 14), D_(2026, 11, 13)), (D_(2026, 11, 15), D_(2026, 11, 13)),
                         (D_(2026, 11, 27), D_(2026, 11, 25)), (D_(2026, 12, 28), D_(2026, 12, 24)), (D_(2027, 1, 4), D_(2026, 12, 31))):
        assert R.preceding_session(day_) == before, day_                      # a Monday, a Saturday and a Sunday: the Friday; after a holiday: the session before it
    b, store = first_day(monkeypatch), T.Store()
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
    second_day(b, monkeypatch, n=2)                                            # the plan did not run on 11 Nov: the cut of 12 Nov asks for the session of 11 Nov
    kept_ = record(b)["cut"]["evidence"]["retention"]
    assert kinds(b, "2026-11-12") == NEW_B and (kept_["session"], kept_["rights"], kept_["why"]) == ("2026-11-11", {}, "the session before left no proved decision")
    assert proved_of_tab(b)["sources"]["primary"]["picks"][0]["symbol"] == "QQA.US"      # the decision of 10 Nov is still in the tab, and gives 12 Nov nothing


def older(label="", second=False):
    """Yesterday's ledger rows: QQA as it would have been picked, QQB waiting - with or without the technical label; second: QQA as the
    rebound list's pick (its label says whose it is)."""
    base = dict(dict.fromkeys(dp.LEDGER_HEADERS, ""), **{"Plan Date": "2026-11-09", "Cut At (Riyadh)": "2026-11-09 10:00", "Source Render": "2026-11-09 09:38", "Cut Quality": "VERIFIED"})
    label = "SECOND SOURCE - the rebound list of 2026-11-08, place 1" if second else label
    pick = dict(base, Kind=DIAG if label and not second else "PICK", Rank=901 if second else 1, Symbol="QQA.US", Ccy="USD", Entry=50.0, Stop=46.0, Qty="" if label and not second else 33, Labels=label,
                Status="" if label and not second else "OPEN")
    wait = dict(base, Kind="PIPELINE", Rank=2, Symbol="QQB.US", Ccy="USD", Entry=50.0, Labels="" if second else label, **{"Waiting For": "the day's seats are taken"})
    return [list(dp.LEDGER_HEADERS)] + [[d[h] for h in dp.LEDGER_HEADERS] for d in (pick, wait)]


def sealed_as(decision="BUY", qty=33, source="primary", day="BUY", session="2026-11-09", klass="rehearsal", symbol="QQA.US", withdrawn=(), **other):
    """The tab of proved decisions as the receipt's step would have left it for one session: QQA a pick of `source` with `decision`."""
    lists = {source: {"day": day, "receipt_id": "%s-%s" % (session, "a" * 32), "sha256": "a" * 64, "built_at": session + "T11:05:00+00:00",
                      "picks": [{"row": 0, "symbol": symbol, "decision": decision, "qty": qty}], "withdrawn": {n: session + "T12:05:00+00:00" for n in withdrawn}}}
    return Sheet(pp.proved_cells([{"session": session, "class": klass, "sources": dict(lists, **other)}]))


NO_BUY = {"day": "NO BUY", "receipt_id": "2026-11-09-" + "b" * 32, "sha256": "b" * 64, "built_at": "2026-11-09T11:05:00+00:00", "picks": [], "withdrawn": {}}


def test_t1_nothing_of_a_technical_day_reaches_the_next_cut(monkeypatch, capsys):
    """The kept pick, the kept size and the days of the confirm history. None takes a row of a technical list; and (P1-1 to P1-3 of a66133c9)
    none takes a PICK row without the proved decision of its own list, in its own session and class, that holds it as a purchase or a wait."""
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
    for name, rows, proved, want, against in (
            ("a purchase of the main list's sealed decision", older(), sealed_as(), kept_, False),
            ("a pick that the sealed decision held to wait (a day on whole evidence that bought nothing)", older(), sealed_as("WAIT", day="NO BUY"), kept_, False),
            ("the sealed quantity, whatever the ledger shows since", older(), sealed_as(qty=20), dict(kept_, sizes={"QQA.US": 20.0}), False),
            ("a PICK row, and no tab", older(), None, none, False),
            ("a PICK row, and a decision of the session before that one", older(), sealed_as(session="2026-11-06"), none, False),
            ("a PICK row, and a decision of record (this run is a rehearsal)", older(), sealed_as(klass="of record"), none, False),
            ("a PICK row of a list that has no seal of its own (its day was technical)", older(), Sheet(pp.proved_cells([{"session": "2026-11-09", "class": "rehearsal", "sources": {}}])), none, False),
            ("a PICK row whose plan was INVALIDATED when it was sealed", older(), sealed_as("NO BUY"), none, False),
            ("a PICK row that was bought before the seal", older(), sealed_as("EXECUTED"), none, False),
            ("a PICK row whose verdict was not known", older(), sealed_as("NOT KNOWN"), none, False),
            ("a purchase that was withdrawn, and proved withdrawn, before the open", older(), sealed_as(withdrawn=("QQA.US",)), none, False),
            ("a sealed quantity that is no whole number of shares", older(), sealed_as(qty=1.5), none, False),
            ("the rebound list's purchase (P1-2): the main list had decided NO BUY", older(second=True), sealed_as(source="rebound_list", qty=11, primary=NO_BUY), none, False),
            # P1-2 of da2b4d5e: a right that the ledger of that session does not hold as ONE pick of the main list - the ledger is against the proved decision
            ("a sealed name whose row of that session is no pick", older(), sealed_as(symbol="QQB.US"), none, True),
            ("the rebound list's purchase, sealed as the main list's by a damaged tab", older(second=True), sealed_as(qty=11), none, True),
            ("a technical day's rows, whatever the tab says", older(label), sealed_as(), dict(none, history={"2026-11-09": []}), True)):
        seen.clear()
        b = tabs(forecast=False, _Daily_Plan=Sheet(rows), **({pp.PROVED_TAB: proved} if proved is not None else {}))
        assert run(b, monkeypatch=monkeypatch) == 0 and seen == want, name
        said = record(b)["cut"]["evidence"]["retention"]
        assert (said["session"], said["class"], said["names"]) == ("2026-11-09", "rehearsal", want["sizes"]) and (not said["why"] or not said["rights"]), name
        assert (said["fault"] == NO_ROW) is against and (said["dropped"], set(said["rows"])) == ({}, set(said["rights"])), name
        assert (NO_ROW in held(b)["primary"]) is against, name                # the receipt finds what the cut kept in the tab's own word, and the ledger's
    assert said["rows"] == {"QQA.US": {"count": 1, "kind": DIAG, "source": "technical", "status": ""}}      # the last case: a right, and a row that is no pick and of no list
    assert dp.confirm_read("QQB.US", "USD", {"2026-11-09": []}, TODAY, 1) == (0, 1) and dp.confirm_read("QQB.US", "USD", {"2026-11-09": ["QQB.US"]}, TODAY, 1) == (1, 1)
    assert dp.entry_reads(ledger_dicts(older(label))) == {}                   # and what a profit test reads of an earlier entry is a bought PICK's alone
    seen.clear()                                                              # a day before that was cut and listed NOTHING stands in the history as a day without a name
    b = tabs(forecast=False, **{pp.TAB: Sheet(pp.cells({"format": "1", "plan_date": "2026-11-09", "cut": None, "status": {}}))})
    assert run(b, monkeypatch=monkeypatch) == 0 and seen == {"prior": [], "sizes": {}, "history": {"2026-11-09": []}}
    bought = [[("EXECUTED" if h == "Status" else c) for h, c in zip(dp.LEDGER_HEADERS, r)] if n == 1 else r for n, r in enumerate(older())]      # a right, and the row was bought since
    seen.clear()
    b = tabs(forecast=False, _Daily_Plan=Sheet(bought), **{pp.PROVED_TAB: sealed_as()})
    assert run(b, monkeypatch=monkeypatch) == 0 and seen["prior"] == [] and record(b)["cut"]["evidence"]["retention"]["dropped"] == {"QQA.US": "it was bought since"}
    assert record(b)["cut"]["evidence"]["retention"]["fault"] == "" and held(b)["primary"] != [NO_ROW]
    seen.clear()                                                              # without the record of the cut (TFB_PLAN_PUBLICATION off) the rule is the ledger's last day, as it was
    off = tabs(forecast=False, _Daily_Plan=Sheet([[c.replace("2026-11-09", "2026-11-05") if isinstance(c, str) else c for c in r] for r in older()]))
    monkeypatch.delenv("TFB_PLAN_PUBLICATION")
    assert run(off, on="", monkeypatch=monkeypatch) == 0 and seen["prior"] == ["QQA.US"] and seen["sizes"] == {"QQA.US": 33.0} and pp.TAB not in off.tabs


PICK_A = {"row": 0, "symbol": "QQA.US", "decision": "BUY", "qty": 22}
ROW_OPEN = {"count": 1, "kind": "PICK", "source": "primary", "status": "OPEN"}      # what the ledger holds of a pick that keeps its place (decision_receipt.ledger_facts)
LIST_A = {"day": "BUY", "receipt_id": "2026-11-10-" + "a" * 32, "sha256": "a" * 64, "picks": [PICK_A], "withdrawn": {}}


def E(**sources):
    return {"session": "2026-11-10", "class": "rehearsal", "sources": sources}


NO_LIST, NO_KEEP = "no decision of this list was proved in the session before", "the proved decision of the session before holds no pick that keeps its place"


@pytest.mark.parametrize("entry,source,names,why", [
    (None, "primary", {}, "the session before left no proved decision"),
    ("x", "primary", {}, "the session before left no proved decision"),
    (E(), "primary", {}, NO_LIST),
    ({"session": "2026-11-10", "sources": "x"}, "primary", {}, NO_LIST),
    (E(primary=LIST_A), "primary", {"QQA.US": 22.0}, ""),
    (E(primary=LIST_A), "rebound_list", {}, NO_LIST),                         # one list gives the other nothing
    (E(rebound_list=LIST_A), "primary", {}, NO_LIST),
    (E(primary=dict(LIST_A, day="technical")), "primary", {}, NO_LIST),
    (E(primary=dict(LIST_A, receipt_id="")), "primary", {}, NO_LIST),
    (E(primary=dict(LIST_A, sha256=None)), "primary", {}, NO_LIST),
    (E(primary=dict(LIST_A, day="NO BUY", picks=[dict(PICK_A, decision="WAIT")])), "primary", {"QQA.US": 22.0}, ""),      # a genuine wait keeps its place
    (E(primary=dict(LIST_A, picks=[dict(PICK_A, decision="NO BUY")])), "primary", {}, NO_KEEP),
    (E(primary=dict(LIST_A, picks=[])), "primary", {}, NO_KEEP),
    (E(primary=dict(LIST_A, withdrawn={"qqa.us": "2026-11-10T12:05:00+00:00"})), "primary", {}, NO_KEEP),
    (E(primary=dict(LIST_A, picks=[PICK_A, dict(PICK_A, row=1, symbol="QQB.US", qty="15")], withdrawn={"QQA.US": "x"})), "primary", {"QQB.US": 15.0}, ""),
    (E(primary=dict(LIST_A, picks=[PICK_A, PICK_A])), "primary", {}, "the proved decision of the session before names a pick twice, or one without a name"),
    (E(primary=dict(LIST_A, picks=[dict(PICK_A, symbol="")])), "primary", {}, "the proved decision of the session before names a pick twice, or one without a name"),
    (E(primary=dict(LIST_A, picks="QQA.US")), "primary", {}, "the proved decision of the session before does not say its picks or its withdrawals"),
    (E(primary=dict(LIST_A, withdrawn=None)), "primary", {}, "the proved decision of the session before does not say its picks or its withdrawals"),
    # ruling 2 on da2b4d5e: the receipt is named by its session and its digest - what the cut itself can hold an entry to
    ({"sources": {"primary": LIST_A}}, "primary", {}, NOT_ITS_RECEIPT),      # no session
    (dict(E(primary=LIST_A), session="2026-11-09"), "primary", {}, NOT_ITS_RECEIPT),      # the receipt of another day
    (dict(E(primary=LIST_A), session="10 Nov 2026"), "primary", {}, NOT_ITS_RECEIPT),
    (E(primary=dict(LIST_A, receipt_id="2026-11-09-" + "a" * 32)), "primary", {}, NOT_ITS_RECEIPT),      # ChatGPT's: the id of the preceding date
    (E(primary=dict(LIST_A, receipt_id="2026-11-10-" + "b" * 32)), "primary", {}, NOT_ITS_RECEIPT),      # the id of another digest
    (E(primary=dict(LIST_A, receipt_id="2026-11-10-" + "a" * 31)), "primary", {}, NOT_ITS_RECEIPT),
    (E(primary=dict(LIST_A, sha256="a" * 63)), "primary", {}, NOT_ITS_RECEIPT),
    (E(primary=dict(LIST_A, sha256="A" * 64, receipt_id="2026-11-10-" + "A" * 32)), "primary", {}, NOT_ITS_RECEIPT),      # a digest is written in small letters
    (E(primary=dict(LIST_A, sha256="g" * 64, receipt_id="2026-11-10-" + "g" * 32)), "primary", {}, NOT_ITS_RECEIPT),
    (E(primary=dict(LIST_A, sha256=7, receipt_id="2026-11-10-7")), "primary", {}, NOT_ITS_RECEIPT)])
def test_t1_the_right_of_a_pick(entry, source, names, why):
    assert pp.rights(entry, source) == (names, why)
    assert R.receipt_id("2026-11-10", "a" * 64) == pp.receipt_name("2026-11-10", "a" * 64) == LIST_A["receipt_id"]      # one rule names a receipt


@pytest.mark.parametrize("rows,names,dropped,fault", [
    ({"QQA.US": ROW_OPEN, "QQB.US": dict(ROW_OPEN, status="WAIT")}, {"QQA.US": 22.0, "QQB.US": 15.0}, {}, ""),
    ({"QQA.US": dict(ROW_OPEN, status="EXECUTED"), "QQB.US": dict(ROW_OPEN, status="INVALIDATED")}, {}, {"QQA.US": "it was bought since", "QQB.US": "its plan was invalidated since"}, ""),
    ({"QQA.US": dict(ROW_OPEN, status="check"), "QQB.US": ROW_OPEN}, {"QQB.US": 15.0}, {"QQA.US": "its state at the last look of that session was not known"}, ""),
    ({"QQA.US": ROW_OPEN}, {}, {}, NO_ROW),                                   # one right without a row: nothing is kept, not even the other
    ({"QQA.US": ROW_OPEN, "QQB.US": dict(ROW_OPEN, count=2)}, {}, {}, NO_ROW),
    ({"QQA.US": dict(ROW_OPEN, kind="DIAGNOSTIC"), "QQB.US": dict(ROW_OPEN, source="rebound_list")}, {}, {}, NO_ROW.replace("1 pick(s)", "2 pick(s)")),
    ({"QQA.US": ROW_OPEN, "QQB.US": "OPEN"}, {}, {}, NO_ROW), (None, {}, {}, NO_ROW.replace("1 pick(s)", "2 pick(s)")), ("x", {}, {}, NO_ROW.replace("1 pick(s)", "2 pick(s)"))])
def test_t1_what_the_ledger_makes_of_the_rights(rows, names, dropped, fault):
    """kept_of(): OPEN and WAIT keep; EXECUTED, INVALIDATED and CHECK drop with the reason; anything else is a ledger against the proved
    decision - nothing is kept and the day is technical."""
    assert pp.kept_of({"QQA.US": 22.0, "QQB.US": 15.0}, rows) == (names, dropped, fault)
    assert pp.kept_of({}, rows) == pp.kept_of(None, None) == ({}, {}, "")    # no right: nothing to hold the ledger to


@pytest.mark.parametrize("qty", [0, -1, 1.5, "", None, "22abc", True, "1e2"])
def test_t1_a_sealed_quantity_that_is_no_whole_number_of_shares_keeps_nothing(qty):
    assert pp.rights({"sources": {"primary": dict(LIST_A, picks=[dict(PICK_A, qty=qty)])}}, "primary")[0] == {}


def test_t1_the_tab_of_proved_decisions():
    e = lambda session, klass="rehearsal": {"session": session, "class": klass, "sources": {"primary": LIST_A}}  # noqa: E731
    grid = pp.proved_cells([e("2026-11-10")])
    assert pp.proved_read(grid) == [e("2026-11-10")] and grid[0][:3] == ["Decisions proved", "1", "1"]
    assert pp.proved_read([]) is None and pp.proved_read([["x"]]) is None and pp.proved_read(pp.cells({"format": "1", "plan_date": "2026-11-10"})) is None
    torn = [list(r) for r in grid]
    torn[1][1] = torn[1][1].replace("QQA.US", "QQB.US")
    assert pp.proved_read(torn) is None                                        # a cell that was changed: the digest of the whole is not the line's
    assert pp.proved_read([[grid[0][0], "2", *grid[0][2:]], *grid[1:]]) is None      # nor a count that is not the entries'
    assert pp.proved_entry([e("2026-11-10"), e("2026-11-10", "of record")], "2026-11-10", "rehearsal") == e("2026-11-10")      # one is never given for the other
    assert pp.proved_entry([e("2026-11-10")], "2026-11-10", "of record") is None and pp.proved_entry([e("2026-11-10")], "2026-11-09", "rehearsal") is None
    assert pp.proved_entry([e("2026-11-10"), e("2026-11-10")], "2026-11-10", "rehearsal") is None and pp.proved_entry(None, "2026-11-10", "rehearsal") is None
    many = None
    for n in range(1, 13):
        many = pp.proved_merge(many, e("2026-11-%02d" % n))
    assert [x["session"] for x in many] == ["2026-11-%02d" % n for n in range(5, 13)] and len(many) == pp.PROVED_KEEP
    again = pp.proved_merge(many, dict(e("2026-11-12"), sources={}))          # the entry of a session and class is replaced, never doubled
    assert len(again) == pp.PROVED_KEEP and again[-1]["sources"] == {} and pp.proved_merge(again, e("2026-11-12", "of record"))[-2:] == [e("2026-11-12", "of record"), again[-1]]


def test_t1_a_quota_answer_on_the_proved_decisions_is_waited_out_and_another_error_gives_no_right(monkeypatch, tmp_path):
    """The cut reads the tab of proved decisions once. The per-minute quota answer of the workbook is waited out, so a busy minute does not
    decide which name has the seat; a read that fails otherwise gives no right - and the day's receipt, which reads the store, does not
    accept a cut that kept nothing where a decision was proved."""
    class Quota(Exception):
        pass

    for name, error, naps_, keeps in (("the quota answer, once", Quota("APIError: [429]: Quota exceeded for quota metric 'Read requests'"), [65], True),
                                      ("another error", RuntimeError("the tab could not be read"), [], False)):
        b, store = first_day(monkeypatch), T.Store()
        assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05"), tmp_path) == 0
        naps = []
        monkeypatch.setattr(dp, "_SLEEP", naps.append)
        tab, calls = b.tabs[pp.PROVED_TAB], []
        real = tab.get

        def get(range_name, real=real, calls=calls, error=error):
            calls.append(range_name)
            if len(calls) == 1:
                raise error
            return real(range_name)
        monkeypatch.setattr(tab, "get", get)
        second_day(b, monkeypatch)
        kept_ = record(b)["cut"]["evidence"]["retention"]
        assert naps == naps_ and kinds(b, "2026-11-11") == (KEPT_A if keeps else NEW_B), name
        assert (kept_["why"], bool(kept_["names"])) == (("", True) if keeps else ("the proved decisions were not read (RuntimeError)", False)), name
        assert run(b, now=utc("11:00", 1), monkeypatch=monkeypatch) == 0 and receipt_step(b, store, utc("11:05", 1), tmp_path) == 0
        assert (R.decision_of(stored(store, "2026-11-11"), "2026-11-11", True)["sources"]["primary"]["day"] == "BUY") is keeps, name


def test_t1_the_receipt_holds_the_cut_to_the_proved_decision():
    """retention_fault(): the cut says the session, the class, the right of every name, what it read of each in the ledger of that session
    and what it did with each - and that is held to the store's word, or (a run that writes nothing) to the tab's, and to the ledger as
    the receipt's own step reads it."""
    assert day()[0] == {"primary": "BUY", "rebound_list": "NO BUY"}
    base = T.EVIDENCE["retention"]
    ev = lambda **r: {"cut": {"evidence": {"retention": dict(base, **r)}}}  # noqa: E731
    last = dict(LIST_A, receipt_id="2026-12-31-" + "a" * 32)                  # the receipt of the session before Monday 4 Jan 2027
    mon, entry = dt.date(2027, 1, 4), {"session": "2026-12-31", "class": "rehearsal", "sources": {"primary": last}}
    facts = {"QQA.US": ROW_OPEN}
    right = dict(rights={"QQA.US": 22.0}, names={"QQA.US": 22.0}, receipt_id=last["receipt_id"], sha256=last["sha256"], rows=facts)
    st = lambda entry_=entry, **more: dict({"store": entry_, "ledger": facts}, **more)  # noqa: E731
    f = lambda record, proved, klass="rehearsal", on=mon: R.retention_fault(record, on, klass, proved)  # noqa: E731
    assert f(ev(), None) == f(ev(), {"tab": None}) == f(ev(), {"store": None}) == f(ev(), {"store": {"session": "2026-12-31", "class": "rehearsal", "sources": {}}}) == ""
    assert f(ev(**right), st()) == f(ev(**right), {"tab": entry, "ledger": facts}) == f(ev(**dict(right, rights={"qqa.us": "22"}, names={"QQA.US": 22})), st()) == ""
    for status, why in pp.DROPPED.items():                                   # a right that the cut says it left out, and the ground it read for that
        gone = {"QQA.US": dict(ROW_OPEN, status=status)}
        assert f(ev(**dict(right, names={}, dropped={"QQA.US": why}, rows=gone)), st(ledger=gone)) == "", status
    other_receipt = "the receipt that the cut kept its picks by is not the one that was sealed for the main list in the session before"
    assert f(ev(**dict(right, receipt_id="2026-12-31-" + "c" * 32)), st()) == f(ev(**dict(right, sha256="c" * 64)), st()) == other_receipt
    assert f(ev(rights={"QQA.US": 22.0}, names={"QQA.US": 22.0}, rows=facts), st()) == f(ev(receipt_id=last["receipt_id"], sha256=last["sha256"]), None) == other_receipt
    said = "the cut does not say which picks it kept from the session before, and by what right"
    silent = copy.deepcopy(T.EVIDENCE)
    del silent["retention"]
    assert f({"cut": {"evidence": silent}}, None) == f(ev(names=["QQA.US"]), None) == f(ev(rights=None), None) == f({}, None) == said
    assert said in day({"evidence": silent})[1]["faults"] and day({"evidence": silent})[0] == {"primary": "technical", "rebound_list": "technical"}
    other = "the cut kept its picks by another session, or another class of decision, than the one before this day"
    assert f(ev(session="2027-01-03"), None) == f(ev(session=None), None) == f(ev(), None, "of record") == f(ev(**{"class": "of record"}), None) == other
    lost = "the proved decision of the session before could not be read, so what the cut kept cannot be held to it"
    assert f(ev(), {"error": "ConnectionError"}) == f(ev(**right), {"error": "Conflict"}) == f(ev(), {}) == f(ev(), "x") == lost
    not_it = "what the cut held to be the rights of the session before is not what that session's proved decision gives"
    ids = dict(receipt_id=last["receipt_id"], sha256=last["sha256"])
    bare = dict(rights={"QQA.US": 22.0}, names={"QQA.US": 22.0}, rows=facts)   # the names, and no receipt: what a cut keeps where nothing was proved
    assert f(ev(**bare), None) == f(ev(**bare), {"store": None}) == f(ev(**ids), st()) == f(ev(**dict(ids, rights={"QQA.US": 15.0}, names={"QQA.US": 15.0}, rows=facts)), st()) == not_it
    assert f(ev(**bare), st({"session": "2026-12-31", "class": "rehearsal", "sources": {"rebound_list": last}})) == not_it      # the other list's purchase
    assert f(ev(**bare), {"store": None, "tab": entry, "ledger": facts}) == not_it      # the store's word, not the tab's, where the store was read
    assert f(ev(**bare), st(dict(entry, sources={"primary": LIST_A}))) == not_it      # ruling 2: a receipt that is of another day than its entry's session proves nothing
    wrong = "the cut kept a pick, or a quantity, that the proved decision of the session before does not give - or left one out without the grounds for it"
    assert f(ev(**dict(right, names={"QQA.US": 15.0})), st()) == f(ev(**dict(right, names={})), st()) == wrong
    assert f(ev(**dict(right, names={"QQA.US": 22.0, "QQB.US": 5.0})), st()) == f(ev(**dict(right, dropped={"QQA.US": "x"})), st()) == wrong
    assert f(ev(**dict(right, names={}, dropped={"QQA.US": "it was bought since"})), st()) == wrong      # P1-2 of da2b4d5e: dropped, and the row that the cut read says OPEN
    assert f(ev(**dict(right, names={}, dropped={"QQA.US": "its plan was invalidated since"}, rows={"QQA.US": dict(ROW_OPEN, status="EXECUTED")})), st()) == wrong      # another ground than the row's
    assert f(ev(**dict(right, rows={})), st()) == f(ev(**dict(right, rows=None)), st()) == f(ev(**{k: v for k, v in right.items() if k != "rows"}), st()) == wrong      # kept, and no grounds said
    for bad in (dict(ROW_OPEN, count=0, kind=None, source=None, status=None), dict(ROW_OPEN, count=2), dict(ROW_OPEN, kind="PIPELINE"), dict(ROW_OPEN, source="rebound_list"),
                dict(ROW_OPEN, status=""), dict(ROW_OPEN, status="DONE"), dict(ROW_OPEN, status=None)):
        assert f(ev(**dict(right, rows={"QQA.US": bad})), st(ledger={"QQA.US": bad})) == wrong, bad      # kept on a row that keeps nothing
        assert f(ev(**dict(right, names={}, rows={"QQA.US": bad}, fault=NO_ROW)), st(ledger={"QQA.US": bad})) == NO_ROW, bad      # said as it is: the day is technical by that word
    differs = "what the cut says it read of the ledger of the session before is not what that ledger holds"
    unread = "the ledger of the session before could not be read, so the grounds on which the cut kept or dropped a pick cannot be held to it"
    gone = {"QQA.US": dict(ROW_OPEN, status="EXECUTED")}
    assert f(ev(**dict(right, names={}, dropped={"QQA.US": "it was bought since"}, rows=gone)), st()) == f(ev(**right), st(ledger=gone)) == differs      # each way round
    assert f(ev(**right), st(ledger={})) == f(ev(**right), st(ledger=dict(facts, **{"QQB.US": ROW_OPEN}))) == differs
    assert f(ev(**right), {"store": entry}) == f(ev(**right), st(ledger={"error": "RuntimeError"})) == f(ev(**right), st(ledger=None)) == f(ev(**right), {"tab": entry}) == unread
    days, got = day({"evidence": dict(copy.deepcopy(T.EVIDENCE), retention=dict(base, **right))})      # through the receipt: kept, and nothing proved
    assert days == {"primary": "technical", "rebound_list": "technical"} and not_it in got["faults"]
    assert R.ledger_facts([{"Symbol": " qqa.us ", "Kind": "PICK", "Labels": "", "Status": "open"}, {"Symbol": "QQB.US", "Kind": "PIPELINE", "Labels": None, "Status": None},
                           {"Symbol": "QQC.US", "Kind": "PICK", "Labels": "x · SECOND SOURCE - the rebound list", "Status": "WAIT"}, {"Symbol": "QQC.US"}], ["qqa.us", "QQB.US", "QQC.US", "QQD.US"]) == {
        "QQA.US": ROW_OPEN, "QQB.US": {"count": 1, "kind": "PIPELINE", "source": "primary", "status": ""}, "QQC.US": {"count": 2, "kind": None, "source": None, "status": None},
        "QQD.US": {"count": 0, "kind": None, "source": None, "status": None}}
    assert R.ledger_facts([], None) == R.ledger_facts([{"Symbol": "QQA.US"}], []) == {}
    under = R.ledger_facts([{"Symbol": "QQA.US", "Kind": "PICK", "Labels": pp.technical_label("primary", "x"), "Status": "OPEN"}], ["QQA.US"])      # a pick that is open on a day that recommended nothing
    assert under == {"QQA.US": dict(ROW_OPEN, source="technical")} and pp.kept_of({"QQA.US": 22.0}, under) == ({}, {}, NO_ROW)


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
    assert "ledger_rows(plan, day, riyadh_str(cut_moment)" in src and "ledger_rows(plan, day, stamp" not in src


def test_t3_a_number_with_more_places_than_the_digest_keeps_is_not_the_producers():
    """P2-2 of a66133c9: the digest takes each number to six places and the profit test read the cell as it stood. Rose 65 and 64.9999999
    were one digest and two verdicts (the limit is 65). A number that the digest cannot tell from another is a fault of the record."""
    whole = page(view())
    at = next(i for i, r in enumerate(whole) if "Rose %" in r)
    col = whole[at].index("Rose %")
    n = next(i for i in range(at + 1, len(whole)) if len(whole[i]) > col and whole[i][col] not in ("", None))
    was = float(whole[n][col])
    assert pp.record_state(whole, NOW)["whole"] is True
    for cell, ok in (("%.7f" % (was - 0.0000001), False), (was - 0.0000001, False), ("%.7f" % (was + 0.0000004), False), ("%.6f" % was, True), ("%.1f" % was, True), (was, True)):
        changed = [list(r) for r in whole]
        changed[n][col] = cell
        assert pp.record_cell("Rose %", cell) == pp.record_cell("Rose %", was), cell      # one word to the digest in every case here
        got = pp.record_state(changed, NOW)
        assert got["whole"] is ok and (ok or got["faults"] == ["1 number(s) with more decimal places than the record's digest keeps (six): what a rule would read is not what its producer signed"]), cell
    assert pp.record_cell("Rose %", "64.9999999") == pp.record_cell("Rose %", "65") == "65" and pp.record_cell("Rose %", "64.999999") == "64.999999"


def test_t3_the_ledger_and_the_simulation_take_the_cuts_instant_too(monkeypatch):
    """P1-8 of a66133c9: the run began at 14:29:00 UTC, a minute before the open, and cut at 14:30:30, after it. The record kept 14:30:30 and
    the receipt turned the late cut away - but the ledger kept the run's start, so the paper book gave its order to that day's open. One
    instant: the record's, the ledger's, the page's and the simulation's."""
    one_seat(monkeypatch)
    began, cut_at = utc("14:29"), utc("14:30") + dt.timedelta(seconds=30)
    calls = []
    monkeypatch.setattr(dp, "_NOW", lambda: (calls.append(1), began if len(calls) == 1 else cut_at)[1])
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
    b = tabs()
    assert dp.run_once(False, book=b)[0] == 0
    made_, rows = record(b)["cut"], ledger(b, "2026-11-10")
    assert made_["at"] == "2026-11-10T14:30:30Z" and {r["Cut At (Riyadh)"] for r in rows} == {"2026-11-10 17:30"} == {made_["cut_at"]}      # 14:30 UTC, to the minute as the ledger keeps it
    assert any("cut 2026-11-10 17:30 Riyadh" in str(c) for r in b.tabs["Daily_Plan"].values for c in r)                                  # the page's own line
    sessions = [dt.date(2026, 11, 10), dt.date(2026, 11, 11)]
    cut_ = paper_book.riyadh_time(rows[0]["Cut At (Riyadh)"])
    assert paper_book.first_session_after(cut_, dt.date(2026, 11, 10), sessions) == dt.date(2026, 11, 11)                              # after the open of the 10th: the next session's order
    assert paper_book.first_session_after(paper_book.riyadh_time("2026-11-10 17:29"), dt.date(2026, 11, 10), sessions) == dt.date(2026, 11, 10)      # what the run's start had said
    assert "the time of the cut is missing or in the future" in held(b, cut_at)["primary"] or held(b, cut_at)["primary"]                 # and the receipt holds no decision on it
    calls.clear()                                                             # an empty cut keeps the same instant where the ledger has no row to say it
    empty = tabs(qual=[])
    assert dp.run_once(False, book=empty)[0] == 0 and record(empty)["cut"]["state"] == "empty" and record(empty)["cut"]["cut_at"] == "2026-11-10 17:30"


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
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "dividend": T.CLEARED, "earn": "CLEAR", "earn_failed": False, "earn_needed": True, "earn_seen": "2027-01-03 15:16", "earn_asked": "2027-01-03 15:16"}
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
        whole_page = record(b)["cut"]["evidence"]["calendar"]["complete"]      # a page that carries a time after the cut, or one that is no time, is not its run's own page: no row of it clears
        assert kinds(b) == {"QQA.US": "PIPELINE", "QQB.US": DIAG if whole_page else "PIPELINE"} and held(b)["primary"] and record(b)["cut"]["disposition"]["primary"]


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
    for x in edge["considered"]["primary"].values():
        x["dividend"]["on"] = "2026-11-11"                                    # the day that its dividends are counted from is the cut's own (daily_plan 1.40.0)
    assert pp.technical(edge) == {"primary": ""}


# ----------------------------------------------------------------------------- S6
def test_s6_pins_and_ci():
    assert (dp.__version__, pp.__version__, R.__version__, sync.__version__, fr.__version__) == ("1.40.3", "1.1.3", "1.0.5", "1.3.7", "1.0.2")
    assert '__version__ = "1.6.0"' in (ROOT / "core/providers/calendar_provider.py").read_text(encoding="utf-8")      # read, not imported: this suite runs without an HTTP library
    assert "[SELECTION-EVIDENCE]" in dp.__doc__ and "fa11e129" in dp.__doc__ and "fa11e129" in pp.__doc__ and "fa11e129" in R.__doc__
    assert all("5b57d31b" in (m.__doc__ or "") for m in (dp, pp, R, fr, paper_book)) and "5b57d31b" in (ROOT / "scripts/run_calendar_sync.py").read_text(encoding="utf-8")
    assert "5b57d31b" in (ROOT / "core/providers/calendar_provider.py").read_text(encoding="utf-8") and paper_book.__version__ == "1.9.1"
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert all(p in pins for p in ('("daily_plan", "1.40.3", ', '("plan_publication", "1.1.3", ', '("decision_receipt", "1.0.5", ', '("run_calendar_sync", "1.3.7", ',
                                   '("forecast_record", "1.0.2", ', '("core.providers.calendar_provider", "__version__", "1.6.0",', '("paper_book", "1.9.1", '))
    cal_wf = (ROOT / ".github/workflows/calendar_sync.yml").read_text(encoding="utf-8")      # the calendar's run leaves its record: one command, after a run that wrote
    assert 'if [[ "$MODE" == "--write" ]]; then python scripts/plan_publication.py --producer calendar_sync; fi' in cal_wf and cal_wf.index("python scripts/run_calendar_sync.py $MODE") < cal_wf.index("--producer calendar_sync; fi")
    assert "scripts/decision_receipt.py" in pp.FILES and set(pp.PRODUCERS) == {"exit_plan", "rebound_watch", "calendar_sync"} and R.PRODUCERS == ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan", "calendar_sync")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_selection_evidence.py" in ci and "tests/test_calendar_request_outcomes.py" in ci and "VERSION 1.1.234" in ci
    workflow = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_SELECTION" not in workflow and "TFB_PLAN_PUBLICATION: ${{ vars.TFB_PLAN_PUBLICATION || 'on' }}" in workflow      # no setting was added: the record of the cut is the switch
    sheet = (ROOT / "docs/evidence/TFB_Commit_Sheet_daily_plan_1.38.0_selection_evidence_2026-12-23.md").read_text(encoding="utf-8")
    assert "1.38.0" in sheet and "Rollback" in sheet and "fa11e129" in sheet and "## After the review of 5b57d31b" in sheet and "not** a rollback to 1.37.0" in sheet


# ----------------------------------------------------------------------------- after ChatGPT's review of da2b4d5e (P2): one header
def _table(*parts):
    """The main page with its qualified table made of `parts` under a title that declares one name."""
    return [["TOP 10 INVESTMENTS - DECISION"], ["Status:", OK_LINE], [], ["ALL QUALIFIED - INVEST opportunity set (1)"], *parts, [], ["NEAR MISS"]]


def test_s1_the_table_is_read_and_judged_by_one_header(monkeypatch):
    """P2 of ChatGPT's review of da2b4d5e. "One title declaring one name, a header with Risk renamed Other and QQA, followed by a complete
    header and QQB. board_state() validates the second header while read_qualified() selects QQA from the first. The receipt accepts an
    economic BUY. Share the header selection and reject competing headers." """
    head = QH
    other = [("Other" if c == "Risk" else c) for c in head]
    a, b_ = qrow(1, "QQA.US", "Technology", 20.0, ""), qrow(1, "QQB.US", "Energy", 20.0, "")
    for name, page_, read, header in (
            ("ChatGPT's: a header without Risk and QQA, then a whole header and QQB", _table(other, a, head, b_), ["QQA.US"], False),
            ("a whole header and QQA, then a second header and QQB", _table(head, a, head, b_), ["QQA.US"], False),
            ("a whole header and QQA, then a header without Risk", _table(head, a, other), ["QQA.US"], False),
            ("one whole header and one name", _table(head, a), ["QQA.US"], True),
            ("a header without Risk alone", _table(other, a), ["QQA.US"], False),
            ("a blank row, then the header", _table([], head, a), ["QQA.US"], True),
            ("no header in the three rows under the title", _table([], [], [], head, a), [], False)):
        got = [q["symbol"] for q in dp.read_qualified(page_)]
        state = pp.board_state(page_, dp.QUAL_TITLE, got)
        assert (got, state["header"], state["whole"]) == (read, header, header), name
        at = pp.board_head(page_, dp.QUAL_TITLE)
        assert (at is None) is (not read) and (at is None or [str(c) for c in page_[at]][:2] == ["Rank", "Symbol"]), name      # the row that the reader took is the row that is judged
    assert pp.board_head([], dp.QUAL_TITLE) is None and pp.board_head([["x"]], dp.QUAL_TITLE) is None
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")                                 # through the cut: ChatGPT's page gives no recommendation
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(forecast=False)
    b.tabs["Top_10_Investments"] = Sheet(_table(other, a, head, b_))
    assert run(b, monkeypatch=monkeypatch) == 0 and "PICK" not in kinds(b).values()
    assert record(b)["cut"]["sources"]["primary"]["whole"] is False and record(b)["cut"]["disposition"]["primary"] == "the main page's table was not whole at the cut"
    assert sync.page_fault(_table(other, a, head, b_), sync.PLAN_PAGE) and not sync.page_fault(_table(head, a), sync.PLAN_PAGE)      # and the calendar does not harvest such a page



# ----------------------------------------------------------------------------- S10: what the forecast cap read stays in the record (daily_plan 1.40.3)
@pytest.mark.parametrize("price,forecast,verdict,roi,pick", [
    ("50", "", "no forecast", None, True), ("50", "70", "at the cap", 40.0, False), ("50", "7.00E+01", "at the cap", 40.0, False), ("5.00E+01", "$70.00", "at the cap", 40.0, False),
    ("50", "66", "under the cap", 32.0, True), ("50.0003", "67.0004", "under the cap", 33.999996, True), ("50.0003", "67.0005", "at the cap", 34.000196, False),
    ("50", "n/a", "cannot be read", None, False), ("50", "70 (est.)", "cannot be read", None, False), ("50", "0", "cannot be read", None, False)])
def test_s10_the_record_keeps_what_the_cap_rule_read(monkeypatch, price, forecast, verdict, roi, pick):
    """P2 of ChatGPT's review of b4d509f9: "Where the board's cell is blank, keep the original source price, forecast price, calculated figure and cap verdict in the
    candidate's cut evidence. I reproduced identical publication records with an absent forecast and with the misread 7.00E+01." A name that a cell holds back is a
    name that waits, and the day's evidence is whole."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "on")
    qual = both(80, 60)
    qual[0][QH.index("Engine ROI % (12M)")] = ""
    b = tabs(qual=qual)
    row = b.tabs["Global_Markets"].values[1]
    row[HEAD.index("Current Price")], row[HEAD.index("Forecast Price 12M")] = price, forecast
    assert run(b, monkeypatch=monkeypatch) == 0 and held(b)["primary"] == []
    seen = record(b)["cut"]["considered"]["primary"]
    assert seen["QQA.US"]["cap"] == {"main_page": "", "price": price, "forecast": forecast, "roi12": roi, "cap": 34.0, "verdict": verdict}
    assert seen["QQB.US"]["cap"] is None and (kinds(b)["QQA.US"] == "PICK") is pick      # the main page's own figure needs no working out
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "off")
    b = tabs(qual=qual)
    b.tabs["Global_Markets"].values[1][HEAD.index("Forecast Price 12M")] = forecast
    assert run(b, monkeypatch=monkeypatch) == 0 and record(b)["cut"]["considered"]["primary"]["QQA.US"]["cap"] is None and kinds(b)["QQA.US"] == "PICK"


# ---------------------------------------------------------------- S11: one reading of the source price (ChatGPT's review of 5a925119)
@pytest.mark.parametrize("price", ["50 (delayed)", "about 50", "0", "-50", "", "5E"])
def test_s11_a_price_cell_that_is_no_whole_positive_number_buys_nothing(monkeypatch, tmp_path, price):
    """The mantissa of such a cell sized a ticket before. Now the name has no price on its source page, and says so."""
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "on")
    b = tabs(qual=both(80, 60))
    row = b.tabs["Global_Markets"].values[1]
    row[HEAD.index("Current Price")], row[HEAD.index("Forecast Price 12M")] = price, "65"
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0
    said = {r["Symbol"]: (r["Kind"], r["Waiting For"], r["Entry"]) for r in ledger(b)}
    assert said["QQA.US"] == ("PIPELINE", "no price on its source page", "")


@pytest.mark.parametrize("price,entry", [("5.00E+01", 50.0), ("500E-1", 50.0), ("0.5e2 USD", 50.0), ("$50.00", 50.0)])
def test_s11_the_ticket_is_written_for_the_price_that_the_cap_rule_read(monkeypatch, tmp_path, price, entry):
    one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STABLE", "strict")
    monkeypatch.setenv("TFB_PLAN_ROI_CAP", "on")
    qual = both(80, 60)
    qual[0][QH.index("Engine ROI % (12M)")] = ""                              # the main page says nothing: the rule reads the source row
    b = tabs(qual=qual)
    row = b.tabs["Global_Markets"].values[1]
    row[HEAD.index("Current Price")], row[HEAD.index("Forecast Price 12M")] = price, "65"
    assert run(b, now=utc("11:00"), monkeypatch=monkeypatch) == 0
    pick = next(r for r in ledger(b) if r["Symbol"] == "QQA.US")
    seen = record(b)["cut"]["considered"]["primary"]["QQA.US"]
    assert pick["Kind"] == "PICK" and float(pick["Entry"]) == entry == seen["price"] and seen["cap"]["price"] == price and seen["cap"]["roi12"] == 30.0
