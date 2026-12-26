#!/usr/bin/env python3
"""What one publication of the Daily Plan was made of: one record beside the page and the ledger. PURE but for the caller's cells.

v1.1.3 (2026-12-25) - ONE MORE COLUMN OF THE SOURCE PAGES: daily_plan 1.40.3 [CAP-BLANK] reads "Forecast Price 12M" where the main page gives
no 12-month figure, so the record of a cut holds the source pages to that column as to the others.

v1.1.2 (2026-12-24) - A RUN OF THE CALENDAR THAT ASKED AND PUBLISHED NOTHING (ChatGPT's ruling before the freeze: "a known failed
publication must prevent fresh economic authorization"). The run leaves a mark before it asks the provider (ATTEMPT_TAB, attempt_cells)
under a name of its own; its record carries the same name, and the cut keeps both. one_run_fault() holds the calendar to them: a page, a
record and a mark that are not of ONE run, or not there, say that a run may have read something that no page and no record holds - a nearer
report, perhaps. The list that the calendar serves then decides nothing, whatever its names say, and leaves no seat to the rebound list
(technical; P1-4 of ChatGPT's review of b30e26fd for a mark that is missing and for a page of another run). The calendar's record is
written for every run that wrote its page, also when the page reads as before, and by no run that a newer one has overtaken (main).
The record keeps the first look on whole prices that shows a pick at or under its stop ("crossings"), also of a pick that another reason had
turned away before (P1-3 of its review of ef43203f). What is damaged in the lots says nothing of a price; a look whose lots name a pick and do
not say whether it was bought names it ("unsaid"), for that comes before its stop (P1-2 of its review of 3b824b62).
v1.1.1 (2026-12-24) - names_fault() holds a list to the dividend answers that its names needed as it holds it to the earnings answers: a
name that had to be judged on a request without an answer, or on an answer that is not shown to stand at the cut's own time, makes the
list's day technical (daily_plan 1.40.0 [DIVIDEND-EVIDENCE]). A cut that says nothing of its dividends is the receipt's to judge.
dividend_answer() reads what the calendar's record says of one name's request and dividends; the plan judges by it, and dividend_fault()
holds what the cut says to it a second time, from the record that the cut kept (P1-1 of ChatGPT's review of 10c21c5a: a CLEAR stood beside
"failed: timeout", and the receipt sealed the day). A name that a dividend turned away is held to it like one that was cleared ("decided";
P1-3 of its review of 5bdf9f08). The dividend tab's currency is a column of the cut. security_key() is the calendar's own word for a
security, whichever way a page or a tab spells it (P1-3 of its review of 577ef970: a dividend under QQA was none of QQA.US), and a record
that says two things of one security says nothing - two outcomes of its request under two spellings too (P1-3 of d5b16476).
v1.1.0 (2026-12-23) - WHY: ChatGPT's ruling on the outside review of the selection criteria (23 Dec 2026, P1-3 and P1-2). The cut reads
a third table that no record held - the Forecast_Record, which holds a name back and orders the candidates under TFB_PLAN_HONEST=enforce and
feeds the profit test. With the tab absent, one column of it gone or a blank row before its bands the rule dropped out, another name won
the seat, and the day was sealed as an economic BUY on whole evidence. The earnings calendar had the same hole: its provider failing
wrote blank dates, and a blank date passed.
WHAT: record_state() says what the Forecast_Record was at the cut - when it was built, through which day it is scored, the digest of its
table, the columns the plan reads, and what is wrong with it; calendar_state() says whether the calendar's provider had failed. The cut
keeps both under "evidence", with the bands and readings it applied. source_faults() holds a source to them: a source that needed the
record and did not have it whole has decided nothing (decision_receipt.py: a technical day of that source). A cut that does not say what
its record was is held the same way. A name that the record does not measure inside a whole record is no fault: that fallback stands.
A run of the calendar whose provider gave nothing is known by its rows: one without a date begins "provider error" or "provider disabled",
one that keeps an earlier date says "[sync failed: ...]" beside that date's own source (run_calendar_sync 1.3.3; Codex P2 on #1359).
Rollback: git revert (daily_plan 1.38.0 and decision_receipt 1.0.2 go with it).
After ChatGPT's review of that correction (fa11e129): technical() is the one answer to "could this list decide at this cut", asked by the
plan when it cuts (a list that could not makes no pick: its names are DIAGNOSTIC rows under technical_label()) and by the receipt
afterwards; names_fault() holds a list to the earnings answers and the profit-test numbers that its names needed. record_state()
returns the rows it judged ("table": the plan reads no other parse), holds the table to its relations and to its producer's row count
and digest of keys (record_keys; forecast_record 1.0.2), and to an age of RECORD_MAX_H at the cut. earnings_answer(), earnings_source()
and answer_age() read what a calendar row says of its own request (run_calendar_sync 1.3.4): how it went, when, and whose answer a kept
date is; calendar_state() takes the page's newest time from them too.
After ChatGPT's review of that correction (5b57d31b; ten more cases, rulings g to o):
  rights()                which picks keep their place at a cut: those of the PROVED decision of the session before - see "After
                          the review of a66133c9" below (the plan's own judgement of its record, which stood here, proved nothing).
  record_keys()           the producer's digest binds every cell that the plan reads of a row (record_cell: the producer's number and
                          the text a reader is given are one word); record_state() also rejects a listing suffix that two markets
                          name, and a "no index read" row that holds a share against an index. P1-8 and P1-9.
  record_age_fault(),     the receipt measures the record's age and every earnings clearance AGAIN at the one time that the cut keeps
  names_fault()           as its own. P1-10.
  earnings_seen(),        when an earnings date was seen is said by its own note ("answered at", "date kept from") and by nothing
  earnings_source()       else; a source is one that names the calendar's provider. P1-7.
  when_riyadh()           a time that is no time is None, never an error (P2).
  harvest_fault(),        the calendar's run is a producer with a record (PRODUCERS, PAGES; leave_proof's extra keeps what it
  calendar_state()        harvested): "complete" says that the calendar which a cut read is demonstrably the whole work of one run
                          that harvested the plan's page - what a name WITHOUT a row is read by. Ruling i.
After the review of a66133c9 (eight more cases, rulings A to H):
  PROVED_TAB, rights()    the tab of proved decisions that decision_receipt's own step writes from its store (proved_cells,
  proved_read/_entry/     proved_read, proved_entry, proved_merge), and what one entry gives a list at the next cut: {name: sealed
  _merge()                quantity} of the picks whose sealed decision was BUY or WAIT and that were not withdrawn - one list gives
                          the other nothing, a technical day gives nothing. P1-1 to P1-3, rulings A to C. follow() carries no
                          judgement of the plan's own any longer.
  names_fault()           every word of the calendar but a block - a date that clears, an answer that excuses, a rule that turns
                          away - is held to the page being the one its run's record speaks of. P1-5.
  record_state()          a number with more decimal places than the digest keeps is a fault of the record. P2-2.
  PAGES, page_sha(),      the calendar is read to its last row, as the Daily Plan's own cut reads it ("A1:J").
  proved()
After the review of da2b4d5e (six more cases, three smaller ones, rulings 1 to 7):
  kept_of(), DROPPED,     what the LEDGER of the session before makes of the rights that the proved decision gives: one row a name, a
  SUPPORTED_STATUS        pick of the main list, OPEN or WAIT to keep, EXECUTED, INVALIDATED or CHECK to drop with the reason - and a
                          ledger that holds a right otherwise is against the proved decision: nothing is kept. P1-1, P1-2.
  technical()             a cut whose ledger is against the proved decision (retention "fault") decides nothing, for either list.
  rights(), receipt_name  the entry is refused at the cut when its receipt is not named by its session and its digest, or its digest
                          is none. Ruling 2. decision_receipt.receipt_id() is receipt_name().
  board_head(),           the qualified table has ONE header - the row that daily_plan.read_qualified() takes - and it is whole only
  board_state()           with every column once and no second header under it. P2.
  producer_kept()         the calendar's run record as a cut keeps it: without the run's own copy of its page's dates.
After the review of 49f8b279 (four more cases of the calendar):
  producer_record(),      the calendar's record names the SECURITIES whose report was not read ("unread") - they stay where the copy
  producer_kept()         of the dates does not fit; a cut keeps neither. P1-2.
After the review of ab5c4d2e (six more cases of the calendar; ruling 2: no bound):
  earnings_answer()       "then" names EVERY report that is known after the row's own date ("; then d1, d2, ..."), not one. P1-1.
After the review of 91494745 (five more cases of the calendar; rulings on eight points):
  earnings_answer()       the note may name the report AFTER the row's own date ("; then YYYY-MM-DD": "then") - the row's date may have
                          passed when the calendar is read. P1-1.
  EARNINGS_OUTCOMES,      "malformed": a report of the name was read and is no report. Not an outage: nothing that was known before
  EARNINGS_UNREAD,        clears the name on it, and a record that says CLEAR beside it is refused. P1-4.
  names_fault()
  producer_record(),      the WHOLE record must fit its one cell (RECORD_MAX): when it does not, the calendar's copy of its dates is
  RECORD_MAX, main()      what goes, and the step says that recovery of a changed tab is unavailable for the next run. Ruling 4.

v1.0.0 (2026-12-23) - WHY: ChatGPT's review of the decision receipt (8e886418, P1-5 and P1-7). The page's headline and the rows
of the ledger are two writes: a page that was looked at a minute ago said nothing about the cut of the rows beside it, a cut
that listed no name left no trace at all, and the settings, the code and the inputs of a cut were kept nowhere.
WHAT: scripts/daily_plan.py writes this record last, to the tab _Plan_Publication, on every run that writes. follow() makes it from
the day's record before it, so the day is one chain:
  cut          made once, when the day is cut, and never replaced: the plan's rows as the workbook gave them back right after the cut
               ("original", with their header and order), whether each source was whole ("sources": the main page's table with its title,
               header and count; the rebound list with its table and its day), and what the cut was sized on before any later price
               ("sizing": prices, times, events, cash), with the settings, the code and the time of the reading
  status       the last look: its time (the end of the look, so no price it used is of a later time), the digest of the day's rows, the
               prices it judged by
  looks        every look of the day with the digests of its settings and its code
  transitions  every change of a status with its time, the price and the reason of that look
  earlier      each empty cut that stood when the receipt's window was open (WINDOW_H before the US open) and was followed by another cut,
               with its last look: decision_receipt.py judges it by every rule it has for a cut. A source that it was whole for has decided
               NO BUY for the day, whatever is cut later. Before the window an empty cut is a look and no decision
  broken       the first thing that broke the chain, for good: the rows were changed between two looks, the cut was lost or made
               again, a record was torn (ChatGPT's reviews of 3809db5c and 1df5c93c: a changed row was vouched for by the next look)
matches() holds the ledger to the record, source_faults() says which source was not whole.
A producer that is not the plan (the exit plan, the rebound list) leaves its settings and its code in a tab of its own after it has
written its page: python scripts/plan_publication.py --producer NAME, in the same step and with the same environment. The record
holds the digest of the page as it reads after the run, and is written only when the run itself has put that page there: write_grid()
leaves what it wrote in a file on the runner (PRODUCER_PAGE_PROOF), and the page is read back against it. A run that wrote no page, or
the same page, leaves the record as it was: it renews nothing.
The tabs are private like the ledger. No page, plan or status reads them. Rollback: git revert.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sys
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

if str(Path(__file__).resolve().parents[1]) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts import us_sessions  # noqa: E402

__version__ = "1.1.3"
TAB = "_Plan_Publication"
FORMAT = "1"
COLUMNS = 28                                                              # the plan's columns; "Filled" is a later note for people
MUTABLE = ("Status", "Status Reason", "Last Price", "Status At (Riyadh)")       # what a later run of the day may write
FILES = ("scripts/daily_plan.py", "scripts/exit_plan.py", "scripts/market_regime.py", "scripts/rebound_watch.py", "scripts/ibkr_capture.py",
         "scripts/us_sessions.py", "scripts/plan_publication.py", "scripts/decision_receipt.py",      # 1.1.0: the plan's own word on its decision is made by the receipt's rules
         "core/symbols/security.py", "core/symbols/normalize.py",                                     # 1.1.1: which names are one security
         ".github/workflows/daily_plan.yml")
PRODUCERS = {"exit_plan": ("scripts/exit_plan.py", "scripts/daily_plan.py", "scripts/market_regime.py", "scripts/ibkr_capture.py", "scripts/us_sessions.py", ".github/workflows/exit_plan.yml"),
             "rebound_watch": ("scripts/rebound_watch.py", "scripts/daily_plan.py", ".github/workflows/rebound_watch.yml"),
             "calendar_sync": ("scripts/run_calendar_sync.py", "core/providers/calendar_provider.py", "core/symbols/security.py", "core/symbols/normalize.py", "scripts/daily_plan.py",      # (review of ac0eff29: the sync reads the tab's
                               ".github/workflows/calendar_sync.yml")}      # 1.1.0                                                       header and its date cells with the plan's own reader)
PAGES = {"exit_plan": ("Exit_Plan", "A1:Q80"), "rebound_watch": ("Rebound_Watch", "A1:P60"),      # what a reader of the plan takes of each
         "calendar_sync": ("Calendar_Events", "A1:J")}                          # 1.1.0: the calendar to its last row, as the Daily Plan's own cut reads it
BOARD_COLUMNS = ("Rank", "Symbol", "Name", "Market", "Sector", "Engine ROI % (12M)", "Rel", "Risk", "Score", "Selected", "Why Not Selected")      # daily_plan.read_qualified
_PRICED = ("Symbol", "Current Price", "Currency", "Sector", "Name", "Industry", "Warnings", "Risk Score", "Target Price", "Forecast Price 1M", "Forecast Price 3M", "Last Updated (UTC)", "Recommendation", "52W High",
           "Forecast Price 12M")                                                 # 1.1.3: daily_plan 1.40.3 [CAP-BLANK]
TABLES = {"Global_Markets": _PRICED, "Market_Leaders": _PRICED,               # every table that a cut reads beside its lists, and the columns it takes
          "Calendar_Events": ("Symbol", "Next Earnings Date", "Days To Earnings", "Next Ex-Div Date", "Days To ExDiv", "Updated At (Riyadh)", "Source"),      # 1.1.0: when a date was seen, and how the request went
          "Dividend_Events": ("Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"),
          "_Portfolio_CostBasis": ("Symbol", "Ccy", "Status", "Buy Date", "Buy Price", "Shares", "Sell Date", "Market Value SAR", "Realized G/L SAR", "FX\u2192SAR")}
REBOUND_COLUMNS = ("List", "Symbol", "Name", "Sector", "52W high", "Engine says", "Next earnings")      # daily_plan.read_rebound
HEADER_OF = {"Global_Markets": ("Symbol", "Current Price", "Currency"), "Market_Leaders": ("Symbol", "Current Price", "Currency"), "Calendar_Events": ("Symbol", "Days To Earnings"),
             "Dividend_Events": ("Symbol", "Days To ExDiv", "Amount"), "_Portfolio_CostBasis": ("Symbol", "Status", "Buy Date")}      # what the readers know a header by
MAY_BE_EMPTY = ("Dividend_Events", "_Portfolio_CostBasis")
LOTS = ("_Portfolio_CostBasis",)                                              # a row a lot: a symbol may stand on several
RECORD_TAB = "Forecast_Record"                                              # 1.1.0: what daily_plan.read_record takes of it
RECORD_COLUMNS = ("Market", "Horizon", "Band", "Period", "Low To %", "Mid To %", "Calls", "Days", "Scored Through", "Promised %", "Delivered %", "Rose %", "Index", "Beat %",
                  "Reading", "Suffixes")
RECORD_BANDS, RECORD_PERIODS = ("all", "low", "mid", "high"), ("all", "forward")
READINGS = ("too few calls", "lost money", "no index read", "beat its index", "made money, behind its index")      # sql/bigquery/152_v_forecast_record.sql, in its own order
RECORD_HORIZONS = ("1M", "3M", "1W", "2W")                                  # scripts/forecast_record.py HORIZON_ORDER
RECORD_MIN = (30, 10)                                                      # under this many calls or call days a row reads "too few calls"
RECORD_MAX_H = 36.0                                                        # ChatGPT's ruling d on fa11e129: a record older than this at the cut is none
CALENDAR_MAX_H = 36.0                                                      # the calendar's last run, by the same measure
CALENDAR_FAILED = ("provider error", "provider disabled")                  # scripts/run_calendar_sync.py: how a row's Source begins when nothing was fetched
CALENDAR_FAILED_NOTE = "[sync failed:"                                     # and what a row that keeps an earlier date says of such a run (1.3.3)
EARNINGS_OUTCOMES = ("answered", "failed", "malformed", "rejected", "not covered", "not asked", "not listed", "not said")      # run_calendar_sync 1.3.4: how a row's own request went
EARNINGS_UNREAD = "malformed"                                             # P1-4 of 91494745: a report of the name was read and is no report - no outage; nothing known before clears on it
EARNINGS_NEVER = ("rejected", "not covered")                              # the provider cannot answer for the name: a rule, not a failure
EARNINGS_ABSENT = "not listed"                                             # the name was not on the calendar's pages when it ran: as a name without a row
DIAGNOSTIC = "DIAGNOSTIC"                                                  # the kind of a name that a list would have picked on a day when its evidence was not whole
TECHNICAL = "TECHNICAL DAY"                                                # how the first label of every row of such a list begins
LISTS = {"primary": "main list", "rebound_list": "rebound list"}
WINDOW_H = 4.0                                                            # a decision is taken from here before the open (decision_receipt.py)
CELL_MAX = 45000                                                          # a cell holds 50,000 characters: a longer record is cut in parts
PROVED_TAB, PROVED_RANGE = "_Decision_Proved", "A1:D40"                      # 1.1.0: the proved decisions of the last sessions (decision_receipt writes it)
PROVED_KEEP = 8                                                           # sessions kept in that tab
RETAINED = ("BUY", "WAIT")                                                # the proved decisions of a pick that keep its place at the next cut
_SECRET = re.compile(r"KEY|TOKEN|SECRET|CREDENTIAL|PASSWORD|_ID$|MAIL")


def day_rows(grid: Sequence[Sequence[Any]], day: str) -> List[List[str]]:
    """The rows of one plan day as text, in their order, without the note column."""
    return [[str("" if c is None else c).strip() for c in (list(r) + [""] * COLUMNS)[:COLUMNS]] for r in list(grid)[1:]
            if r and str(r[0]).strip()[:10] == day]


def digest(rows: Sequence[Sequence[str]]) -> str:
    return hashlib.sha256(json.dumps([list(r) for r in rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def head_of(grid: Sequence[Sequence[Any]]) -> List[str]:
    return [str("" if c is None else c).strip() for c in (list(grid[0]) if grid else [])[:COLUMNS]]


def original(header: Sequence[str], rows: Sequence[Sequence[str]]) -> Dict[str, Any]:
    """The rows of a cut, cell by cell as the workbook gives them. The columns of MUTABLE are left blank: they are not of the decision."""
    return {"header": list(header), "rows": [["" if h in MUTABLE else c for h, c in zip(header, r)] for r in rows]}


def same_cell(decided: Any, given: str, exact: bool = False) -> bool:
    """The workbook gave back what was decided. It shows about ten digits of a number, so a price may differ by its last one; shares may not."""
    t = str("" if decided is None else decided).strip()
    if t == given:
        return True
    try:
        a, b = Decimal(t), Decimal(given.replace(",", ""))
    except InvalidOperation:
        return False
    return a == b if exact or not (a.is_finite() and b.is_finite()) else abs(a - b) <= Decimal("1e-8") * max(1, abs(a))


def originals(cut: Dict[str, Any]) -> List[Dict[str, str]]:
    """The original rows by their column's name."""
    o = cut.get("original") or {}
    return [dict(zip(o.get("header") or [], r)) for r in o.get("rows") or []]


def by_name(grid: Sequence[Sequence[Any]], day: str) -> List[Dict[str, str]]:
    """The ledger's rows of a day by their column's name."""
    head = head_of(grid)
    return [dict(zip(head, r)) for r in day_rows(grid, day)]


def board_head(board: Sequence[Sequence[Any]], title: str) -> Optional[int]:
    """The header row of the table under the page's FIRST `title`: the first of the three rows under it that holds a Symbol and a Rank
    cell - or None. daily_plan.read_qualified() reads the table by this row and board_state() judges this row: one selection for both."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in board]
    start = next((n for n, r in enumerate(rows) if any(c.startswith(title) for c in r)), None)
    if start is None:
        return None
    return next((n for n in range(start + 1, min(start + 4, len(rows))) if "Symbol" in rows[n] and "Rank" in rows[n]), None)


def repeated(names: Sequence[str]) -> int:
    """1.1.2 PURE: how many of these names are a security that another one of them is already: QQA-B.US and QQA.B.US, each ranked and priced, were
    two places of one list and two purchases (P1-2 of ChatGPT's review of ecee1f95: "Apply the security identity to recommendation uniqueness
    as well. I prefer a technical list when two independently presented candidate rows are the same security and the evidence does not
    establish which row governs"). QQA-B.US and QQAB.US are two securities."""
    return len(names) - len({security_key(n) for n in names})


def board_state(board: Sequence[Sequence[Any]], title: str, read: Sequence[str]) -> Dict[str, Any]:
    """What the main page's table was: {"titles", "declared", "header", "ranked", "read", "whole"}. Whole: one title that counts its names, the
    header under it with every column that the plan reads, and that many names read, none of them twice, and as many ranked rows down to
    the next section: a blank row does not end the table (P1-6 of da0d4ce1). "twice", of a table that is whole but for that: its rows that are a
    security of another row (repeated)."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in board]
    at = [n for n, r in enumerate(rows) if any(c.startswith(title) for c in r)]
    m = re.search(r"\((\d+)\)\s*$", next((c for c in rows[at[0]] if c.startswith(title)), "")) if at else None
    # P2 of ChatGPT's review of da2b4d5e: ONE header, and the reader's own. The table's header is the row that the plan's reader takes
    # (board_head: the first row under the title with a Symbol and a Rank cell) - it is whole when it holds every column that the plan
    # reads, once, and when no second header stands in the table under it: a table with two headers is read by one of them and
    # counted by the other.
    head = board_head(rows, title)
    header, ranked = head is not None and all(rows[head].count(c) == 1 for c in BOARD_COLUMNS), 0
    for r in rows[head + 1:] if header else []:
        if any(c.startswith("NEAR MISS") for c in r):
            break
        if "Symbol" in r and "Rank" in r:
            header = False                                                    # a second header in the table
            break
        c = r[rows[head].index("Rank")] if len(r) > rows[head].index("Rank") else ""
        ranked += bool(re.fullmatch(r"[0-9]+(?:\.0+)?", c))
    declared = int(m.group(1)) if m else None
    counted = len(at) == 1 and header and declared is not None and declared == ranked == len(read) == len(set(read))
    twice = repeated(read) if counted else 0
    return {"titles": len(at), "declared": declared, "header": header, "ranked": ranked, "read": len(read), "whole": counted and not twice, **({"twice": twice} if twice else {})}


def board_fault(said: Any) -> str:
    """1.1.2 PURE: '' when the main page's table was whole at the cut (board_state), else why not - one word for the plan and for the receipt."""
    said = said if isinstance(said, dict) else {}
    return "" if said.get("whole") is True else "rows of the main page's table are one security under two spellings" if said.get("twice") else "the main page's table was not whole at the cut"


def table_state(name: str, grid: Sequence[Sequence[Any]], raw: Optional[Sequence[Any]] = None) -> Dict[str, Any]:
    """What a table that the plan reads was: {"missing": its columns that are not there, "twice": those that stand twice, "rows", "unnamed": rows with
    something in a column that is read and no symbol, "conflicts": symbols with two rows that differ in what is read, "whole"}. raw: the page's
    own header when the reader took only some of its columns. A name that a fault of its table left without a price, or free of an event,
    was not judged. One symbol on two pages is no conflict: the first page speaks for it, by the plan's own rule."""
    need = TABLES[name]
    top = [[str("" if c is None else c).strip() for c in r] for r in list(grid)[:8]]
    n = next((i for i, r in enumerate(top) if all(c in r for c in HEADER_OF[name])), None)      # the row that the plan's reader takes
    if n is None:
        n = max(range(len(top)), key=lambda i: sum(c in top[i] for c in need), default=None)
    head = [str("" if c is None else c).strip() for c in raw] if raw is not None else top[n] if n is not None else []
    missing = [c for c in need if n is None or c not in top[n]]
    out: Dict[str, Any] = {"missing": missing, "twice": [c for c in need if head.count(c) > 1], "rows": 0, "unnamed": 0, "conflicts": 0, "unknown_status": 0, "whole": False}
    if "Symbol" in missing:
        return out
    at = {c: top[n].index(c) for c in need if c not in missing}
    seen: Dict[str, List[str]] = {}
    odd = set()
    for r in list(grid)[n + 1:]:
        cells_ = [str("" if at[c] >= len(r) or r[at[c]] is None else r[at[c]]).strip() for c in at]
        sym = cells_[0].upper()
        if not sym:
            out["unnamed"] += any(cells_)
            continue
        out["rows"] += 1
        if name in LOTS and "Status" in at and cells_[list(at).index("Status")].lower() not in ("active", "inactive"):
            out["unknown_status"] += 1                                        # held or sold? the reader takes it for sold
        if name not in LOTS and seen.setdefault(sym, cells_[1:]) != cells_[1:]:
            odd.add(sym)
    out["conflicts"] = len(odd)
    out["whole"] = not missing and not out["twice"] and not out["unnamed"] and not out["unknown_status"] and not odd and (out["rows"] > 0 or name in MAY_BE_EMPTY)
    return out


def price_tables_fault(said: Any) -> str:
    """1.1.2 PURE: what tables_fault() said of a look (its "tables_fault"), without what it said of the tables that hold no price: the calendar and
    the dividend tab (P1-2 of ChatGPT's review of b30e26fd), and the lots (P1-2 of its review of 3b824b62) - a gain that cannot be read says nothing
    of a price under its stop. What the lots do say, that a pick was bought, comes before a stop: see daily_plan.unsaid_lots()."""
    return "" if set(str(said).rsplit(": ", 1)[-1].split(", ")) <= {t for t, columns in TABLES.items() if columns is not _PRICED} else str(said)


def tables_fault(tables: Optional[Dict[str, Any]]) -> str:
    """'' when every table that a look of the plan read was whole, else which was not."""
    bad = [t for t in TABLES if ((tables or {}).get(t) or {}).get("whole") is not True]
    return "a table that the plan reads was damaged, contradicts itself, was empty or was not read: %s" % ", ".join(bad) if bad else ""


def rebound_state(grid: Sequence[Sequence[Any]], read: Sequence[str]) -> Dict[str, Any]:
    """What the rebound list's table was: {"tables", "places", "read", "whole"}. Whole: one table, every place of it was read, and
    they are as many as the page says, once, that it lists - none is said too - with the places 1, 2, 3 and so on, under a header with
    every column that the plan reads, once, and none of its names is the security of another one (repeated)."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in grid]
    at = [n for n, r in enumerate(rows) if r and r[0] == "List" and "Symbol" in r]
    ranks = [int(float(r[0])) for r in rows[at[0] + 1:] if r and re.fullmatch(r"[0-9]+(?:\.0+)?", r[0])] if at else []
    places, header = len(ranks), bool(at) and all(rows[at[0]].count(c) == 1 for c in REBOUND_COLUMNS)
    said = [int(m.group(1)) for r in rows for m in [re.search(r"\| on the list (\d+)$", r[0] if r else "")] if m]
    return {"tables": len(at), "header": header, "places": places, "declared": said[0] if len(said) == 1 else None, "read": len(read),
            "whole": len(at) == 1 and header and places == len(read) and not repeated(read) and said == [places] and ranks == list(range(1, places + 1))}


def _sha(v: Any) -> str:
    return hashlib.sha256(json.dumps(v, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


_NUMBER = re.compile(r"-?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?")
_BUILT = re.compile(r"Built (\d{4}-\d\d-\d\d \d\d:\d\d) Riyadh \| [^|]*\| [^|]*\| (\d+) market\(s\), calls scored through (\d{4}-\d\d-\d\d|-) \|(?: (\d+) row\(s\), keys ([0-9a-f]{64}) \|)?")
_STAMP = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d")
_NOTE = re.compile(r"\s*\[[^\]]*\]")
_EARNINGS_NOTE = re.compile(r"\[earnings: (answered|failed|malformed|rejected|not covered|not asked|not listed|not said)(?: at (\d{4}-\d\d-\d\d \d\d:\d\d))?(?: - ([^\];]*))?"
                            r"(; date kept(?: from (\d{4}-\d\d-\d\d \d\d:\d\d))?)?(?:; then (\d{4}-\d\d-\d\d(?:, \d{4}-\d\d-\d\d)*))?\]")
_SOURCE_NAMED = re.compile(r"\bvia calendar_provider\b")                     # how every run that fetched names whose answer a date is
_MIXED = re.compile(r"fresh ([a-z/\-]+): (.*?); carried ([a-z/\-]+): (.*)")
_RIYADH = _dt.timezone(_dt.timedelta(hours=3))


def whole_number(v: Any, low: Optional[float] = None, high: Optional[float] = None) -> Optional[float]:
    """1.1.0: the number that a cell IS - the whole cell, finite, and inside [low, high] when they are given - else None. A reader that takes
    the first number it finds reads 72 of "72abc" and 5 of "5.00E+01": too little to decide on."""
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        x = float(v)
    else:
        t = str(v).strip().replace("\u2212", "-")
        if not _NUMBER.fullmatch(t):
            return None
        x = float(t.replace(",", ""))
    if x != x or x in (float("inf"), float("-inf")) or (low is not None and x < low) or (high is not None and x > high):
        return None
    return x


def _day(v: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(str(v).strip()) if re.fullmatch(r"\d{4}-\d\d-\d\d", str(v).strip()) else None
    except ValueError:
        return None


RECORD_NUMBERS = ("Low To %", "Mid To %", "Calls", "Days", "Promised %", "Delivered %", "Rose %", "Beat %")      # of RECORD_COLUMNS: the cells that hold a number


def record_cell(column: str, value: Any) -> str:
    """One cell of the record as its digest takes it - the same word from the number that the producer writes and from the text that a
    reader is given: a number to six places without the zeros at its end (55.0 and "55" are 55; a blank is a blank; what should be a
    number and is none stays as written, marked), a horizon in capitals, a band and a period in small letters, any other text as it is."""
    t = str("" if value is None else value).strip()
    if column in RECORD_NUMBERS:
        if not t:
            return ""
        x = whole_number(value)
        if x is None:
            return "?" + t
        n = ("%.6f" % x).rstrip("0").rstrip(".")
        return "0" if n in ("-0", "") else n
    return t.upper() if column == "Horizon" else t.lower() if column in ("Band", "Period") else t


def record_keys(rows: Sequence[Sequence[Any]]) -> str:
    """The digest that the record's own producer gives of its table (scripts/forecast_record.py 1.0.2) and that a reader makes again.
    After P1-8 of 5b57d31b it binds EVERY cell that the plan decides on: of each row, in the page's order, all of RECORD_COLUMNS as
    record_cell() takes them - the limits, the counts, the results, the shares that rose and beat, the index, the reading, the day and the
    suffixes, not the row's name and its calls alone. `rows`: one sequence a row, its values in RECORD_COLUMNS' order."""
    return hashlib.sha256(json.dumps([[record_cell(c, v) for c, v in zip(RECORD_COLUMNS, r)] for r in rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def record_state(grid: Sequence[Sequence[Any]], at: _dt.datetime) -> Dict[str, Any]:
    """1.1.0: what the Forecast_Record was when a cut read it: {"built": when its page was built, "age_h", "through": the last scored day,
    "sessions_behind": the US sessions since that day that had closed before the cut's day (said, not judged), "markets", "rows", "sha256": the
    digest of the page down to the end of its table, "keys": the digest its producer gives, "missing" and "twice": of the columns the plan
    reads, "faults", "whole", "why", "table": what the plan reads of it}.
    Whole (after the review of fa11e129, P1-3, P1-4, P2-1 and ruling d): the page says once when it was built, not after `at` and not more
    than RECORD_MAX_H before it; ONE row of the page is a header, and it holds every column that the plan reads, once; the table is one
    block; every row is of a market, a horizon, a band and a period that the reader knows, once; the rows of one market and horizon agree
    on their thirds, the lower limit is not above the upper one, a third stands only where the limits are and beside the row of all calls,
    and the thirds that are there hold exactly the calls of that row (a third without a call has no row: no fault); every number is one,
    a count is a whole number, a share lies in 0 to 100; every reading is one of the producer's five and is the one its own row gives - too
    few calls by the counts, lost money by a result that is not above 0 as shown, a share against the index wherever the reading speaks of
    one; it is scored through a day that is not after the day it was built or the cut's, the one its own line says; it holds as many
    markets as that line says, and as many rows, with the digest of their keys, as its producer wrote. A market that it does not hold,
    or a third with too few calls, is no fault: the reader has a rule for a name that is not measured.
    "table" is made of the same rows that were judged - the plan reads nothing else of the page (P1-3: a second header made the validator
    and the reader take different tables)."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in list(grid)[:400]]
    out: Dict[str, Any] = {"built": None, "age_h": None, "through": None, "sessions_behind": None, "markets": None, "rows": 0, "sha256": None, "keys": None,
                           "missing": [], "twice": [], "faults": [], "whole": False, "why": "", "table": {}}
    say = out["faults"].append
    heads = [i for i, r in enumerate(rows) if all(c in r for c in ("Market", "Horizon", "Band", "Period"))]
    n = heads[0] if len(heads) == 1 and heads[0] < 8 and all(c in rows[heads[0]] for c in RECORD_COLUMNS) else None
    if len(heads) > 1:
        say("the page holds %d header rows: no one of them is the table's" % len(heads))
    elif n is None:
        best = heads[0] if heads else max(range(min(8, len(rows))), key=lambda i: sum(c in rows[i] for c in RECORD_COLUMNS), default=None)
        out["missing"] = [c for c in RECORD_COLUMNS if best is None or c not in rows[best]]
        say("the table's header is not in the page's first rows, or lacks %s" % (", ".join(out["missing"][:4]) or "nothing that could be named"))
    lines = [m for r in rows for c in r[:1] for m in [_BUILT.match(c)] if m]
    line = lines[0] if len(lines) == 1 else None
    declared, built = None, None
    if line is None:
        say("the page does not say when it was built" if not lines else "the page says %d times when it was built" % len(lines))
    else:
        built = _dt.datetime.strptime(line.group(1), "%Y-%m-%d %H:%M").replace(tzinfo=_RIYADH)
        out["built"], out["markets"], declared = stamp(built), int(line.group(2)), _day(line.group(3))
        out["age_h"] = round((at - built).total_seconds() / 3600.0, 2)
        if built > at:
            say("the page was built after the cut")
        elif at - built > _dt.timedelta(hours=RECORD_MAX_H):
            say("the page was built %.1f hours before the cut: more than the %g that a record may be old" % (out["age_h"], RECORD_MAX_H))
        if declared is not None and declared > built.date():
            say("the page is scored through a later day than the day it was built")
    if n is None:
        out["why"] = out["faults"][0]
        return out
    head = rows[n]
    out["twice"] = [c for c in RECORD_COLUMNS if head.count(c) > 1]
    if out["twice"]:
        say("a column of the table stands twice: %s" % ", ".join(out["twice"][:4]))
    col = {c: head.index(c) for c in RECORD_COLUMNS}
    get = lambda r, c: r[col[c]] if col[c] < len(r) else ""  # noqa: E731
    end = next((i for i in range(n + 1, len(rows)) if not get(rows[i], "Market") or not get(rows[i], "Horizon")), len(rows))
    if end < len(rows) and any(rows[end]):
        say("a row of the table has no market or no horizon")
    if any(any(r[1:]) for r in rows[end + 1:]):                               # the page ends with one line of words in its first cell
        say("the table goes on after a row that ends it")
    seen, markets, last = set(), set(), ""
    bad = {"band": 0, "horizon": 0, "twice": 0, "number": 0, "share": 0, "reading": 0, "result": 0, "suffix": 0, "day": 0, "limits": 0, "alone": 0, "sum": 0, "owner": 0, "digits": 0}
    owners: Dict[str, set] = {}                                                # P1-8 of 5b57d31b: a listing suffix -> the markets whose rows name it
    groups: Dict[Any, Dict[str, Any]] = {}                                    # (market, horizon) -> its limits as each row writes them, and the calls of each band by period
    table: Dict[str, Any] = {"rows": {}, "cuts": {}, "suffix": {}, "through": ""}
    keys: List[Any] = []
    for r in rows[n + 1: end]:
        key = (get(r, "Market"), get(r, "Horizon").upper(), get(r, "Band").lower(), get(r, "Period").lower())
        markets.add(key[0])
        known = key[2] in RECORD_BANDS and key[3] in RECORD_PERIODS
        bad["band"] += not known
        bad["horizon"] += key[1] not in RECORD_HORIZONS
        bad["twice"] += key in seen
        seen.add(key)
        day = _day(get(r, "Scored Through"))
        last = max(last, day.isoformat() if day else "")
        calls, days = whole_number(get(r, "Calls"), 1), whole_number(get(r, "Days"), 1)
        counted = calls is not None and calls == int(calls) and days is not None and days == int(days)
        bad["number"] += not counted
        keys.append([get(r, c) for c in RECORD_COLUMNS])                      # every cell that the plan reads, as it stands (record_keys)
        # P2-2 of a66133c9: the digest takes a number to six places, and a rule reads the cell as it stands. 65 and 64.9999999 were one
        # word to the digest and two verdicts to the profit test: a number with more places than the digest keeps is not the producer's
        bad["digits"] += sum(1 for c in RECORD_NUMBERS for x in [whole_number(get(r, c))] if x is not None and float(record_cell(c, get(r, c))) != x)
        for sfx in get(r, "Suffixes").upper().split():
            owners.setdefault(sfx, set()).add(key[0])
        low, mid = get(r, "Low To %"), get(r, "Mid To %")
        bad["number"] += sum(1 for c in (low, mid) if c and whole_number(c) is None)
        g = groups.setdefault(key[:2], {"limits": set(), "calls": {}})
        g["limits"].add((whole_number(low) if low else None, whole_number(mid) if mid else None))
        if known and counted:
            g["calls"].setdefault(key[3], {})[key[2]] = int(calls)
        if not known or key[3] != "all" or not counted:
            continue                                                          # the plan reads the rows of every call alone
        reading = get(r, "Reading")
        shown = {c: whole_number(get(r, c)) for c in ("Promised %", "Delivered %", "Rose %", "Beat %")}
        bad["number"] += sum(1 for c in shown if get(r, c) and shown[c] is None)
        bad["share"] += sum(1 for c in ("Rose %", "Beat %") if shown[c] is not None and not 0 <= shown[c] <= 100)
        few = calls < RECORD_MIN[0] or days < RECORD_MIN[1]
        if reading not in READINGS or few != (reading == "too few calls"):
            bad["reading"] += 1
        elif shown["Delivered %"] is None or shown["Rose %"] is None:
            bad["result"] += 1                                                # every row of scored calls has a result and a share that rose
        elif not few and ((reading == "lost money") != (shown["Delivered %"] <= 0) and shown["Delivered %"] != 0):
            bad["result"] += 1                                                # as shown, to two places: a result of 0.00 may be either
        elif reading in ("beat its index", "made money, behind its index") and (shown["Beat %"] is None or (reading == "beat its index" and shown["Beat %"] < 50)):
            bad["result"] += 1                                                # a reading that speaks of the index has the share that beat it
        elif reading == "no index read" and shown["Beat %"] is not None:
            bad["result"] += 1                                                # P1-9 of 5b57d31b: no index was read, and the row holds a share that beat one
        bad["suffix"] += key[2] == "all" and not get(r, "Suffixes")
        bad["day"] += key[2] == "all" and day is None
        table["rows"][(key[0], key[1], key[2])] = {"market": key[0], "horizon": key[1], "band": key[2], "calls": int(calls), "days": int(days), "delivered": shown["Delivered %"],
                                                   "promised": shown["Promised %"], "rose": shown["Rose %"], "beat": shown["Beat %"], "index": get(r, "Index"), "reading": reading}
        if key[2] == "all":
            table["cuts"][key[:2]] = (whole_number(low) if low else None, whole_number(mid) if mid else None)
            for sfx in get(r, "Suffixes").upper().split():
                table["suffix"].setdefault(sfx, key[0])
            table["through"] = max(table["through"], get(r, "Scored Through"))
    for g in groups.values():
        low, mid = next(iter(g["limits"])) if len(g["limits"]) == 1 else (None, None)
        bad["limits"] += len(g["limits"]) != 1 or (low is None and mid is not None) or (low is not None and mid is not None and low > mid)
        for period, by in g["calls"].items():
            thirds = {b: c for b, c in by.items() if b != "all"}
            bad["alone"] += bool(thirds) and ("all" not in by or low is None)   # a third without the row of all calls, or without the limits that make it one
            bad["sum"] += "all" in by and low is not None and len(g["limits"]) == 1 and sum(thirds.values()) != by["all"]
    bad["owner"] = sum(1 for m in owners.values() if len(m) > 1)
    out["rows"] = end - n - 1
    for what, words in (("band", "row(s) of a band or a period that the plan does not know"), ("horizon", "row(s) of a horizon that the record does not have"),
                        ("owner", "listing suffix(es) that the rows of two markets name: no name can be read against two markets"),
                        ("twice", "row(s) that stand twice"), ("number", "cell(s) that should hold a number and do not"), ("share", "share(s) outside 0 to 100"),
                        ("digits", "number(s) with more decimal places than the record's digest keeps (six): what a rule would read is not what its producer signed"),
                        ("reading", "row(s) whose reading is not one of the five, or not the one their counts give"),
                        ("result", "row(s) without their result or their share, or with a reading that their result does not give"),
                        ("suffix", "market(s) without their listing suffixes"), ("day", "row(s) without the day they are scored through"),
                        ("limits", "market horizon(s) whose rows do not agree on the limits of their thirds, or whose limits are out of order"),
                        ("alone", "set(s) of thirds without the row of all calls or without their limits"),
                        ("sum", "row(s) of all calls that their thirds do not add up to")):
        if bad[what]:
            say("%d %s" % (bad[what], words))
    if not out["rows"]:
        say("the table holds no row")
    out["through"] = last or None
    if out["rows"] and (not last or last > at.astimezone(_RIYADH).date().isoformat()):
        say("the record is scored through no day, or through a later day than the cut's")
    elif line is not None and out["rows"] and (declared is None or declared.isoformat() != last):
        say("the page's own line and its rows do not agree on the last scored day")
    if line is not None and out["rows"] and out["markets"] != len(markets):
        say("the page says %d market(s) and its table holds %d" % (out["markets"], len(markets)))
    out["keys"] = record_keys(keys)
    if line is not None and out["rows"]:
        if line.group(4) is None:
            say("the page does not say how many rows its producer wrote, or their digest")
        elif int(line.group(4)) != out["rows"] or line.group(5) != out["keys"]:
            say("the page's producer wrote %s row(s) with another digest than the %d that stand there" % (line.group(4), out["rows"]))
    if last and _day(last):
        d, behind, stop = _day(last) + _dt.timedelta(days=1), 0, at.astimezone(_RIYADH).date()
        while d < stop and behind < 400:
            behind += us_sessions.is_session(d)
            d += _dt.timedelta(days=1)
        out["sessions_behind"] = behind
    kept = [list(r) for r in rows[:end]]
    for r in kept:
        while r and not r[-1]:
            r.pop()
    out["sha256"] = digest(kept)
    out["whole"], out["why"] = not out["faults"], (out["faults"] or [""])[0]
    out["table"] = table if out["whole"] and table["rows"] else {}
    return out


def calendar_failed(source: Any) -> bool:
    """1.1.0: does this Source cell say that the run which wrote the row fetched nothing - by its first words, or, on a row that keeps an
    earlier date, by the note beside that date's own source?"""
    low = str("" if source is None else source).strip().lower()
    return low.startswith(CALENDAR_FAILED) or CALENDAR_FAILED_NOTE in low


def earnings_answer(source: Any) -> Dict[str, Any]:
    """How the calendar's own request for a row's earnings date went, as the row's Source says it (run_calendar_sync 1.3.4): {"outcome": one of
    EARNINGS_OUTCOMES, "at": the time of that run (Riyadh) or None, "why", "kept": the date on the row is an earlier answer's, "kept_from":
    when that earlier answer was seen, or None} - and, when the note names one, "then": every report that is known after the row's own
    date ("d1, d2, ..."). A source
    without the note, or with more than one, does not say: "not said"."""
    said = _EARNINGS_NOTE.findall(str("" if source is None else source))
    if len(said) != 1:
        return {"outcome": "not said", "at": None, "why": "", "kept": False, "kept_from": None}
    return {"outcome": said[0][0], "at": said[0][1] or None, "why": said[0][2].strip(), "kept": bool(said[0][3]), "kept_from": said[0][4] or None,
            **({"then": said[0][5]} if said[0][5] else {})}                   # P1-1 of 91494745: the report after the row's own, of the same answer - when the note names one


def earnings_seen(answer: Optional[Dict[str, Any]]) -> Optional[str]:
    """P1-7 of 5b57d31b: WHEN THE EARNINGS DATE ON A ROW WAS SEEN, by the row's own note and by nothing else - the time of the run that
    answered with it, or, of a date that a later run kept, the time it says the date was kept from. None when the note does not say: a
    date read from an answer that failed, a kept date without its first time, a row without the note. The row's Updated At is one time
    for two dates (a kept ex-dividend date gave its day to a fresh earnings date) and is not read here."""
    a = answer or {}
    if a.get("kept"):
        return a.get("kept_from") or None
    return a.get("at") if a.get("outcome") == "answered" else None


def earnings_source(source: Any) -> str:
    """Whose answer the earnings date on a calendar row is: the row's source without the notes of the run that wrote it; of a row that holds
    one fresh and one kept date, the part that speaks of the earnings date. '' when no source is named: a run that fetched nothing, 'prior
    source unknown', and anything that does not name the calendar's provider as every run that fetched does ("... via calendar_provider") -
    a placeholder such as N/A or - is the word of nobody (P1-7 of 5b57d31b)."""
    t = _NOTE.sub("", str("" if source is None else source)).strip()
    t = t[:-len("+carried")].strip() if t.endswith("+carried") else t
    m = _MIXED.fullmatch(t)
    if m:
        t = (m.group(2) if "earnings" in m.group(1) else m.group(4) if "earnings" in m.group(3) else "").strip()
    low = t.lower()
    return "" if not t or low == "prior source unknown" or low.startswith(CALENDAR_FAILED) or not _SOURCE_NAMED.search(low) else t


def when_riyadh(at: Any) -> Optional[_dt.datetime]:
    """A time "YYYY-MM-DD HH:MM" of the calendar (Riyadh), or None when it is no time: 31 November and 18:60 look like one and are none."""
    if not at or not _STAMP.fullmatch(str(at)):
        return None
    try:
        return _dt.datetime.strptime(str(at), "%Y-%m-%d %H:%M").replace(tzinfo=_RIYADH)
    except ValueError:
        return None


def answer_age(at: Any, cut: Optional[_dt.datetime]) -> str:
    """'' when the time `at` ("YYYY-MM-DD HH:MM", Riyadh) is an answer's time that still stands at `cut`: a time, not after the cut and not
    more than CALENDAR_MAX_H before it (36 hours, the last of them included); else what is wrong with it."""
    t = when_riyadh(at)
    if not at or cut is None:
        return "it holds no time of its last run"
    if t is None:
        return "its time is no time"
    if t > cut:
        return "its newest time is after the cut"
    hours = (cut - t).total_seconds() / 3600.0
    return "it last ran %.1f hours before the cut: more than the %g that an answer may be old" % (hours, CALENDAR_MAX_H) if hours > CALENDAR_MAX_H else ""


def harvest_fault(producer: Any, page_sha256: Any, cut: Optional[_dt.datetime], page: str) -> str:
    """Ruling i on 5b57d31b: '' when the calendar that a cut read is DEMONSTRABLY the whole work of one run of its producer - else why not.
    A time on the page shows that something ran, not that it read every name. The run's own record (_Run_calendar_sync; read_producer)
    must be there and speak of the very page that was read (its digest), be of a time that is not after the cut and not more than
    CALENDAR_MAX_H before it, name the code it ran with, and say that it harvested `page` - the page whose names the cut judges - and
    could say of each name how its request went. Only then does a name WITHOUT a row read as "it was not on the pages when the calendar
    ran"; without it nothing can be said of such a name."""
    if not isinstance(producer, dict):
        return "the run that made the calendar left no record"
    if not page_sha256 or producer.get("page_sha256") != page_sha256:
        return "the calendar is not the page that its run's record speaks of"
    try:
        at = _dt.datetime.strptime(str(producer.get("at")), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_dt.timezone.utc)
    except ValueError:
        return "the record of the calendar's run has no time"
    if cut is None or at > cut or (cut - at).total_seconds() / 3600.0 > CALENDAR_MAX_H:
        return "the calendar's run is of a later time than the cut, or of more than %g hours before it" % CALENDAR_MAX_H
    if attempt_fault(producer, producer.get("begun")):                        # 1.1.2: is the last run that asked the provider the one that this record speaks of?
        return attempt_fault(producer, producer.get("begun"))
    files_ = producer.get("files") if isinstance(producer.get("files"), dict) else {}
    if set(files_) != set(PRODUCERS["calendar_sync"]) or None in files_.values():
        return "the code of the calendar's run is not known"
    took = producer.get("harvest") if isinstance(producer.get("harvest"), dict) else {}
    pages = took.get("pages") if isinstance(took.get("pages"), dict) else {}
    if page not in pages or took.get("reports") is not True:
        return "the calendar's run does not say that it harvested the page %s and how each request went" % page
    return ""


def attempt_fault(producer: Any, begun: Any) -> str:
    """1.1.2 PURE: '' when the last run of the calendar that asked the provider (begun: read_attempt()) is the very run whose record this is, else
    why that is not known. The two are ONE RUN by the name that the run gave itself, and by nothing else (P1-3 of ChatGPT's review of
    0ee57970: with times alone a run that began in the second of the last record, or whose record was written after a newer run had begun,
    passed for the newest)."""
    if not isinstance(begun, dict) or not begun.get("id") or when_utc(begun.get("at")) is None:
        return "the mark of the calendar's last run is not there, or not whole: whether a later run asked the provider is not known"
    if not isinstance(producer, dict) or producer.get("attempt") != begun["id"]:
        return "a later run of the calendar (begun %s) asked the provider and left no record: what it read of a report or a dividend is not known" % begun["at"]
    at = when_utc(producer.get("at"))
    return "the calendar's record is of an earlier time than the mark of its own run" if at is None or at < when_utc(begun["at"]) else ""


def one_run_fault(cal: Dict[str, Any]) -> str:
    """1.1.2 PURE: '' when the page of the calendar that was read, the record of the run that made it and the mark of the last run that asked are of ONE run
    (cal: calendar_state()'s), else which is not. P1-4 of ChatGPT's review of b30e26fd: "Require the page, producer record and attempt to
    agree before seat allocation, independently of the exemption for a protective earnings BLOCK"."""
    made = cal.get("producer")
    if not isinstance(made, dict):
        return "the run that made the calendar left no record"
    if not cal.get("page_sha256") or made.get("page_sha256") != cal["page_sha256"]:
        return "the calendar is not the page that its run's record speaks of"
    return attempt_fault(made, cal.get("begun"))


def producer_kept(producer: Any) -> Optional[Dict[str, Any]]:
    """The calendar's run record as a CUT keeps it: everything that says whose page the calendar is and what the run harvested
    (harvest_fault reads no more) - without the run's own copy of its page's dates ("dates", "sources", "unread": run_calendar_sync.kept_dates),
    which is the next RUN's to restore from and would be a second copy of the calendar in every day's record and receipt."""
    if not isinstance(producer, dict):
        return None
    took = producer.get("harvest")
    return dict(producer, harvest={k: v for k, v in took.items() if k not in ("dates", "sources", "unread")}) if isinstance(took, dict) else dict(producer)


def calendar_state(grid: Sequence[Sequence[Any]], at: Optional[_dt.datetime] = None, producer: Any = None, page: str = "", begun: Any = None) -> Dict[str, Any]:
    """1.1.0: the health of the earnings calendar as its own rows say it: {"rows", "failed": the rows whose Source says that the provider gave nothing,
    "answers": how many rows of each outcome (earnings_answer), "newest": the latest time on the page - of a date that was seen or of a
    request, "age_h", "fresh", "why"}. A page without a Source column says nothing of its health: "said" is False. With `at` (the cut),
    "fresh" says that the newest time still stands (answer_age). A time on the page that is no time (P2 of 5b57d31b) is a fault of the page:
    not fresh. With `page` (the page whose names the cut judges), "complete" says whether the calendar is demonstrably the whole work of
    one run that harvested that page (harvest_fault, on `producer`: the run's own record) - what a name WITHOUT a row is read by; the
    record and the digest of the page as read are kept beside it, and (1.1.2) the mark of the last run that asked the provider (begun)."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in list(grid)]
    n = next((i for i, r in enumerate(rows[:8]) if "Symbol" in r and "Source" in r), None)
    if n is None:
        return {"said": False, "rows": 0, "failed": 0, "answers": {}, "newest": None, "age_h": None, "fresh": False, "why": "the calendar has no table with its Source column",
                "complete": False, "complete_why": "the calendar has no table with its Source column"}
    s, src = rows[n].index("Symbol"), rows[n].index("Source")
    upd = rows[n].index("Updated At (Riyadh)") if "Updated At (Riyadh)" in rows[n] else None
    body = [r for r in rows[n + 1:] if len(r) > s and r[s]]
    stamps = [r[upd] for r in body if upd is not None and len(r) > upd and _STAMP.fullmatch(r[upd])]
    answers: Dict[str, int] = {}
    for r in body:
        said = earnings_answer(r[src] if len(r) > src else "")
        answers[said["outcome"]] = answers.get(said["outcome"], 0) + 1
        stamps += [x for x in (said["at"], said["kept_from"]) if x]
    odd = sum(1 for x in stamps if when_riyadh(x) is None)                    # a time that is no time
    good = [x for x in stamps if when_riyadh(x) is not None]
    out = {"said": True, "rows": len(body), "failed": sum(1 for r in body if len(r) > src and calendar_failed(r[src])), "answers": answers, "newest": max(good, default=None),
           "age_h": None, "fresh": False, "why": "", "complete": False, "complete_why": ""}
    if at is not None:
        wrong = "it holds %d time(s) that are no time" % odd if odd else answer_age(out["newest"], at)
        out["why"] = ("the calendar: " + wrong) if wrong else ""
        if out["newest"]:
            out["age_h"] = round((at - when_riyadh(out["newest"])).total_seconds() / 3600.0, 2)
        out["fresh"] = not wrong
        if page:
            out["page"], out["page_sha256"], out["begun"] = page, page_sha(grid, "calendar_sync"), begun
            out["producer"] = producer_kept(dict(producer, begun=begun) if isinstance(producer, dict) and begun is not None else producer)
            out["complete_why"] = (wrong and "the calendar: " + wrong) or harvest_fault(out["producer"], out["page_sha256"], at, page)
            out["complete"] = not out["complete_why"]
    return out


def technical_label(source: str, why: Any) -> str:
    """The first label of every row of a list whose day is technical: what the next cut, the receipt and a person read it by."""
    return "%s of the %s - no recommendation, no size and no right of a kept pick tomorrow: %s" % (TECHNICAL, LISTS.get(source, source), " ".join(str(why or "not said").replace("·", "-").split()))


def is_technical(labels: Any) -> bool:
    return str("" if labels is None else labels).lstrip().startswith(TECHNICAL)


def when_utc(at: Any) -> Optional[_dt.datetime]:
    """A time as stamp() writes it, or None."""
    try:
        return _dt.datetime.strptime(str(at), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=_dt.timezone.utc)
    except ValueError:
        return None


DIVIDEND_NEVER = ("rejected", "not covered")      # 1.1.1: a provider that cannot answer for the name at all - it waits by rule, and nothing failed


def _number(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf")


def security_key(symbol: Any) -> str:
    """1.1.1: one word for every spelling of one security - the rule by which the calendar's run asks its provider (core/symbols/security.py).
    Without that rule there is no reading of a page's names: it is imported here, and nothing stands in for it."""
    from core.symbols.security import security_key as rule  # noqa: PLC0415 - of the repository itself; it needs no package
    return rule(symbol)


def _dividends_said(producer: Any) -> Optional[Dict[str, Any]]:
    """1.1.1: what the run of the calendar recorded of its dividend requests (run_calendar_sync.dividend_record), or None where its record does
    not say it whole."""
    took = producer.get("harvest") if isinstance(producer, dict) else None
    said = took.get("dividends") if isinstance(took, dict) else None
    whole = isinstance(said, dict) and isinstance(said.get("answered"), list) and isinstance(said.get("tab"), bool) and all(isinstance(said.get(x), dict) for x in ("known", "unread", "never"))
    return said if whole else None


def dividend_tab_written(producer: Any) -> bool:
    """1.1.1: did that run write the dividend tab? What stands on a tab that it did not write is an earlier run's."""
    return bool((_dividends_said(producer) or {}).get("tab"))


def dividend_answer(producer: Any, symbol: Any) -> Tuple[str, List[List[Any]]]:
    """1.1.1 PURE (daily_plan 1.40.0 [DIVIDEND-EVIDENCE]): (how the calendar's own request for the name's dividends went, every dividend that its
    run knows for the name, the earliest first, each [ex-date, amount or None, currency]). The first is "answered", the record's word for
    a request that was not ("failed: HTTP 503", "rejected: ..."), "not asked" - the name stands on none of its lists, which is no answer
    (P1-1 of 10c21c5a: "Absence from the failure list proves nothing") - or "not said: ..." where the record does not hold it whole or
    says two things. The plan judges its names by it, and the receipt holds the cut to it a second time."""
    said, sym = _dividends_said(producer), str(symbol or "").strip().upper()
    if said is None:
        return "not said: the record of the calendar's run does not hold its dividend requests whole", []
    own = security_key(sym)
    names = [n for n in dict.fromkeys([*said["answered"], *said["unread"], *said["never"], *said["known"]]) if security_key(n) == own]      # one request, whatever its pages call it
    known = said["known"].get(sym if sym in names else names[0] if names else sym) or []
    if any((said["known"].get(n) or []) != known for n in names):
        return "not said: the record holds other dividends of the same security under another spelling", []
    try:
        days = [_dt.date.fromisoformat(x[0]).isoformat() for x in known]
        whole = all(isinstance(x, (list, tuple)) and len(x) == 3 and isinstance(x[2], str) and (x[1] is None or (_number(x[1]) and x[1] > 0)) for x in known) and days == sorted(set(days)) == [x[0] for x in known]
    except (TypeError, ValueError, IndexError):
        whole = False
    if not whole:
        return "not said: the dividends that the record holds for it are not whole", []
    words = (["answered"] if any(n in said["answered"] for n in names) else []) + [w for x in ("unread", "never") for w in dict.fromkeys(str(said[x][n] or "failed") for n in names if n in said[x])]
    if len(words) > 1:                                                        # P1-3 of d5b16476: "Contradictory outcomes for one security must make its evidence unusable" - also under two spellings
        return "not said: the record says two things of its request", []
    return (words[0] if words else "not asked"), [list(x) for x in known]


def dividend_fault(judged: Dict[str, Any], symbol: Any, producer: Any, at: _dt.datetime) -> str:
    """1.1.1 PURE: '' when what the cut says of a name's dividends (daily_plan.dividend_evidence) is what the calendar's record - the one that the
    cut kept - says of them, read here anew; else what is not. ChatGPT's review of 10c21c5a: "Reconcile the two
    independently" - a record that said "failed: timeout" of a name stood beside its CLEAR, and the
    receipt sealed the day."""
    word, known = dividend_answer(producer, symbol)
    today = at.astimezone(_RIYADH).date()
    ahead = [list(x) for x in known if x[0] >= today.isoformat()]
    if judged.get("answer") != word.split(":")[0]:
        return "the record of the calendar's run says another thing of its dividend request"
    if judged.get("on") != today.isoformat() or [list(x) for x in judged.get("days") or []] != [[x[0], x[1], x[2].upper()] for x in ahead]:
        return "the dividends that it was judged on are not those of the calendar's record"
    if judged.get("failed"):
        return ""
    within = judged.get("within")
    if not _number(within) or within < 0:
        return "the days that its dividend was judged on are not known"
    near = [x for x in ahead if (_dt.date.fromisoformat(x[0]) - today).days <= within]
    state = "UNKNOWN" if word != "answered" else "DUE" if near else "CLEAR"
    if judged.get("state") != state or (word != "answered" and not word.startswith(DIVIDEND_NEVER)):
        return "its dividend answer is not what the calendar's record makes of it"
    if judged.get("eligible") and (word != "answered" or any(x[1] is None for x in near)):
        return "it was cleared beside a dividend whose amount is not known"
    return ""


def names_fault(cut: Dict[str, Any], source: str) -> str:
    """'' when no name of `source` was judged on evidence that had failed, else what failed: an earnings answer that a name of the main list
    needed and did not have, or a profit test that decides and whose own numbers were not there (P1-2, P1-4 and P1-5 of fa11e129). A cut that
    does not say whether a failed answer was needed, or whether the test decided, is held as one in which it did.
    After the review of 5b57d31b (P1-10, ruling i) every clearance is measured AGAIN, at the one time that the cut keeps as its own: a
    name that was cleared by a date, or by an answer that names no report, on a time that does not stand at that instant - after it, or
    more than 36 hours before it - and a name that waited as "not asked" while the calendar is not shown to be the whole work of a run that
    read the plan's page (harvest_fault, on the record and the digest that the cut kept), make the day technical."""
    part = ((cut.get("considered") or {}).get(source)) or {}
    if not isinstance(part, dict):
        return ""
    if any(isinstance(x, dict) and x.get("earn_failed") and x.get("earn_needed") is not False for x in part.values()):
        return "a name was to be judged on an earnings calendar that gave no answer for it: no clearance and no turning away rests on that"
    at, cal = when_utc(cut.get("at")), ((cut.get("evidence") or {}).get("calendar")) or {}
    for x in part.values():
        if at is None or not isinstance(x, dict) or x.get("earn_needed") is False or "earn" not in x or x.get("earn") is None:
            continue                                                          # a cut without its time is a fault of its own (the receipt's)
        if x.get("earn") == "CLEAR" and answer_age(x.get("earn_seen"), at):
            return "a name was cleared by an earnings date whose time does not stand at the cut's own time"
        if x.get("earn_answer") == EARNINGS_UNREAD and (x.get("earn") == "CLEAR" or x.get("earn_eligible")):      # P1-4 of 91494745
            return "a name was cleared although the calendar's last reading of its report was no report"
        if x.get("earn_absent") and harvest_fault(cal.get("producer"), cal.get("page_sha256"), at, str(cal.get("page") or "")):
            return "a name waited as one the calendar was not asked about, and the calendar is not shown to be the whole work of a run that read the plan's page"
        if (x.get("earn") == "CLEAR" or (x.get("earn") == "UNKNOWN" and not x.get("earn_failed"))) and harvest_fault(      # P1-5 of a66133c9: every word but a block
                cal.get("producer"), cal.get("page_sha256"), at, str(cal.get("page") or "")):
            return "a name was cleared, excused or turned away on a calendar page that is not shown to be the whole work of the run its record speaks of"
        if x.get("earn") == "UNKNOWN" and not x.get("earn_absent") and answer_age(x.get("earn_asked"), at):      # cleared on paper, or turned away by rule: on an answer
            return "a name was cleared by an earnings answer whose time does not stand at the cut's own time" if x.get("earn_eligible") else \
                "a name was turned away by an earnings answer whose time does not stand at the cut's own time"
    if any(isinstance(x, dict) and isinstance(x.get("dividend"), dict) and x["dividend"].get("failed") and x["dividend"].get("needed") is not False for x in part.values()):
        return "a name was to be judged on a dividend request that gave no answer for it: no clearance and no turning away rests on that"      # 1.1.1 (daily_plan 1.40.0)
    for x in part.values():                                                    # 1.1.1: measured again at the cut's own time, as the earnings answer is
        d = x.get("dividend") if isinstance(x, dict) else None
        if at is not None and isinstance(d, dict) and not d.get("failed") and d.get("needed") is not False and harvest_fault(cal.get("producer"), cal.get("page_sha256"), at, str(cal.get("page") or "")):
            return "a name was cleared or turned away by a dividend answer that does not stand at the cut's own time"
    for sym, x in part.items():                                                # ... and held to what the calendar's record says of the name
        d = x.get("dividend") if isinstance(x, dict) else None
        if at is not None and isinstance(d, dict) and (d.get("needed") is not False or d.get("decided") is not False) and dividend_fault(d, sym, cal.get("producer"), at):
            return "a name was judged on a dividend answer that its record does not bear out: %s" % dividend_fault(d, sym, cal.get("producer"), at)
    if any(isinstance(x, dict) and isinstance(x.get("retest"), dict) and x["retest"].get("fault") and x["retest"].get("decides") is not False for x in part.values()):
        return "a name back after a loss was to be judged by a profit test whose numbers were not there"
    return ""


def technical(cut: Dict[str, Any]) -> Dict[str, str]:
    """P1-1 of fa11e129: {source: '' when a recommendation of that list could be made at this cut, else why not} - everything that the plan
    itself can see of its evidence when it cuts; a list that is switched off is not in it. The plan writes the names of a list that has a
    reason here as DIAGNOSTIC rows under technical_label(): they are no picks today and nothing tomorrow. The receipt judges the same cut
    by the same words, and by more that only it can know (times, settings, the looks after the cut)."""
    said, out = cut.get("sources") or {}, {}
    both = "" if cut.get("quality") == "VERIFIED" else "the main page's source pages were not verified at the cut"
    both = both or (tables_fault(cut.get("tables")) if "tables" in cut else "")
    kept_ = (cut.get("evidence") or {}).get("retention") if isinstance(cut.get("evidence"), dict) else None
    both = both or (str(kept_.get("fault") or "") if isinstance(kept_, dict) else "")      # P1-2 of da2b4d5e: the ledger contradicts the proved decision of the session before
    out["primary"] = both or board_fault(said.get("primary"))
    cal = (cut.get("evidence") or {}).get("calendar") if isinstance(cut.get("evidence"), dict) else None
    if isinstance(cal, dict):
        # 1.1.2 (P1-2 of 0ee57970, P1-4 of b30e26fd): a run that asked and published nothing may have read that the report of a name has MOVED: the
        # page that was left blocked QQA on it, nothing else of the main list needed the calendar, and its seat went to the rebound list.
        # Whom the main list would have taken is not known, so neither is what it leaves. Without a mark, or beside another run's record,
        # nobody can say that this did not happen.
        out["primary"] = out["primary"] or one_run_fault(cal)
    second = said.get("rebound_list") or {}
    if second.get("mode") != "off":
        out["rebound_list"] = both or ("" if second.get("whole") is True else "the rebound list was not whole at the cut: %s" % (second.get("why") or "not read"))
    for source in out:
        out[source] = out[source] or record_fault(cut, source) or record_age_fault(cut, source) or names_fault(cut, source)
    if out["primary"] and out.get("rebound_list") == "" and second.get("read") and second.get("page_sha256"):
        out["rebound_list"] = "it is bought from with the seats that the main list leaves, and that list's evidence was not whole"
    return out


def window_open(day: str, at: str) -> bool:
    """Is a decision of `day` taken at this time: from WINDOW_H before the regular open of that US session on?"""
    try:
        d, t = _dt.date.fromisoformat(day), _dt.datetime.fromisoformat(at.replace("Z", "+00:00"))
    except ValueError:
        return False
    h = us_sessions.hours(d)
    return h is not None and t >= _dt.datetime(d.year, d.month, d.day, *h[0], tzinfo=us_sessions.NEW_YORK) - _dt.timedelta(hours=WINDOW_H)


def proved_cells(entries: Sequence[Dict[str, Any]]) -> List[List[str]]:
    """The tab of the proved decisions (PROVED_TAB), as cells(): one text in parts under a line with its count and its digest."""
    text = json.dumps({"format": FORMAT, "entries": list(entries)}, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    parts = [text[i: i + CELL_MAX] for i in range(0, len(text), CELL_MAX)]
    return [["Decisions proved", str(len(entries)), str(len(parts)), hashlib.sha256(text.encode("utf-8")).hexdigest()]] + [["part %d" % n, p, "", ""] for n, p in enumerate(parts, 1)]


def proved_read(grid: Sequence[Sequence[Any]]) -> Optional[List[Dict[str, Any]]]:
    """The entries of the tab of the proved decisions, or None when it is not there, not whole or not this format."""
    try:
        head = [str(c) for c in grid[0]]
        text = "".join(str(r[1]) for r in list(grid)[1: 1 + int(head[2])])
        if head[0] != "Decisions proved" or hashlib.sha256(text.encode("utf-8")).hexdigest() != head[3]:
            return None
        said = json.loads(text)
        entries = said.get("entries") if said.get("format") == FORMAT else None
        return [e for e in entries if isinstance(e, dict)] if isinstance(entries, list) and str(len(entries)) == head[1] else None
    except (IndexError, KeyError, TypeError, ValueError, AttributeError):
        return None


def proved_entry(entries: Any, session: Any, klass: str) -> Optional[Dict[str, Any]]:
    """The one entry of `session` and `klass` ("of record" / "rehearsal": one is never given for the other). Two of them: none."""
    mine = [e for e in entries or [] if isinstance(e, dict) and e.get("session") == session and e.get("class") == klass]
    return mine[0] if len(mine) == 1 else None


def proved_merge(entries: Any, entry: Dict[str, Any]) -> List[Dict[str, Any]]:
    """The tab's entries with `entry` in the place of the one of its session and class, the newest PROVED_KEEP sessions kept."""
    rest = [e for e in entries or [] if isinstance(e, dict) and (e.get("session"), e.get("class")) != (entry.get("session"), entry.get("class"))]
    out = sorted([*rest, entry], key=lambda e: (str(e.get("session")), str(e.get("class"))))
    keep = sorted({str(e.get("session")) for e in out})[-PROVED_KEEP:]
    return [e for e in out if str(e.get("session")) in keep]


def receipt_name(session: str, sha: str) -> str:
    """The id of a receipt: its session and the first half of its digest (decision_receipt.receipt_id is this)."""
    return "%s-%s" % (session, sha[:32])


SUPPORTED_STATUS = ("OPEN", "WAIT", "CHECK", "EXECUTED", "INVALIDATED")     # the statuses of a pick's row that the plan itself writes (daily_plan.pick_status)
DROPPED = {"EXECUTED": "it was bought since", "INVALIDATED": "its plan was invalidated since",      # a right that is not kept, and why
           "CHECK": "its state at the last look of that session was not known"}


def kept_of(rights_: Dict[str, float], rows: Any) -> Tuple[Dict[str, float], Dict[str, str], str]:
    """P1-1 and P1-2 of ChatGPT's review of da2b4d5e: (the names that keep their place with their sealed quantity, the names whose right
    is dropped and why, what is wrong) - what the LEDGER of the session before makes of the rights that the proved decision gives.
    rows: {name: {"count": its rows in that session, "kind", "source", "status"}} as the cut read them. A right needs ONE row of that
    session for its name, a PICK of the main list, with a status that the plan writes. OPEN and WAIT keep the place. EXECUTED (it
    is a holding now), INVALIDATED (the plan took its own plan back - after a WAIT was sealed, or after the open) and CHECK (the
    last look of that session could not say where the pick stood: a place is not kept on a state that is not known) drop tomorrow's
    privilege and leave yesterday's sealed decision as it was. Anything else - no row, two rows, a row of the rebound list, a row
    that is no pick, a status that is blank or unknown - is a ledger that contradicts the proved decision: nothing is kept, and the
    list has decided nothing (technical())."""
    names: Dict[str, float] = {}
    dropped: Dict[str, str] = {}
    wrong = 0
    for name, qty in sorted((rights_ or {}).items()):
        r = rows.get(name) if isinstance(rows, dict) else None
        status = str((r or {}).get("status") or "").upper() if isinstance(r, dict) else ""
        if not isinstance(r, dict) or r.get("count") != 1 or r.get("kind") != "PICK" or r.get("source") != "primary" or status not in SUPPORTED_STATUS:
            wrong += 1
        elif status in DROPPED:
            dropped[name] = DROPPED[status]
        else:
            names[name] = float(qty)
    if wrong:
        return {}, {}, "the ledger of the session before does not hold %d pick(s) of its proved decision as one row of the main list with a status that is known" % wrong
    return names, dropped, ""


def rights(entry: Optional[Dict[str, Any]], source: str) -> Tuple[Dict[str, float], str]:
    """1.1.0 (P1-1 to P1-3 of ChatGPT's review of a66133c9; its rulings A to C): ({name: quantity}, why none) - the picks of `source` that
    the PROVED decision of a session gives a right to at the next cut. `entry` is that session's entry of the tab that the receipt's own
    step writes from its store (decision_receipt.proved_of): of each list the first receipt that was sealed for it on whole evidence, and
    the purchases that were withdrawn, and proved withdrawn, before the open. A name has the right when it was a pick of that list's
    sealed decision, the decision of it was BUY or WAIT (a pick whose plan was INVALIDATED had none to keep), it was not withdrawn, and
    its sealed quantity is a whole number of shares above zero - that quantity is the one it keeps, whatever the ledger shows since.
    A list without a seal of its own (a technical day, a day without a receipt) gives nothing, and one list gives nothing to the other."""
    if not isinstance(entry, dict):
        return {}, "the session before left no proved decision"
    said = (entry.get("sources") or {}).get(source) if isinstance(entry.get("sources"), dict) else None
    if not isinstance(said, dict) or said.get("day") not in ("BUY", "NO BUY") or not said.get("receipt_id") or not said.get("sha256"):
        return {}, "no decision of this list was proved in the session before"
    # ruling 2 on da2b4d5e: what the cut itself can hold the entry to, without the store - a receipt is named by its session and its
    # digest (decision_receipt.receipt_id), so an entry whose receipt is of another day, or whose digest is none, is nobody's proof
    sha, session = str(said["sha256"]), str(entry.get("session") or "")
    if not re.fullmatch(r"[0-9a-f]{64}", sha) or not re.fullmatch(r"\d{4}-\d\d-\d\d", session) or said["receipt_id"] != receipt_name(session, sha):
        return {}, "the proved decision of the session before names a receipt that is not of its session and its digest"
    gone = {str(n).upper() for n in (said.get("withdrawn") or {})} if isinstance(said.get("withdrawn"), dict) else None
    picks = said.get("picks")
    if gone is None or not isinstance(picks, list):
        return {}, "the proved decision of the session before does not say its picks or its withdrawals"
    out: Dict[str, float] = {}
    seen: List[str] = []
    for x in picks:
        sym = str((x or {}).get("symbol") or "").upper() if isinstance(x, dict) else ""
        seen.append(sym)
        qty = whole_number(x.get("qty")) if sym else None
        if sym and x.get("decision") in RETAINED and sym not in gone and qty is not None and qty > 0 and qty == int(qty):
            out[sym] = float(qty)
    if len(seen) != len(set(seen)) or "" in seen:
        return {}, "the proved decision of the session before names a pick twice, or one without a name"
    return out, "" if out else "the proved decision of the session before holds no pick that keeps its place"


def follow(grid_before: Sequence[Sequence[Any]], day: str, cut: Optional[Dict[str, Any]], before: Sequence[Sequence[str]], ledger: Sequence[Sequence[Any]],
           decided: Sequence[Sequence[Any]], look: Dict[str, Any], env: Dict[str, str], root: Path,
           meant: Optional[Sequence[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """PURE: the record of this look. grid_before: the tab as it stands; cut: this run's cut or None; before: the day's rows as this run
    first read them; ledger: the ledger as the workbook gives it back now; decided: this run's own rows when it cut;
    meant: the status columns (MUTABLE) that this run gave each row."""
    head, after = head_of(ledger), day_rows(ledger, day)
    old = read(grid_before)
    torn = old is None and bool(grid_before) and len(grid_before[0]) > 1 and str(grid_before[0][1]) == day
    old = old if old and old["plan_date"] == day else None
    earlier, stood = list((old or {}).get("earlier") or []), (old or {}).get("stood")
    broken, first = "an earlier record of the day is torn" if torn else (old or {}).get("broken") or "", (old or {}).get("cut")
    if old and [list(r) for r in before] and digest(before) != (old.get("status") or {}).get("rows_sha256") or old and not before and (old.get("status") or {}).get("rows"):
        broken = broken or "the day's rows were changed between two looks"
    if (first or {}).get("state") == "empty" and ((old or {}).get("status") or {}).get("made") and not broken:
        stood = {"cut": first, "status": old["status"], "looks": old.get("looks")}      # as its own look left it: no later look takes from it or renews it (P1-4 of da0d4ce1)
    if (first or {}).get("state") == "cut":
        if cut and cut["state"] == "cut":
            broken = broken or "the day was cut more than once"
        cut = first                                                        # the first cut stays, whatever came after it
    elif cut:
        if stood and window_open(day, look["at"]) and not broken:              # was it the decision of a source? A cut before the window takes its place
            earlier.append(stood)
        stood = None
        cut = dict(cut, original=original(head, after))
        if len(after) != len(decided) or any(not same_cell(a, b, h == "Qty") for r, t in zip(decided, after) for h, a, b in zip(head, r, t) if h not in MUTABLE):
            broken = broken or "the workbook does not hold the rows that were cut"
    else:
        cut = first
    if meant is not None and (len(meant) != len(after) or any(not same_cell(want.get(h), dict(zip(head, r)).get(h, "")) for want, r in zip(meant, after) for h in MUTABLE)):
        broken = broken or "the workbook does not hold the status that this look gave"
    at = {h: n for n, h in enumerate(head)}
    moves = list((old or {}).get("transitions") or [])
    if "Status" in at and "Symbol" in at:
        for n, x in enumerate(after):
            was = before[n][at["Status"]] if n < len(before) and len(before[n]) > at["Status"] else ""
            if x[at["Status"]] != was:
                said = (look.get("names") or {}).get(x[at["Symbol"]].upper()) or {}
                moves.append({"row": n, "symbol": x[at["Symbol"]], "from": was, "to": x[at["Status"]], "at": look["at"], "used_at": look.get("used_at") or look["at"], "price": said.get("price"), "quote_at": said.get("quote_at"), "row_at": said.get("row_at"),
                              "why": x[at["Status Reason"]] if "Status Reason" in at else ""})
    # 1.1.2 (P1-3 of eaf15b1a): a pick that is INVALIDATED keeps its word and is looked at no more; that its price crossed its stop is kept beside, from the
    # first look on whole prices that shows it: the price may have come back at the next one. Not of a pick that the lots name without a word on whether
    # it was bought (unsaid): that comes before a stop, and a later look may read it (P1-2 of 3b824b62)
    torn_tables, crossed, stops = tables_fault(look.pop("tables", None)), look.pop("crossed", None) or [], list((old or {}).get("crossings") or [])
    unsaid = look.pop("unsaid", None) or []
    for n, x in enumerate(after) if not price_tables_fault(torn_tables) else ():
        sym = x[at["Symbol"]].upper() if "Symbol" in at else ""
        if sym in crossed and sym not in unsaid and n not in {c["row"] for c in stops}:
            said = (look.get("names") or {}).get(sym) or {}
            stops.append({"row": n, "symbol": x[at["Symbol"]], "at": look["at"], "used_at": look.get("used_at") or look["at"], "price": said.get("price"), "quote_at": said.get("quote_at")})
    look = dict(look, made=bool(cut) and cut is not first)                    # did this look make the cut that stands?
    mine = {"at": look["at"], "tables_fault": torn_tables, "used_at": look.get("used_at") or look["at"], "made": look["made"], "run_id": look.get("run_id"), "commit": env.get("GITHUB_SHA") or None, "settings_sha256": _sha(settings(env)), "files_sha256": _sha(files(root)), **({"unsaid": unsaid} if unsaid else {})}
    return {"format": FORMAT, "plan_date": day, "cut": cut, "earlier": earlier, "stood": stood, "broken": broken, "status": dict(look, rows=len(after), rows_sha256=digest(after)),
            "looks": [*((old or {}).get("looks") or []), mine], "transitions": moves, **({"crossings": stops} if stops else {})}


def settings(env: Dict[str, str]) -> Dict[str, str]:
    """The settings this process has: every TFB_ name but those that name a secret, an address or an identity."""
    return {n: env[n] for n in sorted(env) if n.startswith("TFB_") and not _SECRET.search(n)}


def files(root: Path) -> Dict[str, Optional[str]]:
    return {f: hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None for f in FILES}


def cells(record: Dict[str, Any]) -> List[List[str]]:
    text = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    parts = [text[i: i + CELL_MAX] for i in range(0, len(text), CELL_MAX)]
    return [["Plan publication", str(record["plan_date"]), str(len(parts)), hashlib.sha256(text.encode("utf-8")).hexdigest()]] + [["part %d" % n, p, "", ""]
                                                                                                                    for n, p in enumerate(parts, 1)]


def read(grid: Sequence[Sequence[Any]]) -> Optional[Dict[str, Any]]:
    """The record of the tab, or None when it is not there, not whole or not this format."""
    try:
        head = [str(c) for c in grid[0]]
        text = "".join(str(r[1]) for r in list(grid)[1: 1 + int(head[2])])
        if head[0] != "Plan publication" or hashlib.sha256(text.encode("utf-8")).hexdigest() != head[3]:
            return None
        record = json.loads(text)
        return record if record.get("format") == FORMAT and record.get("plan_date") == head[1] else None
    except (IndexError, KeyError, TypeError, ValueError, AttributeError):
        return None


def matches(record: Optional[Dict[str, Any]], ledger: Sequence[Sequence[Any]], day: str) -> str:
    """'' when the ledger's rows of `day` are those of the record and the record's day is one unbroken chain; else what is wrong. Whether a
    source was whole is another question: source_faults()."""
    if not record:
        return "the plan's publication record is missing or not whole"
    if record.get("plan_date") != day:
        return "the plan's publication record is of another day"
    if record.get("broken"):
        return str(record["broken"])
    rows, status, cut = day_rows(ledger, day), record.get("status") or {}, record.get("cut") or {}
    if not cut:
        return "the plan was cut without a record of its evidence" if rows else "the plan is not cut yet"
    if cut.get("state") not in ("cut", "empty"):
        return "the plan is not cut yet"
    first, head = cut.get("original") or {}, head_of(ledger)
    if not first.get("header") or head != first["header"] or len(set(head)) != COLUMNS:
        return "the ledger's columns are not those of the cut"
    if cut["state"] == "empty" and (rows or first.get("rows")):
        return "the record says that no name was listed and the ledger has rows"
    if cut["state"] == "cut" and not first.get("rows"):
        return "the record of the cut has no rows"
    if original(head, rows)["rows"] != first.get("rows"):
        return "the plan's rows are not as they were first cut"
    if status.get("rows") != len(rows) or status.get("rows_sha256") != digest(rows):
        return "the ledger's rows are not those of the publication record"
    if any((r["Cut At (Riyadh)"], r["Source Render"], r["Cut Quality"]) != (cut.get("cut_at"), cut.get("render"), cut.get("quality")) for r in originals(cut)):
        return "the ledger's rows are of another cut than the record's"
    now = {m["row"]: m["to"] for m in record.get("transitions") or []}
    if any(now.get(n, "") != r.get("Status") for n, r in enumerate(by_name(ledger, day))):
        return "a status of the ledger is not the one that the record's looks gave it"
    return ""


def source_faults(record: Dict[str, Any]) -> Dict[str, str]:
    """{source: '' when its evidence was whole at the cut, else why not}; a source that is switched off is not in it."""
    cut, out = record.get("cut") or {}, {}
    said = cut.get("sources") or {}
    whole = (said.get("primary") or {}).get("whole") is True
    out["primary"] = board_fault(said.get("primary"))
    if whole and cut.get("state") == "empty" and ((record.get("status") or {}).get("board") or {}).get("whole") is not True:
        out["primary"] = "the main page was not whole at the last look of a day without a name"
    late = "the last look of a day without a name made no cut: it says nothing of the lists" if cut.get("state") == "empty" and (record.get("status") or {}).get("made") is not True else ""
    out["primary"] = out["primary"] or late
    second = said.get("rebound_list") or {}
    if second.get("mode") != "off":
        out["rebound_list"] = late if second.get("whole") is True else "the rebound list was not whole at the cut: %s" % (second.get("why") or "not read")
    for source in out:                                                        # 1.1.0: a rule that needed the forecast record and did not have it whole
        out[source] = out[source] or record_fault(cut, source)
    return out


def record_fault(cut: Dict[str, Any], source: str) -> str:
    """1.1.0: '' when `source` did not need the Forecast_Record at this cut, or had it whole; else why its day is no decision. A cut that does
    not say is held as one that needed it."""
    rec = ((cut.get("evidence") or {}).get("forecast_record")) or {}
    need = (rec.get("required") or {}).get(source) if isinstance(rec.get("required"), dict) else None
    if need is False or (need is True and rec.get("whole") is True):
        return ""
    if need is None:
        return "the cut does not say what its forecast record was"
    return "the forecast record was not whole at the cut and a rule of the plan reads it: %s" % (rec.get("why") or "not said")


def record_age_fault(cut: Dict[str, Any], source: str) -> str:
    """P1-10 of 5b57d31b: '' when `source` did not need the forecast record, or the record stands at the ONE time that the cut keeps as its
    own - built not after it and not more than RECORD_MAX_H before it, the last of those hours included. The plan measures the record's
    age at that same instant; a look that began inside the limit and cut past it is past it, for the plan and for the receipt alike."""
    rec = ((cut.get("evidence") or {}).get("forecast_record")) or {}
    if not isinstance(rec.get("required"), dict) or rec["required"].get(source) is not True or rec.get("whole") is not True:
        return ""                                                             # not needed, or already no decision by record_fault()
    at, built = when_utc(cut.get("at")), when_utc(rec.get("built"))
    if at is None:
        return ""                                                             # a cut without its time is a fault of its own (the receipt's)
    if built is None:
        return "the cut does not say when its forecast record was built"
    if built > at or (at - built).total_seconds() / 3600.0 > RECORD_MAX_H:
        return "the forecast record was built after the cut's own time, or more than %g hours before it" % RECORD_MAX_H
    return ""


def producer_tab(name: str) -> str:
    return "_Run_" + name


ATTEMPT_TAB = "_Run_calendar_sync_begun"                                  # 1.1.2: private; one row: the calendar's last run that asked the provider


ATTEMPT_RANGE = "A1:D2"
_ATTEMPT_ID = re.compile(r"[0-9a-f]{32}")


def attempt_cells(at: _dt.datetime, run_id: Any = None, attempt: str = "") -> List[List[str]]:
    """1.1.2: the mark that a run of the calendar leaves before it asks the provider. attempt: the name that the run gives itself, new for every
    run (a workflow that is run again has the run id of the first); its record carries the same."""
    return [["Calendar run begun", stamp(at), str(run_id or ""), str(attempt or "")]]


def read_attempt(grid: Sequence[Sequence[Any]]) -> Optional[Dict[str, Any]]:
    """1.1.2 PURE: that mark - {"at", "run_id", "id"}; None when no run has left one. What is there and is no whole mark has no name ("id": None):
    something began, and what is not known."""
    cells = [str("" if c is None else c).strip() for r in list(grid)[:1] for c in list(r)[:4]] + ["", "", "", ""]
    if not any(str("" if c is None else c).strip() for r in grid for c in r):
        return None
    whole = cells[0] == "Calendar run begun" and when_utc(cells[1]) is not None
    return {"at": cells[1] if whole else None, "run_id": cells[2] or None, "id": cells[3] if whole and _ATTEMPT_ID.fullmatch(cells[3]) else None}


def page_sha(grid: Sequence[Sequence[Any]], name: str) -> str:
    """The digest of a producer's page as its readers take it (PAGES): the text of the cells, without what is blank at the ends."""
    m = re.fullmatch(r"A1:([A-Z])([0-9]*)", PAGES[name][1])                   # a range without a last row is read to the page's own last row
    rows = [[str("" if c is None else c).strip() for c in list(r)[: ord(m.group(1)) - 64]] for r in list(grid)[: int(m.group(2)) if m.group(2) else None]]
    for r in rows:
        while r and not r[-1]:
            r.pop()
    while rows and not rows[-1]:
        rows.pop()
    return digest(rows)


PROOF = "PRODUCER_PAGE_PROOF"                                             # the path of the file, set by the producer's step alone


def leave_proof(tab: str, rows: Sequence[Sequence[Any]], extra: Optional[Dict[str, Any]] = None) -> None:
    """What this process wrote to a producer's page, for the record after it. Never raises; without the path it does nothing. extra (1.1.0):
    what the run says of itself beside its page - the calendar's harvest - which its record keeps word for word."""
    path = os.environ.get(PROOF)
    if not path or tab not in {t for t, _r in PAGES.values()}:
        return
    try:
        Path(path).write_text(json.dumps({"tab": tab, "rows": [["" if c is None else c if isinstance(c, (int, float, str)) else str(c) for c in r] for r in rows],
                                          **({"extra": extra} if isinstance(extra, dict) else {})}), encoding="utf-8")
    except Exception:  # noqa: BLE001 - a proof that is missing is seen by its reader
        pass


def proved(name: str, page: Sequence[Sequence[Any]], path: Optional[str]) -> str:
    """'' when the page reads as this run wrote it, else why that is not known."""
    try:
        said = json.loads(Path(path or "").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "this run wrote no page"
    m = re.fullmatch(r"A1:([A-Z])([0-9]*)", PAGES[name][1])
    if said.get("tab") != PAGES[name][0] or not isinstance(said.get("rows"), list):
        return "this run wrote no page"
    n = int(m.group(2)) if m.group(2) else max(len(said["rows"]), len(list(page)))      # a range without a last row: every row that either of them has
    cut = lambda grid: [(list(r) + [""] * 26)[: ord(m.group(1)) - 64] for r in (list(grid) + [[]] * n)[:n]]  # noqa: E731
    other = sum(1 for a, b in zip(cut(said["rows"]), cut(page)) for x, y in zip(a, b) if not same_cell(x, str("" if y is None else y).strip()))
    return "%d cell(s) of the page are not as this run wrote them" % other if other else ""


def proof_extra(path: Optional[str]) -> Dict[str, Any]:
    """What the run said of itself in its proof (leave_proof's extra), or {}."""
    try:
        said = json.loads(Path(path or "").read_text(encoding="utf-8")).get("extra")
    except (OSError, ValueError, AttributeError):
        return {}
    return said if isinstance(said, dict) else {}


RECORD_MAX = 49000                                                        # a producer's record is ONE cell: a cell holds 50,000 characters


def producer_record(name: str, env: Dict[str, str], root: Path, now: _dt.datetime, page: Sequence[Sequence[Any]] = (), extra: Optional[Dict[str, Any]] = None) -> List[List[str]]:
    """What a producer ran with and the page it left, as cells: its record and the digest of it. extra: what the run said of itself.
    Ruling 4 on 91494745: the WHOLE record must fit its cell. When it does not, the calendar's copy of its page's dates is what goes
    (harvest "dates": None, "sources": [] - the next run then has nothing to restore a changed tab from, and says so); a record that
    is too long even without it raises."""
    def text(extra_: Optional[Dict[str, Any]]) -> str:
        return json.dumps({**(extra_ or {}),
                           "format": FORMAT, "producer": name, "at": stamp(now), "run_id": env.get("GITHUB_RUN_ID") or None, "commit": env.get("GITHUB_SHA") or None, "page_sha256": page_sha(page, name),
                           "settings": settings(env), "files": {f: hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None for f in PRODUCERS[name]}},
                          ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    said = text(extra)
    took = (extra or {}).get("harvest")
    if len(said) > RECORD_MAX and isinstance(took, dict) and took.get("dates") is not None:
        said = text(dict(extra or {}, harvest=dict(took, dates=None, sources=[])))      # (the names of the unread securities stay: they are the record's own)
    if len(said) > RECORD_MAX:
        raise ValueError("the record of %s is longer than its cell" % name)
    return [["Producer run", name, hashlib.sha256(said.encode("utf-8")).hexdigest()], [said, "", ""]]


def read_producer(grid: Sequence[Sequence[Any]], name: str) -> Optional[Dict[str, Any]]:
    """The record of a producer's last run, or None when it is not there or not whole."""
    try:
        said = str(grid[1][0])
        if [str(c) for c in grid[0][:3]] != ["Producer run", name, hashlib.sha256(said.encode("utf-8")).hexdigest()]:
            return None
        d = json.loads(said)
        return d if d["format"] == FORMAT and d["producer"] == name else None
    except (IndexError, KeyError, TypeError, ValueError):
        return None


def stamp(now: _dt.datetime) -> str:
    return now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def main(argv: Optional[Sequence[str]] = None, *, book: Any = None, now: Optional[_dt.datetime] = None, env: Optional[Dict[str, str]] = None) -> int:
    """Leaves a producer's settings and code after its run. Never fails the producer's step: a record that is missing is seen by its reader."""
    ap = argparse.ArgumentParser(description="What a producer of the plan's evidence ran with")
    ap.add_argument("--producer", required=True, choices=sorted(PRODUCERS))
    a, env = ap.parse_args(list(argv) if argv is not None else None), dict(os.environ) if env is None else env
    if (env.get("TFB_PLAN_PUBLICATION") or "off").strip().lower() != "on":
        print("[plan-publication] off: nothing written", flush=True)
        return 0
    try:
        from scripts import sheets_quota  # noqa: PLC0415
        from scripts.daily_plan import _read, write_grid  # noqa: PLC0415
        from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
        out = lambda m: print("[plan-publication] %s" % m, flush=True)  # noqa: E731
        book = book if book is not None else sheets_quota.call(_open_book, time.sleep, out, "opening the workbook")
        page = sheets_quota.call(lambda: _read(book, *PAGES[a.producer]), time.sleep, out, "reading the page back")
        there = read_producer(_read(book, producer_tab(a.producer), "A1:C2") or [], a.producer)
        same = there is not None and there.get("page_sha256") == page_sha(page, a.producer)
        why = proved(a.producer, page, env.get(PROOF))
        if a.producer == "calendar_sync" and not why:
            # 1.1.2 (P1-3 of 0ee57970): a run that wrote the page anew, word for word, is still another run - it asked, and its record says
            # so. And a run whose record comes after a newer one has begun is not the last: it leaves none, the newer run's word is awaited.
            # (Without any mark on the workbook the record is written, and its reader refuses it: attempt_fault.)
            mine, begun = proof_extra(env.get(PROOF)).get("attempt"), sheets_quota.call(lambda: read_attempt(_read(book, ATTEMPT_TAB, ATTEMPT_RANGE) or []), time.sleep, out, "reading the mark of the last run")
            if begun is not None and (not mine or begun.get("id") != mine):
                out("no record: another run of the calendar has begun since this one asked, or this one gave itself no name")
                return 0
            same = same and there.get("attempt") == mine
        if same:
            out("the page is as it was: the record of the run that made it stays")
            return 0
        if why:
            out("no record: %s" % why)
            return 0
        cells_ = producer_record(a.producer, env, Path(__file__).resolve().parents[1], now or _dt.datetime.now(_dt.timezone.utc), page, proof_extra(env.get(PROOF)))
        sheets_quota.call(lambda: write_grid(book, producer_tab(a.producer), cells_, 3, 5), time.sleep, out, "writing the record of %s" % a.producer)
        out("the run of %s is on record" % a.producer)
        took = (read_producer(cells_, a.producer) or {}).get("harvest")
        if isinstance(took, dict) and "dates" in took and took["dates"] is None:      # ruling 4 on 91494745: said, not silent
            out("WARNING: this record keeps NO copy of the page's earnings days (it would not fit its cell): the next run cannot restore a changed tab from it")
            print("::warning::Calendar record: no copy of the page's earnings days was kept; recovery of a changed tab is unavailable for the next run", flush=True)
    except Exception as e:  # noqa: BLE001
        print("[plan-publication] the run of %s was not recorded: %s" % (a.producer, type(e).__name__), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
