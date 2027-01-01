#!/usr/bin/env python3
"""
scripts/plan_ledger_shape.py
================================================================================
TFB - THE FORM OF THE PLAN'S LEDGER: ITS 29 COLUMNS AND WHAT A ROW MAY HOLD v1.0.0
================================================================================
VERSION 1.0.0 (2027-01-01)

PURE: no file, no network, no clock, no import of another script. The backup
verifier (scripts/plan_ledger_backup_verify.py) and the archive writer
(scripts/plan_ledger_archive.py) judge a ledger row by these rules and by no
others, so the two cannot drift apart - and neither imports the other.

WHY
    The plan table's own parser (scripts/paper_book.parse_ledger) is right for
    reproducing the plan table, and it is forgiving: it reads "12.75x" as 12.75
    and 1.9 as rank 1, fills a missing currency from the symbol, and drops a row
    of a kind it does not know. A check of evidence must not forgive. Here a
    cell is what the Daily Plan writes, exactly, or the row is a fault.

WHAT A ROW MAY HOLD (scripts/daily_plan.ledger_rows writes it; the December
record of the plan table and of the decision receipts shows it)
    Plan Date            YYYY-MM-DD, a day of the calendar
    Cut At (Riyadh)      YYYY-MM-DD HH:MM, on the plan date
    Source Render        empty, or YYYY-MM-DD HH:MM
    Cut Quality          VERIFIED or UNVERIFIED
    Kind                 PICK, PIPELINE or DIAGNOSTIC
    Rank                 a whole number from 1
    Symbol               capitals, digits and . - = ^ (the plan table's pattern)
    Ccy                  empty, or three capital letters (the main page's cell;
                         the plan writes it as the page gives it)
    Qty                  empty, or a whole number from 1
    every other number   empty, or a number written plainly: 12, 12.75, -3.5
    every text column    empty or text
    Status At (Riyadh)   empty, or YYYY-MM-DD HH:MM
    a PICK               has its entry, its zone, its stop, its quantity, its
                         amount and its risk, and waits for nothing
    a PIPELINE row       has no zone, no stop, no quantity, no amount, no
                         target and no risk; its entry is the page's price,
                         above zero, or empty
    a DIAGNOSTIC row     has its entry; no quantity, no amount and no risk; it
                         waits for nothing; and its labels begin with the
                         technical-day label
    A cell is text, a number or nothing: a date cell, a truth value or anything
    else is a fault, and so is a cell that reads as a spreadsheet error (#N/A,
    #REF!, ...). The Daily Plan rewrites the whole tab from the values as
    shown, so a number is usually a text cell holding its shown form; a number
    cell is taken too, by the same rule.
    The rows stand in the order the plan writes them: a new day's rows under
    the rows of the days before, so a plan date never stands under a later one.
    A day is cut once: all its rows hold one cut time, one source render and
    one cut quality, and no two rows hold the same plan date, kind and symbol.
    These rules are a floor, not the whole of what the plan writes: they are
    the ones that held in every version of the Daily Plan since November 2026
    (its ledger writer was read as of 30 November and of 8, 16 and 24 December).

WHO MAY READ WHAT
    PROTECTED names the seven columns that ordinary research does not read: the
    labels and what a name waits for (gate reasons, the labels of the paper
    arms) and the five a later run writes. RESEARCH_COLUMNS is the other 22.
================================================================================
"""
from __future__ import annotations

import datetime as _dt
import math
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"
LEDGER_TAB = "_Daily_Plan"
# The ledger's 29 headings, in order. tests/test_plan_ledger_shape.py holds them equal to the Daily Plan's own list
# (scripts/daily_plan.LEDGER_HEADERS), so a new column there fails a test here before it can pass unseen.
LEDGER_HEADINGS: Tuple[str, ...] = (
    "Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name", "Market",
    "Sector", "Ccy", "Entry", "Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1", "TP2", "Risk SAR", "Score",
    "ROI 12M %", "Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled")
WIDTH = len(LEDGER_HEADINGS)
COL: Dict[str, int] = {n: i for i, n in enumerate(LEDGER_HEADINGS)}
MUTABLE: Tuple[str, ...] = ("Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled")     # what a later run may write
CUT_COLUMNS: Tuple[str, ...] = tuple(h for h in LEDGER_HEADINGS if h not in MUTABLE)                    # the 24 a cut writes and no later run changes
PROTECTED: Tuple[str, ...] = ("Labels", "Waiting For") + MUTABLE                                        # the 7 that ordinary research does not read
RESEARCH_COLUMNS: Tuple[str, ...] = tuple(h for h in LEDGER_HEADINGS if h not in PROTECTED)             # the other 22
INTEGER_COLUMNS: Tuple[str, ...] = ("Rank", "Qty")
NUMBER_COLUMNS: Tuple[str, ...] = ("Entry", "Zone Low", "Zone High", "Alloc SAR", "Stop", "TP1", "TP2", "Risk SAR", "Score", "ROI 12M %", "Last Price")
TEXT_COLUMNS: Tuple[str, ...] = tuple(h for h in LEDGER_HEADINGS if h not in INTEGER_COLUMNS + NUMBER_COLUMNS)
PLAN_KINDS: Tuple[str, ...] = ("PICK", "PIPELINE")              # the rows the plan table takes
DIAGNOSTIC = "DIAGNOSTIC"                                        # a name a list would have picked on a day when its evidence was not whole
KINDS: Tuple[str, ...] = PLAN_KINDS + (DIAGNOSTIC,)
CUT_QUALITIES: Tuple[str, ...] = ("VERIFIED", "UNVERIFIED")
TECHNICAL = "TECHNICAL DAY"                                      # how the labels of a row of a technical list begin
SYMBOL = re.compile(r"[A-Z0-9][A-Z0-9.\-=^]{0,19}")             # the plan table's pattern, on the cell as written
CCY = re.compile(r"[A-Z]{3}")
ERRORS: Tuple[str, ...] = ("#N/A", "#REF!", "#DIV/0!", "#VALUE!", "#NAME?", "#NUM!", "#NULL!", "#ERROR!")   # how a spreadsheet writes a cell it could not compute
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_CLOCK = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}")
_WHOLE = re.compile(r"0|[1-9][0-9]{0,14}")                                   # as the workbook shows a number: no sign, no leading zero
_PLAIN = re.compile(r"-?(?:0|[1-9][0-9]{0,14})(?:\.[0-9]{1,15})?")


def blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and v == "")


def is_day(v: Any) -> bool:
    """Exactly YYYY-MM-DD, and a day of the calendar."""
    if not (isinstance(v, str) and _DAY.fullmatch(v)):
        return False
    try:
        _dt.date.fromisoformat(v)
        return True
    except ValueError:
        return False


def is_clock(v: Any) -> bool:
    """Exactly YYYY-MM-DD HH:MM, and a minute of the calendar."""
    if not (isinstance(v, str) and _CLOCK.fullmatch(v)):
        return False
    try:
        _dt.datetime.strptime(v, "%Y-%m-%d %H:%M")
        return True
    except ValueError:
        return False


def integer_of(v: Any) -> Optional[int]:
    """The whole number a cell holds, exactly - or None. 40 and "40" are 40; 40.0000003, "40.0", "1.9", "040" and "40 " are not."""
    if isinstance(v, bool):
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v) if v.is_integer() and abs(v) < 1e15 else None
    if isinstance(v, str) and _WHOLE.fullmatch(v):
        return int(v)
    return None


def number_of(v: Any) -> Optional[float]:
    """The number a cell holds when it is written plainly - or None. 12.75 and "12.75" are 12.75; "12.75x", "1,275", "1e3", "012.75"
    and " 12" are not."""
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if math.isfinite(v) else None
    if isinstance(v, str) and _PLAIN.fullmatch(v):
        return float(v)
    return None


def head_faults(head: Sequence[Any]) -> List[str]:
    """PURE: are these the ledger's 29 headings, exactly and in order?"""
    return [] if tuple(head) == LEDGER_HEADINGS else ["the tab has %d heading(s) and they are not the ledger's %d" % (len(head), WIDTH)]


def row_faults(cells: Sequence[Any]) -> List[str]:
    """PURE: the columns of one row that do not hold what a ledger row may hold, in the ledger's order ([] = the row is in form).
    It names columns, never a cell's value."""
    if len(cells) != WIDTH:
        return ["its width"]
    bad = set()

    def at(name: str) -> Any:
        return cells[COL[name]]
    for name in LEDGER_HEADINGS:
        v = at(name)
        if not (v is None or (isinstance(v, (str, int, float)) and not isinstance(v, bool))) or (isinstance(v, str) and v in ERRORS):
            bad.add(name)                                           # a date cell, a truth value, an error: anything but text, a number or nothing
    if not is_day(at("Plan Date")):
        bad.add("Plan Date")
    if not (is_clock(at("Cut At (Riyadh)")) and at("Cut At (Riyadh)")[:10] == at("Plan Date")):
        bad.add("Cut At (Riyadh)")
    for name in ("Source Render", "Status At (Riyadh)"):
        if not (blank(at(name)) or is_clock(at(name))):
            bad.add(name)
    if at("Cut Quality") not in CUT_QUALITIES:
        bad.add("Cut Quality")
    kind = at("Kind")
    if kind not in KINDS:
        bad.add("Kind")
    if (integer_of(at("Rank")) or 0) < 1:
        bad.add("Rank")
    if not (isinstance(at("Symbol"), str) and SYMBOL.fullmatch(at("Symbol"))):
        bad.add("Symbol")
    if not (blank(at("Ccy")) or (isinstance(at("Ccy"), str) and CCY.fullmatch(at("Ccy")))):
        bad.add("Ccy")
    for name in TEXT_COLUMNS:
        if not (at(name) is None or isinstance(at(name), str)):
            bad.add(name)
    if (number_of(at("Entry")) or 0.0) <= 0 and not (kind == "PIPELINE" and blank(at("Entry"))):
        bad.add("Entry")
    for name in NUMBER_COLUMNS:
        if not blank(at(name)) and number_of(at(name)) is None:
            bad.add(name)
    if not blank(at("Qty")) and (integer_of(at("Qty")) or 0) < 1:
        bad.add("Qty")
    if kind == "PICK":
        bad.update(name for name in ("Zone Low", "Zone High", "Stop") if (number_of(at(name)) or 0.0) <= 0)
        bad.update(name for name in ("Qty", "Alloc SAR", "Risk SAR") if blank(at(name)))
        bad.update(name for name in ("Waiting For",) if not blank(at(name)))
    elif kind == "PIPELINE":
        bad.update(name for name in ("Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1", "TP2", "Risk SAR") if not blank(at(name)))
    elif kind == DIAGNOSTIC:
        bad.update(name for name in ("Qty", "Alloc SAR", "Risk SAR", "Waiting For") if not blank(at(name)))
        if not (isinstance(at("Labels"), str) and at("Labels").startswith(TECHNICAL)):
            bad.add("Labels")
    return [name for name in LEDGER_HEADINGS if name in bad]


def order_faults(rows: Sequence[Sequence[Any]]) -> List[str]:
    """PURE: the plan writes a new day's rows under the rows of the days before. How many rows stand under a later plan date?"""
    back, latest = 0, ""
    for r in rows:
        day = r[COL["Plan Date"]] if len(r) == WIDTH else None
        if not is_day(day):
            continue                                                # a row without its plan date is a fault of its form, counted there
        back += day < latest
        latest = max(latest, day)
    return ["%d row(s) stand under a later plan date" % back] if back else []


def grid_faults(rows: Sequence[Sequence[Any]]) -> List[str]:
    """PURE: what must hold between rows. A day is cut once - one cut time, one source render and one cut quality on all its rows -
    and no two rows hold the same plan date, kind and symbol. It names counts only."""
    keys: Dict[Tuple[Any, Any, Any], int] = {}
    cuts: Dict[str, set] = {}
    for r in rows:
        day = r[COL["Plan Date"]] if len(r) == WIDTH else None
        if not is_day(day):
            continue                                                # counted as a fault of its form
        key = (day, r[COL["Kind"]], r[COL["Symbol"]])
        keys[key] = keys.get(key, 0) + 1
        cuts.setdefault(day, set()).add(tuple("" if blank(r[COL[name]]) else r[COL[name]] for name in ("Cut At (Riyadh)", "Source Render", "Cut Quality")))
    twice = sum(n - 1 for n in keys.values() if n > 1)
    split = sum(1 for cut in cuts.values() if len(cut) > 1)
    return (["%d row(s) repeat the plan date, the kind and the symbol of another row" % twice] if twice else []) + \
        (["%d plan date(s) hold more than one cut time, source render or cut quality" % split] if split else [])


def form_faults(rows: Sequence[Sequence[Any]]) -> Tuple[List[str], Dict[str, int]]:
    """PURE: (faults, {column: rows at fault in it}) over all rows. One fault line, naming columns and counts only."""
    by_column: Dict[str, int] = {}
    out_of_form = 0
    for r in rows:
        found = row_faults(r)
        out_of_form += bool(found)
        for name in found:
            by_column[name] = by_column.get(name, 0) + 1
    if not out_of_form:
        return [], {}
    order = list(LEDGER_HEADINGS) + ["its width"]
    said = ", ".join("%s %d" % (n, by_column[n]) for n in order if n in by_column)
    return ["%d row(s) do not hold what a ledger row may hold: %s" % (out_of_form, said)], by_column
