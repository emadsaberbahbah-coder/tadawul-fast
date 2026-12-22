#!/usr/bin/env python3
"""What one publication of the Daily Plan was made of: one record beside the page and the ledger. PURE but for the caller's cells.

v1.0.0 (2026-12-23) - WHY: ChatGPT's review of the decision receipt (8e886418, P1-5 and P1-7). The page's headline and the rows
of the ledger are two writes: a page that was looked at a minute ago said nothing about the cut of the rows beside it, a cut
that listed no name left no trace at all, and the settings, the code and the inputs of a cut were kept nowhere.
WHAT: scripts/daily_plan.py writes this record last, to the tab _Plan_Publication, on every run that writes. "cut" is made once,
when the day is cut, and carried unchanged by the later runs of the day; "status" is of the run that wrote. The cut holds
  original  the plan's rows as they were first decided, with their header and in their order. Only the columns of MUTABLE may
            differ in the ledger afterwards (ChatGPT's review of 3809db5c, P1-1: a later write changed 21 shares to 999)
  board     what the main page's table was: its title once, its header, and as many names as its title counts. A table that
            is damaged is no page without a name (P1-2)
  sizing    the prices, their times, the events' days and the cash that the cut was sized on, before the live prices are laid
            over them (P1-4); "status" has its own
rows_sha256 is over the day's ledger rows as the workbook gives them back, so whoever reads the ledger can hold the record to
it (matches()).
The tab is private like the ledger. No page, plan or status reads the record. Rollback: git revert.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

__version__ = "1.0.0"
TAB = "_Plan_Publication"
FORMAT = "1"
COLUMNS = 28                                                              # the plan's columns; "Filled" is a later note for people
MUTABLE = ("Status", "Status Reason", "Last Price", "Status At (Riyadh)")       # what a later run of the day may write
FILES = ("scripts/daily_plan.py", "scripts/exit_plan.py", "scripts/market_regime.py", "scripts/rebound_watch.py", "scripts/ibkr_capture.py",
         "scripts/us_sessions.py", "scripts/plan_publication.py", ".github/workflows/daily_plan.yml")
CELL_MAX = 45000                                                          # a cell holds 50,000 characters: a longer record is cut in parts
_SECRET = re.compile(r"KEY|TOKEN|SECRET|CREDENTIAL|PASSWORD|_ID$|MAIL")


def day_rows(grid: Sequence[Sequence[Any]], day: str) -> List[List[str]]:
    """The rows of one plan day as text, in their order, without the note column."""
    return [[str("" if c is None else c).strip() for c in (list(r) + [""] * COLUMNS)[:COLUMNS]] for r in list(grid)[1:]
            if r and str(r[0]).strip()[:10] == day]


def digest(rows: Sequence[Sequence[str]]) -> str:
    return hashlib.sha256(json.dumps([list(r) for r in rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def plain(v: Any) -> str:
    """A cell so that a value and what the workbook gives back for it are one text: 20, 20.0 and '20' are '20'."""
    t = str("" if v is None else v).strip()
    if re.fullmatch(r"[+-]?(?:\d+(?:,\d{3})*|\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?", t) and any(c.isdigit() for c in t):
        return "%.10g" % float(t.replace(",", ""))
    return t


def original(header: Sequence[Any], rows: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """The rows of a cut as they were decided. The columns of MUTABLE are left blank: they are not of the decision."""
    head = [str(h).strip() for h in list(header)[:COLUMNS]]
    return {"header": head, "rows": [["" if h in MUTABLE else plain(c) for h, c in zip(head, (list(r) + [""] * COLUMNS)[:COLUMNS])] for r in rows]}


def originals(cut: Dict[str, Any]) -> List[Dict[str, str]]:
    """The original rows by their column's name."""
    o = cut.get("original") or {}
    return [dict(zip(o.get("header") or [], r)) for r in o.get("rows") or []]


def board_state(board: Sequence[Sequence[Any]], title: str, read: Sequence[str]) -> Dict[str, Any]:
    """What the page's table was: {"titles", "declared", "header", "read", "whole"}. Whole: one title that counts its names, the
    header under it, and that many names read, none of them twice."""
    rows = [[str("" if c is None else c).strip() for c in r] for r in board]
    at = [n for n, r in enumerate(rows) if any(c.startswith(title) for c in r)]
    m = re.search(r"\((\d+)\)\s*$", next((c for c in rows[at[0]] if c.startswith(title)), "")) if at else None
    header = bool(at) and any("Symbol" in r and "Rank" in r for r in rows[at[0] + 1: at[0] + 4])
    declared = int(m.group(1)) if m else None
    return {"titles": len(at), "declared": declared, "header": header, "read": len(read),
            "whole": len(at) == 1 and header and declared is not None and declared == len(read) == len(set(read))}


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


def of_day(grid: Sequence[Sequence[Any]], day: str) -> Optional[Dict[str, Any]]:
    """The cut that the tab holds for `day`; None when it holds none; {"state": "not read"} when its record of that day is torn."""
    record = read(grid)
    if record:
        return record.get("cut") if record["plan_date"] == day else None
    head = [str(c) for c in grid[0]] if grid else []
    return {"state": "not read"} if len(head) > 1 and head[1] == day else None


def matches(record: Optional[Dict[str, Any]], ledger: Sequence[Sequence[Any]], day: str) -> str:
    """'' when the ledger's rows of `day` are those of the record; else what is wrong."""
    if not record:
        return "the plan's publication record is missing or not whole"
    if record.get("plan_date") != day:
        return "the plan's publication record is of another day"
    rows, status = day_rows(ledger, day), record.get("status") or {}
    cut = record.get("cut") or {}
    if not cut:
        return "the plan was cut without a record of its evidence" if rows else "the plan is not cut yet"
    if cut.get("state") not in ("cut", "empty"):
        return "the plan is not cut yet"
    if cut.get("cut_before"):
        return "the day was cut more than once"
    if (cut.get("board") or {}).get("whole") is not True:
        return "the main page's table was not whole at the cut"
    first = cut.get("original") or {}
    head = [str("" if c is None else c).strip() for c in (list(ledger[0]) if ledger else [])[:COLUMNS]]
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
    if any((r["Cut At (Riyadh)"], r["Source Render"], r["Cut Quality"]) != (plain(cut.get("cut_at")), plain(cut.get("render")), plain(cut.get("quality"))) for r in originals(cut)):
        return "the ledger's rows are of another cut than the record's"
    return ""


def stamp(now: _dt.datetime) -> str:
    return now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
