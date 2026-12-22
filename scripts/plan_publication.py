#!/usr/bin/env python3
"""What one publication of the Daily Plan was made of: one record beside the page and the ledger. PURE but for the caller's cells.

v1.0.0 (2026-12-23) - WHY: ChatGPT's review of the decision receipt (8e886418, P1-5 and P1-7). The page's headline and the rows
of the ledger are two writes: a page that was looked at a minute ago said nothing about the cut of the rows beside it, a cut
that listed no name left no trace at all, and the settings, the code and the inputs of a cut were kept nowhere.
WHAT: scripts/daily_plan.py writes this record last, to the tab _Plan_Publication, on every run that writes. "cut" is made once,
when the day is cut, and carried unchanged by the later runs of the day; "status" is of the run that wrote. rows_sha256 is over
the day's ledger rows as the workbook gives them back, so whoever reads the ledger can hold the record to it (matches()).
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
    """'' when the ledger's rows of `day` are those of the record; else what is wrong."""
    if not record:
        return "the plan's publication record is missing or not whole"
    if record.get("plan_date") != day:
        return "the plan's publication record is of another day"
    rows, status = day_rows(ledger, day), record.get("status") or {}
    if status.get("rows") != len(rows) or status.get("rows_sha256") != digest(rows):
        return "the ledger's rows are not those of the publication record"
    cut = record.get("cut") or {}
    if not cut:
        return "the plan was cut without a record of its evidence"
    if cut.get("state") == "cut" and (not rows or any((r[1], r[2], r[3]) != (cut.get("cut_at"), cut.get("render"), cut.get("quality")) for r in rows)):
        return "the ledger's rows are of another cut than the record's"
    if cut.get("state") == "empty" and rows:
        return "the record says that no name was listed and the ledger has rows"
    return "" if cut.get("state") in ("cut", "empty") else "the plan is not cut yet"


def stamp(now: _dt.datetime) -> str:
    return now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
