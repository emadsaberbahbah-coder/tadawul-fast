#!/usr/bin/env python3
"""
scripts/plan_ledger_archive.py
================================================================================
TFB - THE PLAN'S LEDGER, WHOLE, IN A TABLE OF ITS OWN                    v1.0.0
================================================================================
VERSION 1.0.0 (2027-01-01) - THE WRITER IS OFF AND NO WORKFLOW CALLS IT

WHY
    The Daily Plan's ledger lives on a hidden workbook tab that keeps 30 days.
    The private plan table takes 16 of its 29 columns; the 13 others leave the
    workbook with the day that drops out of the 30. The generic page archive
    is not the place for the tab: it names a table after a tab with the leading
    underscore dropped, so the ledger would take the table name of the visible
    Daily_Plan page; it stores a tab as a page, with no check of its headings
    or its rows; and the list it reads also drives the coherent snapshot and
    the completion records of other jobs. So the ledger gets a table of its
    own, written by a script of its own, whose failure fails nothing else.

WHAT
    One read of the hidden ledger tab (the read-only scope of the archive's own
    session). It is taken only when it is whole:
      - exactly the ledger's 29 headings (this script's own list, held equal
        to the Daily Plan's by a test; it imports nothing from the backup
        verifier, so neither script can break the other);
      - no row after an empty row, no value beyond the 29 columns, and every
        row with its plan date, its cut time, its kind and its symbol.
    A snapshot is every row with its 29 cells as text, its sheet row, the cut
    and status stamps as the plan wrote them, the capture time, a digest of the
    row as written and a digest of the whole snapshot.

THE LABELS ARE KEPT APART
    The Labels cell carries the labels of the registered trial and of the other
    paper arm, and every gate's reason. In the table it is not among the cells:
    cell 23 of `cells` is always empty, and the cell as written is in the column
    sealed_labels. A reader who selects the cells reads no label; whoever reads
    sealed_labels does so by name. The row's digest is of the row as written,
    labels included, and the read-back rebuilds it from both columns. This is a
    separation by column, not an access control. The log never prints a label:
    it holds counts and digests only.

THE WRITER IS OFF
    WITHOUT --write, or with TFB_PLAN_LEDGER_ARCHIVE other than "on" (the
    default is off): the read, the checks, the counts and the digest - nothing
    is created or loaded.
    WITH both: the table is created when missing, the snapshot is appended by
    one load job, and it is read back from the table: the row count, every
    row's digest recomputed from its stored cells, and the snapshot's digest
    must be the snapshot's own, or the run fails. The same snapshot is never
    loaded twice. A load that fails or gives no answer is not tried again.

SAFETY
    Table plan_ledger_snapshots is read by no producer, no plan and no page. It
    is not in the page archive's list. This version adds no workflow, no
    schedule and no dispatch, and no workflow names the switch: turning the
    writer on is a separate reviewed change. Exit 0 = done or previewed; 1 = the
    ledger was not whole, the load failed or the read-back differed; 2 = it
    could not be read.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT,
    TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION (default US),
    TFB_PLAN_LEDGER_ARCHIVE (on | off, default off), GITHUB_RUN_ID.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

__version__ = "1.0.0"
SCRIPT = "plan_ledger_archive"
LEDGER_TAB = "_Daily_Plan"
# The ledger's 29 headings, in order. tests/test_plan_ledger_archive.py holds them equal to the Daily Plan's own list
# (scripts/daily_plan.LEDGER_HEADERS), so a new column there fails a test here before a snapshot can be taken without it.
LEDGER_HEADINGS: Tuple[str, ...] = (
    "Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name", "Market",
    "Sector", "Ccy", "Entry", "Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1", "TP2", "Risk SAR", "Score",
    "ROI 12M %", "Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled")
TABLE = "plan_ledger_snapshots"
SWITCH = "TFB_PLAN_LEDGER_ARCHIVE"
WIDTH = len(LEDGER_HEADINGS)
COL = {n: i for i, n in enumerate(LEDGER_HEADINGS)}
LABELS = COL["Labels"]
SEP = "\x1f"                                                    # joins a row's cells for its digest; no cell may hold it
SCHEMA: List[Dict[str, str]] = [
    {"name": "snapshot_date", "type": "DATE", "mode": "REQUIRED", "description": "UTC calendar date of the capture (one partition per day)"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "when the ledger tab had been read"},
    {"name": "capture_id", "type": "STRING", "mode": "REQUIRED", "description": "pl-<UTC time>-<first 8 of the snapshot digest>"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id of the capture"},
    {"name": "row_num", "type": "INTEGER", "mode": "REQUIRED", "description": "1-based sheet row"},
    {"name": "plan_date", "type": "DATE", "mode": "REQUIRED", "description": "the row's plan date"},
    {"name": "cut_at", "type": "STRING", "mode": "REQUIRED", "description": "the cut time as the plan wrote it (Riyadh)"},
    {"name": "status_at", "type": "STRING", "mode": "NULLABLE", "description": "the status time as the plan wrote it (Riyadh)"},
    {"name": "kind", "type": "STRING", "mode": "REQUIRED", "description": "the row's kind"},
    {"name": "cells", "type": "STRING", "mode": "REPEATED", "description": "the 29 cells of the row as text, in the ledger's order; cell 23 (Labels) is always empty here"},
    {"name": "sealed_labels", "type": "STRING", "mode": "NULLABLE", "description": "SEALED: the Labels cell as written (trial and paper-arm labels, gate reasons). Read it by name only, at a registered reading"},
    {"name": "row_sha256", "type": "STRING", "mode": "REQUIRED", "description": "SHA-256 of the row as written: its 29 cells, labels included, joined by U+001F"},
    {"name": "snapshot_sha256", "type": "STRING", "mode": "REQUIRED", "description": "SHA-256 over the row digests of the snapshot, in sheet order, joined by a line feed"},
    {"name": "rows_in_snapshot", "type": "INTEGER", "mode": "REQUIRED", "description": "how many rows the snapshot holds"},
]


def _out(msg: str) -> None:
    print("[%s v%s] %s" % (SCRIPT, __version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def switch_on() -> bool:
    return _env(SWITCH, "off").lower() == "on"


def _is_day(v: Any) -> bool:
    try:
        _dt.date.fromisoformat(str(v))
        return len(str(v)) == 10
    except ValueError:
        return False


def cell_text(v: Any) -> str:
    """A cell as text: what the sheet held, a whole number without a trailing .0."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, float) and v == int(v) and abs(v) < 1e15:
        return str(int(v))
    return str(v)


def row_digest(cells: Sequence[str]) -> str:
    """The digest of a row as written. BigQuery computes the same from the stored cells: TO_HEX(SHA256(ARRAY_TO_STRING(cells, '\\x1f')))."""
    return sha(SEP.join(cells).encode("utf-8"))


def check_grid(values: Sequence[Sequence[Any]]) -> Tuple[List[Tuple[int, List[str]]], List[str]]:
    """PURE: ([(sheet row, 29 cells as text)], faults). A fault names counts only."""
    grid = [list(r) for r in values]
    head = [cell_text(c).strip() for c in (grid[0] if grid else [])]
    while head and not head[-1]:
        head.pop()
    if tuple(head) != LEDGER_HEADINGS:
        return [], ["the tab has %d heading(s) and they are not the ledger's %d" % (len(head), WIDTH)]
    faults: List[str] = []
    rows: List[Tuple[int, List[str]]] = []
    gap = wide = 0
    seen_empty = False
    for n, r in enumerate(grid[1:], start=2):
        cells = [cell_text(c) for c in r]
        if any(c.strip() for c in cells[WIDTH:]):
            wide += 1
        cells = (cells + [""] * WIDTH)[:WIDTH]
        if not any(c.strip() for c in cells):
            seen_empty = True
            continue
        if seen_empty:
            gap += 1
        rows.append((n, cells))
    if gap:
        faults.append("%d row(s) stand after an empty row" % gap)
    if wide:
        faults.append("%d row(s) hold a value beyond the %d columns" % (wide, WIDTH))
    unwhole = sum(1 for _n, c in rows if not (_is_day(c[COL["Plan Date"]].strip()[:10]) and c[COL["Cut At (Riyadh)"]].strip()
                                              and c[COL["Kind"]].strip() and c[COL["Symbol"]].strip()))
    if unwhole:
        faults.append("%d row(s) lack a plan date, a cut time, a kind or a symbol" % unwhole)
    marked = sum(1 for _n, c in rows if any(SEP in x for x in c))
    if marked:
        faults.append("%d row(s) hold the character that joins a row's cells for its digest" % marked)
    if not rows:
        faults.append("the ledger holds no row")
    return rows, faults


def build_snapshot(rows: Sequence[Tuple[int, List[str]]], captured_at: _dt.datetime, run_id: str) -> Tuple[List[Dict[str, Any]], str, str]:
    """PURE: (records, snapshot digest, capture id). The digests are of the rows as written; the records keep the labels apart."""
    digests = [row_digest(c) for _n, c in rows]
    snapshot = sha("\n".join(digests).encode("utf-8"))
    stamp = captured_at.astimezone(_dt.timezone.utc)
    capture_id = "pl-%s-%s" % (stamp.strftime("%Y%m%dT%H%M%SZ"), snapshot[:8])
    records = [{
        "snapshot_date": stamp.strftime("%Y-%m-%d"), "captured_at": stamp.strftime("%Y-%m-%dT%H:%M:%SZ"), "capture_id": capture_id,
        "run_id": run_id or None, "row_num": n, "plan_date": c[COL["Plan Date"]].strip()[:10], "cut_at": c[COL["Cut At (Riyadh)"]].strip(),
        "status_at": c[COL["Status At (Riyadh)"]].strip() or None, "kind": c[COL["Kind"]].strip(),
        "cells": c[:LABELS] + [""] + c[LABELS + 1:], "sealed_labels": c[LABELS] if c[LABELS] != "" else None,
        "row_sha256": d, "snapshot_sha256": snapshot, "rows_in_snapshot": len(rows)} for (n, c), d in zip(rows, digests)]
    return records, snapshot, capture_id


def ndjson(records: Sequence[Dict[str, Any]]) -> bytes:
    return "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in records).encode("utf-8")


def sql_already(ds: str, snapshot: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{64}", snapshot):
        raise ValueError("not a digest")
    return "SELECT COUNT(*) AS n FROM `%s.%s` WHERE snapshot_sha256 = '%s'" % (ds, TABLE, snapshot)


def sql_read_back(ds: str, capture_id: str) -> str:
    """What the table holds of one capture: its rows, how many do not rebuild to their own digest, and the snapshot's digest."""
    m = re.fullmatch(r"pl-([0-9]{4})([0-9]{2})([0-9]{2})T[0-9]{6}Z-[0-9a-f]{8}", capture_id)
    if not m:
        raise ValueError("not a capture id")
    written = ("ARRAY_TO_STRING(ARRAY(SELECT IF(o = %d, IFNULL(sealed_labels, ''), c) FROM UNNEST(cells) AS c WITH OFFSET o ORDER BY o), '\\x1f')" % LABELS)
    return ("SELECT COUNT(*) AS n, COUNTIF(ARRAY_LENGTH(cells) != %d) AS odd, COUNTIF(cells[SAFE_OFFSET(%d)] != '') AS unsealed, "
            "COUNTIF(row_sha256 != TO_HEX(SHA256(%s))) AS bad, "
            "TO_HEX(SHA256(STRING_AGG(row_sha256, '\\n' ORDER BY row_num))) AS d, COUNT(DISTINCT snapshot_sha256) AS k "
            "FROM `%s.%s` WHERE snapshot_date = '%s-%s-%s' AND capture_id = '%s'"
            % (WIDTH, LABELS, written, ds, TABLE, m.group(1), m.group(2), m.group(3), capture_id))


def ensure_table(session: Any, project: str, dataset: str, api: str) -> bool:
    """True when the table was created now, False when it was there."""
    base = "%s/projects/%s/datasets/%s/tables" % (api, project, dataset)
    resp = session.get("%s/%s" % (base, TABLE), timeout=60)
    if resp.status_code == 200:
        return False
    if resp.status_code != 404:
        raise RuntimeError("table %s: HTTP %s" % (TABLE, resp.status_code))
    body = {"tableReference": {"projectId": project, "datasetId": dataset, "tableId": TABLE},
            "schema": {"fields": SCHEMA}, "timePartitioning": {"type": "DAY", "field": "snapshot_date"},
            "description": ("PRIVATE. The Daily Plan's ledger tab, whole: one snapshot per capture, every row with its 29 cells. "
                            "The Labels cell is kept apart in sealed_labels (trial and paper-arm labels, gate reasons): select it by "
                            "name only, at a registered reading. Written by scripts/plan_ledger_archive.py v%s." % __version__)}
    made = session.post(base, json=body, timeout=60)
    if made.status_code not in (200, 201, 409):
        raise RuntimeError("create %s: HTTP %s" % (TABLE, made.status_code))
    return made.status_code != 409


def read_back_faults(back: Dict[str, Any], rows: int, snapshot: str) -> List[str]:
    """PURE: does the table hold the snapshot that was sent?"""
    def count(key: str) -> int:
        try:
            return int(str(back.get(key) if back.get(key) is not None else "-1"))
        except ValueError:
            return -1
    faults = []
    if count("n") != rows:
        faults.append("%d row(s) stored against %d sent" % (count("n"), rows))
    if count("odd") != 0 or count("unsealed") != 0:
        faults.append("%d stored row(s) do not hold %d cells and %d hold a label among the cells" % (count("odd"), WIDTH, count("unsealed")))
    if count("bad") != 0:
        faults.append("%d stored row(s) do not rebuild to their own digest" % count("bad"))
    if str(back.get("d") or "") != snapshot or count("k") != 1:
        faults.append("the stored rows do not make the snapshot's digest")
    return faults


def run(values: Sequence[Sequence[Any]], *, write: bool, now: _dt.datetime, run_id: str, store: Optional[Dict[str, Any]] = None) -> int:
    """The whole run on a grid already read. `store` = {ensure, query, load}: the three calls a write makes."""
    rows, faults = check_grid(values)
    if faults:
        for f in faults:
            _out("FAULT: %s" % f)
        _out("NOT TAKEN: the ledger is not whole. Nothing was created or loaded.")
        return 1
    records, snapshot, capture_id = build_snapshot(rows, now, run_id)
    days = sorted({r["plan_date"] for r in records})
    _out("ledger: %d row(s) of %d plan date(s), %s to %s; %d with labels, kept apart; snapshot %s"
         % (len(records), len(days), days[0], days[-1], sum(1 for r in records if r["sealed_labels"] is not None), snapshot))
    if not (write and switch_on()):
        _out("writer off (%s): nothing was created or loaded" % ("no --write" if not write else "%s is not on" % SWITCH))
        return 0
    if store is None:
        raise RuntimeError("no store")
    created = store["ensure"]()
    if int(str((store["query"]("already", snapshot) or [{}])[0].get("n") or 0)) > 0:
        _out("this exact snapshot is stored already: nothing was loaded")
        return 0
    store["load"](ndjson(records), capture_id)
    faults = read_back_faults((store["query"]("read_back", capture_id) or [{}])[0], len(records), snapshot)
    if faults:
        for f in faults:
            _out("READ-BACK DIFFERS: %s" % f)
        return 1
    _out("ARCHIVED %s: %d row(s)%s; read back: the same count, every row's digest rebuilt from its stored cells, the same snapshot digest"
         % (capture_id, len(records), ", table created" if created else ""))
    return 0


def main(argv: Optional[Sequence[str]] = None, session: Any = None, now: Optional[_dt.datetime] = None) -> int:
    ap = argparse.ArgumentParser(description="The plan's ledger tab, whole, into a table of its own. Off unless --write and the switch.")
    ap.add_argument("--write", action="store_true", help="load the snapshot (needs %s=on as well)" % SWITCH)
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        from scripts import archive_to_bigquery as A, evidence_board as E       # noqa: PLC0415, N812
        sid, project = _env("DEFAULT_SPREADSHEET_ID"), _env("TFB_BQ_PROJECT")
        dataset, location = _env("TFB_BQ_DATASET", "tfb_archive"), _env("TFB_BQ_LOCATION", "US")
        if not sid or not project:
            raise RuntimeError("DEFAULT_SPREADSHEET_ID or TFB_BQ_PROJECT is not set")
        session = session or A.make_session()
        values = A.read_tab(session, sid, LEDGER_TAB)
        read_at = now or _dt.datetime.now(_dt.timezone.utc)
    except Exception as e:  # noqa: BLE001 - reported by its kind, never its text
        _out("NOT READ: %s" % type(e).__name__)
        return 2
    ds, run_id = "%s.%s" % (project, dataset), _env("GITHUB_RUN_ID")
    store = {
        "ensure": lambda: ensure_table(session, project, dataset, A.BQ_API),
        "query": lambda what, key: E.bq_query(session, project, location, sql_already(ds, key) if what == "already" else sql_read_back(ds, key)),
        "load": lambda data, capture_id: A._load(session, project, dataset, TABLE, TABLE, location, data,
                                                 "tfb_plan_ledger_%s" % re.sub(r"[^0-9A-Za-z_]", "_", capture_id), SCHEMA, "WRITE_APPEND"),
    }
    try:
        return run(values, write=args.write, now=read_at, run_id=run_id, store=store)
    except Exception as e:  # noqa: BLE001 - this script's failure is its own: it fails this run and nothing else, and nothing is tried again
        _out("FAILED: %s" % type(e).__name__)
        return 1


if __name__ == "__main__":
    sys.exit(main())
