#!/usr/bin/env python3
"""
scripts/plan_ledger_archive.py
================================================================================
TFB - THE PLAN'S LEDGER, WHOLE, IN A PRIVATE TABLE OF ITS OWN            v1.0.2
================================================================================
VERSION 1.0.2 (2027-01-02) - NO FIELD OF A TRUE ANSWER IS A NULL
    The shared reader of BigQuery's answers gives a null for a cell that a row
    does not have and for a cell that is not one, and the query's own empty
    answer held six nulls. So an answer cut short by its last cell, or with one
    spoiled cell, still passed for "no row of this snapshot". Now the query
    says the word "none" where a value does not exist, so a null anywhere is a
    fault whatever it came from; and a count, projected_off, closes the row
    (the outside review's point of 2 Jan 2027, due before the writer may be
    turned on). Nothing else changes: the writer is off.
VERSION 1.0.1 (2027-01-02) - THE TABLE'S ANSWER MUST NAME EVERY FIELD
    stored_count() read a value that the answer did not carry as a null, so an
    answer about "no row of this snapshot" that left out such a value (the
    digest, say) passed for a whole one. Now every count and every value that
    the query asks for must be in the answer by name, null or not (the outside
    review's point of 1 Jan 2027, due before the writer may be turned on).
    Nothing else changes: the writer is off and no workflow calls it.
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
    Two reads of the hidden ledger tab (the read-only scope of the archive's own
    session): once as the cells are stored - a formula as its formula - and once
    as they are valued. The two must be the same grid, cell for cell, each cell
    the same value of the same type (a truth value is not the number 1): then
    the tab holds no formula and did not change between the reads.
    It is taken only when it is whole, by the rules the backup verifier also
    applies (scripts/plan_ledger_shape.py; neither script imports the other):
      - exactly the ledger's 29 headings;
      - no row after an empty row and no value beyond the 29 columns;
      - every row in the ledger's form: exact dates and clocks, whole ranks and
        quantities, plain numbers, a known kind, a symbol, no cell that reads
        as a spreadsheet error;
      - between the rows: no plan date under a later one; one cut per plan
        date - one cut time, one source render, one cut quality; and no two
        rows with the same plan date, kind and symbol.
    A snapshot is every row with its 29 cells as written (text as text, a
    number in its shortest exact form), its sheet row, the cut and status
    stamps as the plan wrote them, the capture time, a digest of the row and a
    digest of the whole snapshot.

WHO MAY READ IT
    The table holds the complete record: all 29 columns, the labels of the
    registered trial and of the other paper arm and every gate's reason among
    them. A column kept apart is no access control, so the table lives in a
    PRIVATE dataset of its own, named by TFB_PLAN_LEDGER_DATASET; the writer
    refuses the research dataset. Ordinary research reads the ledger only
    through the approved selection, research_select(): 22 columns - not Labels,
    Waiting For, Status, Status Reason, Last Price, Status At or Filled - and
    no digest, because the digest of a row tells when one of those cells
    changed. This script creates neither the private dataset nor that view:
    both are reviewed acts of the owner's, and both come before the writer may
    be turned on. The log never prints a cell: it holds counts and digests only.

THE WRITER IS OFF
    WITHOUT --write, or with TFB_PLAN_LEDGER_ARCHIVE other than "on" (the
    default is off): the reads, the checks, the counts and the digest - nothing
    is created or loaded.
    WITH both, and a private dataset: the table is created when missing, and
    the snapshot is appended by ONE load job whose name is the snapshot's whole
    digest. BigQuery takes a job name once, so two runs that overlap cannot
    both append the same snapshot. Before the load the table is asked what it
    holds of this snapshot, and after it again. The answer must be complete:
      - the rows counted, and every one declaring that count;
      - the sheet rows exactly 2, 3, ... with none twice and none missing;
      - one capture: every row names it - one capture id, one capture time,
        one run; the capture id is the one its stored capture time and its
        stored run give; and after this run's own load the capture is this
        run's;
      - the capture date equal to the date of the capture time;
      - every row with 29 cells, and its digest rebuilt from its stored cells;
      - the plan date, the cut time, the kind and the status time of every row
        equal to its own cells;
      - the digest of the row digests, in sheet order, equal to the snapshot's.
    An answer that is missing, malformed or not coherent stops the run: "no
    row of this snapshot" is believed only when every count is there and zero
    and every value is there and says "none"; a null is never an answer. A snapshot the table already holds counts as archived only
    when it reads back whole in all of this; one that does not is a fault, and
    nothing is loaded over it. A load that fails or gives no answer is not
    tried again.

SAFETY
    Table plan_ledger_snapshots is read by no producer, no plan and no page. It
    is not in the page archive's list. This version adds no workflow, no
    schedule and no dispatch, and no workflow names the switch: turning the
    writer on is a separate reviewed change. Exit 0 = done or previewed; 1 = the
    ledger was not whole, the write was refused, the load failed or the
    read-back differed; 2 = the tab could not be read.

ENV
    DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT,
    TFB_BQ_DATASET (the research dataset, default tfb_archive - only to refuse
    it), TFB_PLAN_LEDGER_DATASET (the private dataset; no default),
    TFB_BQ_LOCATION (default US), TFB_PLAN_LEDGER_ARCHIVE (on | off, default
    off), GITHUB_RUN_ID.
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
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import plan_ledger_shape as S      # noqa: E402 - the ledger's columns and what a row may hold

__version__ = "1.0.2"
SCRIPT = "plan_ledger_archive"
LEDGER_TAB = S.LEDGER_TAB
LEDGER_HEADINGS, WIDTH, COL = S.LEDGER_HEADINGS, S.WIDTH, S.COL
TABLE = "plan_ledger_snapshots"
SWITCH = "TFB_PLAN_LEDGER_ARCHIVE"
PRIVATE = "TFB_PLAN_LEDGER_DATASET"
MAX_ROWS = 2100                                                 # the ledger keeps at most 2,000 rows
SEP = "\x1f"                                                    # joins a row's cells for its digest; no cell may hold it
RENDERS = ("FORMULA", "UNFORMATTED_VALUE")                      # a cell as it is stored, and as it is valued
_NAME = re.compile(r"[A-Za-z0-9_]{1,1024}")
_DIGEST = re.compile(r"[0-9a-f]{64}")
COUNTS = ("n", "captures", "stamps", "runs", "unnamed", "dates_off", "declared_off", "distinct_rows", "odd", "bad", "projected_off")
VALUES = ("capture_id", "captured_micros", "run_id", "first_row", "last_row", "d")      # the word below when the table holds no row of the snapshot
NONE = "none"                                                   # what the query says where a value does not exist: no capture, run, row or digest reads so
SCHEMA: List[Dict[str, str]] = [
    {"name": "snapshot_date", "type": "DATE", "mode": "REQUIRED", "description": "UTC calendar date of the capture (one partition per day)"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "when the ledger tab had been read twice"},
    {"name": "capture_id", "type": "STRING", "mode": "REQUIRED", "description": "pl-<UTC time>-<run>: names the capture, and says nothing of what it holds"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id of the capture"},
    {"name": "row_num", "type": "INTEGER", "mode": "REQUIRED", "description": "1-based sheet row"},
    {"name": "plan_date", "type": "DATE", "mode": "REQUIRED", "description": "the row's plan date"},
    {"name": "cut_at", "type": "STRING", "mode": "REQUIRED", "description": "the cut time as the plan wrote it (Riyadh)"},
    {"name": "status_at", "type": "STRING", "mode": "NULLABLE", "description": "PROTECTED: the status time as the plan wrote it (Riyadh)"},
    {"name": "kind", "type": "STRING", "mode": "REQUIRED", "description": "the row's kind"},
    {"name": "cells", "type": "STRING", "mode": "REPEATED", "description": "PRIVATE: the 29 cells of the row as written, in the ledger's order - labels and statuses among them"},
    {"name": "row_sha256", "type": "STRING", "mode": "REQUIRED", "description": "PROTECTED: SHA-256 of the row's 29 cells joined by U+001F; it changes when any cell does"},
    {"name": "snapshot_sha256", "type": "STRING", "mode": "REQUIRED", "description": "PROTECTED: SHA-256 over the row digests of the snapshot, in sheet order, joined by a line feed"},
    {"name": "rows_in_snapshot", "type": "INTEGER", "mode": "REQUIRED", "description": "how many rows the snapshot holds"},
]
RESEARCH_FIELDS: Tuple[str, ...] = ("snapshot_date", "captured_at", "capture_id", "row_num", "rows_in_snapshot")   # of the capture; no digest, no status time


def _out(msg: str) -> None:
    print("[%s v%s] %s" % (SCRIPT, __version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def switch_on() -> bool:
    return _env(SWITCH, "off").lower() == "on"


def private_dataset(private: str, research: str) -> str:
    """'' when `private` names a dataset of its own; else why the writer is refused."""
    if not private:
        return "%s names no dataset" % PRIVATE
    if not _NAME.fullmatch(private):
        return "%s is not the name of a dataset" % PRIVATE
    if private.lower() == (research or "").lower():
        return "%s names the research dataset: a column kept apart is no access control" % PRIVATE
    return ""


def cell_text(v: Any) -> str:
    """A cell as written: text as it is, a whole number without a trailing .0, any other number in its shortest exact form."""
    if v is None:
        return ""
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() and abs(v) < 1e15 else repr(v)
    return str(v)


def row_digest(cells: Sequence[str]) -> str:
    """The digest of a row as written. BigQuery computes the same from the stored cells: TO_HEX(SHA256(ARRAY_TO_STRING(cells, '\\x1f')))."""
    return sha(SEP.join(cells).encode("utf-8"))


def field_of(heading: str) -> str:
    """A ledger heading as the name of a column: 'ROI 12M %' -> roi_12m_pct."""
    return re.sub(r"[^a-z0-9]+", "_", heading.lower().replace("%", "pct")).strip("_")


def research_select(ds: str) -> str:
    """THE APPROVED SELECTION for ordinary research: the capture's own fields and the 22 ledger columns of scripts/plan_ledger_shape
    .RESEARCH_COLUMNS. No cell of PROTECTED, no status time, no digest. This script creates no view from it: that is a reviewed act."""
    cells = ", ".join("cells[SAFE_OFFSET(%d)] AS %s" % (COL[h], field_of(h)) for h in S.RESEARCH_COLUMNS)
    return "SELECT %s, %s FROM `%s.%s`" % (", ".join(RESEARCH_FIELDS), cells, ds, TABLE)


def read_grid(session: Any, sid: str, tab: str, render: str) -> List[List[Any]]:
    """One read of the tab's values (a GET). A date cell comes as its number, so that a date where the plan writes text is seen."""
    if render not in RENDERS:
        raise ValueError("not a way to read a cell")
    from scripts.archive_to_bigquery import SHEETS_API                       # noqa: PLC0415 - the page archive's own address
    rng = quote("'" + tab.replace("'", "''") + "'", safe="")
    resp = session.get("%s/%s/values/%s?majorDimension=ROWS&valueRenderOption=%s&dateTimeRenderOption=SERIAL_NUMBER" % (SHEETS_API, sid, rng, render), timeout=300)
    if getattr(resp, "status_code", 500) != 200:
        raise RuntimeError("read %s: HTTP %s" % (tab, getattr(resp, "status_code", "?")))
    return list((resp.json() or {}).get("values") or [])


def same_grid(a: Sequence[Sequence[Any]], b: Sequence[Sequence[Any]]) -> bool:
    """PURE: are the two reads the same grid - every cell the same value OF THE SAME TYPE? In Python True == 1 and 1 == 1.0; here a
    truth value, a whole number and a number with a fraction are three different cells."""
    a, b = [list(r) for r in a], [list(r) for r in b]
    return len(a) == len(b) and all(len(x) == len(y) and all(type(p) is type(q) and p == q for p, q in zip(x, y)) for x, y in zip(a, b))


def check_grid(stored: Sequence[Sequence[Any]], valued: Sequence[Sequence[Any]]) -> Tuple[List[Tuple[int, List[str]]], List[str], Dict[str, int]]:
    """PURE: ([(sheet row, 29 cells as written)], faults, counts). `stored` and `valued` are the two reads. A fault names columns
    and counts only."""
    counts = {"rows": 0, "picks": 0, "pipeline": 0, "diagnostic": 0}
    if not same_grid(stored, valued):
        return [], ["the tab as stored and the tab as valued are not the same grid, cell for cell and type for type: it holds a formula, or it changed between the two reads"], counts
    grid = [list(r) for r in valued]
    head = list(grid[0]) if grid else []
    while head and S.blank(head[-1]):
        head.pop()
    faults: List[str] = list(S.head_faults(head))
    if faults:
        return [], faults, counts
    rows: List[Tuple[int, List[Any]]] = []
    gap = wide = 0
    seen_empty = False
    for n, r in enumerate(grid[1:], start=2):
        wide += any(not S.blank(c) for c in r[WIDTH:])
        cells = (list(r) + [""] * WIDTH)[:WIDTH]
        if all(S.blank(c) for c in cells):
            seen_empty = True
            continue
        gap += seen_empty
        rows.append((n, cells))
    if gap:
        faults.append("%d row(s) stand after an empty row" % gap)
    if wide:
        faults.append("%d row(s) hold a value beyond the %d columns" % (wide, WIDTH))
    if len(rows) > MAX_ROWS:
        faults.append("%d row(s) stand beyond the %d a ledger can hold" % (len(rows) - MAX_ROWS, MAX_ROWS))
    faults += S.form_faults([c for _n, c in rows])[0] + S.order_faults([c for _n, c in rows]) + S.grid_faults([c for _n, c in rows])
    marked = sum(1 for _n, c in rows if any(isinstance(x, str) and SEP in x for x in c))
    if marked:
        faults.append("%d row(s) hold the character that joins a row's cells for its digest" % marked)
    if not rows:
        faults.append("the ledger holds no row")
    kinds = [c[COL["Kind"]] for _n, c in rows]
    counts = {"rows": len(rows), "picks": kinds.count("PICK"), "pipeline": kinds.count("PIPELINE"), "diagnostic": kinds.count(S.DIAGNOSTIC)}
    return [(n, [cell_text(x) for x in c]) for n, c in rows], faults, counts


def capture_name(stamp: _dt.datetime, run_id: str) -> str:
    return "pl-%s-%s" % (stamp.strftime("%Y%m%dT%H%M%SZ"), re.sub(r"[^0-9A-Za-z]", "", run_id or "") or "local")


def build_snapshot(rows: Sequence[Tuple[int, List[str]]], captured_at: _dt.datetime, run_id: str) -> Tuple[List[Dict[str, Any]], str, Dict[str, Any]]:
    """PURE: (records, snapshot digest, this capture's identity). Every record holds the row's 29 cells as written."""
    digests = [row_digest(c) for _n, c in rows]
    snapshot = sha("\n".join(digests).encode("utf-8"))
    stamp = captured_at.astimezone(_dt.timezone.utc).replace(microsecond=0)
    mine = {"capture_id": capture_name(stamp, run_id), "captured_micros": int(stamp.timestamp()) * 1000000, "run_id": run_id or ""}
    records = [{
        "snapshot_date": stamp.strftime("%Y-%m-%d"), "captured_at": stamp.strftime("%Y-%m-%dT%H:%M:%SZ"), "capture_id": mine["capture_id"],
        "run_id": run_id or None, "row_num": n, "plan_date": c[COL["Plan Date"]], "cut_at": c[COL["Cut At (Riyadh)"]],
        "status_at": c[COL["Status At (Riyadh)"]] or None, "kind": c[COL["Kind"]], "cells": list(c),
        "row_sha256": d, "snapshot_sha256": snapshot, "rows_in_snapshot": len(rows)} for (n, c), d in zip(rows, digests)]
    return records, snapshot, mine


def ndjson(records: Sequence[Dict[str, Any]]) -> bytes:
    return "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in records).encode("utf-8")


def job_name(snapshot: str) -> str:
    """The one load job of a snapshot: named by its whole digest. BigQuery takes a job name once, so the same snapshot is sent once."""
    if not _DIGEST.fullmatch(snapshot):
        raise ValueError("not a digest")
    return "tfb_plan_ledger_" + snapshot


def sql_stored(ds: str, snapshot: str, rows: int) -> str:
    """ONE row, always: what the table holds of one snapshot - counted, and checked against itself, row by row, inside BigQuery.
    Asked before a load (is it there already, and whole?) and after it (did it arrive whole, as this run's capture?)."""
    if not _DIGEST.fullmatch(snapshot) or isinstance(rows, bool) or not isinstance(rows, int) or rows < 1:
        raise ValueError("not a snapshot and its rows")
    projected = " OR ".join("%s IS DISTINCT FROM cells[SAFE_OFFSET(%d)]" % (field, COL[heading]) for field, heading in (
        ("CAST(plan_date AS STRING)", "Plan Date"), ("cut_at", "Cut At (Riyadh)"), ("kind", "Kind"), ("IFNULL(status_at, '')", "Status At (Riyadh)")))
    told = lambda value: "IFNULL(CAST(%s AS STRING), '%s')" % (value, NONE)  # noqa: E731 - 1.0.2: no field is ever null; BigQuery's JSON gives a whole number as text anyway
    sql = ("SELECT COUNT(*) AS n, COUNT(DISTINCT capture_id) AS captures, " + told("MIN(capture_id)") + " AS capture_id, COUNT(DISTINCT captured_at) AS stamps, "
           + told("UNIX_MICROS(MIN(captured_at))") + " AS captured_micros, COUNT(DISTINCT IFNULL(run_id, '')) AS runs, " + told("MIN(IFNULL(run_id, ''))") + " AS run_id, "
           "COUNTIF(capture_id IS NULL OR captured_at IS NULL) AS unnamed, "
           "COUNTIF(snapshot_date IS DISTINCT FROM DATE(captured_at)) AS dates_off, COUNTIF(rows_in_snapshot IS DISTINCT FROM %d) AS declared_off, "
           + told("MIN(row_num)") + " AS first_row, " + told("MAX(row_num)") + " AS last_row, COUNT(DISTINCT row_num) AS distinct_rows, "
           "COUNTIF(ARRAY_LENGTH(cells) IS DISTINCT FROM %d) AS odd, "
           "COUNTIF(row_sha256 IS DISTINCT FROM TO_HEX(SHA256(ARRAY_TO_STRING(cells, '\\x1f')))) AS bad, "
           + told("TO_HEX(SHA256(STRING_AGG(row_sha256, '\\n' ORDER BY row_num)))")
           + " AS d, COUNTIF(%s) AS projected_off FROM `%s.%s` WHERE snapshot_sha256 = '%s'")
    return sql % (rows, WIDTH, projected, ds, TABLE, snapshot)


def _whole(v: Any) -> Optional[int]:
    """A whole number from zero as BigQuery answers it - or None."""
    return int(str(v)) if isinstance(v, (str, int)) and not isinstance(v, bool) and re.fullmatch(r"[0-9]{1,18}", str(v)) else None


def stored_count(answer: Any) -> Optional[int]:
    """How many rows of the snapshot the table holds - or None when its answer is missing, malformed or not coherent:
      - not exactly one row, or a row without one of the query's fields by name (1.0.1);
      - a null in any field (1.0.2): the query gives none, so a null is a cell that did not arrive or is not one;
      - a count that is no whole number from zero;
      - with no row: anything but the empty answer - every count zero and every value the word "none";
      - with rows: a value that is "none" or has not its form (the capture id, its time, its run, the first and last sheet row,
        the digest)."""
    if not (isinstance(answer, list) and len(answer) == 1 and isinstance(answer[0], dict)):
        return None
    back = answer[0]
    if any(back.get(key) is None for key in COUNTS + VALUES):
        return None
    got = {key: _whole(back[key]) for key in COUNTS}
    if any(v is None for v in got.values()):
        return None
    if got["n"] == 0:
        return 0 if not any(got.values()) and all(back[key] == NONE for key in VALUES) else None
    whole = (all(back[key] != NONE for key in VALUES) and isinstance(back["capture_id"], str) and back["capture_id"] != "" and isinstance(back["run_id"], str)
             and all(_whole(back[key]) is not None for key in ("captured_micros", "first_row", "last_row"))
             and isinstance(back["d"], str) and bool(_DIGEST.fullmatch(back["d"])))
    return got["n"] if whole else None


def read_back_faults(answer: Any, rows: int, snapshot: str, mine: Optional[Dict[str, Any]] = None) -> List[str]:
    """PURE: does the table hold the snapshot, whole? `mine` = this run's capture identity, after its own load: then the one stored
    capture must be this run's. A fault names counts only."""
    if not stored_count(answer):
        return ["the table's answer about this snapshot is missing, malformed or not coherent" if stored_count(answer) is None else "the table holds no row of this snapshot"]
    back = answer[0]
    count = {key: _whole(back[key]) for key in COUNTS + ("captured_micros", "first_row", "last_row")}
    faults = []
    if count["n"] != rows:
        faults.append("%d row(s) stored against %d in the snapshot" % (count["n"], rows))
    if count["declared_off"]:
        faults.append("%d stored row(s) declare another number of rows than %d" % (count["declared_off"], rows))
    if (count["first_row"], count["last_row"], count["distinct_rows"]) != (2, rows + 1, rows):
        faults.append("the stored sheet rows are not 2 to %d, each once" % (rows + 1))
    if count["unnamed"]:
        faults.append("%d stored row(s) name no capture or no capture time" % count["unnamed"])
    if (count["captures"], count["stamps"], count["runs"]) != (1, 1, 1):
        faults.append("the stored rows are of %d capture(s), %d capture time(s) and %d run(s); one of each is needed" % (count["captures"], count["stamps"], count["runs"]))
    else:
        micros = count["captured_micros"]
        named = capture_name(_dt.datetime.fromtimestamp(micros // 1000000, _dt.timezone.utc), back["run_id"]) if micros < 32503680000000000 else ""
        if micros % 1000000 or back["capture_id"] != named:
            faults.append("the stored capture's id is not the one its capture time and its run give")
        elif mine is not None and (back["capture_id"], micros, back["run_id"]) != (mine["capture_id"], mine["captured_micros"], mine["run_id"]):
            faults.append("the stored capture is not this run's, by its id, its time or its run")
    if count["dates_off"]:
        faults.append("%d stored row(s) hold a capture date that is not the date of their capture time" % count["dates_off"])
    if count["odd"]:
        faults.append("%d stored row(s) do not hold %d cells" % (count["odd"], WIDTH))
    if count["bad"]:
        faults.append("%d stored row(s) do not rebuild to their own digest" % count["bad"])
    if count["projected_off"]:
        faults.append("%d stored row(s) hold a plan date, a cut time, a kind or a status time that is not their own cell's" % count["projected_off"])
    if back["d"] != snapshot:
        faults.append("the stored rows do not make the snapshot's digest")
    return faults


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
            "description": ("PRIVATE. The Daily Plan's ledger tab, whole: one snapshot per capture, every row with its 29 cells as written - "
                            "the labels of the registered trial and of the other paper arm, every gate's reason and every status among them. "
                            "Ordinary research reads it only through the approved selection (research_select of "
                            "scripts/plan_ledger_archive.py v%s): 22 columns and no digest." % __version__)}
    made = session.post(base, json=body, timeout=60)
    if made.status_code not in (200, 201, 409):
        raise RuntimeError("create %s: HTTP %s" % (TABLE, made.status_code))
    return made.status_code != 409


def job_exists(session: Any, project: str, location: str, api: str, name: str) -> bool:
    """Does BigQuery know a job of that name? (A GET.)"""
    resp = session.get("%s/projects/%s/jobs/%s?location=%s" % (api, project, name, location), timeout=60)
    if resp.status_code == 200:
        return True
    if resp.status_code == 404:
        return False
    raise RuntimeError("job %s: HTTP %s" % (name[:24], resp.status_code))


def run(stored: Sequence[Sequence[Any]], valued: Sequence[Sequence[Any]], *, write: bool, now: _dt.datetime, run_id: str,
        store: Optional[Dict[str, Any]] = None, refused: str = "") -> int:
    """The whole run on a tab already read twice. `store` = {ensure, stored, held, load}: the calls a write makes.
    `refused` = why no write may be made (no private dataset), when that is so."""
    rows, faults, counts = check_grid(stored, valued)
    if faults:
        for f in faults:
            _out("FAULT: %s" % f)
        _out("NOT TAKEN: the ledger is not whole. Nothing was created or loaded.")
        return 1
    records, snapshot, mine = build_snapshot(rows, now, run_id)
    days = sorted({r["plan_date"] for r in records})
    _out("ledger: %d row(s) of %d plan date(s), %s to %s; %d pick(s), %d pipeline, %d diagnostic; read twice, the same grid; snapshot %s"
         % (len(records), len(days), days[0], days[-1], counts["picks"], counts["pipeline"], counts["diagnostic"], snapshot))
    if not (write and switch_on()):
        _out("writer off (%s): nothing was created or loaded" % ("no --write" if not write else "%s is not on" % SWITCH))
        return 0
    if refused or store is None:
        _out("REFUSED: %s. Nothing was created or loaded." % (refused or "no store"))
        return 1
    created = store["ensure"]()
    before = store["stored"](snapshot, len(records))
    held = stored_count(before)
    if held is None:
        _out("STOPPED: the table's answer about this snapshot is missing, malformed or not coherent. Nothing was loaded.")
        return 1
    if held:
        found = read_back_faults(before, len(records), snapshot)
        if not found:
            _out("this exact snapshot is stored already and reads back whole, as one capture: nothing was loaded")
            return 0
        for f in found:
            _out("STORED BUT NOT WHOLE: %s" % f)
        _out("NOT ARCHIVED: the table holds rows of this snapshot and they do not read back whole. Nothing was loaded over them.")
        return 1
    name = job_name(snapshot)
    if store["held"](name):
        _out("NOT ARCHIVED: a load of this very snapshot was started before, and the table holds no row of it. Nothing is loaded again.")
        return 1
    store["load"](ndjson(records), name)
    faults = read_back_faults(store["stored"](snapshot, len(records)), len(records), snapshot, mine)
    if faults:
        for f in faults:
            _out("READ-BACK DIFFERS: %s" % f)
        _out("NOT ARCHIVED: the load ran and the table does not hold the snapshot whole, as this run's capture. Nothing is tried again.")
        return 1
    _out("ARCHIVED %s: %d row(s)%s; read back whole: the count, the declared count, the sheet rows in sequence, one capture of this run, every row's "
         "digest rebuilt from its stored cells, the projected fields, the snapshot digest" % (mine["capture_id"], len(records), ", table created" if created else ""))
    return 0


def main(argv: Optional[Sequence[str]] = None, session: Any = None, now: Optional[_dt.datetime] = None) -> int:
    ap = argparse.ArgumentParser(description="The plan's ledger tab, whole, into a private table of its own. Off unless --write and the switch.")
    ap.add_argument("--write", action="store_true", help="load the snapshot (needs %s=on and %s as well)" % (SWITCH, PRIVATE))
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        from scripts import archive_to_bigquery as A, evidence_board as E       # noqa: PLC0415, N812
        sid, project = _env("DEFAULT_SPREADSHEET_ID"), _env("TFB_BQ_PROJECT")
        research, private, location = _env("TFB_BQ_DATASET", "tfb_archive"), _env(PRIVATE), _env("TFB_BQ_LOCATION", "US")
        if not sid or not project:
            raise RuntimeError("DEFAULT_SPREADSHEET_ID or TFB_BQ_PROJECT is not set")
        session = session or A.make_session()
        stored, valued = (read_grid(session, sid, LEDGER_TAB, render) for render in RENDERS)
        read_at = now or _dt.datetime.now(_dt.timezone.utc)
    except Exception as e:  # noqa: BLE001 - reported by its kind, never its text
        _out("NOT READ: %s" % type(e).__name__)
        return 2
    refused = private_dataset(private, research)
    ds, run_id = "%s.%s" % (project, private), _env("GITHUB_RUN_ID")
    store = None if refused else {
        "ensure": lambda: ensure_table(session, project, private, A.BQ_API),
        "stored": lambda snapshot, rows: E.bq_query(session, project, location, sql_stored(ds, snapshot, rows)),
        "held": lambda name: job_exists(session, project, location, A.BQ_API, name),
        "load": lambda data, name: A._load(session, project, private, TABLE, TABLE, location, data, name, SCHEMA, "WRITE_APPEND"),
    }
    try:
        return run(stored, valued, write=args.write, now=read_at, run_id=run_id, store=store, refused=refused)
    except Exception as e:  # noqa: BLE001 - this script's failure is its own: it fails this run and nothing else, and nothing is tried again
        _out("FAILED: %s" % type(e).__name__)
        return 1


if __name__ == "__main__":
    sys.exit(main())
