#!/usr/bin/env python3
"""
scripts/plan_ledger_backup_verify.py
================================================================================
TFB - DOES ONE PINNED WORKBOOK BACKUP HOLD THE PLAN'S LEDGER, WHOLE?  v1.0.0
================================================================================
VERSION 1.0.0 (2027-01-01)

WHY
    The Daily Plan keeps its ledger on a hidden workbook tab and keeps 30 days of
    it. The private plan table in BigQuery takes a copy every day, but of 16 of
    the 29 columns. The 13 others - the score, the 12-month forecast, what a
    name waits for, the render it was cut from, the targets, the allocation -
    are in the workbook and, for the few sessions that have one, in the day's
    decision receipt; nowhere else. The whole workbook is exported every night
    and a copy is kept for twelve months at the start of each month, yet the
    restore test of that backup asserts the core tabs only - never the hidden
    ledger tab. Whether a kept backup holds the ledger with all its columns had
    never been read.

WHAT
    One pinned backup is read and nothing is written, anywhere:
      1. THE OBJECT. The store lists exactly one file of the pinned name, and it
         is the pinned object: the digest of its id, its size, its creation
         time, and a last change equal to its creation (never changed since it
         was made). The store's version number and head revision are printed
         (the revision as a digest); once the pin names them they are enforced.
      2. THE BYTES, read once: the size and the SHA-256 are the pinned ones, and
         the SHA-256 and the MD5 equal the store's own where the store gives
         them. The full SHA-256 is printed; once the pin names it, it is
         enforced whole.
      3. THE TAB. The hidden ledger tab is in the file with exactly the ledger's
         29 headings, no row after an empty row, no value beyond the 29
         columns, and every row with its plan date, cut time, kind and symbol.
         Its plan dates are the pinned ones: the first, the last and how many.
         How many cells of each column are filled is printed.
      4. THE PINNED DAY is whole (its rows and its picks), counted as the plan
         table counts them.
      5. THE PLAN TABLE. The backup is parsed by the plan table's own parser
         (scripts/paper_book.parse_ledger) and must hold exactly the rows of the
         table's snapshot taken before the backup was made - no row more, none
         less - with the same cut time, cut quality, rank, currency, entry,
         zone, quantity, stop and labels (the labels by digest; a number by
         the plan's own tolerance, because the table was filled from the cells
         as shown). These are fields the cut writes and no later run changes.
      6. THE RECEIPTS. For each pinned session the sealed decision receipt holds
         the day's rows as they were first cut, 28 columns. The backup's rows of
         that day must be those rows, in their order, in all 24 columns that no
         later run writes - by the plan's own rule for a cell
         (scripts/plan_publication.same_cell). This is the only independent
         record of the columns the plan table does not keep.
    The log carries counts and digests only: no name of a share, no price, no
    label, no row.

WHAT IT DOES NOT SHOW
    For the days without a receipt, the columns the plan table does not keep are
    shown to be present and filled, not to be right: no second record of them
    exists. And a pass is a fact about one run of this script: until it has run,
    nothing is verified.

SAFETY
    - The store is reached through a session that refuses every method but GET:
      no folder can be created and no file changed, copied, moved or deleted.
      (Signing in is the auth library's own request to Google's token service.)
    - BigQuery is asked two SELECTs (scripts/evidence_board.bq_query refuses
      anything else). Nothing in the dataset is created or changed.
    - The workbook itself is not opened: no tab of it is read or written and
      _Run_Log gets no line. The restore test of scripts/backup_workbook.py is
      not used: that entry point can create a folder and append to _Run_Log.
    - The downloaded copy lives in the runner's temporary directory and is
      removed when the run ends. It is never uploaded as an artifact.
    - Exit 0 = every check passed; 1 = at least one did not; 2 = it could not
      be read (no credentials, no file, a refused request).

ENV
    TFB_BACKUP_OAUTH_CLIENT_ID, TFB_BACKUP_OAUTH_CLIENT_SECRET,
    TFB_BACKUP_OAUTH_REFRESH_TOKEN (the backup's own drive.file grant),
    GOOGLE_SHEETS_CREDENTIALS (for the two SELECTs), TFB_BQ_PROJECT,
    TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION (default US).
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
import tempfile
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import paper_book as PB            # noqa: E402 - read only: the plan table's own parser of the ledger
from scripts import plan_publication as PP      # noqa: E402 - read only: which columns a later run writes; the plan's rule for a cell

__version__ = "1.0.0"
SCRIPT = "plan_ledger_backup_verify"
PIN_PATH = "config/plan_ledger_backup_pin_v1.json"
DRIVE_FILES = "https://www.googleapis.com/drive/v3/files"
DRIVE_FIELDS = "files(id,name,size,md5Checksum,sha256Checksum,version,headRevisionId,createdTime,modifiedTime)"
# The ledger's 29 headings, in order. tests/test_plan_ledger_backup_verify.py holds them equal to the Daily Plan's own
# list (scripts/daily_plan.LEDGER_HEADERS), so a new column there fails a test here before it can pass unseen.
LEDGER_HEADINGS: Tuple[str, ...] = (
    "Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name", "Market",
    "Sector", "Ccy", "Entry", "Zone Low", "Zone High", "Qty", "Alloc SAR", "Stop", "TP1", "TP2", "Risk SAR", "Score",
    "ROI 12M %", "Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled")
WIDTH = len(LEDGER_HEADINGS)
COL = {n: i for i, n in enumerate(LEDGER_HEADINGS)}
CUT_COLUMNS: Tuple[str, ...] = tuple(h for h in LEDGER_HEADINGS[:PP.COLUMNS] if h not in PP.MUTABLE)   # the 24 a cut writes and no later run changes
MAX_ROWS = 2100                                                     # the ledger keeps at most 2,000 rows
PIN_KEYS = ("version", "name", "file_id_sha256", "size", "created_time", "modified_time", "sha256_prefix", "ledger", "evidence")
PLAN_TEXT, PLAN_NUMBERS = ("cut_at", "cut_quality", "ccy"), ("rank", "entry", "zone_low", "zone_high", "qty", "stop")
PLAN_FIELDS = PLAN_TEXT + PLAN_NUMBERS + ("labels",)
_HEX = re.compile(r"[0-9a-f]+")


class Unreadable(RuntimeError):
    """The backup or the evidence could not be read at all (exit 2): nothing was checked."""


def _out(msg: str) -> None:
    print("[%s v%s] %s" % (SCRIPT, __version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_day(v: Any) -> bool:
    try:
        _dt.date.fromisoformat(str(v))
        return len(str(v)) == 10
    except ValueError:
        return False


def _is_hex(v: Any, n: int) -> bool:
    return isinstance(v, str) and len(v) == n and bool(_HEX.fullmatch(v))


# ------------------------------------------------------------------------------------------------------------------
# the pin
# ------------------------------------------------------------------------------------------------------------------
def load_pin(path: Optional[Path] = None) -> Dict[str, Any]:
    """The pinned backup, from the repository. Raises ValueError when the file is not a whole pin."""
    pin = json.loads((path or ROOT / PIN_PATH).read_text(encoding="utf-8"))
    missing = [k for k in PIN_KEYS if k not in pin]
    if missing:
        raise ValueError("the pin lacks: " + ", ".join(missing))
    led, ev = pin["ledger"], pin["evidence"]
    if tuple(led.get("headings") or ()) != LEDGER_HEADINGS:
        raise ValueError("the pin's headings are not the ledger's 29")
    day, cover = led.get("required_day") or {}, led.get("coverage") or {}
    if not (_is_day(day.get("plan_date")) and isinstance(day.get("rows"), int) and isinstance(day.get("picks"), int)):
        raise ValueError("the pin names no required day")
    if not (_is_day(cover.get("first")) and _is_day(cover.get("last")) and cover["first"] <= day["plan_date"] <= cover["last"]
            and isinstance(cover.get("plan_dates"), int) and cover["plan_dates"] > 0):
        raise ValueError("the pin names no plan dates that hold its required day")
    prefix = pin["sha256_prefix"]
    if not (isinstance(pin["size"], int) and pin["size"] > 0 and isinstance(prefix, str) and len(prefix) >= 12
            and _HEX.fullmatch(prefix) and _is_hex(pin["file_id_sha256"], 64) and pin["created_time"] and pin["modified_time"]):
        raise ValueError("the pin's size, times or digests are not whole")
    if "sha256" in pin and not (_is_hex(pin["sha256"], 64) and pin["sha256"].startswith(prefix)):
        raise ValueError("the pin's full SHA-256 is not 64 hex digits that begin with its prefix")
    if ("md5" in pin and not _is_hex(pin["md5"], 32)) or ("head_revision_sha256" in pin and not _is_hex(pin["head_revision_sha256"], 64)):
        raise ValueError("the pin's MD5 or head revision digest is not whole")
    sessions = ev.get("receipt_sessions")
    if not (_is_day(ev.get("plan_table_snapshot")) and isinstance(sessions, list) and sessions and all(_is_day(s) for s in sessions)
            and len(set(sessions)) == len(sessions)):
        raise ValueError("the pin names no evidence")
    return pin


# ------------------------------------------------------------------------------------------------------------------
# the store, read only
# ------------------------------------------------------------------------------------------------------------------
class ReadOnlySession:
    """A session of which only GET can be called. Every other method raises before any request leaves."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def get(self, url: str, **kw: Any) -> Any:
        return self._inner.get(url, **kw)

    def __getattr__(self, name: str) -> Any:
        raise PermissionError("the verifier writes nothing: '%s' is refused" % name)


def find_backup(sess: Any, name: str) -> Dict[str, Any]:
    """The one file of that name the store lists. Raises Unreadable on a refusal, none, or more than one."""
    q = "name='%s' and trashed=false" % name.replace("\\", "\\\\").replace("'", "\\'")
    resp = sess.get(DRIVE_FILES, params={"q": q, "fields": DRIVE_FIELDS, "pageSize": 10}, timeout=60)
    if getattr(resp, "status_code", 500) != 200:
        raise Unreadable("the store refused the listing (HTTP %s)" % getattr(resp, "status_code", "?"))
    hits = [f for f in (resp.json() or {}).get("files", []) if f.get("name") == name]
    if len(hits) != 1:
        raise Unreadable("the store lists %d file(s) of the pinned name; exactly one is needed" % len(hits))
    return hits[0]


def identity_faults(meta: Dict[str, Any], pin: Dict[str, Any]) -> List[str]:
    """PURE: is the listed file the pinned object, unchanged since it was made?"""
    faults = []
    if sha(str(meta.get("id") or "").encode("utf-8")) != pin["file_id_sha256"]:
        faults.append("the file of that name is another object than the pinned one")
    if str(meta.get("size") or "") != str(pin["size"]):
        faults.append("the store's size is not the pinned size")
    if meta.get("createdTime") != pin["created_time"]:
        faults.append("the creation time is not the pinned one")
    if meta.get("modifiedTime") != pin["modified_time"] or meta.get("modifiedTime") != meta.get("createdTime"):
        faults.append("the file was changed after it was made")
    if "store_version" in pin and str(meta.get("version") or "") != str(pin["store_version"]):
        faults.append("the store's version is not the pinned one")
    if "head_revision_sha256" in pin and sha(str(meta.get("headRevisionId") or "").encode("utf-8")) != pin["head_revision_sha256"]:
        faults.append("the head revision is not the pinned one")
    known = str(meta.get("sha256Checksum") or "")
    if known and not known.startswith(pin["sha256_prefix"]):
        faults.append("the store's SHA-256 is not the pinned one")
    return faults


def download(sess: Any, file_id: str, dest: Path, chunk: int = 1 << 20) -> Tuple[int, str, str]:
    """The file's bytes, once, into dest. Returns (size, sha256, md5)."""
    resp = sess.get("%s/%s" % (DRIVE_FILES, file_id), params={"alt": "media", "supportsAllDrives": "true"}, stream=True, timeout=900)
    if getattr(resp, "status_code", 500) != 200:
        raise Unreadable("the store refused the download (HTTP %s)" % getattr(resp, "status_code", "?"))
    h256, h5, size = hashlib.sha256(), hashlib.md5(), 0          # noqa: S324 - md5 only to compare with the store's
    with open(dest, "wb") as out:
        for part in resp.iter_content(chunk):
            if part:
                out.write(part)
                h256.update(part)
                h5.update(part)
                size += len(part)
    return size, h256.hexdigest(), h5.hexdigest()


def content_faults(size: int, sha256: str, md5: str, meta: Dict[str, Any], pin: Dict[str, Any]) -> List[str]:
    """PURE: are the bytes read the pinned bytes, and the ones the store says it holds?"""
    faults = []
    if size != pin["size"]:
        faults.append("the bytes read are not the pinned size")
    if not sha256.startswith(pin["sha256_prefix"]) or sha256 != pin.get("sha256", sha256):
        faults.append("the SHA-256 of the bytes read is not the pinned one")
    if md5 != pin.get("md5", md5):
        faults.append("the MD5 of the bytes read is not the pinned one")
    if meta.get("sha256Checksum") and meta["sha256Checksum"] != sha256:
        faults.append("the SHA-256 of the bytes read is not the store's")
    if meta.get("md5Checksum") and meta["md5Checksum"] != md5:
        faults.append("the MD5 of the bytes read is not the store's")
    return faults


# ------------------------------------------------------------------------------------------------------------------
# the ledger in the backup
# ------------------------------------------------------------------------------------------------------------------
def text_of(v: Any) -> str:
    """A cell as text, the same for a whole number and for its text."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, _dt.datetime):
        return v.strftime("%Y-%m-%d %H:%M") if (v.hour or v.minute) else v.strftime("%Y-%m-%d")
    if isinstance(v, _dt.date):
        return v.isoformat()
    if isinstance(v, float) and v == int(v) and abs(v) < 1e15:
        return str(int(v))
    return str(v).strip()


def read_ledger(path: Path, tab: str) -> Tuple[List[str], List[List[Any]], Dict[str, Any]]:
    """(headings, rows as the file holds them, what was seen) of the ledger tab. Raises Unreadable when the file holds no such tab."""
    from openpyxl import load_workbook                      # noqa: PLC0415 - only a run that opens a backup needs it
    book = load_workbook(str(path), read_only=True, data_only=True)
    try:
        names = list(book.sheetnames)
        if tab not in names:
            raise Unreadable("the backup holds %d tab(s) and none is the ledger tab" % len(names))
        sheet = book[tab]
        seen: Dict[str, Any] = {"tabs": len(names), "state": str(getattr(sheet, "sheet_state", "") or "visible"), "after_gap": 0, "beyond": 0, "over": 0}
        head: List[str] = []
        rows: List[List[Any]] = []
        gap = False
        for n, r in enumerate(sheet.iter_rows(values_only=True)):
            cells = list(r)
            if n == 0:
                head = [text_of(c) for c in cells]
                while head and not head[-1]:
                    head.pop()
                continue
            if any(text_of(c) for c in cells[WIDTH:]):
                seen["beyond"] += 1
            cells = (cells + [None] * WIDTH)[:WIDTH]
            if not any(text_of(c) for c in cells):
                gap = True
                continue
            if gap:
                seen["after_gap"] += 1
            if len(rows) >= MAX_ROWS:
                seen["over"] += 1
                continue
            rows.append(cells)
        return head, rows, seen
    finally:
        book.close()


def ledger_digest(rows: Sequence[Sequence[Any]]) -> str:
    """One digest of the whole ledger as read: every row, every one of the 29 cells, as text."""
    return sha(json.dumps([[text_of(c) for c in r] for r in rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def ledger_faults(head: Sequence[str], rows: Sequence[Sequence[Any]], seen: Dict[str, Any]) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: the tab's shape. Returns (faults, counts for the log)."""
    faults: List[str] = []
    if tuple(head) != LEDGER_HEADINGS:
        faults.append("the tab has %d heading(s) and they are not the ledger's %d" % (len(head), WIDTH))
    if seen.get("after_gap"):
        faults.append("%d row(s) stand after an empty row" % seen["after_gap"])
    if seen.get("beyond"):
        faults.append("%d row(s) hold a value beyond the %d columns" % (seen["beyond"], WIDTH))
    if seen.get("over"):
        faults.append("%d row(s) stand beyond the %d a ledger can hold" % (seen["over"], MAX_ROWS))
    days = Counter(text_of(r[COL["Plan Date"]])[:10] for r in rows)
    unwhole = sum(1 for r in rows if not (_is_day(text_of(r[COL["Plan Date"]])[:10]) and text_of(r[COL["Cut At (Riyadh)"]])
                                          and text_of(r[COL["Kind"]]) and text_of(r[COL["Symbol"]])))
    if unwhole:
        faults.append("%d row(s) lack a plan date, a cut time, a kind or a symbol" % unwhole)
    if not rows:
        faults.append("the ledger holds no row")
    good = sorted(d for d in days if _is_day(d))
    kinds = Counter(text_of(r[COL["Kind"]]).upper() for r in rows)
    counts = {"rows": len(rows), "days": len(good), "first": good[0] if good else "", "last": good[-1] if good else "",
              "picks": kinds.get("PICK", 0), "pipeline": kinds.get("PIPELINE", 0),
              "other": len(rows) - kinds.get("PICK", 0) - kinds.get("PIPELINE", 0),
              "filled": [sum(1 for r in rows if text_of(r[i]) != "") for i in range(WIDTH)]}
    return faults, counts


def coverage_faults(led: Dict[str, Any], cover: Dict[str, Any]) -> List[str]:
    """PURE: does the ledger run over the pinned plan dates?"""
    if (led["first"], led["last"], led["days"]) != (cover["first"], cover["last"], cover["plan_dates"]):
        return ["the ledger runs from %s to %s over %d plan date(s); %s to %s over %d are needed"
                % (led["first"] or "no day", led["last"] or "no day", led["days"], cover["first"], cover["last"], cover["plan_dates"])]
    return []


def plan_rows(head: Sequence[str], rows: Sequence[Sequence[Any]]) -> List[Dict[str, Any]]:
    """The backup's ledger as the plan table's own writer reads a ledger: its picks and its pipeline, cell by cell as that writer takes them."""
    return PB.parse_ledger([list(head)] + [list(r) for r in rows])


def day_faults(plan: Sequence[Dict[str, Any]], need: Dict[str, Any]) -> Tuple[List[str], Tuple[int, int]]:
    """PURE: is the pinned day whole?"""
    of_day = [r for r in plan if r["plan_date"] == need["plan_date"]]
    picks = sum(1 for r in of_day if r["kind"] == "PICK")
    if (len(of_day), picks) != (need["rows"], need["picks"]):
        return ["the pinned day holds %d row(s) and %d pick(s); %d and %d are needed" % (len(of_day), picks, need["rows"], need["picks"])], (len(of_day), picks)
    return [], (len(of_day), picks)


# ------------------------------------------------------------------------------------------------------------------
# the private plan table
# ------------------------------------------------------------------------------------------------------------------
def sql_plan_table(ds: str, snapshot: str) -> str:
    """Per plan date, kind and symbol: what one snapshot of the plan table holds of the cut's own fields. The labels leave as a digest."""
    if not _is_day(snapshot):
        raise ValueError("not a day")
    return ("SELECT CAST(plan_date AS STRING) AS d, kind, symbol, COUNT(*) AS n, ANY_VALUE(cut_at) AS cut_at, "
            "ANY_VALUE(cut_quality) AS cut_quality, ANY_VALUE(`rank`) AS `rank`, ANY_VALUE(ccy) AS ccy, ANY_VALUE(entry) AS entry, "
            "ANY_VALUE(zone_low) AS zone_low, ANY_VALUE(zone_high) AS zone_high, ANY_VALUE(qty) AS qty, ANY_VALUE(stop) AS stop, "
            "TO_HEX(SHA256(IFNULL(ANY_VALUE(labels), ''))) AS labels "
            "FROM `%s.paper_book_plans` WHERE snapshot_date = '%s' GROUP BY d, kind, symbol" % (ds, snapshot))


def number_of(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool) or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def same_number(a: Any, b: Any) -> bool:
    """Both empty, or the same number by the plan's own rule for a number the workbook shows (scripts/plan_publication.same_cell):
    the plan table was filled from the cells as shown, about ten digits; the backup holds them in full."""
    x, y = number_of(a), number_of(b)
    if x is None or y is None:
        return x is None and y is None
    return abs(x - y) <= 1e-8 * max(1.0, abs(x))


def plan_table_faults(plan: Sequence[Dict[str, Any]], evidence: Iterable[Dict[str, Any]]) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: the backup's picks and pipeline against one snapshot of the plan table: the same rows, the same cut fields.
    Returns (faults, counts). A fault names no share: plan dates and counts only."""
    mine: Dict[Tuple[str, str, str], List[Dict[str, Any]]] = {}
    for r in plan:
        mine.setdefault((r["plan_date"], r["kind"], r["symbol"]), []).append(r)
    theirs: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    twice_there = 0
    for e in evidence:
        key = (str(e.get("d") or ""), str(e.get("kind") or "").upper(), str(e.get("symbol") or "").upper())
        twice_there += int(key in theirs or int(number_of(e.get("n")) or 1) > 1)
        theirs[key] = e
    twice_here = sum(1 for v in mine.values() if len(v) > 1)
    only_mine, only_theirs = set(mine) - set(theirs), set(theirs) - set(mine)
    differ = dict.fromkeys(PLAN_FIELDS, 0)
    for k in set(mine) & set(theirs):
        r, e = mine[k][0], theirs[k]
        for f in PLAN_TEXT:
            differ[f] += int(str(r.get(f) or "") != str(e.get(f) or ""))
        for f in PLAN_NUMBERS:
            differ[f] += int(not same_number(r.get(f), e.get(f)))
        differ["labels"] += int(sha(str(r.get("labels") or "").encode("utf-8")) != str(e.get("labels") or ""))
    faults: List[str] = []
    if not theirs:
        faults.append("the plan table holds no row in the pinned snapshot")
    if twice_here:
        faults.append("%d plan date-kind-name key(s) stand twice in the backup" % twice_here)
    if twice_there:
        faults.append("%d plan date-kind-name key(s) stand twice in the plan table's snapshot" % twice_there)
    if theirs and (only_mine or only_theirs):
        faults.append("the rows of %d plan date(s) are not the plan table's (%d only in the backup, %d only in the table)"
                      % (len({k[0] for k in only_mine | only_theirs}), len(only_mine), len(only_theirs)))
    if any(differ.values()):
        faults.append("cut fields differ from the plan table: " + ", ".join("%s %d" % (f, differ[f]) for f in PLAN_FIELDS if differ[f]))
    return faults, {"mine": len(mine), "theirs": len(theirs), "matched": len(set(mine) & set(theirs)), "differ": differ,
                    "days": len({k[0] for k in theirs})}


# ------------------------------------------------------------------------------------------------------------------
# the sealed decision receipts
# ------------------------------------------------------------------------------------------------------------------
def sql_receipts(ds: str, sessions: Sequence[str]) -> str:
    """Per session: each receipt body, whether its digest is its own, how many seals name it, and the day's rows as first cut."""
    if not sessions or not all(_is_day(s) for s in sessions):
        raise ValueError("not a list of days")
    return ("SELECT CAST(b.session AS STRING) AS session, ANY_VALUE(TO_HEX(SHA256(b.body)) = b.sha256) AS whole, COUNT(s.sha256) AS seals, "
            "ANY_VALUE(JSON_VALUE(b.body, '$.evidence.publication.plan_date')) AS plan_date, "
            "ANY_VALUE(JSON_VALUE(b.body, '$.evidence.publication.cut.state')) AS state, "
            "ANY_VALUE(JSON_QUERY(b.body, '$.evidence.publication.cut.original')) AS original "
            "FROM `%s.decision_receipts` AS b LEFT JOIN `%s.decision_receipts` AS s "
            "ON s.row_kind = 'seal' AND s.session = b.session AND s.receipt_id = b.receipt_id AND s.sha256 = b.sha256 "
            "WHERE b.row_kind = 'body' AND b.session IN (%s) GROUP BY b.session, b.receipt_id, b.sha256"
            % (ds, ds, ", ".join("'%s'" % s for s in sessions)))


def receipt_faults(rows: Sequence[Sequence[Any]], receipts: Iterable[Dict[str, Any]], sessions: Sequence[str]) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: for each pinned session, the backup's rows of the day against the rows its sealed receipt froze at the cut, in
    their order, in the columns no later run writes. Returns (faults, counts). A fault names sessions, columns and counts only."""
    by_day: Dict[str, List[Dict[str, Any]]] = {}
    for r in receipts:
        by_day.setdefault(str(r.get("session") or ""), []).append(r)
    faults: List[str] = []
    differ: Counter = Counter()
    compared = {"sessions": 0, "rows": 0, "columns": len(CUT_COLUMNS)}
    for day in sessions:
        sealed = [r for r in by_day.get(day, []) if str(r.get("whole")).lower() == "true" and int(number_of(r.get("seals")) or 0) >= 1]
        if not sealed or len(sealed) != len(by_day.get(day, [])):
            faults.append("session %s: %d receipt(s), %d whole and sealed; every one must be" % (day, len(by_day.get(day, [])), len(sealed)))
            continue
        mine = [r for r in rows if text_of(r[COL["Plan Date"]])[:10] == day]
        bad = ""
        for r in sealed:
            try:
                first = json.loads(r.get("original") or "null") or {}
            except ValueError:
                first = {}
            head, cut = first.get("header"), first.get("rows")
            if r.get("plan_date") != day or r.get("state") != "cut" or not isinstance(cut, list) or not cut:
                bad = "its receipt holds no rows of a cut of that day"
            elif tuple(head or ()) != LEDGER_HEADINGS[:PP.COLUMNS] or any(not isinstance(c, list) or len(c) != PP.COLUMNS for c in cut):
                bad = "its receipt's columns are not the ledger's %d" % PP.COLUMNS
            elif len(cut) != len(mine):
                bad = "the backup holds %d row(s) of the day and the receipt %d" % (len(mine), len(cut))
            if bad:
                break
            for m, c in zip(mine, cut):
                for name in CUT_COLUMNS:
                    differ[name] += int(not PP.same_cell(m[COL[name]], "" if c[COL[name]] is None else str(c[COL[name]])))
            compared["rows"] += len(cut)
        if bad:
            faults.append("session %s: %s" % (day, bad))
        else:
            compared["sessions"] += 1
    if any(differ.values()):
        faults.append("cells differ from the receipts: " + ", ".join("%s %d" % (n, differ[n]) for n in CUT_COLUMNS if differ[n]))
    return faults, dict(compared, differ={n: differ[n] for n in CUT_COLUMNS if differ[n]})


# ------------------------------------------------------------------------------------------------------------------
# the run
# ------------------------------------------------------------------------------------------------------------------
def verify(pin: Dict[str, Any], drive: Any, query: Callable[[str], List[Dict[str, Any]]], ds: str, workdir: Path) -> List[str]:
    """Every check, in order. `drive` is a GET-only session, `query` a callable(sql) -> rows. Returns the faults."""
    faults: List[str] = []
    meta = find_backup(drive, pin["name"])
    step = identity_faults(meta, pin)
    faults += step
    _out("store: one file of the pinned name; %s; size %s; made %s; version %s; head revision digest %s"
         % ("the pinned object, not changed since" if not step else "NOT as pinned", meta.get("size"), meta.get("createdTime"),
            meta.get("version") or "not given", sha(str(meta.get("headRevisionId") or "").encode("utf-8"))[:16] if meta.get("headRevisionId") else "not given"))
    path = workdir / "pinned_backup.xlsx"
    size, digest, md5 = download(drive, str(meta["id"]), path)
    step = content_faults(size, digest, md5, meta, pin)
    faults += step
    _out("bytes: %d read; sha256 %s; md5 %s; %s; the store's own sha256 %s, md5 %s"
         % (size, digest, md5, "as pinned" if not step else "NOT as pinned or not the store's",
            "equal" if meta.get("sha256Checksum") == digest else "not given" if not meta.get("sha256Checksum") else "DIFFERENT",
            "equal" if meta.get("md5Checksum") == md5 else "not given" if not meta.get("md5Checksum") else "DIFFERENT"))
    head, rows, seen = read_ledger(path, pin["ledger"]["tab"])
    step, led = ledger_faults(head, rows, seen)
    faults += step
    _out("ledger: found among %d tab(s), %s; %d heading(s); %d row(s) of %d plan date(s), %s to %s; %d pick(s), %d pipeline, %d of another kind; digest %s"
         % (seen["tabs"], seen["state"], len(head), led["rows"], led["days"], led["first"], led["last"], led["picks"], led["pipeline"], led["other"], ledger_digest(rows)))
    if tuple(head) != LEDGER_HEADINGS:
        return faults                                       # without the ledger's columns no row can be compared
    faults += coverage_faults(led, pin["ledger"]["coverage"])
    _out("cells filled per column: " + ", ".join("%s %d" % (n, led["filled"][i]) for i, n in enumerate(LEDGER_HEADINGS)))
    plan = plan_rows(head, rows)
    need = pin["ledger"]["required_day"]
    step, (day_rows_n, day_picks) = day_faults(plan, need)
    faults += step
    _out("pinned day %s: %d row(s), %d pick(s) (needed %d and %d)" % (need["plan_date"], day_rows_n, day_picks, need["rows"], need["picks"]))
    snapshot = pin["evidence"]["plan_table_snapshot"]
    step, tab = plan_table_faults(plan, query(sql_plan_table(ds, snapshot)))
    faults += step
    _out("plan table, snapshot %s: %d key(s) in the backup, %d in the table over %d plan date(s), %d matched; differing cut fields: %s"
         % (snapshot, tab["mine"], tab["theirs"], tab["days"], tab["matched"], ", ".join("%s %d" % (f, n) for f, n in tab["differ"].items() if n) or "none"))
    sessions = pin["evidence"]["receipt_sessions"]
    step, rec = receipt_faults(rows, query(sql_receipts(ds, sessions)), sessions)
    faults += step
    _out("receipts: %d of %d session(s) compared, %d row(s), %d column(s) each; differing cells: %s"
         % (rec["sessions"], len(sessions), rec["rows"], rec["columns"], ", ".join("%s %d" % (n, c) for n, c in rec["differ"].items()) or "none"))
    return faults


def main(argv: Optional[Sequence[str]] = None, drive: Any = None, query: Optional[Callable[[str], List[Dict[str, Any]]]] = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only check that one pinned workbook backup holds the plan's ledger.")
    ap.add_argument("--pin", default="", help="another pin file (default: %s)" % PIN_PATH)
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        pin = load_pin(Path(args.pin) if args.pin else None)
    except (OSError, ValueError) as e:
        _out("NOT READ: %s" % e)
        return 2
    _out("pin: %s, %d bytes, sha256 %s%s, made %s; evidence: the plan table's snapshot of %s and %d receipt session(s)"
         % (pin["name"], pin["size"], pin["sha256_prefix"], "" if "sha256" in pin else ".. (the full digest is not pinned yet)", pin["created_time"],
            pin["evidence"]["plan_table_snapshot"], len(pin["evidence"]["receipt_sessions"])))
    project, dataset, location = _env("TFB_BQ_PROJECT"), _env("TFB_BQ_DATASET", "tfb_archive"), _env("TFB_BQ_LOCATION", "US")
    stage = "signing in to the store"
    try:
        if drive is None:
            from scripts.backup_workbook import _oauth_session          # noqa: PLC0415 - the backup's own read grant
            drive = _oauth_session()
        stage = "signing in to BigQuery"
        if query is None:
            from scripts import archive_to_bigquery as A, evidence_board as E   # noqa: PLC0415, N812
            if not project:
                raise Unreadable("TFB_BQ_PROJECT is not set")
            session = A.make_session()

            def query(sql: str) -> List[Dict[str, Any]]:
                return E.bq_query(session, project, location, sql)
        stage = "reading the backup and the evidence"
        with tempfile.TemporaryDirectory(prefix="tfb_ledger_verify_", dir=_env("RUNNER_TEMP") or None) as tmp:
            faults = verify(pin, ReadOnlySession(drive), query, "%s.%s" % (project or "project", dataset), Path(tmp))
    except Unreadable as e:
        _out("NOT READ: %s" % e)
        return 2
    except Exception as e:  # noqa: BLE001 - a refused request or a broken file is reported by its stage and kind, never its text
        _out("NOT READ while %s: %s" % (stage, type(e).__name__))
        return 2
    if faults:
        for f in faults:
            _out("FAULT: %s" % f)
        _out("NOT VERIFIED: %d fault(s). Nothing was written." % len(faults))
        return 1
    _out("VERIFIED: the pinned backup holds the ledger with its 29 columns, the pinned day whole, the plan table's rows and cut "
         "fields, and the receipts' rows as first cut. Nothing was written.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
