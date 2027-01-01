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

TWO ACTS, AND EACH IS ASKED FOR BY NAME
    --discover   PIN DISCOVERY ONLY. One listing of the store: is the file of
                 the pinned name the pinned object, and what are its version
                 number and its head revision (printed as a whole SHA-256)? No
                 byte of the file is read, BigQuery is not asked, and the run
                 gives no verdict on the backup. A reviewed change then writes
                 the two values into the pin.
    (no flag)    THE VERIFICATION. It is refused while the pin lacks the
                 store's version number or its head revision.

THE VERIFICATION, IN ORDER
    Steps 1 and 2 stop the run. From step 3 on every check runs and every
    fault is listed, so that one run says all there is to say - except that
    without the ledger's headings no row can be compared, and the run stops.
      1. THE OBJECT. The store's listing is read to its last page; a listing the
         store calls incomplete is refused. Exactly one file has the pinned
         name, and it is the pinned object: the digest of its id, its size, its
         creation time, a last change equal to its creation, its version number
         and its head revision. ANOTHER OBJECT IS NOT DOWNLOADED.
      2. THE BYTES, read once and never past the pinned size: the size and the
         whole SHA-256 are the pinned ones, and the SHA-256 and the MD5 equal
         the store's own where the store gives them. OTHER BYTES ARE NOT OPENED
         AS A WORKBOOK.
      3. THE TAB, as the file holds it, read twice. Once without the workbook
         library, row by row of the tab's own part: every row numbered once and
         in order, every cell placed once, in order, on its own row - so that
         the library cannot drop a row or a cell unseen. Once with the library,
         every row, whatever size the sheet declares. Exactly the ledger's 29
         headings; no formula, no error cell, no warning of the reader that
         is not known to be harmless; no row after an empty row; no value
         beyond the 29 columns; one cut and no repeated key per plan date; and
         every row in the ledger's form (scripts/plan_ledger_shape.py: exact
         dates and clocks, whole ranks and quantities, plain numbers, a known
         kind, a symbol), with no plan date under a later one. NO FORGIVING
         READER IS USED ANYWHERE: each cell is what the Daily Plan writes,
         exactly, or it is a fault.
         The pinned plan dates, the pinned number of rows and the pinned
         diagnostic rows: every row is a pick or a pipeline row that the plan
         table holds, or a diagnostic row that the pin counts.
      4. THE PINNED DAY is whole (its rows and its picks).
      5. THE PLAN TABLE. The backup's pick and pipeline rows are exactly the
         keys of the table's pinned snapshot - taken before the backup was
         made, named by its date, its capture time and its run - no key more,
         none less, none twice, and the pinned number of them on both sides.
         The cells as written are compared: cut time, cut quality and currency
         are equal as text (a currency the table had to guess is a
         difference); rank and quantity are equal exactly; entry, zone and stop
         are equal by the plan's own rule for a number the workbook shows; the
         labels are equal by digest.
      6. THE RECEIPTS. Each pinned session has exactly one receipt body that
         both expected seals name, by its id and its digest; the body's digest
         is its own, its id is the one its day and digest give, it says the
         pinned session, the pinned class and the pinned kind - exactly, not
         "anything but of record" - and it was written before its seals. A
         seal that names no body, a second seal of a kind or a second sealed
         body is a fault. A body that no seal names does not count and is
         counted apart. The body's layout is the ledger's: 28 headings, each
         compared by itself, and rows of 28 cells that are JSON strings. The
         backup's rows of the day are the rows the receipt froze at the cut, in
         their order, in all 24 columns that no later run writes, and the
         receipt's own later columns are blank. Text is compared by digest.
         A number is compared only when BOTH cells are plain numbers as
         written - no comma, no leading zero, on either side - and then
         exactly for rank and quantity and by the plan's own rule for a shown
         number otherwise. All pinned sessions must reconcile, with the pinned
         number of rows.
    The log carries counts and digests only: no name of a share, no price, no
    label, no row. Of a receipt NOTHING LEAVES BIGQUERY AS TEXT BUT PLAIN
    NUMBERS: its cut rows are projected only when its layout is the ledger's,
    every text cell and every cell that ordinary research does not read comes
    as a digest, and a cell at a number's place that is no plain number comes
    as a digest too. Of the plan table: keys and labels as digests.

WHAT A PASS DOES NOT SHOW
    The receipts are the only second record of 11 of the 13 columns the plan
    table does not keep, and only for the pinned sessions. For every other day
    those 11 are shown to be present and in form, not to be right. Last Price
    and Filled are written by later runs: nothing verifies them on any day,
    and the same holds for Status, Status Reason and Status At. A diagnostic
    row has no second record at all: it is shown to be in form and counted.
    The receipts are taken as sealed, not as proved: the proof rule is about
    the authority of a decision inside the window before the open, which a
    record of the cut rows does not need. And a pass is a fact about one run
    of this script: until it has run, nothing is verified.

SAFETY
    - The store is reached through a session that refuses every method but GET:
      no folder can be created and no file changed, copied, moved or deleted.
      (Signing in is the auth library's own request to Google's token service.)
    - BigQuery is asked two SELECTs (scripts/evidence_board.bq_query refuses
      anything else; each is a query job). Nothing in the dataset is created
      or changed.
    - The workbook itself is not opened: no tab of it is read or written and
      _Run_Log gets no line. The restore test of scripts/backup_workbook.py is
      not used: that entry point can create a folder and append to _Run_Log.
    - The downloaded copy lives in the runner's temporary directory and is
      removed when the run ends. It is never uploaded as an artifact.
    - Whatever is said while the workbook is opened and read is caught and
      counted, never printed: a warning of the library can quote a cell. Only
      what stands on an explicit list is a note: the library's own words
      about a file's styles and extensions (HARMLESS, matched whole, in the
      library's own category), and the interpreter's ResourceWarning - its
      notice that this process left a file or a connection of its own to the
      collector, raised wherever the program happens to be and never about
      the workbook. Every other warning, of any category, withholds the
      verification, and the log names where it was raised, never its text.
      The library is loaded before the recording starts: what an import
      says is about the installation, not about the file.
    - Exit 0 = the act asked for was done and every check of it passed;
      1 = at least one check did not; 2 = it could not be read, or the act
      is refused.

ENV
    TFB_BACKUP_OAUTH_CLIENT_ID, TFB_BACKUP_OAUTH_CLIENT_SECRET,
    TFB_BACKUP_OAUTH_REFRESH_TOKEN (the backup's own drive.file grant),
    GOOGLE_SHEETS_CREDENTIALS (for the two SELECTs), TFB_BQ_PROJECT,
    TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION (default US),
    GITHUB_SHA (printed: the commit that ran).
================================================================================
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import re
import sys
import tempfile
import warnings
import zipfile
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import plan_ledger_shape as S      # noqa: E402 - the ledger's columns and what a row may hold
from scripts import plan_publication as PP      # noqa: E402 - read only: the plan's rule for a cell, the name of a receipt

__version__ = "1.0.0"
SCRIPT = "plan_ledger_backup_verify"
PIN_PATH = "config/plan_ledger_backup_pin_v1.json"
DRIVE_FILES = "https://www.googleapis.com/drive/v3/files"
DRIVE_FIELDS = "nextPageToken,incompleteSearch,files(id,name,size,md5Checksum,sha256Checksum,version,headRevisionId,createdTime,modifiedTime)"
LIST_PAGES = 20                                                     # a listing by exact name that does not end in this many pages is refused
LEDGER_HEADINGS, WIDTH, COL = S.LEDGER_HEADINGS, S.WIDTH, S.COL
CUT_WIDTH = PP.COLUMNS                                              # a receipt holds the first 28 columns: all but Filled
MAX_ROWS = 2100                                                     # the ledger keeps at most 2,000 rows
PIN_KEYS = ("version", "name", "file_id_sha256", "size", "created_time", "modified_time", "sha256", "ledger", "evidence")
DISCOVERED = ("store_version", "head_revision_sha256")             # known from the store alone: the discovery prints them, a reviewed change pins them
# the plan table's cut fields and the ledger column each was read from
PLAN_TEXT = (("cut_at", "Cut At (Riyadh)"), ("cut_quality", "Cut Quality"), ("ccy", "Ccy"))
PLAN_WHOLE = (("rank", "Rank"), ("qty", "Qty"))
PLAN_SHOWN = (("entry", "Entry"), ("zone_low", "Zone Low"), ("zone_high", "Zone High"), ("stop", "Stop"))
PLAN_FIELDS = tuple(f for f, _column in PLAN_TEXT + PLAN_WHOLE + PLAN_SHOWN) + ("labels",)
REHEARSAL = "rehearsal-"                                            # scripts/decision_receipt.REHEARSAL: how the kinds of a rehearsal begin
CLASSES = ("rehearsal", "of record")                                # the two classes a receipt is written with
# What the workbook library may say about a file's dress - its styles, its extensions - and never about a cell's value: the four
# of its 3.1.5 source that a read can raise about dress. Its other warnings - a sheet left out, a cell that is no date, a name or a
# relation it cannot place - are not here, and a warning that is not on this list withholds the verification: it may be about a
# conversion or about something that was lost.
HARMLESS = (
    re.compile(r"Workbook contains no default style, apply openpyxl's default"),
    re.compile(r"Workbook contains no stylesheet, using openpyxl's defaults"),
    re.compile(r"(?:Conditional Formatting|Data Validation|Ignored Error|Protected Range|Slicer List|Sparkline Group|Timeline Ref|Web Extension|Unknown)"
               r" extension is not supported and will be removed"),       # the library's own nine names of a sheet's extensions, and no other word
    re.compile(r"Failed to load a conditional formatting rule\. It will be discarded\. Cause: .{0,400}", re.S),
)
_HEX = re.compile(r"[0-9a-f]+")
_STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")
_WORD = re.compile(r"[a-z][a-z_-]{0,40}")
_TABLE_WHOLE = re.compile(r"-?(?:0|[1-9][0-9]{0,17})")                                    # an INTEGER as BigQuery answers it
_TABLE_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,17})?(?:[eE][-+]?[0-9]{1,3})?")   # a FLOAT as BigQuery answers it
_MAIN = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_SHEET_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
_RELATION = "{http://schemas.openxmlformats.org/package/2006/relationships}Relationship"
_CELL_AT = re.compile(r"([A-Z]{1,3})([1-9][0-9]{0,6})")


class Unreadable(RuntimeError):
    """The backup or the evidence could not be read, or the act is refused (exit 2): nothing was checked."""


def _out(msg: str) -> None:
    print("[%s v%s] %s" % (SCRIPT, __version__, msg), flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha_text(v: Any) -> str:
    return sha(("" if v is None else str(v)).encode("utf-8"))


def _is_hex(v: Any, n: int) -> bool:
    return isinstance(v, str) and len(v) == n and bool(_HEX.fullmatch(v))


def _count(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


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
    if not (isinstance(pin["name"], str) and pin["name"].strip() == pin["name"] != ""):
        raise ValueError("the pin names no file")
    if led.get("tab") != S.LEDGER_TAB or tuple(led.get("headings") or ()) != LEDGER_HEADINGS:
        raise ValueError("the pin's tab or its headings are not the ledger's")
    day, cover, diag = led.get("required_day") or {}, led.get("coverage") or {}, led.get("diagnostic_rows")
    if not (S.is_day(day.get("plan_date")) and _count(day.get("rows")) and isinstance(day.get("picks"), int) and 0 <= day["picks"] <= day["rows"]):
        raise ValueError("the pin names no required day")
    if not (S.is_day(cover.get("first")) and S.is_day(cover.get("last")) and cover["first"] <= day["plan_date"] <= cover["last"] and _count(cover.get("plan_dates"))):
        raise ValueError("the pin names no plan dates that hold its required day")
    if not (isinstance(diag, dict) and all(S.is_day(d) and cover["first"] <= d <= cover["last"] and _count(n) for d, n in diag.items()) and _count(led.get("physical_rows"))):
        raise ValueError("the pin does not count the ledger's rows and its diagnostic rows")
    if not (_count(pin["size"]) and _is_hex(pin["sha256"], 64) and _is_hex(pin["file_id_sha256"], 64) and pin["created_time"] and pin["modified_time"]):
        raise ValueError("the pin's size, times or digests are not whole")
    if ("md5" in pin and not _is_hex(pin["md5"], 32)) or ("head_revision_sha256" in pin and not _is_hex(pin["head_revision_sha256"], 64)) \
            or ("store_version" in pin and not (isinstance(pin["store_version"], str) and pin["store_version"].isdigit())):
        raise ValueError("the pin's MD5, version number or head revision digest is not whole")
    table, rec = ev.get("plan_table") or {}, ev.get("receipts") or {}
    if not (S.is_day(table.get("snapshot_date")) and isinstance(table.get("captured_at"), str) and _STAMP.fullmatch(table["captured_at"])
            and isinstance(table.get("run_id"), str) and table["run_id"].isdigit() and _count(table.get("keys"))):
        raise ValueError("the pin does not name the plan table's snapshot by its date, its capture time, its run and its keys")
    sessions, seals = rec.get("sessions"), rec.get("seal_kinds")
    if not (isinstance(sessions, list) and sessions and all(S.is_day(s) for s in sessions) and len(set(sessions)) == len(sessions)
            and isinstance(seals, list) and len(seals) == 2 and len(set(seals)) == 2 and all(isinstance(k, str) and _WORD.fullmatch(k) for k in seals)
            and rec.get("doc_class") in CLASSES and isinstance(rec.get("doc_kind"), str) and _WORD.fullmatch(rec["doc_kind"])
            and rec.get("body_kind") == ("" if rec["doc_class"] == "of record" else REHEARSAL) + rec["doc_kind"] and _count(rec.get("rows"))):
        raise ValueError("the pin does not name the receipts: their sessions, the body's class and kind, the two seal kinds and the rows")
    if led["physical_rows"] != table["keys"] + sum(diag.values()):
        raise ValueError("the pin's rows are not its plan-table keys and its diagnostic rows together")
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
    """The one file of that name in the store's whole listing. Raises Unreadable on a refusal, an incomplete listing, a listing
    that does not end, none, or more than one."""
    q = "name='%s' and trashed=false" % name.replace("\\", "\\\\").replace("'", "\\'")
    hits: List[Dict[str, Any]] = []
    token = None
    for _page in range(LIST_PAGES):
        params = {"q": q, "fields": DRIVE_FIELDS, "pageSize": 100, "corpora": "user", "spaces": "drive"}
        if token:
            params["pageToken"] = token
        resp = sess.get(DRIVE_FILES, params=params, timeout=60)
        if getattr(resp, "status_code", 500) != 200:
            raise Unreadable("the store refused the listing (HTTP %s)" % getattr(resp, "status_code", "?"))
        body = resp.json() or {}
        if body.get("incompleteSearch"):
            raise Unreadable("the store calls its listing incomplete: a file of the pinned name may be missing from it")
        hits += [f for f in body.get("files") or [] if f.get("name") == name]
        token = body.get("nextPageToken")
        if not token:
            break
    else:
        raise Unreadable("the store's listing did not end in %d pages" % LIST_PAGES)
    if len(hits) != 1:
        raise Unreadable("the store lists %d file(s) of the pinned name; exactly one is needed" % len(hits))
    return hits[0]


def revision_digest(meta: Dict[str, Any]) -> str:
    """The head revision as a whole SHA-256 ('' when the store gives none): its id is the store's, its digest may be printed."""
    return sha_text(meta["headRevisionId"]) if meta.get("headRevisionId") else ""


def identity_faults(meta: Dict[str, Any], pin: Dict[str, Any], discover: bool = False) -> List[str]:
    """PURE: is the listed file the pinned object, unchanged since it was made? A discovery does not yet know the version and the revision."""
    faults = []
    if sha_text(meta.get("id") or "") != pin["file_id_sha256"]:
        faults.append("the file of that name is another object than the pinned one")
    if str(meta.get("size") or "") != str(pin["size"]):
        faults.append("the store's size is not the pinned size")
    if meta.get("createdTime") != pin["created_time"]:
        faults.append("the creation time is not the pinned one")
    if meta.get("modifiedTime") != pin["modified_time"] or meta.get("modifiedTime") != meta.get("createdTime"):
        faults.append("the file was changed after it was made")
    if meta.get("sha256Checksum") and meta["sha256Checksum"] != pin["sha256"]:
        faults.append("the store's SHA-256 is not the pinned one")
    if meta.get("md5Checksum") and meta["md5Checksum"] != pin.get("md5", meta["md5Checksum"]):
        faults.append("the store's MD5 is not the pinned one")
    if not discover:
        if str(meta.get("version") or "") != str(pin.get("store_version")):
            faults.append("the store's version is not the pinned one")
        if revision_digest(meta) != pin.get("head_revision_sha256"):
            faults.append("the head revision is not the pinned one")
    return faults


def download(sess: Any, file_id: str, dest: Path, limit: int, chunk: int = 1 << 20) -> Tuple[int, str, str]:
    """The file's bytes, once, into dest - never past `limit`, the pinned size. Returns (size, sha256, md5)."""
    resp = sess.get("%s/%s" % (DRIVE_FILES, file_id), params={"alt": "media", "supportsAllDrives": "true"}, stream=True, timeout=900)
    if getattr(resp, "status_code", 500) != 200:
        raise Unreadable("the store refused the download (HTTP %s)" % getattr(resp, "status_code", "?"))
    h256, h5, size = hashlib.sha256(), hashlib.md5(), 0          # noqa: S324 - md5 only to compare with the store's
    with open(dest, "wb") as out:
        for part in resp.iter_content(chunk):
            if part:
                size += len(part)
                if size > limit:
                    raise Unreadable("the store sent more bytes than the pinned size: the reading was stopped")
                out.write(part)
                h256.update(part)
                h5.update(part)
    return size, h256.hexdigest(), h5.hexdigest()


def content_faults(size: int, sha256: str, md5: str, meta: Dict[str, Any], pin: Dict[str, Any]) -> List[str]:
    """PURE: are the bytes read the pinned bytes, and the ones the store says it holds?"""
    faults = []
    if size != pin["size"]:
        faults.append("the bytes read are not the pinned size")
    if sha256 != pin["sha256"]:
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
def _column(letters: str) -> int:
    n = 0
    for ch in letters:
        n = n * 26 + ord(ch) - 64
    return n


def sheet_part(archive: zipfile.ZipFile, tab: str) -> str:
    """The name, inside the file, of the tab's own part."""
    book = ElementTree.fromstring(archive.read("xl/workbook.xml"))
    ids = [e.get(_SHEET_ID) for e in book.iter(_MAIN + "sheet") if e.get("name") == tab]
    links = ElementTree.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
    targets = [e.get("Target") or "" for e in links.iter(_RELATION) if len(ids) == 1 and ids[0] and e.get("Id") == ids[0]]
    if len(targets) != 1 or not targets[0]:
        raise Unreadable("the file names %d tab(s) of the ledger's name and %d part(s) for it" % (len(ids), len(targets)))
    return targets[0].lstrip("/") if targets[0].startswith("/") else posixpath.normpath(posixpath.join("xl", targets[0]))


def grid_order(path: Path, tab: str) -> Dict[str, int]:
    """The tab's own part read row by row WITHOUT the workbook library: {"parts": its row elements, "rows_out": rows numbered out of
    order or twice, "cells_out": cells placed out of order, twice or on another row}. The library keeps one of two rows of a number and
    drops a cell that stands after its row's last one: with both counts at zero it can have dropped nothing. Raises Unreadable - with the
    kind of the fault, never its text."""
    out = {"parts": 0, "rows_out": 0, "cells_out": 0}
    try:
        with zipfile.ZipFile(str(path)) as archive:
            with archive.open(sheet_part(archive, tab)) as part:
                last = 0
                for _event, el in ElementTree.iterparse(part):
                    if el.tag != _MAIN + "row":
                        continue
                    number = el.get("r") or ""
                    n = int(number) if number.isdigit() and len(number) < 8 else 0
                    out["parts"] += 1
                    out["rows_out"] += n <= last
                    last = max(last, n)
                    column = 0
                    for cell in el.findall(_MAIN + "c"):
                        m = _CELL_AT.fullmatch(cell.get("r") or "")
                        at = _column(m.group(1)) if m and int(m.group(2)) == n else 0
                        out["cells_out"] += at <= column
                        column = max(column, at)
                    el.clear()
    except Unreadable:
        raise
    except Exception as e:  # noqa: BLE001 - its kind, never its text
        raise Unreadable("the ledger tab's own part could not be read (%s)" % type(e).__name__) from None
    return out


def housekeeping(w: Any) -> bool:
    """Is this the interpreter's notice that the process left a file or a connection of its own to the collector? It is raised when
    the collector runs - wherever the program happens to be - and says nothing about the workbook; the library raises none."""
    category = getattr(w, "category", None)
    return isinstance(category, type) and issubclass(category, ResourceWarning)


def harmless(w: Any) -> bool:
    """Is this warning on the explicit list: the library's own words about a file's dress - in its own category, matched whole - or
    the interpreter's housekeeping?"""
    return housekeeping(w) or (getattr(w, "category", None) is UserWarning
                               and any(known.fullmatch(str(getattr(w, "message", ""))) for known in HARMLESS))


def warned_at(w: Any) -> str:
    """Where a warning was raised - its kind and the library's own file and line - and never what it says: its text can quote a cell."""
    place = Path(str(getattr(w, "filename", "") or "unknown"))
    return "%s at %s/%s:%s" % (getattr(getattr(w, "category", None), "__name__", "Warning"), place.parent.name, place.name, getattr(w, "lineno", 0))


def read_ledger(path: Path, tab: str) -> Tuple[List[Any], List[List[Any]], Dict[str, Any]]:
    """(headings, rows as the file holds them, what was seen) of the ledger tab. Every row the file holds is read, whatever size the
    sheet declares. Whatever is said while it is opened and read is caught and counted, never printed: the library's words about a
    file's dress as a note, the interpreter's housekeeping apart, anything else as a warning with the place it was raised at.
    Raises Unreadable - with the kind of the fault, never its text - when the file is no workbook, holds no such tab or cannot be
    read to its end."""
    seen: Dict[str, Any] = {"tabs": 0, "state": "", "after_gap": 0, "beyond": 0, "over": 0, "formulas": 0, "errors": 0,
                            "warnings": 0, "warned_at": [], "notes": 0, "housekeeping": 0}
    head: List[Any] = []
    rows: List[List[Any]] = []
    try:
        from openpyxl import load_workbook                  # noqa: PLC0415 - only a run that opens a backup needs it; loaded before
    except Exception as e:  # noqa: BLE001                  # the recording starts: an import speaks of the installation, not the file
        raise Unreadable("the workbook library could not be loaded (%s)" % type(e).__name__) from None
    with warnings.catch_warnings(record=True) as said:
        warnings.simplefilter("always")
        try:
            book = load_workbook(str(path), read_only=True, data_only=False)
        except Exception as e:  # noqa: BLE001 - its kind, never its text
            raise Unreadable("the backup could not be opened as a workbook (%s)" % type(e).__name__) from None
        try:
            names = list(book.sheetnames)
            seen["tabs"] = len(names)
            if tab not in names:
                raise Unreadable("the backup holds %d tab(s) and none is the ledger tab" % len(names))
            sheet = book[tab]
            seen["state"] = str(getattr(sheet, "sheet_state", "") or "visible")
            sheet.reset_dimensions()                        # the size a sheet declares can hide rows: read what the file holds
            gap = False
            for n, cells in enumerate(sheet.iter_rows()):
                values = []
                for cell in cells:
                    kind = getattr(cell, "data_type", "n")
                    seen["formulas"] += kind == "f"
                    seen["errors"] += kind == "e"
                    values.append(getattr(cell, "value", None))
                if n == 0:
                    head = list(values)
                    while head and S.blank(head[-1]):
                        head.pop()
                    continue
                seen["beyond"] += any(not S.blank(v) for v in values[WIDTH:])
                values = (values + [None] * WIDTH)[:WIDTH]
                if all(S.blank(v) for v in values):
                    gap = True
                    continue
                seen["after_gap"] += gap
                if len(rows) >= MAX_ROWS:
                    seen["over"] += 1
                    continue
                rows.append(values)
        except Unreadable:
            raise
        except Exception as e:  # noqa: BLE001 - a cell the library cannot convert: its kind, never its text
            raise Unreadable("the ledger tab could not be read to its end (%s)" % type(e).__name__) from None
        finally:
            book.close()
        unknown = [w for w in said if not harmless(w)]
        seen["housekeeping"] = sum(1 for w in said if housekeeping(w))
        seen["notes"], seen["warnings"] = len(said) - len(unknown) - seen["housekeeping"], len(unknown)
        seen["warned_at"] = sorted({warned_at(w) for w in unknown})[:5]
    return head, rows, seen


def text_of(v: Any) -> str:
    return "" if v is None else str(v)


def ledger_digest(rows: Sequence[Sequence[Any]]) -> str:
    """One digest of the whole ledger as read: every row, every one of the 29 cells, as text."""
    return sha(json.dumps([[text_of(c) for c in r] for r in rows], ensure_ascii=False, separators=(",", ":")).encode("utf-8"))


def ledger_faults(head: Sequence[Any], rows: Sequence[Sequence[Any]], seen: Dict[str, Any], need: Dict[str, Any]) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: the tab's form and its rows against the pin's ledger section. `seen` = what both readings of the tab saw. Returns
    (faults, counts for the log)."""
    faults: List[str] = list(S.head_faults(head))
    for key, words in (("rows_out", "%d row(s) of the tab's own part are numbered out of order or twice"),
                       ("cells_out", "%d cell(s) of the tab's own part are placed out of order, twice or on another row"),
                       ("formulas", "%d cell(s) hold a formula"), ("errors", "%d cell(s) hold an error"),
                       ("after_gap", "%d row(s) stand after an empty row"),
                       ("beyond", "%d row(s) hold a value beyond the 29 columns"),
                       ("over", "%d row(s) stand beyond the " + str(MAX_ROWS) + " a ledger can hold")):
        if seen.get(key):
            faults.append(words % seen[key])
    if seen.get("warnings"):
        faults.append("the reader gave %d warning(s) that are not known to be harmless: %s" % (seen["warnings"], "; ".join(seen.get("warned_at") or []) or "place unknown"))
    if seen.get("parts", 0) < 1 + len(rows) + seen.get("over", 0):
        faults.append("the two readings of the tab do not agree: %d row(s) in its own part, %d read by the library" % (seen.get("parts", 0), 1 + len(rows) + seen.get("over", 0)))
    form, _by = S.form_faults(rows)
    faults += form + S.order_faults(rows) + S.grid_faults(rows)
    days = sorted({r[COL["Plan Date"]] for r in rows if S.is_day(r[COL["Plan Date"]])})
    kinds = Counter(r[COL["Kind"]] if isinstance(r[COL["Kind"]], str) else "" for r in rows)
    diagnostic = Counter(r[COL["Plan Date"]] for r in rows if r[COL["Kind"]] == S.DIAGNOSTIC and S.is_day(r[COL["Plan Date"]]))
    counts = {"rows": len(rows), "days": len(days), "first": days[0] if days else "", "last": days[-1] if days else "",
              "picks": kinds.get("PICK", 0), "pipeline": kinds.get("PIPELINE", 0), "diagnostic": kinds.get(S.DIAGNOSTIC, 0),
              "other": len(rows) - sum(kinds.get(k, 0) for k in S.KINDS),
              "filled": {name: sum(1 for r in rows if not S.blank(r[COL[name]])) for name in S.CUT_COLUMNS}}
    cover = need["coverage"]
    if (counts["first"], counts["last"], counts["days"]) != (cover["first"], cover["last"], cover["plan_dates"]):
        faults.append("the ledger runs from %s to %s over %d plan date(s); %s to %s over %d are needed"
                      % (counts["first"] or "no day", counts["last"] or "no day", counts["days"], cover["first"], cover["last"], cover["plan_dates"]))
    if len(rows) != need["physical_rows"]:
        faults.append("the ledger holds %d row(s); %d are needed" % (len(rows), need["physical_rows"]))
    if dict(diagnostic) != need["diagnostic_rows"]:
        faults.append("the diagnostic rows are not the pinned ones: %d on %d plan date(s), %d on %d are needed"
                      % (sum(diagnostic.values()), len(diagnostic), sum(need["diagnostic_rows"].values()), len(need["diagnostic_rows"])))
    return faults, counts


def day_faults(rows: Sequence[Sequence[Any]], need: Dict[str, Any]) -> Tuple[List[str], Tuple[int, int]]:
    """PURE: is the pinned day whole - its rows, and its picks among them?"""
    of_day = [r for r in rows if r[COL["Plan Date"]] == need["plan_date"]]
    picks = sum(1 for r in of_day if r[COL["Kind"]] == "PICK")
    if (len(of_day), picks) != (need["rows"], need["picks"]):
        return ["the pinned day holds %d row(s) and %d pick(s); %d and %d are needed" % (len(of_day), picks, need["rows"], need["picks"])], (len(of_day), picks)
    return [], (len(of_day), picks)


# ------------------------------------------------------------------------------------------------------------------
# the private plan table
# ------------------------------------------------------------------------------------------------------------------
def plan_key(plan_date: Any, kind: Any, symbol: Any) -> str:
    """A row's key as a digest: BigQuery computes the same, so no name leaves it."""
    return sha_text("%s|%s|%s" % (plan_date, kind, symbol))


def sql_plan_table(ds: str, table: Dict[str, Any]) -> str:
    """Per key (as a digest of plan date, kind and symbol): what one snapshot of the plan table - named by its date, its capture time
    and its run - holds of the cut's own fields. The labels leave as a digest."""
    if not (S.is_day(table.get("snapshot_date")) and _STAMP.fullmatch(str(table.get("captured_at"))) and str(table.get("run_id")).isdigit()):
        raise ValueError("not a snapshot's date, capture time and run")
    return ("SELECT TO_HEX(SHA256(CONCAT(CAST(plan_date AS STRING), '|', kind, '|', symbol))) AS k, COUNT(*) AS n, ANY_VALUE(cut_at) AS cut_at, "
            "ANY_VALUE(cut_quality) AS cut_quality, ANY_VALUE(`rank`) AS `rank`, ANY_VALUE(ccy) AS ccy, ANY_VALUE(entry) AS entry, "
            "ANY_VALUE(zone_low) AS zone_low, ANY_VALUE(zone_high) AS zone_high, ANY_VALUE(qty) AS qty, ANY_VALUE(stop) AS stop, "
            "TO_HEX(SHA256(IFNULL(ANY_VALUE(labels), ''))) AS labels "
            "FROM `%s.paper_book_plans` WHERE snapshot_date = '%s' AND captured_at = TIMESTAMP '%s' AND run_id = '%s' GROUP BY k"
            % (ds, table["snapshot_date"], table["captured_at"], table["run_id"]))


def same_whole(mine: Any, theirs: Any) -> bool:
    """Both empty, or the cell as written holds a whole number and it is the table's, exactly (the plan's own rule for shares:
    scripts/plan_publication.same_cell with exact=True). Nothing is rounded: 40.0000003 is not 40. The table's side is read as
    strictly: NULL, or an INTEGER as BigQuery answers it."""
    if S.blank(mine) or theirs is None:
        return S.blank(mine) and theirs is None
    a = S.integer_of(mine)
    return a is not None and isinstance(theirs, str) and bool(_TABLE_WHOLE.fullmatch(theirs)) and PP.same_cell(a, theirs, exact=True)


def same_shown(mine: Any, theirs: Any) -> bool:
    """Both empty, or the cell as written is a plain number and it is the table's by the plan's own rule for a number the workbook
    shows (scripts/plan_publication.same_cell): the table was filled from the cells as shown, about ten digits; a cell that is still a
    number holds more. A cell that is not a plain number ("12.75x") is the same as nothing. The table's side is read as strictly:
    NULL, or a FLOAT as BigQuery answers it."""
    if S.blank(mine) or theirs is None:
        return S.blank(mine) and theirs is None
    return S.number_of(mine) is not None and isinstance(theirs, str) and bool(_TABLE_NUMBER.fullmatch(theirs)) and PP.same_cell(mine, theirs)


def same_text(mine: Any, theirs: Any) -> bool:
    """A text cell as written against the table's text: NULL is the empty cell, and nothing but text is text."""
    return (theirs is None or isinstance(theirs, str)) and isinstance(mine, (str, type(None))) and (mine or "") == (theirs or "")


def plan_table_faults(rows: Sequence[Sequence[Any]], evidence: Iterable[Dict[str, Any]], keys: int) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: the backup's pick and pipeline rows - the cells as written, read by the strict rules - against the plan table's pinned
    snapshot: the same keys, the pinned number of them on both sides, the same cut fields. Returns (faults, counts). A fault names
    no share: counts only."""
    mine: Dict[str, List[Sequence[Any]]] = {}
    for r in rows:
        if r[COL["Kind"]] in S.PLAN_KINDS:
            mine.setdefault(plan_key(r[COL["Plan Date"]], r[COL["Kind"]], r[COL["Symbol"]]), []).append(r)
    theirs: Dict[str, Dict[str, Any]] = {}
    twice_there = malformed = 0
    for e in evidence:
        if not (isinstance(e, dict) and _is_hex(e.get("k"), 64) and _is_hex(e.get("labels"), 64) and isinstance(e.get("n"), (str, int))
                and not isinstance(e.get("n"), bool) and _TABLE_WHOLE.fullmatch(str(e["n"]))):
            malformed += 1
            continue
        twice_there += int(e["k"] in theirs or str(e["n"]) != "1")
        theirs[e["k"]] = e
    twice_here = sum(1 for v in mine.values() if len(v) > 1)
    only_mine, only_theirs = set(mine) - set(theirs), set(theirs) - set(mine)
    differ = dict.fromkeys(PLAN_FIELDS, 0)
    for k in set(mine) & set(theirs):
        r, e = mine[k][0], theirs[k]
        for f, column in PLAN_TEXT:
            differ[f] += int(not same_text(r[COL[column]], e.get(f)))
        for f, column in PLAN_WHOLE:
            differ[f] += int(not same_whole(r[COL[column]], e.get(f)))
        for f, column in PLAN_SHOWN:
            differ[f] += int(not same_shown(r[COL[column]], e.get(f)))
        differ["labels"] += int(sha_text(text_of(r[COL["Labels"]]).strip()) != e["labels"])
    faults: List[str] = []
    if malformed:
        faults.append("%d row(s) of the plan table's answer are malformed: no key digest, no labels digest or no count" % malformed)
    if twice_here:
        faults.append("%d plan date-kind-name key(s) stand twice in the backup" % twice_here)
    if twice_there:
        faults.append("%d plan date-kind-name key(s) stand twice in the plan table's snapshot" % twice_there)
    if len(mine) != keys or len(theirs) != keys:
        faults.append("the backup holds %d distinct pick and pipeline key(s) and the plan table's snapshot %d; %d are needed on both sides" % (len(mine), len(theirs), keys))
    if only_mine or only_theirs:
        faults.append("the keys are not the plan table's: %d only in the backup, %d only in the table" % (len(only_mine), len(only_theirs)))
    if any(differ.values()):
        faults.append("cut fields differ from the plan table: " + ", ".join("%s %d" % (f, differ[f]) for f in PLAN_FIELDS if differ[f]))
    return faults, {"mine": len(mine), "theirs": len(theirs), "matched": len(set(mine) & set(theirs)), "differ": differ}


# ------------------------------------------------------------------------------------------------------------------
# the sealed decision receipts
# ------------------------------------------------------------------------------------------------------------------
# the receipt cells that leave BigQuery as digests only: every text cell, and every cell that ordinary research does not read
HASHED_OFFSETS: Tuple[int, ...] = tuple(i for i, h in enumerate(LEDGER_HEADINGS[:CUT_WIDTH]) if h in S.TEXT_COLUMNS or h in S.PROTECTED)
BLANK_OFFSETS: Tuple[int, ...] = tuple(i for i, h in enumerate(LEDGER_HEADINGS[:CUT_WIDTH]) if h in S.MUTABLE)     # what a cut leaves blank
# scripts/plan_ledger_shape's plain number, or nothing, as BigQuery reads it: only a cell of this form leaves BigQuery as text
PLAIN_OR_EMPTY = r"^(-?(0|[1-9][0-9]{0,14})([.][0-9]{1,15})?)?$"
EMPTY = sha(b"")                                                    # the digest of an empty cell
RECEIPT_FLAGS = ("whole", "session_ok", "class_ok", "kind_ok", "plan_date_ok", "state_ok")
RECEIPT_COUNTS = ("head_n", "head_off", "cut_n", "rows_off", "cells_off")


def sql_receipts(ds: str, need: Dict[str, Any]) -> str:
    """Every body and seal row of the pinned sessions. Of a body NOTHING LEAVES BIGQUERY AS TEXT BUT PLAIN NUMBERS:
      - whether its digest is its own, and whether it says the pinned session, class, kind, plan date and a cut - as truth values;
      - its layout, counted: the headings (their number, and how many are not the ledger's own, each compared by itself), the rows,
        the rows that do not hold 28 cells, and the cells that are not JSON strings;
      - its cut rows ONLY WHEN THAT LAYOUT IS THE LEDGER'S, and then each cell of HASHED_OFFSETS as a SHA-256 and each other cell
        as written only when it is a plain number or empty - else as a SHA-256 too. So no layout, expected or not, of a sealed or
        of an abandoned body, can carry a name, a label or a status out through a number's place."""
    sessions, klass, kind = need.get("sessions"), need.get("doc_class"), need.get("doc_kind")
    if not (isinstance(sessions, list) and sessions and all(S.is_day(d) for d in sessions)):
        raise ValueError("not a list of days")
    if klass not in CLASSES or not (isinstance(kind, str) and _WORD.fullmatch(kind)):
        raise ValueError("not a receipt's class and kind")
    value = "JSON_VALUE(c, '$')"
    cell = "IF(o IN (%s) OR NOT REGEXP_CONTAINS(%s, r'%s'), TO_HEX(SHA256(%s)), %s)" % (", ".join(str(o) for o in HASHED_OFFSETS), value, PLAIN_OR_EMPTY, value, value)
    cut_rows = ("TO_JSON_STRING(ARRAY(SELECT AS STRUCT ARRAY(SELECT %s FROM UNNEST(JSON_QUERY_ARRAY(x, '$')) AS c WITH OFFSET o ORDER BY o) AS c "
                "FROM UNNEST(cut) AS x WITH OFFSET p ORDER BY p))" % cell)
    layout = "head_n = %d AND head_off = 0 AND rows_off = 0 AND cells_off = 0" % CUT_WIDTH
    flags = (("whole", "TO_HEX(SHA256(body)) = sha256"), ("session_ok", "JSON_VALUE(body, '$.session') = session"),
             ("class_ok", "JSON_VALUE(body, '$.class') = '%s'" % klass), ("kind_ok", "JSON_VALUE(body, '$.kind') = '%s'" % kind),
             ("plan_date_ok", "JSON_VALUE(body, '$.evidence.publication.plan_date') = session"),
             ("state_ok", "JSON_VALUE(body, '$.evidence.publication.cut.state') = 'cut'"))
    assert tuple(f for f, _e in flags) == RECEIPT_FLAGS
    said = ", ".join(["IF(row_kind = 'body', IFNULL(%s, FALSE), NULL) AS %s" % (expr, name) for name, expr in flags]
                     + ["IF(row_kind = 'body', %s, NULL) AS %s" % (name, name) for name in RECEIPT_COUNTS]
                     + ["IF(row_kind = 'body' AND %s, %s, NULL) AS cut_rows" % (layout, cut_rows)])
    return ("WITH r AS (SELECT CAST(session AS STRING) AS session, row_kind, kind, receipt_id, sha256, UNIX_MICROS(written_at) AS written_at, body, "
            "JSON_QUERY_ARRAY(body, '$.evidence.publication.cut.original.header') AS head, "
            "JSON_QUERY_ARRAY(body, '$.evidence.publication.cut.original.rows') AS cut "
            "FROM `%s.decision_receipts` WHERE session IN (%s) AND row_kind IN ('body', 'seal')), "
            "s AS (SELECT *, IFNULL(ARRAY_LENGTH(head), 0) AS head_n, "
            "(SELECT COUNTIF(NOT STARTS_WITH(h, '\"') OR JSON_VALUE(h, '$') IS DISTINCT FROM [%s][SAFE_OFFSET(o)]) FROM UNNEST(head) AS h WITH OFFSET o) AS head_off, "
            "IFNULL(ARRAY_LENGTH(cut), 0) AS cut_n, "
            "(SELECT COUNTIF(IFNULL(ARRAY_LENGTH(JSON_QUERY_ARRAY(x, '$')), 0) != %d) FROM UNNEST(cut) AS x) AS rows_off, "
            "(SELECT COUNTIF(NOT STARTS_WITH(c, '\"')) FROM UNNEST(cut) AS x, UNNEST(JSON_QUERY_ARRAY(x, '$')) AS c) AS cells_off FROM r) "
            "SELECT session, row_kind, kind, receipt_id, sha256, written_at, %s FROM s"
            % (ds, ", ".join("'%s'" % d for d in sessions), ", ".join("'%s'" % h for h in LEDGER_HEADINGS[:CUT_WIDTH]), CUT_WIDTH, said))


def same_cut_cell(name: str, mine: Any, theirs: Any) -> bool:
    """A cell of the backup against the same cell of a receipt. Text: by digest (the receipt holds a cell without the blanks around
    it). A number: BOTH cells must be empty or plain numbers as written - nothing is forgiven on either side, no comma, no leading
    zero - and then the plan's own rule for a cell decides: exactly for rank and quantity, by what the workbook shows otherwise."""
    if not isinstance(theirs, str):
        return False
    if name in S.TEXT_COLUMNS:
        return sha_text(text_of(mine).strip()) == theirs
    if S.blank(mine) or theirs == "":
        return S.blank(mine) and theirs == ""
    whole = name in S.INTEGER_COLUMNS
    read = S.integer_of if whole else S.number_of
    return read(mine) is not None and read(theirs) is not None and PP.same_cell(mine, theirs, exact=whole)


def _true(v: Any) -> bool:
    return v is True or (isinstance(v, str) and v.lower() == "true")        # a BOOL as BigQuery answers it


def _micros(v: Any) -> int:
    try:
        return int(str(v))
    except (TypeError, ValueError):
        return -1


def cut_of(body: Dict[str, Any]) -> Optional[List[List[str]]]:
    """The rows a body froze at its cut, as the query gives them - or None when its layout is not the ledger's: 28 headings, each the
    ledger's own, and as many rows as it says, each of 28 cells that were JSON strings."""
    def count(name: str) -> int:
        v = body.get(name)
        return int(str(v)) if isinstance(v, (str, int)) and not isinstance(v, bool) and re.fullmatch(r"[0-9]{1,9}", str(v)) else -1
    if (count("head_n"), count("head_off"), count("rows_off"), count("cells_off")) != (CUT_WIDTH, 0, 0, 0) or count("cut_n") < 1:
        return None
    try:
        cut = [c.get("c") for c in json.loads(body.get("cut_rows") or "")]
    except (ValueError, AttributeError, TypeError):
        return None
    if len(cut) != count("cut_n") or any(not isinstance(c, list) or len(c) != CUT_WIDTH or any(not isinstance(x, str) for x in c) for c in cut):
        return None
    return cut


def receipt_faults(rows: Sequence[Sequence[Any]], answer: Iterable[Dict[str, Any]], need: Dict[str, Any]) -> Tuple[List[str], Dict[str, Any]]:
    """PURE: each pinned session's receipt rows reconciled - one body that both expected seals name - then the backup's rows of the
    day against the rows that body froze at the cut. Returns (faults, counts). A fault names sessions, columns and counts only."""
    by_day: Dict[str, List[Dict[str, Any]]] = {}
    for r in answer:
        by_day.setdefault(str(r.get("session") or ""), []).append(r)

    def name(r: Dict[str, Any]) -> Tuple[Any, Any]:
        return (r.get("receipt_id"), r.get("sha256"))
    faults: List[str] = []
    differ: Counter = Counter()
    done = {"sessions": 0, "rows": 0, "columns": len(S.CUT_COLUMNS), "abandoned": 0}
    for day in need["sessions"]:
        found = by_day.get(day, [])
        bodies = [r for r in found if r.get("row_kind") == "body"]
        seals = [r for r in found if r.get("row_kind") == "seal"]
        named = {name(s) for s in seals}
        kinds = Counter(str(s.get("kind")) for s in seals)
        sealed = [b for b in bodies if name(b) in named]
        done["abandoned"] += len(bodies) - len(sealed)               # a body that no seal names does not count, and is no fault
        orphans = sum(1 for s in seals if name(s) not in {name(b) for b in bodies})
        wrong = []
        if sorted(kinds) != sorted(need["seal_kinds"]) or any(n != 1 for n in kinds.values()):
            wrong.append("its seals are not the two expected, once each (%d seal(s) of %d kind(s))" % (len(seals), len(kinds)))
        if len(named) > 1:
            wrong.append("its seals name %d receipts" % len(named))
        if orphans:
            wrong.append("%d seal(s) name no receipt body" % orphans)
        if len(sealed) != len({name(b) for b in sealed}):
            wrong.append("a sealed receipt body stands %d time(s) too many" % (len(sealed) - len({name(b) for b in sealed})))
        if not wrong:
            body = sealed[0]
            digest = body.get("sha256")
            if not (_is_hex(digest, 64) and _true(body.get("whole"))):
                wrong.append("the sealed body's digest is not its own")
            # the pinned session, class and kind - said by the document itself, exactly, and by the row it is stored under
            if not (_is_hex(digest, 64) and body.get("receipt_id") == PP.receipt_name(day, digest)) or body.get("kind") != need["body_kind"] \
                    or not all(_true(body.get(flag)) for flag in ("session_ok", "class_ok", "kind_ok")):
                wrong.append("the sealed body is not the receipt of that session, by its id, its day, its class or its kind")
            if _micros(body.get("written_at")) < 0 or any(_micros(s.get("written_at")) < _micros(body.get("written_at")) for s in seals):
                wrong.append("a seal was written before its body")
            mine = [r for r in rows if r[COL["Plan Date"]] == day]
            cut = cut_of(body)
            if not (_true(body.get("plan_date_ok")) and _true(body.get("state_ok"))) or _micros(body.get("cut_n")) < 1:
                wrong.append("its receipt holds no rows of a cut of that day")
            elif cut is None:
                wrong.append("its receipt's layout is not the ledger's: %d headings, each its own, and rows of %d text cells" % (CUT_WIDTH, CUT_WIDTH))
            elif len(cut) != len(mine):
                wrong.append("the backup holds %d row(s) of the day and the receipt %d" % (len(mine), len(cut)))
            elif any(c[o] != EMPTY for c in cut for o in BLANK_OFFSETS):
                wrong.append("its receipt holds %d value(s) in the columns a cut leaves blank" % sum(1 for c in cut for o in BLANK_OFFSETS if c[o] != EMPTY))
            if not wrong:
                for m, c in zip(mine, cut):
                    for column in S.CUT_COLUMNS:
                        differ[column] += int(not same_cut_cell(column, m[COL[column]], c[COL[column]]))
                done["sessions"] += 1
                done["rows"] += len(cut)
        if wrong:
            faults.append("session %s: %s" % (day, "; ".join(wrong)))
    if (done["sessions"], done["rows"]) != (len(need["sessions"]), need["rows"]):
        faults.append("%d session(s) reconciled with %d row(s); %d with %d are needed" % (done["sessions"], done["rows"], len(need["sessions"]), need["rows"]))
    if any(differ.values()):
        faults.append("cells differ from the receipts: " + ", ".join("%s %d" % (n, differ[n]) for n in S.CUT_COLUMNS if differ[n]))
    return faults, dict(done, differ={n: differ[n] for n in S.CUT_COLUMNS if differ[n]})


# ------------------------------------------------------------------------------------------------------------------
# the two acts
# ------------------------------------------------------------------------------------------------------------------
def _store_line(meta: Dict[str, Any], held: bool) -> None:
    _out("store: one file of the pinned name; %s; size %s; made %s; version %s; head revision sha256 %s; the store's own sha256 %s, md5 %s"
         % ("the pinned object, not changed since" if held else "NOT as pinned", meta.get("size"), meta.get("createdTime"),
            meta.get("version") or "not given", revision_digest(meta) or "not given", meta.get("sha256Checksum") or "not given", meta.get("md5Checksum") or "not given"))


def discover(pin: Dict[str, Any], drive: Any) -> List[str]:
    """PIN DISCOVERY ONLY: one listing. No byte of the file is read and BigQuery is not asked."""
    meta = find_backup(drive, pin["name"])
    faults = identity_faults(meta, pin, discover=True)
    _store_line(meta, not faults)
    if not (meta.get("version") and meta.get("headRevisionId")):
        faults.append("the store gives no version number or no head revision for the file")
    return faults


def verify(pin: Dict[str, Any], drive: Any, query: Callable[[str], List[Dict[str, Any]]], ds: str, workdir: Path) -> List[str]:
    """THE VERIFICATION. `drive` is a GET-only session, `query` a callable(sql) -> rows. Returns the faults. It stops before the
    download when the object is not the pinned one, and before the workbook is opened when the bytes are not the pinned ones."""
    meta = find_backup(drive, pin["name"])
    faults = identity_faults(meta, pin)
    _store_line(meta, not faults)
    if faults:
        _out("STOPPED before the download: the object is not the pinned one. No byte was read and BigQuery was not asked.")
        return faults
    path = workdir / "pinned_backup.xlsx"
    size, digest, md5 = download(drive, str(meta["id"]), path, pin["size"])
    faults = content_faults(size, digest, md5, meta, pin)
    _out("bytes: %d read; sha256 %s; md5 %s; %s" % (size, digest, md5, "the pinned bytes, and the store's own" if not faults else "NOT the pinned bytes, or not the store's"))
    if faults:
        _out("STOPPED before the workbook was opened: the bytes are not the pinned ones. BigQuery was not asked.")
        return faults
    order = grid_order(path, pin["ledger"]["tab"])
    head, rows, seen = read_ledger(path, pin["ledger"]["tab"])
    seen.update(order)
    faults, led = ledger_faults(head, rows, seen, pin["ledger"])
    _out("ledger: found among %d tab(s), %s; %d heading(s); %d row(s) of %d plan date(s), %s to %s; %d pick(s), %d pipeline, %d diagnostic, %d of no known kind; "
         "its own part: %d row(s), %d out of order, %d cell(s) out of place; %d formula(s), %d error cell(s); "
         "while it was read: %d warning(s) not known to be harmless, %d note(s) of the library about the file's dress, %d of the interpreter about this "
         "process's own files; digest %s"
         % (seen["tabs"], seen["state"], len(head), led["rows"], led["days"], led["first"], led["last"], led["picks"], led["pipeline"], led["diagnostic"], led["other"],
            seen["parts"], seen["rows_out"], seen["cells_out"], seen["formulas"], seen["errors"], seen["warnings"], seen["notes"], seen.get("housekeeping", 0),
            ledger_digest(rows)))
    if S.head_faults(head):
        _out("STOPPED: without the ledger's columns no row can be compared. BigQuery was not asked.")
        return faults
    _out("cells filled per column a cut writes: " + ", ".join("%s %d" % (n, led["filled"][n]) for n in S.CUT_COLUMNS))
    need = pin["ledger"]["required_day"]
    step, (day_rows_n, day_picks) = day_faults(rows, need)
    faults += step
    _out("pinned day %s: %d row(s), %d pick(s) (needed %d and %d)" % (need["plan_date"], day_rows_n, day_picks, need["rows"], need["picks"]))
    table = pin["evidence"]["plan_table"]
    step, tab = plan_table_faults(rows, query(sql_plan_table(ds, table)), table["keys"])
    faults += step
    _out("plan table, snapshot %s captured %s by run %s: %d key(s) in the backup, %d in the table, %d matched (needed %d); differing cut fields: %s"
         % (table["snapshot_date"], table["captured_at"], table["run_id"], tab["mine"], tab["theirs"], tab["matched"], table["keys"],
            ", ".join("%s %d" % (f, n) for f, n in tab["differ"].items() if n) or "none"))
    need = pin["evidence"]["receipts"]
    step, rec = receipt_faults(rows, query(sql_receipts(ds, need)), need)
    faults += step
    _out("receipts (sealed, not proved): %d of %d session(s) reconciled, %d row(s) (needed %d), %d column(s) each; %d body(ies) without a seal did not count; differing cells: %s"
         % (rec["sessions"], len(need["sessions"]), rec["rows"], need["rows"], rec["columns"], rec["abandoned"],
            ", ".join("%s %d" % (n, c) for n, c in rec["differ"].items()) or "none"))
    return faults


def main(argv: Optional[Sequence[str]] = None, drive: Any = None, query: Optional[Callable[[str], List[Dict[str, Any]]]] = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only check that one pinned workbook backup holds the plan's ledger.")
    ap.add_argument("--pin", default="", help="another pin file (default: %s)" % PIN_PATH)
    ap.add_argument("--discover", action="store_true", help="PIN DISCOVERY ONLY: list the file and print its version and head revision; verify nothing")
    args = ap.parse_args(list(argv) if argv is not None else None)
    try:
        pin = load_pin(Path(args.pin) if args.pin else None)
    except (OSError, ValueError) as e:
        _out("NOT READ: %s" % e)
        return 2
    _out("commit %s; act: %s" % (_env("GITHUB_SHA") or "not given", "PIN DISCOVERY ONLY" if args.discover else "verification"))
    _out("pin: %s, %d bytes, sha256 %s, made %s; version %s; head revision sha256 %s; evidence: the plan table's snapshot of %s and %d receipt session(s)"
         % (pin["name"], pin["size"], pin["sha256"], pin["created_time"], pin.get("store_version", "not pinned yet"), pin.get("head_revision_sha256", "not pinned yet"),
            pin["evidence"]["plan_table"]["snapshot_date"], len(pin["evidence"]["receipts"]["sessions"])))
    lacking = [k for k in DISCOVERED if k not in pin]
    if lacking and not args.discover:
        _out("NOT READ: the pin lacks %s. The verification is refused until a discovery has read them and a reviewed change has pinned them." % " and ".join(lacking))
        return 2
    project, dataset, location = _env("TFB_BQ_PROJECT"), _env("TFB_BQ_DATASET", "tfb_archive"), _env("TFB_BQ_LOCATION", "US")
    stage = "signing in to the store"
    try:
        if drive is None:
            from scripts.backup_workbook import _oauth_session          # noqa: PLC0415 - the backup's own read grant
            drive = _oauth_session()
        if args.discover:
            stage = "reading the store's listing"
            faults = discover(pin, ReadOnlySession(drive))
        else:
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
    for f in faults:
        _out("FAULT: %s" % f)
    if args.discover:
        _out("PIN DISCOVERY ONLY: %s. No byte of the file was read, BigQuery was not asked, and NOTHING IS VERIFIED. Nothing was written."
             % ("%d fault(s) in what the store lists" % len(faults) if faults else "the listed file is the pinned object; a reviewed change may now pin its version and head revision"))
        return 1 if faults else 0
    if faults:
        _out("NOT VERIFIED: %d fault(s). Nothing was written." % len(faults))
        return 1
    _out("VERIFIED: the pinned backup holds the ledger in its form with its 29 columns, every row accounted for, the pinned day whole, the plan "
         "table's keys and cut fields, and the sealed receipts' rows as first cut. Nothing was written.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
