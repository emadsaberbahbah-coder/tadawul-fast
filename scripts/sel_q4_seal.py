#!/usr/bin/env python3
"""scripts/sel_q4_seal.py - the formation sealer of trial SEL-Q4-LR-01 (C-4, "Q4 low-risk").

WHY
The trial protocol (config/sel_q4_lr_01/TFB_SEL_Q4_LR_01_v1.0.0.json, SHA-256 d0d6972d..., written by ChatGPT and
agreed with Claude on 18 Dec 2026) asks, on each of 240 NYSE sessions, whether the whole fourth overall-score quintile
inside the two lowest risk quintiles beats the INVEST calls and a matched low-risk control over the next 20 sessions.
Its answer is only worth something if each day's groups are fixed from the page as published, before the next open,
and never rebuilt later. This script does that and nothing else: it measures no return.

WHAT ONE RUN DOES (the protocol's "capture", "population" and "arms" sections)
  0. AUDIT - every seal row of the mode is read and checked against its own digest and columns, one row a seal id;
     every discrepancy is checked against the seal it names; the latest seals' membership and captured page are read
     back against their digests, and a seal whose commit is not proven before its open (BigQuery's own job end time)
     gets a persisted LATE_COMMIT discrepancy. Any other mismatch stops the run (an integrity failure is a trial-level
     failure, never repaired here). --verify-all does the same for every seal and stops.
  1. CAPTURE - while a formation's window is open (close of t to 07:30 New York on the next session), it reads the
     Global_Markets page and its _Status row twice each (status, page, page, status). It keeps the read only when:
       - the _Status row is one row, status exactly OK or SUCCESS, data=COMPLETE and acquisition=COMPLETE as whole
         tokens, one numeric run= token, a valid time with its offset, rows = acquired denominator = the page's symbol
         rows, columns = header width;
       - the run named by run= is that exact run (id) of .github/workflows/daily_sync.yml in GitHub's record,
         completed before the read began, with the publication time inside that attempt (started <= stamp <= end),
         and no sync was in progress before or after the read;
       - the page is the payload of that run's final Global_Markets writer at the stamp (its artifacts, this
         attempt): its typed digest equals that writer's written_payload_sha256, with the same rows and width;
       - the two page reads and the two status reads are identical, the header holds each field the trial uses once,
         no row is wider than the header, no row without a symbol carries values, no row was stamped after the read;
       - an earlier complete capture of the same publication and mode, if any, holds the same page (a page that
         changed under an unchanged stamp is recorded as a discrepancy, and the earlier capture is never replaced).
     The read is stored as read (typed JSON rows) in a private append-only table, read back and its digest compared;
     the capture row is written last, every column a copy of its digest-checked manifest.
  2. SEAL - after a formation's cutoff (07:30 New York on t+1) and before the t+1 open, it takes the latest eligible
     capture of the same mode (source run begun at or after close(t); publication inside the source attempt; source,
     publication, read and storage completed before the cutoff; ordered by source completion, read time and run id,
     descending), recomputes its digest from the stored rows, forms the raw set, U, the mid-percentile ranks and the
     arms I, Q, L and M, writes one membership row per member of U, reads them back, checks that they committed
     before the open, and writes one seal row last, read back as exactly one row equal to what was written. A day
     without an eligible capture is MISSING; a day not sealed before the open (or whose membership committed after
     it) is LATE. Nothing is substituted, re-sealed or replaced.

MODE
  preflight  every seal is marked preflight and counts toward nothing (the readiness evidence the protocol requires
             before registration). Trial activation is not part of this build: a registration file stops the run.
             The registering change adds it, with the pinned readiness manifest and the scoring and action-policy
             identity (ChatGPT's R5, 18 Dec), and trial seals read only trial captures.

WHAT IT NEVER DOES
It writes nothing to the workbook, the archive's tables, research_stock_bars or any live system; no decision, page,
gate, plan, order or count reads its tables. The log carries counts, codes, times and digests - never a symbol.

GATES (everything is off until switched on in words)
  TFB_SEL_Q4_SEAL        "on" reads; anything else reads nothing and makes no call
  --write                without it a run reads, checks and prints counts, and writes nothing
ENV  DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
     GITHUB_TOKEN, GITHUB_REPOSITORY, GITHUB_SHA, GITHUB_RUN_ID
EXIT 0 idle, a stored capture or seal, or an ordinary refused read; 1 an integrity failure, a MISSING or LATE seal,
     a late commit, or an error; 2 a usage error.

VERSION 1.0.4 (2026-12-18) - ChatGPT's registration ruling on 369453f1 (R17), built for the preflight days:
  R17 a sync the watchdog starts uses the workflow token, so it raises no workflow_run event; its chain job now starts
      this sealer by dispatch (scripts/chain_dispatch.py 1.2.0) with that sync's run id and attempt. Such a run
      first waits for that exact run and attempt to complete (--after-run/--after-attempt; it would otherwise
      refuse its own triggering sync as still running). A later attempt, another workflow or a run still
      incomplete after AFTER_RUN_WAIT_S refuses the capture (UPSTREAM_*); the seals that are due still run.
      The weekday backstop gains a 10:47 UTC slot, before the 07:30 New York cutoff in both winter and summer.
      ChatGPT's HOLD on f9ed2deb (tests/test_sel_q4_seal_review_f9ed2deb.py, 6 of 8 failed), applied as its candidate
      patch sel_q4_seal_f9ed2deb_candidate.patch (SHA-256 e8c093c8...): it waits only while the capture window is
      open, until the earlier of AFTER_RUN_WAIT_S and the cutoff; a completion read after that deadline (network time
      counts) cannot authorize a read; a failed status request is UPSTREAM_UNAVAILABLE (exit 1) and never stops a due
      seal; with the window closed the seals run first and the upstream is only reported afterwards.
VERSION 1.0.3 (2026-12-18) - ChatGPT's HOLD on 93c95f45 (tests/test_sel_q4_seal_review_93c95f45.py, 16 of 23
  failed), applied as ChatGPT's candidate patch sel_q4_seal_93c95f45_candidate.patch (SHA-256 dbef64bf...), R13-R16:
  R13 the writer's precise end orders the writers (never rounded); the _Status stamp is whole seconds, so a writer
      ending inside the stamp's second is before it; the stamp must also fall inside the writer's enclosing report
      (summary start..end), and every report must lie inside the run attempt (live adapter), so a stale recovery
      report cannot qualify.
  R14 a seal's capture is verified through its exact capture row (one row, complete, same mode, same manifest and
      page digests) as well as its stored rows; --verify-all covers seals without members (INVALID) too.
  R15 membership and seal commits must fall after the cutoff, membership before the open and before the seal; the
      membership commit times are bound into the seal manifest.
  R16 a LATE_COMMIT detail carries its own evidence digest; its commit time must be at or after the deadline and
      equal BigQuery's record; a null time is an explicitly unverified commit.
VERSION 1.0.2 (2026-12-18) - ChatGPT's HOLD on b712b538 (tests/test_sel_q4_seal_review_b712b538.py, 22 of 27
  failed), R8-R12:
  R8  the page is bound to the run's FINAL applicable Global_Markets writer: of the writer results this run and
      attempt reported (main artifact: sync_runner_<group>_<kind>_<run>_<attempt>.json; recovery artifact:
      sync_runner_receipt.json), the latest consistent with the stamp second and report interval; it must have written
      the page's rows; a writer after the stamp, equal end times, an unknown attempt, an unreadable report, an
      artifact of another run or a short artifact listing refuse the read.
  R9  the capture row reads back exactly once, equal to what was written; a capture id twice stops the run.
  R10 a commit before its own read is impossible and stops the run; an eligible capture whose commit time cannot
      be proven stops the seal instead of letting another capture decide.
  R11 a LATE_COMMIT record must read back once and is checked on every run against the seal it names (date, mode,
      the seal's manifest digest and deadline); the log shows the effective status LATE.
  R12 the registration check runs before any table is touched.
  Every run reads back the membership of the latest 10 seals and recomputes the captured page of the latest 2;
  --verify-all reads back every seal, its membership and its captured page (the check before a preflight day is
  relied on).
VERSION 1.0.1 (2026-12-18) - ChatGPT's HOLD on f5fcb4fc (tests/test_sel_q4_seal_review_f5fcb4fc.py, 38 of 41
  failed), R1-R7:
  R1 the run record must be the exact run (id) and the publication inside its attempt; status exactly OK/SUCCESS;
     data= and acquisition= are whole tokens; an impossible date is a refusal.
  R2 the page must equal the run's own written payload (written_payload_sha256 of its Global_Markets write receipt);
     an unchanged stamp never skips a read, and a changed page under it is recorded without replacing the first.
  R3 commit times are BigQuery's job end times: membership committed after the open makes the seal LATE; a seal
     committed after it (even when the acknowledgment was lost) gets a persisted LATE_COMMIT discrepancy.
  R4 capture rows are checked column by column against their manifest; the seal is read back as exactly one row;
     every run audits all seal rows and the latest seals' membership, and stops on any mismatch or duplicate.
  R5 trial activation is disabled in this build; seals take only captures of their own mode.
  R6 a security id given twice is compared on every trial input (class, currency, price, scores, action, sector,
     refresh stamp, scoring version) before any exclusion; a conflict invalidates the day.
  R7 the size diagnostic orders exact decimals without arithmetic; stale and missing stamps are counted for M.
VERSION 1.0.0 (2026-12-18) - first version (ChatGPT's build order, step 1b).
"""
from __future__ import annotations

import argparse
import bisect
import datetime as _dt
import hashlib
import io
import json
import os
import re
import sys
import time
import traceback
import urllib.parse
import zipfile
import zoneinfo
from collections import Counter
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.sheet_payload_digest import typed_payload_sha256  # noqa: E402

__version__ = "1.0.4"

TRIAL_ID = "SEL-Q4-LR-01"
CONFIG_DIR = ROOT / "config" / "sel_q4_lr_01"
PROTOCOL_PATH = CONFIG_DIR / "TFB_SEL_Q4_LR_01_v1.0.0.json"
PROTOCOL_SHA256 = "d0d6972de70b7bacd5ae56ae6a76faf9f9f5c6765c5afa62b3bddc6a293b67a7"
REGISTRATION_PATH = CONFIG_DIR / "registration.json"
SCRIPT_SHA = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

PAGE = "Global_Markets"
STATUS_TAB = "_Status"
SYNC_WORKFLOW = ".github/workflows/daily_sync.yml"
GOOD_STATUSES = frozenset({"OK", "SUCCESS"})
ACTIONS = frozenset({"INVEST", "WATCH", "DO_NOT_INVEST"})
F_SYMBOL, F_CLASS, F_CURRENCY, F_PRICE = "Symbol", "Asset Class", "Currency", "Current Price"
F_SECTOR, F_OVERALL, F_RISK, F_ACTION = "Sector", "Overall Score", "Risk Score", "Final Action"
F_UPDATED, F_SCHEMA = "Last Updated (UTC)", "Scoring Schema Version"
REQUIRED_FIELDS = (F_SYMBOL, F_CLASS, F_CURRENCY, F_PRICE, F_SECTOR, F_OVERALL, F_RISK, F_ACTION, F_UPDATED, F_SCHEMA)
FORMATIONS = 240
SEAL_MARGIN_S = 120             # no seal is started later than this before the t+1 open
PREFLIGHT_LOOKBACK_DAYS = 4     # preflight seals only the sessions whose cutoff passed this recently
MEMBER_AUDIT = 10               # the latest seals whose membership every run reads back (all with --verify-all)
PAYLOAD_AUDIT = 2               # the latest seals whose captured page every run recomputes (all with --verify-all)
COMMIT_RECENT = 5               # the latest seals whose commit time every run checks (all with --verify-all)
ROW_CHUNK = 1500                # capture rows per load job
MEMBER_CHUNK = 2000             # membership rows per load job

UTC = _dt.timezone.utc
NY = zoneinfo.ZoneInfo("America/New_York")

TABLE_CAPTURES = "selq4_captures"
TABLE_ROWS = "selq4_capture_rows"
TABLE_MEMBERS = "selq4_membership"
TABLE_SEALS = "selq4_seals"
TABLE_DISCREPANCIES = "selq4_discrepancies"
LABEL = "sel-q4-seal"
SEALED_STATUSES = ("VALID_ACTIVE", "VALID_INACTIVE", "SHORTFALL", "INVALID")


def _f(name: str, typ: str, mode: str = "NULLABLE") -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode}


CAPTURE_FIELDS = [
    _f("capture_id", "STRING", "REQUIRED"), _f("capture_date", "DATE", "REQUIRED"), _f("mode", "STRING", "REQUIRED"),
    _f("status", "STRING", "REQUIRED"), _f("reason", "STRING"), _f("source_run_id", "STRING"),
    _f("source_run_attempt", "INTEGER"), _f("publication_updated_at", "TIMESTAMP"),
    _f("source_started_at", "TIMESTAMP"), _f("source_completed_at", "TIMESTAMP"), _f("source_conclusion", "STRING"),
    _f("read_started_at", "TIMESTAMP", "REQUIRED"), _f("read_completed_at", "TIMESTAMP", "REQUIRED"),
    _f("row_count", "INTEGER"), _f("page_sha256", "STRING"), _f("readback_sha256", "STRING"),
    _f("publication_row_sha256", "STRING"), _f("script_version", "STRING", "REQUIRED"),
    _f("code_commit", "STRING"), _f("run_id", "STRING"),
    _f("manifest", "STRING", "REQUIRED"), _f("manifest_sha256", "STRING", "REQUIRED"),
]
SEAL_FIELDS = [
    _f("seal_id", "STRING", "REQUIRED"), _f("formation_date", "DATE", "REQUIRED"), _f("mode", "STRING", "REQUIRED"),
    _f("formation_index", "INTEGER"), _f("status", "STRING", "REQUIRED"), _f("reason", "STRING"),
    _f("capture_id", "STRING"), _f("membership_rows", "INTEGER", "REQUIRED"), _f("membership_sha256", "STRING"),
    _f("cutoff_at", "TIMESTAMP", "REQUIRED"), _f("deadline_at", "TIMESTAMP", "REQUIRED"),
    _f("sealed_at", "TIMESTAMP", "REQUIRED"), _f("script_version", "STRING", "REQUIRED"),
    _f("code_commit", "STRING"), _f("run_id", "STRING"),
    _f("manifest", "STRING", "REQUIRED"), _f("manifest_sha256", "STRING", "REQUIRED"),
]
SCHEMAS: Dict[str, Tuple[List[Dict[str, str]], str, List[str], str]] = {
    TABLE_CAPTURES: (CAPTURE_FIELDS, "capture_date", ["capture_id"],
                     "SEL-Q4-LR-01 reads of Global_Markets: one row a read (complete, repeat or refused), written last"),
    TABLE_ROWS: ([
        _f("capture_id", "STRING", "REQUIRED"), _f("capture_date", "DATE", "REQUIRED"),
        _f("row_num", "INTEGER", "REQUIRED"), _f("cells_json", "STRING", "REQUIRED"),
    ], "capture_date", ["capture_id"], "SEL-Q4-LR-01: every row of a complete capture as read (typed JSON), header row 1"),
    TABLE_MEMBERS: ([
        _f("seal_id", "STRING", "REQUIRED"), _f("formation_date", "DATE", "REQUIRED"), _f("mode", "STRING", "REQUIRED"),
        _f("capture_id", "STRING", "REQUIRED"), _f("row_num", "INTEGER", "REQUIRED"),
        _f("security_id", "STRING", "REQUIRED"), _f("sector", "STRING", "REQUIRED"),
        _f("overall_score", "STRING", "REQUIRED"), _f("risk_score", "STRING", "REQUIRED"),
        _f("final_action", "STRING", "REQUIRED"), _f("p_den", "INTEGER", "REQUIRED"),
        _f("p_overall_num", "INTEGER", "REQUIRED"), _f("p_risk_num", "INTEGER", "REQUIRED"),
        _f("quintile_overall", "INTEGER", "REQUIRED"), _f("quintile_risk", "INTEGER", "REQUIRED"),
        _f("decile_overall", "INTEGER", "REQUIRED"), _f("decile_risk", "INTEGER", "REQUIRED"),
        _f("in_i", "BOOLEAN", "REQUIRED"), _f("in_q", "BOOLEAN", "REQUIRED"), _f("in_l", "BOOLEAN", "REQUIRED"),
        _f("m_weight", "STRING", "REQUIRED"), _f("size_diag", "BOOLEAN", "REQUIRED"),
        _f("updated_utc", "STRING"), _f("stale", "BOOLEAN", "REQUIRED"), _f("stamp_missing", "BOOLEAN", "REQUIRED"),
        _f("scoring_version", "STRING"),
    ], "formation_date", ["seal_id"], "SEL-Q4-LR-01: one row a member of U a sealed formation (written before the seal)"),
    TABLE_SEALS: (SEAL_FIELDS, "formation_date", ["seal_id"],
                  "SEL-Q4-LR-01: exactly one seal a scheduled formation (VALID_ACTIVE, VALID_INACTIVE, SHORTFALL, "
                  "INVALID, MISSING, LATE); a LATE_COMMIT discrepancy makes a seal LATE"),
    TABLE_DISCREPANCIES: ([
        _f("discrepancy_id", "STRING", "REQUIRED"), _f("seal_id", "STRING", "REQUIRED"),
        _f("formation_date", "DATE", "REQUIRED"), _f("mode", "STRING", "REQUIRED"), _f("kind", "STRING", "REQUIRED"),
        _f("detail", "STRING", "REQUIRED"), _f("recorded_at", "TIMESTAMP", "REQUIRED"),
        _f("script_version", "STRING", "REQUIRED"), _f("run_id", "STRING"),
    ], "formation_date", ["seal_id"], "SEL-Q4-LR-01: later evidence about a seal (LATE_COMMIT), never a replacement"),
}


class Refusal(Exception):
    """A read or a day the protocol does not accept; `code` is a fixed word, never a value from the page."""

    def __init__(self, code: str, detail: str = "") -> None:
        super().__init__(code + (f": {detail}" if detail else ""))
        self.code = code
        self.detail = detail


class IntegrityError(RuntimeError):
    """Stored evidence that does not match itself: the run stops and goes red."""


# ------------------------------------------------------------------ small helpers
def _out(msg: str) -> None:
    print(msg, flush=True)


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def enabled() -> bool:
    return _env("TFB_SEL_Q4_SEAL").lower() in {"on", "1", "true", "yes"}


def canonical(obj: Any) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def iso(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def parse_iso(text: Any) -> _dt.datetime:
    """An instant with its offset (or Z). A text without one is refused: an unzoned stamp proves no order."""
    value = str(text or "").strip()
    if not value:
        raise ValueError("empty time")
    t = _dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("time without an offset")
    return t.astimezone(UTC)


def bq_time(value: Any) -> _dt.datetime:
    """A TIMESTAMP as BigQuery's REST answer gives it (seconds as text), an ISO text or a datetime."""
    if isinstance(value, _dt.datetime):
        return value.astimezone(UTC)
    text = str(value or "").strip()
    if re.fullmatch(r"-?\d+(\.\d+)?([eE][+-]?\d+)?", text):
        return _dt.datetime.fromtimestamp(float(Decimal(text)), tz=UTC)
    return parse_iso(text)


def cell_text(value: Any) -> str:
    """The archive's text of one sheet value (scripts/archive_to_bigquery.cell_text, same rules)."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return str(value)
        return str(int(value)) if value.is_integer() and abs(value) < 1e15 else repr(value)
    return str(value)


def f_at(value: Any) -> Optional[str]:
    """v_universe's f_at: the trimmed cell text, None when blank or a dash."""
    text = cell_text(value).strip()
    return None if text in ("", "\u2014") else text


_NUMBER = re.compile(r"-?(\d+(\.\d*)?|\.\d+)([eE]-?\d+)?")


def f_num(value: Any) -> Optional[Decimal]:
    """v_universe's f_num as an exact decimal: unicode minus to '-', thousands commas, '%', '+' and spaces removed.
    Only a plain finite decimal is a number here (BigQuery's cast would also take inf or nan; neither is finite)."""
    text = f_at(value)
    if text is None:
        return None
    text = re.sub(r"[%+\s]", "", text.replace("\u2212", "-").replace(",", ""))
    if not _NUMBER.fullmatch(text):
        return None
    try:
        number = Decimal(text)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def norm(value: Any) -> str:
    """The protocol's identity normalization: uppercase and trim."""
    return (f_at(value) or "").upper()


def _jid(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]", "_", text)


# ------------------------------------------------------------------ the calendar (the protocol's, by value)
class Calendar:
    """XNYS sessions as the registered protocol lists them: weekdays that are not its holidays, inside its coverage.
    Early closes are full sessions that close at 13:00."""

    def __init__(self, proto: Dict[str, Any]) -> None:
        cal = proto["calendar"]
        self.holidays = frozenset(cal["holidays"])
        self.early = frozenset(cal["early_closes"])
        self.first, self.last = cal["coverage"]

    def is_session(self, day: str) -> bool:
        d = _dt.date.fromisoformat(day)
        return self.first <= day <= self.last and d.weekday() < 5 and day not in self.holidays

    def step(self, day: str, k: int) -> str:
        d = _dt.date.fromisoformat(day)
        sign = 1 if k > 0 else -1
        left = abs(k)
        while left:
            d += _dt.timedelta(days=sign)
            if d.isoformat() < self.first or d.isoformat() > self.last:
                raise Refusal("CALENDAR_EXHAUSTED", d.isoformat())
            if self.is_session(d.isoformat()):
                left -= 1
        return d.isoformat()

    @staticmethod
    def _ny(day: str, hh: int, mm: int) -> _dt.datetime:
        d = _dt.date.fromisoformat(day)
        return _dt.datetime(d.year, d.month, d.day, hh, mm, tzinfo=NY).astimezone(UTC)

    def open_at(self, day: str) -> _dt.datetime:
        return self._ny(day, 9, 30)

    def close_at(self, day: str) -> _dt.datetime:
        return self._ny(day, 13, 0) if day in self.early else self._ny(day, 16, 0)

    def cutoff_at(self, t: str) -> _dt.datetime:
        """07:30 New York on the session after t: the latest a publication and its read may complete."""
        return self._ny(self.step(t, 1), 7, 30)

    def deadline_at(self, t: str) -> _dt.datetime:
        """The open of the session after t: the seal must be committed before it."""
        return self.open_at(self.step(t, 1))

    def first_open_after(self, instant: _dt.datetime) -> str:
        """t1: the session whose 09:30 open is the first strictly after `instant` (an instant at an open skips it)."""
        day = instant.astimezone(NY).date().isoformat()
        if not self.is_session(day) or self.open_at(day) <= instant:
            day = self.step(day, 1)
        return day

    def formations(self, t1: str, n: int = FORMATIONS) -> List[str]:
        out = [t1]
        while len(out) < n:
            out.append(self.step(out[-1], 1))
        return out

    def latest_closed(self, now: _dt.datetime) -> Optional[str]:
        """The latest session whose close is at or before `now`."""
        day = now.astimezone(NY).date().isoformat()
        for _ in range(15):
            if self.first <= day <= self.last and self.is_session(day) and self.close_at(day) <= now:
                return day
            day = (_dt.date.fromisoformat(day) - _dt.timedelta(days=1)).isoformat()
            if day < self.first:
                return None
        return None


def load_protocol(path: Path = PROTOCOL_PATH) -> Dict[str, Any]:
    data = path.read_bytes()
    if sha(data) != PROTOCOL_SHA256:
        raise IntegrityError("the protocol file is not the registered bytes (SHA-256 differs)")
    proto = json.loads(data.decode("utf-8"))
    if proto.get("trial_id") != TRIAL_ID or proto.get("version") != "1.0.0":
        raise IntegrityError("the protocol file names another trial or version")
    return proto


# ------------------------------------------------------------------ the publication (_Status row)
_RUN = re.compile(r"(?<![A-Za-z0-9_])run\s*=\s*([^\s;|,]*)", re.I)
_DATA = re.compile(r"(?<![A-Za-z0-9_])data=([^\s|]*)")
_ACQ = re.compile(r"(?<![A-Za-z0-9_])acquisition=([^\s|]*)")
_ACQUIRED = re.compile(r"(?<![A-Za-z0-9_])acquired=([^\s|]*)")
_SHA8 = re.compile(r"(?<![A-Za-z0-9_])sha=([0-9a-f]{8})(?![0-9a-f])")
_STATUS_TIME = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}")


def _int_cell(value: Any) -> Optional[int]:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() else None
    text = str(value).strip()
    return int(text) if re.fullmatch(r"\d+", text) else None


def publication(grid: Sequence[Sequence[Any]]) -> Dict[str, Any]:
    """The Global_Markets row of _Status as the protocol needs it, or a Refusal. Every check is exact."""
    if not grid:
        raise Refusal("STATUS_EMPTY")
    head = [cell_text(v).strip().casefold() for v in grid[0]]
    need = ("page", "last updated", "status", "message", "rows", "columns")
    if any(head.count(n) != 1 for n in need):
        raise Refusal("STATUS_HEADER")
    ix = {n: head.index(n) for n in need}
    rows = [r for r in grid[1:] if isinstance(r, (list, tuple)) and ix["page"] < len(r)
            and cell_text(r[ix["page"]]).strip() == PAGE]
    if len(rows) != 1:
        raise Refusal("STATUS_ROW_COUNT", str(len(rows)))
    row = list(rows[0]) + [""] * (len(head) - len(rows[0]))
    stamp = cell_text(row[ix["last updated"]]).strip()
    if not _STATUS_TIME.fullmatch(stamp):
        raise Refusal("STATUS_TIME")
    try:
        updated = parse_iso(stamp.replace(" ", "T"))
    except ValueError:
        raise Refusal("STATUS_TIME") from None
    status = cell_text(row[ix["status"]]).strip()
    if status not in GOOD_STATUSES:
        raise Refusal("STATUS_NOT_GOOD", status[:20])
    msg = cell_text(row[ix["message"]])
    data, acq, acquired, runs = _DATA.findall(msg), _ACQ.findall(msg), _ACQUIRED.findall(msg), _RUN.findall(msg)
    if data != ["COMPLETE"]:
        raise Refusal("DATA_NOT_COMPLETE")
    if acq != ["COMPLETE"]:
        raise Refusal("ACQUISITION_NOT_COMPLETE")
    if len(runs) != 1 or not re.fullmatch(r"[1-9][0-9]*", runs[0]):
        raise Refusal("RUN_TOKEN")
    n_rows, n_cols = _int_cell(row[ix["rows"]]), _int_cell(row[ix["columns"]])
    if not n_rows or not n_cols:
        raise Refusal("STATUS_COUNTS")
    m = re.fullmatch(r"(\d+|unknown)/(\d+)", acquired[0], re.I) if len(acquired) == 1 else None
    if m is None or int(m.group(2)) != n_rows:
        raise Refusal("ACQUIRED_DENOMINATOR")
    sha8 = _SHA8.findall(msg)
    return {"page": PAGE, "updated_at": iso(updated), "status": status, "run_id": runs[0], "rows": n_rows,
            "columns": n_cols, "acquired_fresh": None if m.group(1).lower() == "unknown" else int(m.group(1)),
            "acquired_requested": int(m.group(2)), "sha8": sha8[0] if len(sha8) == 1 else None,
            "row_sha256": sha(canonical([cell_text(v) for v in row]))}


# ------------------------------------------------------------------ the page
def check_page(grid: Sequence[Sequence[Any]], pub: Dict[str, Any],
               read_completed: _dt.datetime) -> Dict[str, Any]:
    """The page as read: header, geometry, symbol rows, row stamps and the typed digest; or a Refusal."""
    if not grid or not isinstance(grid[0], (list, tuple)) or not grid[0]:
        raise Refusal("HEADER_MISSING")
    header = list(grid[0])
    if any(not isinstance(h, str) for h in header):
        raise Refusal("HEADER_NOT_TEXT")
    names = [h.strip() for h in header]
    for field in REQUIRED_FIELDS:
        if names.count(field) != 1:
            raise Refusal("HEADER_FIELD", field)
    width = len(header)
    if pub["columns"] != width:
        raise Refusal("COLUMNS_MISMATCH", f"{pub['columns']}/{width}")
    i_sym, i_upd = names.index(F_SYMBOL), names.index(F_UPDATED)
    rows: List[List[Any]] = []
    symbols, blank, latest = 0, 0, None
    for raw in grid[1:]:
        if not isinstance(raw, (list, tuple)) or len(raw) > width:
            raise Refusal("ROW_GEOMETRY")
        row = list(raw) + [""] * (width - len(raw))
        rows.append(row)
        if all(cell_text(v) == "" for v in row):
            blank += 1
            continue
        if f_at(row[i_sym]) is None:
            raise Refusal("ROW_WITHOUT_SYMBOL")
        symbols += 1
        stamp = _stamp(f_at(row[i_upd]))
        if stamp is not None:
            if stamp > read_completed:
                raise Refusal("ROW_STAMPED_AFTER_READ")
            latest = stamp if latest is None or stamp > latest else latest
    if symbols != pub["rows"]:
        raise Refusal("ROW_COUNT_MISMATCH", f"{symbols}/{pub['rows']}")
    try:
        digest = typed_payload_sha256(header, rows)
    except Exception as exc:  # noqa: BLE001 - the canonical form refuses its own cases (NaN, odd types)
        raise Refusal("PAGE_NOT_CANONICAL", type(exc).__name__) from None
    return {"header": header, "rows": rows, "width": width, "symbol_rows": symbols, "blank_rows": blank,
            "page_sha256": digest, "latest_row_stamp": iso(latest) if latest else None}


def digest_of(grid: Sequence[Sequence[Any]]) -> Optional[str]:
    """The typed digest of a stored grid (header first), recomputed the way check_page computes it; None when the
    stored rows no longer form a canonical page (a row of another width, a value of another type)."""
    try:
        return typed_payload_sha256(list(grid[0]), [list(r) for r in grid[1:]])
    except Exception:  # noqa: BLE001 - any failure to recompute is a mismatch, never a digest
        return None


_RUNNER_REPORT = re.compile(r"(?:^|/)sync_runner_[A-Za-z0-9-]+_(?:market|portfolio)_([0-9]+)_([0-9]+)\.json$")
_RECOVERY_REPORT = re.compile(r"(?:^|/)sync_runner_receipt\.json$")


def writers_in_zip(data: bytes, run_id: str, attempt: int, recovery: bool, artifact: str) -> List[Dict[str, Any]]:
    """The Global_Markets writer results inside one sync artifact (R8). A main artifact counts only its --json-out
    reports named for this run and this attempt (sync_runner_<group>_<kind>_<run>_<attempt>.json); a recovery
    artifact counts its sync_runner_receipt.json reports. A report that cannot be read refuses the read."""
    out: List[Dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        for name in sorted(zf.namelist()):
            if recovery:
                if not _RECOVERY_REPORT.search(name):
                    continue
            else:
                m = _RUNNER_REPORT.search(name)
                if not m or m.group(1) != str(run_id) or int(m.group(2)) != attempt:
                    continue
            try:
                report = json.loads(zf.read(name).decode("utf-8"))
            except ValueError:
                raise Refusal("SOURCE_REPORT_UNREADABLE") from None
            if not isinstance(report, dict) or not isinstance(report.get("results"), list):
                raise Refusal("SOURCE_REPORT_UNREADABLE")
            summary = report.get("summary")
            if not isinstance(summary, dict):
                raise Refusal("SOURCE_REPORT_UNREADABLE")
            for res in report["results"]:
                if isinstance(res, dict) and res.get("sheet_name") == PAGE:
                    out.append({"artifact": artifact, "source": name, "status": res.get("status"),
                                "report_start": summary.get("start_utc"), "report_end": summary.get("end_utc"),
                                "start_utc": res.get("start_utc"), "end_utc": res.get("end_utc"),
                                "rows_written": res.get("rows_written"), "write_receipt": res.get("write_receipt")})
    return out


def _check_report_interval(w: Dict[str, Any], run: Dict[str, Any]) -> None:
    """Only the enclosing runner report spans the call that writes _Status."""
    try:
        low, high = parse_iso(w["report_start"]), parse_iso(w["report_end"])
        start, end = parse_iso(w["start_utc"]), parse_iso(w["end_utc"])
        run_low = parse_iso(run["run_started_at"])
        run_high = parse_iso(run["updated_at"]) + _dt.timedelta(seconds=1)
    except (KeyError, TypeError, ValueError):
        raise Refusal("SOURCE_WRITER_TIME") from None
    if not run_low <= low <= start <= end <= high < run_high:
        raise Refusal("WRITER_OUTSIDE_ATTEMPT")


def final_writer(run: Dict[str, Any], pub: Dict[str, Any], page: Dict[str, Any]) -> Dict[str, Any]:
    """R2/R8: the page must be the payload of the run's final applicable Global_Markets writer - the latest writer
    result by precise end time. The producer samples end_utc, stamps _Status in whole seconds and only then
    completes the runner report. The stamp's second must intersect that interval. Never round the ordering key."""
    writers = run.get("writers")
    if not isinstance(writers, list) or not writers:
        raise Refusal("SOURCE_RECEIPT_MISSING")
    stamp = parse_iso(pub["updated_at"])
    dated = []
    for w in writers:
        try:
            end = parse_iso(w.get("end_utc"))
        except (TypeError, ValueError):
            raise Refusal("SOURCE_WRITER_TIME") from None
        if end >= stamp + _dt.timedelta(seconds=1):
            raise Refusal("WRITER_AFTER_STAMP")
        dated.append((end, w))
    last = max(e for e, _ in dated)
    finals = [w for e, w in dated if e == last]
    if len(finals) != 1:
        raise Refusal("SOURCE_WRITER_AMBIGUOUS")
    w = finals[0]
    if "report_end" in w and parse_iso(w["report_end"]) < stamp:
        raise Refusal("STAMP_OUTSIDE_WRITER_REPORT")
    if w.get("status") != "success":
        raise Refusal("SOURCE_WRITER_NOT_SUCCESS")
    r = w.get("write_receipt")
    if not isinstance(r, dict) or r.get("canonical_verified") is not True or not isinstance(
            r.get("written_payload_sha256"), str):
        raise Refusal("SOURCE_RECEIPT_MISSING")
    if (r["written_payload_sha256"] != page["page_sha256"] or r.get("canonical_rows") != len(page["rows"])
            or r.get("canonical_width") != page["width"] or w.get("rows_written") != page["symbol_rows"]):
        raise Refusal("PAGE_NOT_THE_PUBLICATION")
    return w


# ------------------------------------------------------------------ population, ranks and arms
def _p(scores: Dict[str, Decimal]) -> Dict[str, int]:
    """2*count(score < x) + count(score = x) for every member (the protocol's mid-percentile numerator)."""
    ordered = sorted(scores.values())
    out: Dict[str, int] = {}
    for key, x in scores.items():
        lo, hi = bisect.bisect_left(ordered, x), bisect.bisect_right(ordered, x)
        out[key] = 2 * lo + (hi - lo)
    return out


def _stamp(text: Optional[str]) -> Optional[_dt.datetime]:
    try:
        return parse_iso(text) if text else None
    except ValueError:
        return None


def form(header: Sequence[Any], rows: Sequence[Sequence[Any]], source_started: _dt.datetime) -> Dict[str, Any]:
    """The protocol's population and arms from one capture. Returns {"status", "reasons", "counts", "members"}.
    status: VALID_ACTIVE, VALID_INACTIVE, SHORTFALL (N > 0 with Q empty) or INVALID (reasons say why)."""
    names = [str(h).strip() for h in header]
    ix = {f: names.index(f) for f in REQUIRED_FIELDS}
    counts: Counter = Counter()
    reasons: List[str] = []
    # R6: a US identity given twice is compared on every trial input before any exclusion is applied
    seen: Dict[str, tuple] = {}
    kept: List[Tuple[int, Sequence[Any]]] = []
    for n, row in enumerate(rows, start=2):
        if all(cell_text(v) == "" for v in row):
            continue
        counts["page_rows"] += 1
        sym = norm(row[ix[F_SYMBOL]])
        inputs = (norm(row[ix[F_CLASS]]), norm(row[ix[F_CURRENCY]]), f_num(row[ix[F_PRICE]]),
                  f_num(row[ix[F_OVERALL]]), f_num(row[ix[F_RISK]]), norm(row[ix[F_ACTION]]),
                  norm(row[ix[F_SECTOR]]), f_at(row[ix[F_UPDATED]]), f_at(row[ix[F_SCHEMA]]),
                  f_at(row[ix[F_PRICE]]) is None, f_at(row[ix[F_OVERALL]]) is None, f_at(row[ix[F_RISK]]) is None)
        if sym.endswith(".US") and sym in seen:
            if seen[sym] != inputs:
                reasons.append("DUPLICATE_CONFLICT")
                counts["duplicate_conflicts"] += 1
            else:
                counts["duplicates_collapsed"] += 1
            continue
        seen[sym] = inputs
        kept.append((n, row))
    raw: Dict[str, Dict[str, Any]] = {}
    for n, row in kept:
        sym = norm(row[ix[F_SYMBOL]])
        action = norm(row[ix[F_ACTION]])
        price = f_num(row[ix[F_PRICE]])
        why = ("not_us" if not sym.endswith(".US") else
               "not_equity" if norm(row[ix[F_CLASS]]) != "EQUITY" else
               "not_usd" if norm(row[ix[F_CURRENCY]]) != "USD" else
               "price" if price is None or price <= 0 else None)
        if action == "INVEST":
            counts["invest_page"] += 1
        if why:
            counts["excluded_" + why] += 1
            if action == "INVEST":
                counts["invest_excluded_" + why] += 1
            continue
        raw[sym] = {"row_num": n, "security_id": sym, "action": action,
                    "sector": norm(row[ix[F_SECTOR]]) or "UNKNOWN",
                    "overall": f_num(row[ix[F_OVERALL]]), "risk": f_num(row[ix[F_RISK]]),
                    "overall_text": f_at(row[ix[F_OVERALL]]) or "", "risk_text": f_at(row[ix[F_RISK]]) or "",
                    "updated": f_at(row[ix[F_UPDATED]]), "version": f_at(row[ix[F_SCHEMA]])}
    counts["raw"] = len(raw)
    unknown = sum(1 for r in raw.values() if r["action"] not in ACTIONS)
    counts["raw_action_unverified"] = unknown
    if unknown:
        reasons.append("ACTION_UNVERIFIED")
    lo, hi = Decimal(0), Decimal(100)
    scored = {k: r for k, r in raw.items() if r["overall"] is not None and r["risk"] is not None
              and lo <= r["overall"] <= hi and lo <= r["risk"] <= hi}
    counts["universe"] = len(scored)
    counts["unscored"] = len(raw) - len(scored)
    invest_raw = [k for k, r in raw.items() if r["action"] == "INVEST"]
    counts["invest_raw"] = len(invest_raw)
    counts["invest_unscored"] = sum(1 for k in invest_raw if k not in scored)
    if not scored:
        reasons.append("UNIVERSE_EMPTY")
    elif 20 * len(scored) < 19 * len(raw):
        reasons.append("UNIVERSE_BELOW_95PCT")
    if counts["invest_unscored"]:
        reasons.append("INVEST_UNSCORED")
    if reasons:
        return {"status": "INVALID", "reasons": sorted(set(reasons)), "counts": dict(counts), "members": []}

    n = len(scored)
    den = 2 * n
    po = _p({k: r["overall"] for k, r in scored.items()})
    pr = _p({k: r["risk"] for k, r in scored.items()})
    members: List[Dict[str, Any]] = []
    for k in sorted(scored):
        r = scored[k]
        no, nr = po[k], pr[k]
        members.append({**r, "p_den": den, "p_overall_num": no, "p_risk_num": nr,
                        "q_overall": 1 + (5 * no) // den, "q_risk": 1 + (5 * nr) // den,
                        "d_overall": 1 + (10 * no) // den, "d_risk": 1 + (10 * nr) // den,
                        "in_i": r["action"] == "INVEST", "in_q": 3 * den <= 5 * no < 4 * den and 5 * nr < 2 * den,
                        "in_l": 5 * nr < 2 * den, "m_weight": Fraction(0), "size_diag": False})
    i_arm = [m for m in members if m["in_i"]]
    q_arm = [m for m in members if m["in_q"]]
    l_arm = [m for m in members if m["in_l"]]
    groups: Dict[Tuple[str, int], List[Dict[str, Any]]] = {}
    for m in l_arm:
        groups.setdefault((m["sector"], m["d_risk"]), []).append(m)
    no_peer = Fraction(0)
    if q_arm:
        for g in groups.values():
            q_g = sum(1 for m in g if m["in_q"])
            for m in g:
                m["m_weight"] = Fraction(q_g, len(q_arm) * len(g))
            if q_g and q_g == len(g):
                no_peer += Fraction(q_g, len(q_arm))
    m_arm = [m for m in members if m["m_weight"] > 0]
    N = len(i_arm)
    insufficient = False
    if N:
        # R7: exact decimals ordered without arithmetic; ties by symbol, then security id (the same here), ascending
        ranked = sorted(q_arm, key=lambda m: (m["security_id"], m["security_id"]))
        ranked = sorted(ranked, key=lambda m: m["overall"], reverse=True)    # a stable sort keeps the tie order
        if len(ranked) < N:
            insufficient = True
        else:
            for m in ranked[:N]:
                m["size_diag"] = True
    for m in members:
        stamp = _stamp(m["updated"])
        m["stamp_missing"] = stamp is None
        m["stale"] = stamp is not None and stamp < source_started
    for arm, group in (("U", members), ("I", i_arm), ("Q", q_arm), ("L", l_arm), ("M", m_arm)):
        counts[f"arm_{arm}"] = len(group)
        counts[f"stale_{arm}"] = sum(1 for m in group if m["stale"])
        counts[f"stamp_missing_{arm}"] = sum(1 for m in group if m["stamp_missing"])
    counts["m_groups"] = len(groups)
    counts["distinct_sectors_u"] = len({m["sector"] for m in members})
    counts["size_diag_selected"] = sum(1 for m in members if m["size_diag"])
    counts["size_diag_insufficient"] = int(insufficient)
    counts["i_also_q"] = sum(1 for m in i_arm if m["in_q"])
    for label in sorted(ACTIONS):
        counts["u_action_" + label] = sum(1 for m in members if m["action"] == label)
    weight_sum = sum((m["m_weight"] for m in members), Fraction(0))
    if q_arm and weight_sum != 1:
        raise IntegrityError("the matched weights do not sum to one")
    status = "VALID_INACTIVE" if N == 0 else ("SHORTFALL" if not q_arm else "VALID_ACTIVE")
    versions = Counter(m["version"] or "" for m in members)
    return {"status": status, "reasons": [], "counts": dict(counts), "members": members,
            "m_weight_sum": str(weight_sum), "q_weight_without_peer": str(no_peer),
            "scoring_versions": dict(sorted(versions.items()))}


def member_row(m: Dict[str, Any], seal_id: str, formation: str, mode: str, capture_id: str) -> Dict[str, Any]:
    return {"seal_id": seal_id, "formation_date": formation, "mode": mode, "capture_id": capture_id,
            "row_num": m["row_num"], "security_id": m["security_id"], "sector": m["sector"],
            "overall_score": m["overall_text"], "risk_score": m["risk_text"], "final_action": m["action"],
            "p_den": m["p_den"], "p_overall_num": m["p_overall_num"], "p_risk_num": m["p_risk_num"],
            "quintile_overall": m["q_overall"], "quintile_risk": m["q_risk"],
            "decile_overall": m["d_overall"], "decile_risk": m["d_risk"],
            "in_i": m["in_i"], "in_q": m["in_q"], "in_l": m["in_l"], "m_weight": str(m["m_weight"]),
            "size_diag": m["size_diag"], "updated_utc": m["updated"], "stale": m["stale"],
            "stamp_missing": m["stamp_missing"], "scoring_version": m["version"]}


def _typed(fields: Sequence[Dict[str, str]], row: Dict[str, Any]) -> List[Any]:
    """A stored row in one typed form, whether built here or read back from BigQuery (text values)."""
    out = []
    for f in sorted(fields, key=lambda f: f["name"]):
        v, typ = row.get(f["name"]), f["type"]
        if v is None or v == "":
            out.append(None)
        elif typ == "INTEGER":
            out.append(int(v))
        elif typ == "BOOLEAN":
            out.append(v if isinstance(v, bool) else str(v).lower() == "true")
        elif typ == "TIMESTAMP":
            out.append(iso(bq_time(v)))
        elif typ == "DATE":
            out.append(str(v)[:10])
        else:
            out.append(str(v))
    return out


def membership_digest(rows: Iterable[Dict[str, Any]]) -> str:
    fields = SCHEMAS[TABLE_MEMBERS][0]
    return sha(canonical(sorted(_typed(fields, r) for r in rows)))


# ------------------------------------------------------------------ stored rows checked against themselves (R4)
def _manifest_of(row: Dict[str, Any], what: str) -> Dict[str, Any]:
    text = str(row.get("manifest") or "")
    if not text or sha(text.encode("utf-8")) != row.get("manifest_sha256"):
        raise IntegrityError(f"a {what} row does not match its manifest digest")
    try:
        manifest = json.loads(text)
    except ValueError:
        raise IntegrityError(f"a {what} row carries a manifest that cannot be read") from None
    if not isinstance(manifest, dict):
        raise IntegrityError(f"a {what} row carries a manifest that cannot be read")
    return manifest


def _columns_agree(fields: Sequence[Dict[str, str]], row: Dict[str, Any], cols: Dict[str, Any], what: str) -> None:
    skip = {"manifest", "manifest_sha256"}
    names = [f for f in fields if f["name"] not in skip]
    if _typed(names, row) != _typed(names, cols):
        raise IntegrityError(f"a {what} row's columns differ from its manifest")


def checked_capture(row: Dict[str, Any]) -> Dict[str, Any]:
    """A capture row as read back: its manifest digest, and every column equal to the manifest's copy of it."""
    manifest = _manifest_of(row, "capture")
    _columns_agree(CAPTURE_FIELDS, row, manifest.get("columns") or {}, "capture")
    out = dict(row)
    out.update({k: v for k, v in (manifest.get("columns") or {}).items()})
    return out


def checked_captures(rows: Iterable[Dict[str, Any]], commit_of: Callable[[str], Optional[_dt.datetime]]
                     ) -> List[Dict[str, Any]]:
    """Capture rows as read back: each checked against its manifest, one row a capture id, with the storage commit
    time BigQuery recorded for its load (None when it cannot be proven)."""
    out, seen = [], set()
    for r in rows:
        c = checked_capture(r)
        if c["capture_id"] in seen:
            raise IntegrityError("a capture id has more than one capture row")
        seen.add(c["capture_id"])
        c["committed_at"] = commit_of(f"selq4_cap_{_jid(c['capture_id'])}")
        out.append(c)
    return out


def checked_seal(row: Dict[str, Any]) -> Dict[str, Any]:
    manifest = _manifest_of(row, "seal")
    _columns_agree(SEAL_FIELDS, row, manifest.get("columns") or {}, "seal")
    return manifest


# ------------------------------------------------------------------ eligibility at the cutoff
def eligible(cap: Dict[str, Any], t: str, cal: Calendar, mode: str = "preflight") -> bool:
    cut = cal.cutoff_at(t)
    try:
        started, done = bq_time(cap["source_started_at"]), bq_time(cap["source_completed_at"])
        published = bq_time(cap["publication_updated_at"])
        return (cap.get("status") == "complete" and cap.get("mode") == mode
                and started >= cal.close_at(t) and started <= published <= done
                and done < cut and published < cut and bq_time(cap["read_completed_at"]) < cut
                and cap.get("committed_at") is not None and bq_time(cap["committed_at"]) < cut)
    except (KeyError, TypeError, ValueError):
        return False


def choose(caps: Sequence[Dict[str, Any]], t: str, cal: Calendar,
           mode: str = "preflight") -> Optional[Dict[str, Any]]:
    """The protocol's deterministic choice: verified source completion, then read time, then run id, descending."""
    ok = [c for c in caps if eligible(c, t, cal, mode)]
    if not ok:
        return None
    return max(ok, key=lambda c: (bq_time(c["source_completed_at"]), bq_time(c["read_completed_at"]),
                                  int(c["source_run_id"]), str(c["capture_id"])))


# ------------------------------------------------------------------ the run
AFTER_RUN_WAIT_S = 1800     # R17: how long a chained run waits for its triggering sync to complete
AFTER_RUN_POLL_S = 20


class Clock:
    def __init__(self, now_fn: Callable[[], _dt.datetime]) -> None:
        self.now_fn = now_fn

    def now(self) -> _dt.datetime:
        t = self.now_fn()
        return t if t.tzinfo else t.replace(tzinfo=UTC)


def registration_state(store: Any, source: Any, cal: Calendar, write: bool, now: _dt.datetime,
                       path: Path = REGISTRATION_PATH) -> Dict[str, Any]:
    """Preflight only in this build (R5). A registration file stops the run: trial activation arrives with its own
    reviewed change (the pinned readiness manifest, scoring and action-policy identity), never by a file alone."""
    if path.exists():
        raise IntegrityError("trial activation is not part of sel_q4_seal 1.0.1; a registration file is refused")
    return {"mode": "preflight", "formations": None}


def git_blob_sha(data: bytes) -> str:
    return hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()


def capture(store: Any, source: Any, clock: Clock, mode: str, write: bool, ids: Dict[str, str]) -> Dict[str, Any]:
    """One read of the publication; stored as the protocol says when --write. Returns the capture's manifest."""
    started = clock.now()
    reason, pub, page, run, writer, repeat_of = None, None, None, None, None, None
    try:
        if source.syncs_running():
            raise Refusal("SYNC_IN_PROGRESS")
        pub = publication(source.read_status())
        page1 = source.read_page()
        page2 = source.read_page()
        pub2 = publication(source.read_status())
        if source.syncs_running():
            raise Refusal("SYNC_IN_PROGRESS")
        completed = clock.now()
        if pub2 != pub:
            raise Refusal("STATUS_CHANGED_DURING_READ")
        page = check_page(page1, pub, completed)
        if check_page(page2, pub, completed)["page_sha256"] != page["page_sha256"]:
            raise Refusal("PAGE_CHANGED_DURING_READ")
        run = source.run(pub["run_id"])
        if str(run.get("id")) != pub["run_id"]:
            raise Refusal("SOURCE_RUN_MISMATCH")
        if run.get("path") != SYNC_WORKFLOW:
            raise Refusal("SOURCE_RUN_NOT_SYNC")
        if not isinstance(run.get("run_attempt"), int) or isinstance(run.get("run_attempt"), bool) \
                or run["run_attempt"] < 1:
            raise Refusal("SOURCE_ATTEMPT_UNKNOWN")
        if run.get("status") != "completed" or not run.get("updated_at") or not run.get("run_started_at"):
            raise Refusal("SOURCE_RUN_NOT_COMPLETED")
        run_started, run_done = parse_iso(run["run_started_at"]), parse_iso(run["updated_at"])
        if run_done > started:
            raise Refusal("SOURCE_RUN_NOT_COMPLETED")
        if not run_started <= parse_iso(pub["updated_at"]) <= run_done:
            raise Refusal("PUBLICATION_CHRONOLOGY")
        writer = final_writer(run, pub, page)
        for prior in store.captures(started.date() - _dt.timedelta(days=4), until=started.date()):
            if (prior.get("status") == "complete" and prior.get("mode") == mode
                    and prior.get("publication_row_sha256") == pub["row_sha256"]):
                if prior.get("page_sha256") != page["page_sha256"]:
                    raise Refusal("PAGE_CHANGED_AFTER_CAPTURE")
                repeat_of = prior["capture_id"]
    except Refusal as exc:
        reason = exc.code
        completed = clock.now()
    except ValueError:
        reason = "SOURCE_RUN_TIMES"
        completed = clock.now()
    status = "refused" if reason else ("repeat" if repeat_of else "complete")
    tag = (pub or {}).get("run_id", "none")
    base = {"trial_id": TRIAL_ID, "protocol_sha256": PROTOCOL_SHA256, "script_version": __version__,
            "script_sha256": SCRIPT_SHA, "mode": mode, "page": PAGE, "read_started_at": iso(started),
            "read_completed_at": iso(completed), "publication": pub,
            "page_sha256": (page or {}).get("page_sha256")}
    capture_id = f"selq4-{started.strftime('%Y%m%dT%H%M%SZ')}-{tag}-{sha(canonical(base))[:8]}"
    readback = None
    if write and status == "complete":
        day = started.date().isoformat()
        grid = [page["header"]] + page["rows"]
        rows = [{"capture_id": capture_id, "capture_date": day, "row_num": i + 1,
                 "cells_json": json.dumps(r, ensure_ascii=False, separators=(",", ":"), allow_nan=False)}
                for i, r in enumerate(grid)]
        for k in range(0, len(rows), ROW_CHUNK):
            store.append(TABLE_ROWS, rows[k:k + ROW_CHUNK], f"selq4_rows_{_jid(capture_id)}_c{k // ROW_CHUNK}")
        back = store.capture_grid(capture_id, day)
        readback = digest_of(back) if back else None
        if readback != page["page_sha256"] or len(back) != len(grid):
            status, reason = "refused", "READBACK_MISMATCH"
    columns = {
        "capture_id": capture_id, "capture_date": started.date().isoformat(), "mode": mode, "status": status,
        "reason": reason, "source_run_id": (pub or {}).get("run_id"),
        "source_run_attempt": (run or {}).get("run_attempt"), "publication_updated_at": (pub or {}).get("updated_at"),
        "source_started_at": (run or {}).get("run_started_at"), "source_completed_at": (run or {}).get("updated_at"),
        "source_conclusion": (run or {}).get("conclusion"), "read_started_at": iso(started),
        "read_completed_at": iso(completed), "row_count": (page or {}).get("symbol_rows"),
        "page_sha256": (page or {}).get("page_sha256"), "readback_sha256": readback,
        "publication_row_sha256": (pub or {}).get("row_sha256"), "script_version": __version__,
        "code_commit": ids.get("commit") or None, "run_id": ids.get("run") or None}
    manifest = dict(base, capture_id=capture_id, status=status, reason=reason, repeat_of=repeat_of, columns=columns)
    if page:
        manifest.update(symbol_rows=page["symbol_rows"], blank_rows=page["blank_rows"], width=page["width"],
                        header_sha256=sha(canonical(page["header"])), latest_row_stamp=page["latest_row_stamp"])
    if run:
        manifest["source_run"] = {k: run.get(k) for k in ("id", "path", "status", "conclusion", "run_started_at",
                                                           "updated_at", "event", "run_attempt")}
        manifest["source_writers"] = len(run.get("writers") or [])
    if writer:
        receipt = writer["write_receipt"]
        manifest["bound_writer"] = {"artifact": writer.get("artifact"), "source": writer.get("source"),
                                    "report_start": writer.get("report_start"), "report_end": writer.get("report_end"),
                                    "start_utc": writer.get("start_utc"), "end_utc": writer.get("end_utc"),
                                    "rows_written": writer.get("rows_written")}
        manifest["bound_receipt"] = {k: receipt.get(k) for k in ("written_payload_sha256", "canonical_rows",
                                                                  "canonical_width", "canonical_method")}
    text = canonical(manifest).decode("utf-8")
    row = dict(columns, manifest=text, manifest_sha256=sha(text.encode("utf-8")))
    if write:
        store.append(TABLE_CAPTURES, [row], f"selq4_cap_{_jid(capture_id)}")
        # R9: the capture row must read back exactly once, equal to what was written
        back = store.capture_markers(capture_id, columns["capture_date"])
        if len(back) != 1 or _typed(CAPTURE_FIELDS, back[0]) != _typed(CAPTURE_FIELDS, row):
            raise IntegrityError("the capture row did not read back as exactly one row equal to what was written")
        checked_capture(back[0])
    return {"status": status, "reason": reason, "capture_id": capture_id, "manifest": manifest, "row": row,
            "page": page, "publication": pub, "repeat_of": repeat_of}


def _seal_row(manifest: Dict[str, Any]) -> Dict[str, Any]:
    text = canonical(manifest).decode("utf-8")
    return dict(manifest["columns"], manifest=text, manifest_sha256=sha(text.encode("utf-8")))


def seal_day(store: Any, cal: Calendar, t: str, index: Optional[int], mode: str, clock: Clock, write: bool,
             ids: Dict[str, str]) -> Dict[str, Any]:
    """Seal formation t once: MISSING, LATE, INVALID, SHORTFALL or VALID_*; returns the seal row."""
    cut, deadline = cal.cutoff_at(t), cal.deadline_at(t)
    seal_id = f"selq4-{mode}-{t}"
    caps = store.captures(_dt.date.fromisoformat(t) - _dt.timedelta(days=1), until=cut.date() + _dt.timedelta(days=1))
    commit_chronology(caps, t, cal, mode)
    chosen = choose(caps, t, cal, mode)
    now = clock.now()
    manifest: Dict[str, Any] = {"trial_id": TRIAL_ID, "protocol_sha256": PROTOCOL_SHA256, "script_version": __version__,
                                "script_sha256": SCRIPT_SHA, "mode": mode, "formation_date": t,
                                "formation_index": index, "cutoff_at": iso(cut), "deadline_at": iso(deadline),
                                "captures_considered": len(caps),
                                "captures_eligible": sum(1 for c in caps if eligible(c, t, cal, mode))}
    status, reason, members, mem_bases = None, None, [], []
    if chosen is None:
        status, reason = "MISSING", "NO_ELIGIBLE_CAPTURE"
    elif now >= deadline - _dt.timedelta(seconds=SEAL_MARGIN_S):
        status, reason = "LATE", "NOT_SEALED_BEFORE_OPEN"
    else:
        manifest["capture_id"] = chosen["capture_id"]
        manifest["capture"] = {k: (iso(bq_time(chosen[k])) if k.endswith("_at") else chosen.get(k))
                               for k in ("source_run_id", "publication_updated_at", "source_started_at",
                                         "source_completed_at", "read_completed_at", "committed_at", "page_sha256")}
        manifest["capture"]["capture_date"] = str(chosen["capture_date"])[:10]
        manifest["capture"]["manifest_sha256"] = chosen["manifest_sha256"]
        grid = verified_capture(store, manifest)
        formed = form(grid[0], grid[1:], bq_time(chosen["source_started_at"]))
        status = formed["status"]
        reason = ",".join(formed["reasons"]) or None
        manifest.update(counts=formed["counts"], reasons=formed["reasons"],
                        m_weight_sum=formed.get("m_weight_sum"), q_weight_without_peer=formed.get("q_weight_without_peer"),
                        scoring_versions=formed.get("scoring_versions"))
        members = [member_row(m, seal_id, t, mode, chosen["capture_id"]) for m in formed["members"]]
    digest = membership_digest(members) if members else None
    member_times: Dict[str, str] = {}
    if write and members:
        for k in range(0, len(members), MEMBER_CHUNK):
            base = f"selq4_mem_{_jid(seal_id)}_c{k // MEMBER_CHUNK}"
            mem_bases.append(base)
            store.append(TABLE_MEMBERS, members[k:k + MEMBER_CHUNK], base)
        back = store.members(seal_id, t)
        if len(back) != len(members) or membership_digest(back) != digest:
            raise IntegrityError("the membership rows did not read back as written; no seal row was written")
        # R3: the membership's own commit (BigQuery's job end time) must precede the open
        for base in mem_bases:
            done = store.committed_at(base)
            if done is not None and done < cut:
                raise IntegrityError("membership committed before the formation cutoff")
            if done is not None:
                member_times[base] = iso(done)
            if done is None or done >= deadline:
                manifest["late_membership"] = base
                status, reason = "LATE", "MEMBERSHIP_COMMITTED_AFTER_OPEN"
                break
    if write and status in SEALED_STATUSES and clock.now() >= deadline:
        status, reason = "LATE", "NOT_SEALED_BEFORE_OPEN"
    manifest["columns"] = {
        "seal_id": seal_id, "formation_date": t, "mode": mode, "formation_index": index, "status": status,
        "reason": reason, "capture_id": manifest.get("capture_id"), "membership_rows": len(members),
        "membership_sha256": digest, "cutoff_at": iso(cut), "deadline_at": iso(deadline),
        "sealed_at": iso(clock.now()), "script_version": __version__, "code_commit": ids.get("commit") or None,
        "run_id": ids.get("run") or None}
    manifest.update(status=status, reason=reason, membership_rows=len(members), membership_sha256=digest,
                    membership_jobs=mem_bases, membership_commits=member_times)
    row = _seal_row(manifest)
    if write:
        base = f"selq4_seal_{_jid(seal_id)}"
        store.append(TABLE_SEALS, [row], base)
        back = store.seal_rows(seal_id, t)
        if len(back) != 1 or checked_seal(back[0]) != manifest or _typed(SEAL_FIELDS, back[0]) != _typed(SEAL_FIELDS, row):
            raise IntegrityError("the seal did not read back as exactly one row equal to what was written")
        if status in SEALED_STATUSES:
            done = store.committed_at(base)
            check_seal_order(manifest, done)
            if done is None or done >= deadline:
                record_late_commit(store, row, done, ids, clock)
                row = dict(row, committed_late=True)
    return row


def check_seal_order(m: Dict[str, Any], done: Optional[_dt.datetime]) -> None:
    """Publication order on the storage clock, with membership times bound into the seal."""
    cut, deadline = bq_time(m["cutoff_at"]), bq_time(m["deadline_at"])
    commits = m.get("membership_commits") or {}
    if set(commits) != set(m["membership_jobs"]):
        raise IntegrityError("membership commit evidence is incomplete")
    if done is not None and done < cut:
        raise IntegrityError("seal committed before the formation cutoff")
    for timestamp in commits.values():
        t = bq_time(timestamp)
        if t < cut or t >= deadline or (done is not None and t > done):
            raise IntegrityError("membership commit outside the sealing window or after the seal")


def commit_chronology(caps: Sequence[Dict[str, Any]], t: str, cal: Calendar, mode: str) -> None:
    """R10: a stored capture's commit can never precede its own read, and a capture that would be eligible but whose
    commit time cannot be proven leaves the choice open: the run stops rather than seal another capture."""
    for c in caps:
        if c.get("mode") != mode or c.get("status") not in ("complete", "repeat"):
            continue
        done = c.get("committed_at")
        if done is not None and bq_time(done) < bq_time(c["read_completed_at"]):
            raise IntegrityError("a capture was committed before its read completed")
        if done is None and c.get("status") == "complete" and eligible(
                dict(c, committed_at=c["read_completed_at"]), t, cal, mode):
            raise IntegrityError("a capture that could decide this formation has no provable commit time")


def verified_grid(store: Any, capture_id: str, day: str, page_sha256: str) -> List[List[Any]]:
    """A stored capture's rows, recomputed to the digest it was sealed with (R4); anything else stops the run."""
    grid = store.capture_grid(capture_id, day)
    if not grid or digest_of(grid) != page_sha256:
        raise IntegrityError("a stored capture does not match its own digest")
    return grid


def verified_capture(store: Any, manifest: Dict[str, Any]) -> List[List[Any]]:
    """Verify the exact stored writer receipt as well as its separately stored grid."""
    cid, c = manifest["capture_id"], manifest["capture"]
    markers = store.capture_markers(cid, c["capture_date"])
    if len(markers) != 1:
        raise IntegrityError("the selected capture must have exactly one receipt")
    r = checked_capture(markers[0])
    if (r["capture_id"] != cid or r["status"] != "complete" or r["mode"] != manifest["mode"]
            or r["manifest_sha256"] != c.get("manifest_sha256")
            or r["page_sha256"] != c["page_sha256"] or r["readback_sha256"] != c["page_sha256"]):
        raise IntegrityError("the selected capture receipt differs from the seal")
    return verified_grid(store, cid, c["capture_date"], c["page_sha256"])


def _detail(row: Dict[str, Any]) -> Dict[str, Any]:
    try:
        body = json.loads(str(row.get("detail") or ""))
    except ValueError:
        raise IntegrityError("a discrepancy carries a detail that cannot be read") from None
    if not isinstance(body, dict):
        raise IntegrityError("a discrepancy carries a detail that cannot be read")
    return body


def checked_discrepancies(store: Any, mode: str, seals: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """R11: every discrepancy once, of a known kind, about a seal that exists, on its date and mode, naming that
    seal's exact manifest digest and deadline. Returns {seal_id: detail} of the LATE_COMMIT records."""
    out: Dict[str, Dict[str, Any]] = {}
    for d in store.discrepancies(mode):
        sid, kind = d.get("seal_id"), d.get("kind")
        if kind != "LATE_COMMIT" or d.get("discrepancy_id") != f"{sid}-{kind}":
            raise IntegrityError("a discrepancy of an unknown kind or identity")
        if sid in out:
            raise IntegrityError("a seal has more than one LATE_COMMIT record")
        seal = seals.get(sid)
        if seal is None:
            raise IntegrityError("a discrepancy names a seal that does not exist")
        m = seal["manifest"]
        body = _detail(d)
        if (str(d.get("formation_date"))[:10] != m["formation_date"] or d.get("mode") != mode
                or body.get("seal_manifest_sha256") != seal["row"]["manifest_sha256"]
                or body.get("deadline_at") != m["deadline_at"]):
            raise IntegrityError("a discrepancy does not match the seal it names")
        if m["status"] not in SEALED_STATUSES or "committed_at" not in body:
            raise IntegrityError("unexpected or incomplete late commit evidence")
        proof = {k: v for k, v in body.items() if k != "evidence_sha256"}
        if sha(canonical(proof)) != body.get("evidence_sha256"):
            raise IntegrityError("late commit evidence differs from its digest")
        stamp = body["committed_at"]
        # Null is an explicitly unverified commit. It remains withheld.
        if stamp is not None:
            try:
                when = parse_iso(stamp)
            except (TypeError, ValueError):
                raise IntegrityError("unreadable late commit time") from None
            authoritative = store.committed_at(f"selq4_seal_{_jid(sid)}")
            if when < bq_time(m["deadline_at"]) or (authoritative is not None and when != authoritative):
                raise IntegrityError("late commit time contradicts deadline or storage record")
        out[sid] = body
    return out


def record_late_commit(store: Any, seal: Dict[str, Any], done: Optional[_dt.datetime], ids: Dict[str, str],
                       clock: Clock) -> None:
    """A persisted LATE_COMMIT discrepancy (R3, R11): the seal stays as written and counts as LATE for every reader.
    The record must read back exactly once; a write that reports success without the row stops the run."""
    sid = seal["seal_id"]
    proof = {"committed_at": iso(done) if done else None, "deadline_at": iso(bq_time(seal["deadline_at"])),
             "seal_manifest_sha256": seal["manifest_sha256"]}
    detail = canonical(dict(proof, evidence_sha256=sha(canonical(proof)))).decode("utf-8")
    row = {"discrepancy_id": f"{sid}-LATE_COMMIT", "seal_id": sid, "formation_date": str(seal["formation_date"])[:10],
           "mode": seal["mode"], "kind": "LATE_COMMIT", "detail": detail, "recorded_at": iso(clock.now()),
           "script_version": __version__, "run_id": ids.get("run") or None}
    store.append(TABLE_DISCREPANCIES, [row], f"selq4_disc_{_jid(sid)}_LATE_COMMIT")
    back = [d for d in store.discrepancies(seal["mode"]) if d.get("seal_id") == sid]
    fields = SCHEMAS[TABLE_DISCREPANCIES][0]
    if len(back) != 1 or _typed(fields, back[0]) != _typed(fields, row):
        raise IntegrityError("the LATE_COMMIT record did not read back as exactly one row")
    reason = "commit time unknown" if done is None else "committed at or after the open"
    _out(f"seal {row['formation_date']}: {reason} - recorded LATE_COMMIT (effective LATE)")


def _sealed(store: Any, mode: str) -> Dict[str, Dict[str, Any]]:
    by_id: Dict[str, Dict[str, Any]] = {}
    for r in store.seal_rows(None, None, mode=mode):
        manifest = checked_seal(r)
        sid = manifest["columns"]["seal_id"]
        if sid in by_id:
            raise IntegrityError("a seal id has more than one seal row")
        if manifest.get("mode") != mode:
            raise IntegrityError("a seal row carries another mode")
        by_id[sid] = {"row": r, "manifest": manifest}
    return by_id


def audit(store: Any, mode: str, write: bool, ids: Dict[str, str], clock: Clock,
          full: bool = False) -> Tuple[List[str], int]:
    """R4, R11: every seal row once and equal to itself; every discrepancy checked against its seal; the latest
    seals' commit times proven or recorded LATE_COMMIT; the latest seals' membership and captured page read back
    (all of them with full=True - the check before a preflight day is relied on). Returns the sealed dates and an
    exit code (1 when a late commit was found)."""
    by_id = _sealed(store, mode)
    late = checked_discrepancies(store, mode, by_id)
    ordered = sorted(by_id.values(), key=lambda x: x["manifest"]["formation_date"])
    rc = 0
    for item in (ordered if full else ordered[-COMMIT_RECENT:]):
        m = item["manifest"]
        sid = m["columns"]["seal_id"]
        if m["status"] in SEALED_STATUSES and sid not in late:
            done = store.committed_at(f"selq4_seal_{_jid(sid)}")
            check_seal_order(m, done)
            if done is None or done >= bq_time(m["deadline_at"]):
                if write:
                    record_late_commit(store, dict(m["columns"], manifest_sha256=item["row"]["manifest_sha256"]),
                                       done, ids, clock)
                else:
                    _out(f"seal {m['formation_date']}: committed at or after the open (effective LATE; not recorded "
                         "in a dry run)")
                rc = 1
    with_members = [x for x in ordered if x["manifest"].get("membership_rows")]
    for item in (with_members if full else with_members[-MEMBER_AUDIT:]):
        m = item["manifest"]
        back = store.members(m["columns"]["seal_id"], m["formation_date"])
        if len(back) != m["membership_rows"] or membership_digest(back) != m["membership_sha256"]:
            raise IntegrityError("a sealed formation's membership no longer matches its seal")
    captured = [x for x in ordered if x["manifest"].get("capture_id")]
    for item in (captured if full else captured[-PAYLOAD_AUDIT:]):
        verified_capture(store, item["manifest"])
    return [x["manifest"]["formation_date"] for x in ordered], rc


def due_formations(cal: Calendar, now: _dt.datetime, sealed: Iterable[str],
                   first_capture: Optional[_dt.datetime] = None) -> List[Tuple[str, Optional[int]]]:
    """Preflight formations whose cutoff has passed and that have no seal yet: the sessions of the last few days
    whose window was still open when the sealer first read (days before it was switched on are not sealed)."""
    done = set(sealed)
    out: List[Tuple[str, Optional[int]]] = []
    day = cal.latest_closed(now)
    seen = 0
    while day and seen < 10:
        seen += 1
        cut = cal.cutoff_at(day)
        if (cut <= now and now - cut <= _dt.timedelta(days=PREFLIGHT_LOOKBACK_DAYS) and day not in done
                and first_capture is not None and cut > first_capture):
            out.append((day, None))
        if now - cut > _dt.timedelta(days=PREFLIGHT_LOOKBACK_DAYS):
            break
        try:
            day = cal.step(day, -1)
        except Refusal:
            break
    return sorted(out)


def upstream_status(info: Dict[str, Any], run_id: str, attempt: int) -> Optional[str]:
    """Classify a single upstream response for a wait or a post-seal diagnostic."""
    if str(info.get("id")) != str(run_id) or info.get("path") != SYNC_WORKFLOW:
        return "UPSTREAM_NOT_THE_SYNC"
    seen = info.get("run_attempt")
    if not isinstance(seen, int) or isinstance(seen, bool) or seen < attempt:
        return "UPSTREAM_ATTEMPT_UNKNOWN"
    if seen > attempt:
        return "UPSTREAM_ATTEMPT_SUPERSEDED"
    if info.get("status") == "completed":
        return None
    return "UPSTREAM_NOT_COMPLETE"


def await_upstream(source: Any, clock: Clock, run_id: str, attempt: int, sleep: Callable[[float], None] = time.sleep,
                   wait_s: int = AFTER_RUN_WAIT_S, poll_s: int = AFTER_RUN_POLL_S,
                   cutoff: Optional[_dt.datetime] = None) -> Optional[str]:
    """R17: wait until the sync run that started this one by its chain job has completed, in the attempt that started
    it. None when it has; otherwise the refusal code. Only the run's record is read (no page, no artifact)."""
    deadline = clock.now() + _dt.timedelta(seconds=wait_s)
    if cutoff is not None:
        deadline = min(deadline, cutoff)
    while clock.now() < deadline:
        info = source.run_status(run_id)
        # Network time counts. A response after the deadline cannot authorize a read.
        if clock.now() > deadline:
            return "UPSTREAM_NOT_COMPLETE"
        reason = upstream_status(info, run_id, attempt)
        if reason != "UPSTREAM_NOT_COMPLETE":
            return reason
        remaining = (deadline - clock.now()).total_seconds()
        if remaining > 0:
            sleep(min(poll_s, remaining))
    return "UPSTREAM_NOT_COMPLETE"


def run(store: Any, source: Any, *, proto: Dict[str, Any], clock: Clock, write: bool,
        ids: Dict[str, str], registration_path: Path = REGISTRATION_PATH, verify_all: bool = False,
        after: Optional[Tuple[str, int]] = None, sleep: Callable[[float], None] = time.sleep) -> int:
    cal = Calendar(proto)
    now = clock.now()
    reg = registration_state(store, source, cal, write, now, path=registration_path)   # R12: before any table
    mode = reg["mode"]
    if write:
        store.ensure_tables()
    sealed, rc = audit(store, mode, write, ids, clock, full=verify_all)
    if verify_all:
        _out(f"verify-all: {len(sealed)} seals, their membership and captured pages match their digests")
        return rc
    # A closed capture window must never hold a due seal behind a poll.
    now = clock.now()
    t = cal.latest_closed(now)
    window_open = t is not None and now < cal.cutoff_at(t)
    held = None
    if after is not None and window_open:
        try:
            held = await_upstream(source, clock, after[0], after[1], sleep=sleep, cutoff=cal.cutoff_at(t))
        except Exception as exc:  # noqa: BLE001 - only the upstream poll; still seal if it crossed the cutoff
            held = "UPSTREAM_UNAVAILABLE"
            _out(f"upstream check failed ({type(exc).__name__})")
            rc = 1
        _out(f"upstream sync run {after[0]} attempt {after[1]}: " + (held or "completed"))
    if held:
        _out(f"capture: not attempted - {held}")
    elif window_open and clock.now() < cal.cutoff_at(t):
        res = capture(store, source, clock, mode, write, ids)
        pub = res.get("publication") or {}
        if res["status"] == "complete":
            page = res["page"]
            _out(f"capture {res['capture_id']}: complete - {page['symbol_rows']} rows, page sha256 "
                 f"{page['page_sha256'][:16]}, source run {pub.get('run_id')}" + ("" if write else " (dry run, nothing written)"))
            if not write:
                formed = form(page["header"], page["rows"], parse_iso(res["manifest"]["source_run"]["run_started_at"]))
                _out("dry-run groups: " + json.dumps({"status": formed["status"], "reasons": formed["reasons"],
                                                      "counts": formed["counts"]}, sort_keys=True))
        elif res["status"] == "repeat":
            _out(f"capture {res['capture_id']}: the same publication and page as {res['repeat_of']} (kept as a repeat)")
        else:
            _out(f"capture {res['capture_id']}: refused - {res['reason']}")
            if res["reason"] == "READBACK_MISMATCH":
                rc = 1
    else:
        _out(f"capture: no formation window is open (mode {mode})")
    # Seal independently, including when the cutoff passed during the poll.
    for t, index in due_formations(cal, clock.now(), sealed, store.first_capture_at()):
        row = seal_day(store, cal, t, index, mode, clock, write, ids)
        counts = json.loads(row["manifest"]).get("counts") or {}
        shown = ("LATE", f"LATE_COMMIT; sealed {row['status']}") if row.get("committed_late") else (row["status"],
                                                                                                    row["reason"])
        _out(f"seal {t} ({mode}): {shown[0]}" + (f" [{shown[1]}]" if shown[1] else "")
             + f" - U {counts.get('universe', '-')}, I {counts.get('arm_I', '-')}, Q {counts.get('arm_Q', '-')}, "
               f"L {counts.get('arm_L', '-')}" + ("" if write else " (dry run, nothing written)"))
        if write and (row["status"] in ("MISSING", "LATE") or row.get("committed_late")):
            rc = 1
    if after is not None and not window_open:
        # Preserve the chained-run diagnostic after sealing, with no sleep or capture.
        info = source.run_status(after[0])
        reason = upstream_status(info, *after)
        _out(f"upstream sync run {after[0]} attempt {after[1]}: " + (reason or "completed"))
    return rc


# ------------------------------------------------------------------ live adapters
class LiveStore:  # pragma: no cover - needs BigQuery
    def __init__(self, session: Any, project: str, dataset: str, location: str) -> None:
        import archive_market_series as ams
        import archive_symbol_deep as asd
        import capture_safety as cs
        self.s, self.p, self.d, self.loc = session, project, dataset, location
        self.ams, self.asd, self.cs = ams, asd, cs

    def ensure_tables(self) -> None:
        for table, spec in SCHEMAS.items():
            self.asd.ensure_table(self.s, self.p, self.d, table, spec=spec)

    def _q(self, sql: str) -> List[Dict[str, Any]]:
        return self.cs.query_all(self.s, self.p, self.loc, sql, label=LABEL)

    def _t(self, table: str) -> str:
        return f"`{self.p}.{self.d}.{table}`"

    def captures(self, since: _dt.date, until: Optional[_dt.date] = None) -> List[Dict[str, Any]]:
        """Capture rows of a date range, each checked against its manifest (R4), with its storage commit time."""
        if not self.cs.table_present(self.s, self.p, self.d, TABLE_CAPTURES):
            return []
        until = until or (since + _dt.timedelta(days=30))
        rows = self._q(f"SELECT * FROM {self._t(TABLE_CAPTURES)} WHERE capture_date BETWEEN DATE '{since}' "
                       f"AND DATE '{until}' ORDER BY read_started_at")
        return checked_captures(rows, self.committed_at)

    def capture_markers(self, capture_id: str, day: str) -> List[Dict[str, Any]]:
        return self._q(f"SELECT * FROM {self._t(TABLE_CAPTURES)} WHERE capture_date = DATE '{str(day)[:10]}' "
                       f"AND capture_id = '{capture_id}'")

    def capture_grid(self, capture_id: str, day: str) -> List[List[Any]]:
        rows = self._q(f"SELECT row_num, cells_json FROM {self._t(TABLE_ROWS)} WHERE capture_date = DATE '{day}' "
                       f"AND capture_id = '{capture_id}' ORDER BY row_num")
        nums = [int(r["row_num"]) for r in rows]
        if nums != list(range(1, len(rows) + 1)):
            raise IntegrityError("a stored capture has missing or repeated rows")
        return [json.loads(r["cells_json"]) for r in rows]

    def members(self, seal_id: str, day: str) -> List[Dict[str, Any]]:
        return self._q(f"SELECT * FROM {self._t(TABLE_MEMBERS)} WHERE formation_date = DATE '{str(day)[:10]}' "
                       f"AND seal_id = '{seal_id}'")

    def seal_rows(self, seal_id: Optional[str], day: Optional[str], mode: Optional[str] = None) -> List[Dict[str, Any]]:
        if not self.cs.table_present(self.s, self.p, self.d, TABLE_SEALS):
            return []
        where = (f"formation_date = DATE '{str(day)[:10]}' AND seal_id = '{seal_id}'" if seal_id
                 else f"mode = '{mode}'")
        return self._q(f"SELECT * FROM {self._t(TABLE_SEALS)} WHERE {where}")

    def discrepancies(self, mode: str) -> List[Dict[str, Any]]:
        if not self.cs.table_present(self.s, self.p, self.d, TABLE_DISCREPANCIES):
            return []
        return self._q(f"SELECT * FROM {self._t(TABLE_DISCREPANCIES)} WHERE mode = '{mode}'")

    def first_capture_at(self) -> Optional[_dt.datetime]:
        if not self.cs.table_present(self.s, self.p, self.d, TABLE_CAPTURES):
            return None
        rows = self._q("SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', MIN(read_started_at)) AS t "
                       f"FROM {self._t(TABLE_CAPTURES)}")
        return parse_iso(rows[0]["t"]) if rows and rows[0].get("t") else None

    def committed_at(self, base: str) -> Optional[_dt.datetime]:
        """The end time BigQuery recorded for the successful job of a load-once chain (server clock), else None."""
        from january_test_seal import _job_get
        k = 0
        while k <= 5:
            jid = base if k == 0 else f"{base}_r{k}"
            job = _job_get(self.s, self.p, self.loc, jid)
            if job is None:
                return None
            st = job.get("status") or {}
            if st.get("state") == "DONE" and not st.get("errorResult"):
                end = (job.get("statistics") or {}).get("endTime")
                return _dt.datetime.fromtimestamp(int(end) / 1000, tz=UTC) if end else None
            k += 1
        return None

    def _load(self, table: str, rows: List[Dict[str, Any]], job_id: str) -> Dict[str, Any]:
        """Submit one append load under `job_id` and wait; an existing job of that id is waited for instead
        (BigQuery refuses a second job with the same id, so a retried write is never applied twice)."""
        from january_test_seal import _job_wait
        data = self.ams.ndjson(rows)
        config = {"jobReference": {"projectId": self.p, "jobId": job_id, "location": self.loc},
                  "configuration": {"load": {
                      "destinationTable": {"projectId": self.p, "datasetId": self.d, "tableId": table},
                      "sourceFormat": "NEWLINE_DELIMITED_JSON", "writeDisposition": "WRITE_APPEND",
                      "createDisposition": "CREATE_NEVER", "schema": {"fields": SCHEMAS[table][0]},
                      "maxBadRecords": 0}, "labels": {"tfb": LABEL}}}
        start = self.s.post(f"{self.asd.BQ_UPLOAD}/projects/{self.p}/jobs?uploadType=resumable", json=config,
                            timeout=60, headers={"X-Upload-Content-Type": "application/octet-stream",
                                                 "X-Upload-Content-Length": str(len(data))})
        if start.status_code != 409:
            if start.status_code not in (200, 201):
                raise RuntimeError(f"load {table}: start {self.ams._err(start)}")
            headers = getattr(start, "headers", {}) or {}
            url = headers.get("Location") or headers.get("location")
            if not url:
                raise RuntimeError(f"load {table}: no upload session")
            put = self.s.put(url, data=data, timeout=600, headers={"Content-Type": "application/octet-stream"})
            if put.status_code not in (200, 201, 409):
                raise RuntimeError(f"load {table}: upload {self.ams._err(put)}")
        return _job_wait(self.s, self.p, self.loc, job_id, time.sleep, time.monotonic)

    def append(self, table: str, rows: List[Dict[str, Any]], base: str) -> None:
        """Append `rows` exactly once under the chain base, base_r1, ... (january_test_seal.load_once's rule):
        a job of the chain that succeeded means the rows are stored; the next id is used only after a failure."""
        from january_test_seal import _job_get, _job_wait
        k = 0
        while True:
            job_id = base if k == 0 else f"{base}_r{k}"
            job = _job_get(self.s, self.p, self.loc, job_id)
            if job is None:
                job = self._load(table, rows, job_id)
            elif (job.get("status") or {}).get("state") != "DONE":
                job = _job_wait(self.s, self.p, self.loc, job_id, time.sleep, time.monotonic)
            if not (job.get("status") or {}).get("errorResult"):
                return
            k += 1
            if k > 5:
                raise RuntimeError(f"load {table}: five attempts failed")


class LiveSource:  # pragma: no cover - needs the workbook and GitHub
    def __init__(self, session: Any, sid: str, repo: str, token: str) -> None:
        import archive_to_bigquery as arc
        self.arc, self.s, self.sid, self.repo, self.token = arc, session, sid, repo, token

    def _request(self, url: str, auth: bool = True) -> Tuple[int, Dict[str, str], bytes]:
        import urllib.error
        import urllib.request

        class _NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args: Any, **kwargs: Any) -> None:
                return None

        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        if auth:
            headers["Authorization"] = f"Bearer {self.token}"
        opener = urllib.request.build_opener(_NoRedirect)
        try:
            with opener.open(urllib.request.Request(url, headers=headers), timeout=120) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as err:
            return err.code, dict(err.headers or {}), err.read() or b""

    def _gh(self, path: str) -> Dict[str, Any]:
        code, _, body = self._request(f"https://api.github.com/repos/{self.repo}{path}")
        if code != 200:
            raise RuntimeError(f"GitHub answered HTTP {code}")
        return json.loads(body.decode("utf-8"))

    def read_status(self) -> List[List[Any]]:
        return self.arc.read_tab(self.s, self.sid, STATUS_TAB)

    def read_page(self) -> List[List[Any]]:
        return self.arc.read_tab(self.s, self.sid, PAGE)

    def _artifact(self, url: str) -> bytes:
        code, headers, body = self._request(url)
        if code in (301, 302, 303, 307, 308):
            location = headers.get("Location") or headers.get("location")
            code, _, body = self._request(location, auth=False)   # a signed URL: the token never leaves GitHub
        if code != 200:
            raise RuntimeError(f"artifact download answered HTTP {code}")
        return body

    def artifacts(self, run_id: str) -> List[Dict[str, Any]]:
        """Every artifact of the run (R8): pages followed until the listing's own total is reached; a short listing
        cannot prove which writer was the final one, so it refuses the read."""
        found: List[Dict[str, Any]] = []
        page = 1
        while True:
            body = self._gh(f"/actions/runs/{int(run_id)}/artifacts?per_page=100&page={page}")
            total = int(body.get("total_count") or 0)
            got = body.get("artifacts") or []
            found.extend(got)
            if len(found) >= total:
                break
            if not got or page >= 20:
                raise Refusal("ARTIFACT_LISTING_INCOMPLETE")
            page += 1
        if len(found) != total:
            raise Refusal("ARTIFACT_LISTING_INCOMPLETE")
        return found

    def writers(self, run_id: str, attempt: Optional[int]) -> List[Dict[str, Any]]:
        """The Global_Markets writer results this run and attempt reported in its own artifacts."""
        if not isinstance(attempt, int) or attempt < 1:
            return []
        main_name = f"tadawul-sync-logs-{run_id}-global-markets"
        recovery_name = f"page-refresh-{run_id}-global-markets"
        out: List[Dict[str, Any]] = []
        for art in self.artifacts(run_id):
            name = art.get("name")
            if name not in (main_name, recovery_name) or art.get("expired"):
                continue
            if str((art.get("workflow_run") or {}).get("id")) != str(run_id):
                raise Refusal("ARTIFACT_OF_ANOTHER_RUN")
            out.extend(writers_in_zip(self._artifact(art["archive_download_url"]), run_id, attempt,
                                      name == recovery_name, name))
        return out

    def run(self, run_id: str) -> Dict[str, Any]:
        r = self._gh(f"/actions/runs/{int(run_id)}")
        info = {k: r.get(k) for k in ("id", "path", "status", "conclusion", "run_started_at", "updated_at", "event",
                                      "run_attempt")}
        info["writers"] = self.writers(run_id, info.get("run_attempt")) if r.get("status") == "completed" else []
        # Recovery filenames lack attempt numbers. Validate every report at the live adapter boundary.
        for writer in info["writers"]:
            _check_report_interval(writer, info)
        return info

    def run_status(self, run_id: str) -> Dict[str, Any]:
        """R17: the run's record only - its workflow, status and latest attempt."""
        r = self._gh(f"/actions/runs/{int(run_id)}")
        return {k: r.get(k) for k in ("id", "path", "status", "conclusion", "run_attempt")}

    def syncs_running(self) -> bool:
        """A sync that is running may be writing the page; a queued one has written nothing yet."""
        wf = urllib.parse.quote("daily_sync.yml")
        return bool(self._gh(f"/actions/workflows/{wf}/runs?status=in_progress&per_page=1").get("total_count"))


_SYMBOL = re.compile(r"[A-Z0-9^][A-Z0-9.\-]*\.US\b")


def where(exc: BaseException) -> str:
    frames = traceback.extract_tb(exc.__traceback__)[-3:]
    return " <- ".join(f"{Path(f.filename).name}:{f.lineno} {f.name}" for f in reversed(frames))


def main(argv: Optional[Sequence[str]] = None, store: Any = None, source: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC),
         sleep: Optional[Callable[[float], None]] = None) -> int:
    ap = argparse.ArgumentParser(description="The formation sealer of trial SEL-Q4-LR-01.")
    ap.add_argument("--write", action="store_true", help="append captures and seals to BigQuery")
    ap.add_argument("--verify-all", action="store_true",
                    help="read back every seal, its membership and its captured page, then stop (no capture, no seal)")
    ap.add_argument("--after-run", default="", help="R17: the sync run whose chain job started this run")
    ap.add_argument("--after-attempt", default="", help="R17: that run's attempt")
    args = ap.parse_args(argv)
    after: Optional[Tuple[str, int]] = None
    if args.after_run or args.after_attempt:
        rid, att = str(args.after_run).strip(), str(args.after_attempt).strip()
        if not (rid.isdigit() and att.isdigit() and int(att) >= 1) or args.verify_all:
            _out("--after-run and --after-attempt need a run id and a positive attempt, and not --verify-all")
            return 2
        after = (rid, int(att))
    if not enabled():
        _out("TFB_SEL_Q4_SEAL is off: nothing was read")
        return 0
    try:
        proto = load_protocol()
        if store is None or source is None:  # pragma: no cover - live
            import archive_market_series as ams
            session = ams.make_session()
            sid, repo, token = _env("DEFAULT_SPREADSHEET_ID"), _env("GITHUB_REPOSITORY"), _env("GITHUB_TOKEN")
            if not sid or not repo or not token:
                _out("DEFAULT_SPREADSHEET_ID, GITHUB_REPOSITORY and GITHUB_TOKEN are required")
                return 2
            store = store or LiveStore(session, _env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                                       _env("TFB_BQ_DATASET", "tfb_archive"), _env("TFB_BQ_LOCATION", "US"))
            source = source or LiveSource(session, sid, repo, token)
        return run(store, source, proto=proto, clock=Clock(now_fn), write=args.write and not args.verify_all,
                   ids={"commit": _env("GITHUB_SHA"), "run": _env("GITHUB_RUN_ID")}, verify_all=args.verify_all,
                   after=after, **({"sleep": sleep} if sleep is not None else {}))
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        _out("at " + where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
