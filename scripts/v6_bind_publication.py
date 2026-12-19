#!/usr/bin/env python3
"""scripts/v6_bind_publication.py - B1 of the score v6 readiness work: publication evidence for a production sync.

VERSION 1.0.0 (2026-12-19) - DIAGNOSTIC ONLY

WHY (owner, 19 Dec 2026 00:28 Riyadh: review the full project with ChatGPT to improve performance; ChatGPT's
rulings of 19 Dec on the v6 readiness check): the score v6 shadow protocol compares v6 with production's stored
monthly score (v5, option A). Its dry runs pair no name, because the archive copies the workbook BEFORE the
post-close production sync, so every stored row predates the formation close. Before any capture can rest on
production's rows, the research archive needs evidence of WHICH sync published WHICH rows, and when.

WHAT IT DOES (read only on the workbook, GitHub and production; append only on its own research tables)
For one completed production sync ("🏦 Tadawul Dashboard Advanced Sync", daily_sync.yml) - its run id and attempt:
  1. identity      the run, its attempt and head_sha from the Actions API (release_decision_feed's provenance
                   check), plus a successful run and a successful final publication job; a dispatch must name the
                   attempt, and a different current attempt is ambiguous_attempt;
  2. publication   both cockpit receipts name this run (await_cockpit_receipts' wait-only reader), and _Status's
                   'TFB Feed <page>' line of each of the four market pages reads OK with exactly this run; read
                   BEFORE and AFTER the page reads, with no production writer in flight around them (bounded wait);
                   a newer run anywhere is superseded;
  3. pages         the four market pages, each read twice; both reads must hash identically (else unstable);
  4. rows          every row of the four pages, with its page and row ordinals, its row JSON as the archive builds
                   it and their SHA-256; duplicates reconciled across pages BEFORE any asset-class filter (the
                   kept copy is the first by page name, then row ordinal - never the copy that qualifies), with
                   conflicting classifications and scores counted;
  5. diagnostics   counts only: full-run rows against preserved or quote-refreshed rows, the pinned scorer, rows
                   updated after the formation close and inside [run start, page publication], publication
                   latency after the close, and time left before the 07:30 New York capture deadline.
Flags (nullable, ChatGPT 19 Dec): publication_verified TRUE or FALSE; scorer_verified NULL
(producer_receipts_unavailable: production emits no scoring receipt yet); common_vintage_verified NULL (decided
by B2); bound FALSE. A diagnostic binding is never promoted into a qualifying capture.

WHAT IT WRITES (only with --write; append only; the run row last; every table read back)
  v6_bind_rows    one row a page row (kept or duplicate)
  v6_bind_pages   one row a page read (two a page)
  v6_bind_runs    one row a binding attempt (published or not), with its manifest and SHA-256
The log carries counts and digests only, never a symbol (the repository is public).

SWITCH: repository Variable TFB_V6_BIND=on for automated runs (default off). A dispatch runs read-only unless
write=true. Nothing here changes the workbook, production, the shared archive or TFB_BQ_AFTER_SYNC.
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
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
for p in (str(ROOT), str(ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from scripts import archive_to_bigquery as arc  # noqa: E402
from scripts import await_cockpit_receipts as awaiter  # noqa: E402
from scripts import release_decision_feed as release  # noqa: E402
import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402

__version__ = "1.0.0"
SCRIPT_VERSION = __version__
CONTRACT = "tfb.v6-bind/1.0.0"
GATE = "TFB_V6_BIND"
PAGES = ("Commodities_FX", "Global_Markets", "Market_Leaders", "Mutual_Funds")   # the universe view's page order
FEED_KEY = "TFB Feed %s"
WRITTEN = ("OK", "PARTIAL_FRESH")          # the sync wrote the page (PARTIAL_FRESH: refresh coverage under its min)
# R2 (review of d0b4c415): the writer leg of each market page (daily_sync.yml's matrix)
WRITER_OF = {"Commodities_FX": "core-pages", "Market_Leaders": "core-pages", "Global_Markets": "global-markets",
             "Mutual_Funds": "mutual-funds"}
# round 3 R1: two vocabularies. A page's own _Status row (column C) reads SUCCESS when the producer wrote it
# (run_dashboard_sync._status_stamp_row); the L:M feed line reads OK (or PARTIAL_FRESH, coverage under its min).
PAGE_WRITTEN = ("SUCCESS", "OK", "PARTIAL_FRESH")
# round 3 R3: every header the diagnostics read must be there exactly once
REQUIRED_HEADERS = ("Symbol", "Asset Class", "Overall Score", "Scoring Schema Version", "Scoring Reco Source",
                    "Last Updated (UTC)", "Warnings")
STRICT_STAMP = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}")
ANY_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}")
SWEEP_GAP_S = 60
CATCHUP_BUDGET_S = 45 * 60
COCKPITS = ("_Status", "Portfolio_Decision", "Top_10_Investments")
PINNED_V5 = "5.12.0"
FULL_RUN_STATUS = "success"
NY = ZoneInfo("America/New_York")
UTC = _dt.timezone.utc
WAIT_MAX_S, POLL_S = 2700, 60
CAL_PATH = ROOT / "config" / "portfolio_evidence_v1.json"
TABLE_RUNS, TABLE_PAGES, TABLE_ROWS = "v6_bind_runs", "v6_bind_pages", "v6_bind_rows"
REASONS = ("unpublished", "unstable", "superseded", "ambiguous_attempt", "writer_active", "identity_refused",
           "read_failed")
_F = lambda name, typ, mode="NULLABLE": {"name": name, "type": typ, "mode": mode}  # noqa: E731
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_ROWS: [_F("binding_id", "STRING", "REQUIRED"), _F("page", "STRING", "REQUIRED"),
                 _F("page_ordinal", "INTEGER", "REQUIRED"), _F("row_ordinal", "INTEGER", "REQUIRED"),
                 _F("symbol", "STRING"), _F("asset_class", "STRING"), _F("kept", "BOOLEAN", "REQUIRED"),
                 _F("duplicate_of_page", "STRING"), _F("duplicate_of_row", "INTEGER"),
                 _F("row_json", "STRING", "REQUIRED"), _F("row_sha256", "STRING", "REQUIRED"),
                 _F("recorded_at", "TIMESTAMP", "REQUIRED")],
    TABLE_PAGES: [_F("binding_id", "STRING", "REQUIRED"), _F("page", "STRING", "REQUIRED"),
                  _F("read_no", "INTEGER", "REQUIRED"), _F("read_started", "TIMESTAMP", "REQUIRED"),
                  _F("read_ended", "TIMESTAMP", "REQUIRED"), _F("row_count", "INTEGER", "REQUIRED"),
                  _F("header_sha256", "STRING", "REQUIRED"), _F("grid_sha256", "STRING", "REQUIRED"),
                  _F("recorded_at", "TIMESTAMP", "REQUIRED")],
    TABLE_RUNS: [_F("binding_id", "STRING", "REQUIRED"), _F("source_run_id", "STRING", "REQUIRED"),
                 _F("source_attempt", "INTEGER"), _F("head_sha", "STRING"), _F("trigger", "STRING", "REQUIRED"),
                 _F("formation_date", "DATE"), _F("formation_close", "TIMESTAMP"),
                 _F("run_started_at", "TIMESTAMP"), _F("publication_at", "TIMESTAMP"),
                 _F("deadline", "TIMESTAMP"), _F("publication_verified", "BOOLEAN"),
                 _F("scorer_verified", "BOOLEAN"), _F("common_vintage_verified", "BOOLEAN"),
                 _F("bound", "BOOLEAN", "REQUIRED"), _F("reason", "STRING"), _F("diagnostics", "STRING", "REQUIRED"),
                 _F("manifest", "STRING", "REQUIRED"), _F("manifest_sha256", "STRING", "REQUIRED"),
                 _F("contract", "STRING", "REQUIRED"), _F("script_version", "STRING", "REQUIRED"),
                 _F("code_sha", "STRING"), _F("recorded_at", "TIMESTAMP", "REQUIRED")]}
FIELDS = {t: [f["name"] for f in s if f["name"] != "recorded_at"] for t, s in SCHEMAS.items()}


class Stop(RuntimeError):
    """The run cannot continue; nothing more is written."""


class NotBound(Exception):
    """A binding attempt that ends with a recorded reason."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason, self.detail = reason, detail


def _out(msg: str) -> None:
    print(f"[v6-bind v{__version__}] {msg}", flush=True)


def enabled() -> bool:
    return (os.getenv(GATE) or "off").strip().lower() in ("1", "on", "true", "yes")


def encoded(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha(value: Any) -> str:
    return hashlib.sha256(encoded(value)).hexdigest()


def stamp(t: Optional[_dt.datetime]) -> Optional[str]:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ") if t else None


def strict_time(text: Any) -> Optional[_dt.datetime]:
    """Round 3 R2: 'YYYY-MM-DD HH:MM:SS+HH:MM' only, its offset validated BEFORE conversion (fromisoformat turns
    +02:60 into +03:00)."""
    t = str(text or "").strip()
    if not STRICT_STAMP.fullmatch(t):
        return None
    oh, om = int(t[-5:-3]), int(t[-2:])
    if oh > 14 or om > 59:
        return None
    return parse_time(t)


def parse_time(v: Any, tz: _dt.tzinfo = UTC) -> Optional[_dt.datetime]:
    """An ISO or 'YYYY-MM-DD HH:MM[:SS]' text; a text without an offset is read in `tz`."""
    if v in (None, ""):
        return None
    text = str(v).strip().replace("Z", "+00:00")
    try:
        t = _dt.datetime.fromisoformat(text)
    except ValueError:
        m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})[ T](\d{1,2}):(\d{2})(?::(\d{2}))?", text)
        if not m:
            return None
        try:
            t = _dt.datetime.fromisoformat(f"{m[1]}T{int(m[2]):02d}:{m[3]}:{m[4] or '00'}")
        except ValueError:
            return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=tz)
    try:
        return t.astimezone(UTC)
    except (OverflowError, ValueError):
        return None


# --------------------------------------------------------------------- the exchange calendar (with early closes)
def load_calendar(path: Path = CAL_PATH) -> Dict[str, Any]:
    cal = json.loads(path.read_text(encoding="utf-8"))["calendar"]
    return {"from": cal["covers"][0], "to": cal["covers"][1], "holidays": set(cal["holidays"]),
            "early": set(cal["early_closes"])}


def close_of(day: str, cal: Dict[str, Any]) -> Optional[_dt.datetime]:
    """The NYSE close of a session (13:00 New York on an early close), None when `day` is no session; a day
    outside the frozen calendar is refused (ValueError), never assumed."""
    if not (cal["from"] <= day <= cal["to"]):
        raise ValueError("the day is outside the frozen exchange calendar")
    d = _dt.date.fromisoformat(day)
    if d.weekday() >= 5 or day in cal["holidays"]:
        return None
    hour = 13 if day in cal["early"] else 16
    return _dt.datetime(d.year, d.month, d.day, hour, 0, tzinfo=NY).astimezone(UTC)


def formation_of(t: _dt.datetime, cal: Dict[str, Any]) -> Tuple[str, _dt.datetime, _dt.datetime]:
    """(formation session, its close, the capture deadline): the last session that closed at or before `t`, and
    07:30 New York on the next session."""
    d = t.astimezone(NY).date()
    for _ in range(15):
        close = close_of(d.isoformat(), cal)
        if close is not None and close <= t:
            break
        d -= _dt.timedelta(days=1)
    else:
        raise ValueError("no session in the last fifteen days")
    n = d + _dt.timedelta(days=1)
    for _ in range(15):
        if close_of(n.isoformat(), cal) is not None:
            break
        n += _dt.timedelta(days=1)
    else:
        raise ValueError("no next session in fifteen days")
    deadline = _dt.datetime(n.year, n.month, n.day, 7, 30, tzinfo=NY).astimezone(UTC)
    return d.isoformat(), close, deadline


# --------------------------------------------------------------------- 1. identity
def identity(source: str, attempt: Optional[int], data: Any) -> Dict[str, Any]:
    """PURE. The run's identity from its provenance: the production sync on main, completed with success, its
    final publication job a success; the attempt named (a dispatch) must be the run's current attempt."""
    proof = release.check_provenance(source, data)
    run = data.get("run") if isinstance(data, dict) else {}
    if not proof.get("ok"):
        raise NotBound("identity_refused", ",".join(proof.get("reasons") or ["provenance"]))
    if not re.fullmatch(r"[0-9a-f]{40}", str(proof.get("head_sha") or "")):
        raise NotBound("identity_refused", "head_sha")
    if run.get("conclusion") != "success" or proof.get("final_job_conclusion") != "success":
        raise NotBound("unpublished", "the sync or its final publication job did not succeed")
    if attempt is not None and proof["run_attempt"] != attempt:
        raise NotBound("ambiguous_attempt", "the run's current attempt is not the one named")
    started = parse_time(run.get("run_started_at"))
    if started is None:
        raise NotBound("identity_refused", "run_started_at")
    writers = writer_intervals(data.get("jobs") or [], proof["run_attempt"], proof["head_sha"], started)
    return {"run_id": source, "attempt": proof["run_attempt"], "head_sha": proof["head_sha"],
            "event": run.get("event"), "started_at": started, "writers": writers}


def writer_intervals(jobs: Sequence[Any], attempt: int, head_sha: str,
                     started: _dt.datetime) -> Dict[str, Tuple[_dt.datetime, _dt.datetime]]:
    """PURE (R2). Each writer leg of THIS attempt: exactly one completed, successful job of the attempt and head,
    with a valid execution interval inside the run. A rerun that did not write a leg (only the final job, a leg
    from an earlier attempt, a skipped leg) cannot be attributed: ambiguous_attempt (unpublished on attempt 1)."""
    why = "ambiguous_attempt" if attempt > 1 else "unpublished"
    out: Dict[str, Tuple[_dt.datetime, _dt.datetime]] = {}
    for leg in sorted(set(WRITER_OF.values())):
        hits = [j for j in jobs if isinstance(j, dict) and str(j.get("name") or "").strip().endswith(f"Data Sync ({leg})")]
        if len(hits) != 1:
            raise NotBound(why, f"writer {leg}: {len(hits)} jobs in this attempt")
        j = hits[0]
        a, b = parse_time(j.get("started_at")), parse_time(j.get("completed_at"))
        if j.get("status") != "completed" or j.get("conclusion") != "success" or j.get("run_attempt") != attempt \
                or j.get("head_sha") != head_sha or a is None or b is None or not (started <= a <= b):
            raise NotBound(why, f"writer {leg} is not this attempt's successful write")
        out[leg] = (a, b)
    return out


def github_attempt_provenance(source: str, http_get: Callable[[str], Any]) -> Dict[str, Any]:
    """The run and the jobs of its CURRENT attempt (the attempt-specific endpoint, R2)."""
    run = http_get("/repos/{repo}/actions/runs/%s" % source)
    attempt = run.get("run_attempt") if isinstance(run, dict) else None
    if type(attempt) is not int or attempt < 1:
        return {"run": run, "jobs": None}
    jobs = http_get("/repos/{repo}/actions/runs/%s/attempts/%d/jobs?per_page=100" % (source, attempt))
    return {"run": run, "jobs": jobs.get("jobs") if isinstance(jobs, dict) else None}


# --------------------------------------------------------------------- 2. publication
def feed_lines(key_grid: Any) -> Dict[str, Dict[str, Any]]:
    """PURE. _Status's 'TFB Feed <page>' line of each market page: its state, run and time (Riyadh)."""
    out: Dict[str, Dict[str, Any]] = {}
    for page in PAGES:
        hits = [str(release._pair(r)[1]) for r in (key_grid or []) if isinstance(r, list)
                and str(release._pair(r)[0]).strip().casefold() == (FEED_KEY % page).casefold()]
        if len(hits) != 1:
            out[page] = {"state": None, "run": None, "at": None, "why": "missing" if not hits else "duplicated"}
            continue
        parts = [p.strip() for p in hits[0].split("|")]
        stamps = [p for p in parts if ANY_STAMP.search(p)]
        strict = len(parts) >= 3 and len(stamps) == 1 and STRICT_STAMP.fullmatch(parts[-1]) is not None
        at = strict_time(parts[-1]) if strict else None            # R3: one explicit-offset stamp, last
        out[page] = {"state": parts[0].upper() if parts else None, "run": release._single_run(hits[0]),
                     "at": at, "why": None if strict else "stamp", "text": hits[0]}
    return out


def page_messages(status_grid: Any) -> Dict[str, Dict[str, Any]]:
    """PURE (R3). _Status A:J: each market page's own publication row - its status, message run, stamp and the
    rows it published. A page without exactly one such row has none."""
    out: Dict[str, Dict[str, Any]] = {}
    for page in PAGES:
        hits = [r for r in (status_grid or []) if isinstance(r, list) and r and str(r[0]).strip() == page]
        if len(hits) != 1 or len(hits[0]) < 7:
            out[page] = {"ok": False, "why": "page row missing or duplicated"}
            continue
        r = hits[0]
        stamp_text = str(r[1]).strip()
        rows = _int(r[6])
        if len(r) < 8:
            out[page] = {"ok": False, "why": "page row too short"}
            continue
        out[page] = {"ok": True, "status": str(r[2]).strip().upper(), "run": release._single_run(str(r[3])),
                     "at": strict_time(stamp_text), "rows": rows, "columns": _int(r[7]),
                     "text": encoded([str(c) for c in r[:10]]).decode()}
    return out


def _int(v: Any) -> Optional[int]:
    try:
        return int(str(v).strip())
    except ValueError:
        return None


def publication(source: str, grids: Dict[str, Any]) -> Dict[str, Any]:
    """PURE. {'state': 'published'|'wait'|'superseded', 'reason', 'feeds', 'receipts'} from one read of the
    cockpit receipts and the _Status feed lines. A newer run anywhere supersedes; a missing or failed line waits."""
    key = cs_slice(grids["_Status"], 12, 13, 60)
    verdict = awaiter.evaluate_wait(source, key, cs_slice(grids["Portfolio_Decision"], 1, 2, 3),
                                    cs_slice(grids["Top_10_Investments"], 1, 2, 3))
    feeds = feed_lines(key)
    msgs = page_messages(grids["_Status"])
    cockpits = {t: awaiter.surface_receipt(grids[t]) for t in ("Portfolio_Decision", "Top_10_Investments")}
    cockpit_ok = all(c.get("state") == "OK" for c in cockpits.values())
    out = {"receipts": verdict.get("reason"), "feeds": feeds, "messages": msgs, "state": "wait",
           "cockpit_at": {t: parse_time(c.get("run_riyadh"), ZoneInfo("Asia/Riyadh")) for t, c in cockpits.items()},
           "reason": "receipts_pending",
           # round 3 recheck: both cockpit receipts (run and render clock) are part of the compared evidence
           "evidence": sha([[f.get("text") for _p, f in sorted(feeds.items())],
                            [m.get("text") for _p, m in sorted(msgs.items())],
                            [[t, str(c.get("consumed_run")), str(c.get("run_riyadh"))] for t, c in sorted(cockpits.items())]])}
    newer = [p for p, f in feeds.items() if f["run"] is not None and int(f["run"]) > int(source)]
    if verdict.get("state") == "stop" or newer:
        out.update(state="superseded", reason="a newer run is published")
        return out
    bad = [p for p, f in feeds.items() if f["state"] not in WRITTEN or f["run"] != source or f["at"] is None]
    bad += [p for p, m in msgs.items() if not m["ok"] or m["status"] not in PAGE_WRITTEN or m["run"] != source
            or m["at"] is None or not m["rows"] or m["rows"] < 1]
    bad = sorted(set(bad))
    if not cockpit_ok:
        out["reason"] = "a cockpit's embedded status is not OK"
    elif verdict.get("state") == "consumed" and not bad:
        out.update(state="published", reason="both receipts, the four feed lines and the four page rows name this run")
    elif bad:
        out["reason"] = "feed lines pending: " + ",".join(sorted(bad))
    return out


def cs_slice(grid: Any, c0: int, c1: int, rows: int) -> list:
    """Columns c0..c1 (1-based) of the first `rows` rows, as the cockpit readers expect (L1:M60 is 12..13)."""
    if not isinstance(grid, list):
        return []
    return [list(r[c0 - 1:c1]) if isinstance(r, list) else [] for r in grid[:rows]]


# --------------------------------------------------------------------- 3./4. pages and rows
def page_rows(page: str, grid: Sequence[Sequence[Any]], page_ordinal: int) -> List[Dict[str, Any]]:
    """PURE. Every non-empty data row of a page (header on row 1), with its ordinals and the archive's row JSON."""
    got, counts = arc.build_rows(page, grid, 1, "1970-01-01", "1970-01-01T00:00:00Z", "")
    if counts["truncated"]:
        raise NotBound("read_failed", "row bound exceeded")
    out = []
    for r in got:
        if r["row_num"] <= 1:
            continue
        rec = json.loads(r["record_json"] or "{}")
        out.append({"page": page, "page_ordinal": page_ordinal, "row_ordinal": int(r["row_num"]),
                    "symbol": (str(rec.get("Symbol") or "").strip().upper() or None),
                    "asset_class": (str(rec.get("Asset Class") or "").strip().upper() or None),
                    "rec": rec, "row_json": r["record_json"] or "{}",
                    "row_sha256": hashlib.sha256((r["record_json"] or "{}").encode()).hexdigest()})
    return out


def reconcile(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """PURE. Duplicates across (and within) pages BEFORE any asset-class filter. The kept copy is the first by
    page order, then row ordinal - never the copy that qualifies. Conflicting classes and scores are counted."""
    first: Dict[str, Dict[str, Any]] = {}
    conflicts = {"asset_class": 0, "overall_score": 0, "last_updated": 0}
    no_symbol = 0
    for r in sorted(rows, key=lambda x: (x["page_ordinal"], x["row_ordinal"])):
        r["kept"], r["duplicate_of"] = False, None
        if not r["symbol"]:
            no_symbol += 1
            continue
        k = first.get(r["symbol"])
        if k is None:
            first[r["symbol"]] = r
            r["kept"] = True
            continue
        r["duplicate_of"] = (k["page"], k["row_ordinal"])
        for field, col in (("asset_class", "Asset Class"), ("overall_score", "Overall Score"),
                           ("last_updated", "Last Updated (UTC)")):
            if str(k["rec"].get(col) or "") != str(r["rec"].get(col) or ""):
                conflicts[field] += 1
    per_page = {p: sum(1 for r in rows if r["page"] == p) for p in PAGES}
    kept_page = {p: sum(1 for r in rows if r["page"] == p and r["kept"]) for p in PAGES}
    return {"rows": len(rows), "symbols": len(first), "duplicates": sum(1 for r in rows if r["duplicate_of"]),
            "no_symbol": no_symbol, "per_page": per_page, "kept_per_page": kept_page, "conflicts": conflicts}


def row_run(warnings: Any) -> Optional[str]:
    """None when the row came from a full run of production's data engine; else why not (score_v6_capture's rule:
    a quote-only refresh or a preserved row keeps an older score)."""
    status = None
    for part in str(warnings or "").split(";"):
        key, _, value = part.strip().partition(":")
        k = key.strip().lower()
        if k.startswith("intraday_quote_"):
            return "preserved"
        if k == "acquisition_status":
            if status is not None and status != value.strip().lower():
                return "not_full_run"
            status = value.strip().lower()
    if status == "preserved":
        return "preserved"
    return None if status == FULL_RUN_STATUS else "not_full_run"


def diagnostics(rows: List[Dict[str, Any]], *, started: _dt.datetime, close: Optional[_dt.datetime],
                published: Dict[str, Optional[_dt.datetime]], deadline: Optional[_dt.datetime],
                bound_at: _dt.datetime) -> Dict[str, Any]:
    """PURE. Counts only, over the kept US equity rows (the population a v6 capture would read)."""
    us = [r for r in rows if r["kept"] and (r["symbol"] or "").endswith(".US") and r["asset_class"] == "EQUITY"]
    c = {"us_equities": len(us), "full_run": 0, "preserved": 0, "not_full_run": 0, "pinned_scorer": 0,
         "scored": 0, "updated_unreadable": 0, "updated_after_close": 0, "updated_in_run_window": 0,
         "eligible_vintage": 0}
    for r in us:
        rec = r["rec"]
        why = row_run(rec.get("Warnings"))
        c["full_run" if why is None else why] += 1
        pinned = str(rec.get("Scoring Schema Version") or "") == PINNED_V5 and \
            str(rec.get("Scoring Reco Source") or "") == "scoring.py v" + PINNED_V5
        c["pinned_scorer"] += int(pinned)
        c["scored"] += int(str(rec.get("Overall Score") or "").strip() != "")
        upd = parse_time(rec.get("Last Updated (UTC)"))
        if upd is None:
            c["updated_unreadable"] += 1
            continue
        after = close is not None and upd > close
        pub = published.get(r["page"])
        inside = pub is not None and started <= upd <= pub
        c["updated_after_close"] += int(after)
        c["updated_in_run_window"] += int(inside)
        c["eligible_vintage"] += int(after and inside and why is None and pinned)
    pubs = [t for t in published.values() if t is not None]
    c["publication_latency_min"] = round((max(pubs) - close).total_seconds() / 60, 1) if pubs and close else None
    c["minutes_left_at_binding"] = round((deadline - bound_at).total_seconds() / 60, 1) if deadline else None
    return c


# --------------------------------------------------------------------- the binding (reads only)
def bind(source: str, attempt: Optional[int], *, trigger: str, provenance: Callable[[str], Any],
         inflight: Callable[[], Any], read: Callable[[str], list], now: Callable[[], _dt.datetime],
         sleep: Callable[[float], None] = time.sleep, wait_s: int = WAIT_MAX_S,
         cal: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """One binding attempt. Never raises NotBound: the result carries the reason. Reads only."""
    cal = cal or load_calendar()
    t0 = now()
    res: Dict[str, Any] = {"source_run_id": source, "source_attempt": attempt, "trigger": trigger,
                           "head_sha": None, "formation_date": None, "formation_close": None, "deadline": None,
                           "run_started_at": None, "publication_at": None, "publication_verified": False,
                           "scorer_verified": None, "common_vintage_verified": None, "bound": False,
                           "reason": None, "pages": [], "rows": [], "evidence": {}, "diagnostics": {}}
    try:
        ident = identity(source, attempt, provenance(source))
        res.update(source_attempt=ident["attempt"], head_sha=ident["head_sha"], run_started_at=ident["started_at"])
        try:
            day, close, deadline = formation_of(ident["started_at"], cal)
            res.update(formation_date=day, formation_close=close, deadline=deadline)
        except ValueError as exc:
            res["evidence"]["calendar"] = str(exc)
        # 2. publication, before the reads (bounded wait)
        end = t0 + _dt.timedelta(seconds=max(0, min(int(wait_s), WAIT_MAX_S)))
        while True:
            if _busy(inflight):
                raise NotBound("writer_active", "a production writer is in flight")
            before = publication(source, {t: read(t) for t in COCKPITS})
            if before["state"] != "wait":
                break
            if now() >= end:
                raise NotBound("unpublished", before["reason"])
            sleep(POLL_S)
        if before["state"] == "superseded":
            raise NotBound("superseded", before["reason"])
        in_attempt(before, ident, now())
        # 3. the pages, two complete sweeps SWEEP_GAP_S apart; the evidence re-read between and after them
        reads: List[Dict[str, Tuple[list, _dt.datetime, _dt.datetime]]] = []
        for n in (1, 2):
            if n == 2:
                sleep(SWEEP_GAP_S)
                _same(source, before, read, inflight)
            got = {}
            for page in PAGES:
                a = now()
                grid = read(page)
                got[page] = (grid, a, now())
            reads.append(got)
        after = _same(source, before, read, inflight)
        if prov_attempt(provenance, source) != ident["attempt"]:
            raise NotBound("ambiguous_attempt", "the run was re-attempted during the binding")
        for n, got in enumerate(reads, 1):
            for page in PAGES:
                grid, a, b = got[page]
                res["pages"].append({"page": page, "read_no": n, "read_started": a, "read_ended": b,
                                     "row_count": len(grid), "header_sha256": sha(grid[0] if grid else []),
                                     "grid_sha256": sha(grid)})
        unstable = [p for p in PAGES if sha(reads[0][p][0]) != sha(reads[1][p][0])]
        if unstable:
            raise NotBound("unstable", "pages changed between the two reads: " + ",".join(unstable))
        rows: List[Dict[str, Any]] = []
        for i, page in enumerate(PAGES, 1):
            complete(page, reads[0][page][0], after["messages"][page]["rows"], after["messages"][page]["columns"])
            rows += page_rows(page, reads[0][page][0], i)
        rec = reconcile(rows)
        published = {p: after["feeds"][p]["at"] for p in PAGES}
        res["publication_at"] = max(t for t in published.values() if t is not None)
        res["rows"] = rows
        res["evidence"].update(receipts=after["receipts"], feeds=_feed_view(after["feeds"]), reconcile=rec,
                               publication_sha256=after["evidence"],
                               writers={leg: [stamp(a), stamp(b)] for leg, (a, b) in sorted(ident["writers"].items())},
                               cockpits={t: stamp(c) for t, c in sorted(after["cockpit_at"].items())})
        res["diagnostics"] = diagnostics(rows, started=ident["started_at"], close=res["formation_close"],
                                         published=published, deadline=res["deadline"], bound_at=now())
        res["publication_verified"] = True
        res["reason"] = "producer_receipts_unavailable"            # scorer_verified stays NULL (no receipts yet)
    except NotBound as nb:
        res["reason"], res["evidence"]["detail"] = nb.reason, nb.detail
        res["publication_verified"] = False if nb.reason not in ("writer_active", "read_failed") else None
    except Exception as exc:  # noqa: BLE001 - a read or API fault is recorded, never taken for evidence
        res["reason"], res["evidence"]["detail"] = "read_failed", type(exc).__name__
        res["publication_verified"] = None
    return res


def _same(source: str, before: Dict[str, Any], read: Callable[[str], list], inflight: Callable[[], Any]) -> Dict[str, Any]:
    """R3/R4: no writer, still published, and the WHOLE evidence (feed lines, page rows, cockpit receipts) unchanged."""
    if _busy(inflight):
        raise NotBound("writer_active", "a production writer started during the reads")
    now_ = publication(source, {t: read(t) for t in COCKPITS})
    if now_["state"] != "published":
        raise NotBound("superseded" if now_["state"] == "superseded" else "unpublished", now_["reason"])
    if now_["evidence"] != before["evidence"] or now_["cockpit_at"] != before["cockpit_at"]:
        raise NotBound("unstable", "the publication evidence changed during the reads")
    return now_


def in_attempt(pub: Dict[str, Any], ident: Dict[str, Any], now_: _dt.datetime) -> None:
    """R3: every page's stamps (feed line and page row) fall inside its writer leg of this attempt, never later
    than now. Round 3 R2: both cockpits rendered within this attempt (after its first writer started), so a rerun
    cannot inherit yesterday's receipts for the same run id."""
    first = min(a for a, _b in ident["writers"].values())
    for tab, t in pub["cockpit_at"].items():
        if t is None or not (first <= t <= now_):
            raise NotBound("ambiguous_attempt" if ident["attempt"] > 1 else "unpublished",
                           f"{tab}: its render is not this attempt's")
    for page in PAGES:
        a, b = ident["writers"][WRITER_OF[page]]
        for t in (pub["feeds"][page]["at"], pub["messages"][page]["at"]):
            if t is None or not (a <= t <= b) or t > now_:
                raise NotBound("unpublished", f"{page}: a stamp outside its writer's interval")


def complete(page: str, grid: Sequence[Sequence[Any]], published: Optional[int], width: Optional[int] = None) -> None:
    """R4: a page is complete only with each required header exactly once and as many data rows as _Status says
    the sync published. Two identical incomplete reads prove nothing."""
    if not grid:
        raise NotBound("unpublished", f"{page}: empty")
    header = [str(c).strip() for c in grid[0]]
    if not width or len(grid[0]) != width:
        raise NotBound("unpublished", f"{page}: the header is not the {width} columns the sync published")
    for h in REQUIRED_HEADERS:
        if header.count(h) != 1:
            raise NotBound("unpublished", f"{page}: header {h!r} is not there exactly once")
    data = sum(1 for r in grid[1:] if any(str(c).strip() for c in r))
    if not published or data != published:
        raise NotBound("unpublished", f"{page}: {data} data rows, the sync published {published}")


def _busy(inflight: Callable[[], Any]) -> bool:
    try:
        got = inflight()
    except Exception as exc:  # noqa: BLE001 - a probe fault is never "no writer"
        raise NotBound("writer_active", "the in-flight probe failed: " + type(exc).__name__) from exc
    if isinstance(got, bool) or not isinstance(got, (list, tuple, int)):
        raise NotBound("writer_active", "the in-flight probe returned no count")
    return bool(got)


def prov_attempt(provenance: Callable[[str], Any], source: str) -> Optional[int]:
    run = (provenance(source) or {}).get("run") or {}
    a = run.get("run_attempt")
    return a if type(a) is int else None


def _feed_view(feeds: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    return {p: {"state": f["state"], "run": f["run"], "at": stamp(f["at"])} for p, f in sorted(feeds.items())}


# --------------------------------------------------------------------- the rows written
def rows_of(res: Dict[str, Any], *, code_sha: str, recorded: _dt.datetime) -> Dict[str, List[Dict[str, Any]]]:
    """PURE. The three tables' rows; the binding id and the manifest are content addresses."""
    page_rows_ = [{k: (stamp(v) if isinstance(v, _dt.datetime) else v) for k, v in p.items()} for p in res["pages"]]
    row_digests = sorted(r["row_sha256"] + ":" + r["page"] + ":" + str(r["row_ordinal"]) for r in res["rows"])
    manifest = {"contract": CONTRACT, "script_version": SCRIPT_VERSION, "source_run_id": res["source_run_id"],
                "source_attempt": res["source_attempt"], "head_sha": res["head_sha"], "trigger": res["trigger"],
                "formation_date": res["formation_date"], "formation_close": stamp(res["formation_close"]),
                "deadline": stamp(res["deadline"]), "run_started_at": stamp(res["run_started_at"]),
                "publication_at": stamp(res["publication_at"]),
                "flags": {"publication_verified": res["publication_verified"],
                          "scorer_verified": res["scorer_verified"],
                          "common_vintage_verified": res["common_vintage_verified"], "bound": res["bound"]},
                "reason": res["reason"], "pages": page_rows_, "rows_sha256": sha(row_digests),
                "rows": len(res["rows"]), "evidence": res["evidence"], "diagnostics": res["diagnostics"],
                "code_sha": code_sha}
    mtext = encoded(manifest).decode()
    msha = hashlib.sha256(mtext.encode()).hexdigest()
    bid = "v6b-" + msha[:24]
    at = stamp(recorded)
    runs = [{"binding_id": bid, "source_run_id": res["source_run_id"], "source_attempt": res["source_attempt"],
             "head_sha": res["head_sha"], "trigger": res["trigger"], "formation_date": res["formation_date"],
             "formation_close": stamp(res["formation_close"]), "run_started_at": stamp(res["run_started_at"]),
             "publication_at": stamp(res["publication_at"]), "deadline": stamp(res["deadline"]),
             "publication_verified": res["publication_verified"], "scorer_verified": res["scorer_verified"],
             "common_vintage_verified": res["common_vintage_verified"], "bound": bool(res["bound"]),
             "reason": res["reason"], "diagnostics": encoded(res["diagnostics"]).decode(), "manifest": mtext,
             "manifest_sha256": msha, "contract": CONTRACT, "script_version": SCRIPT_VERSION,
             "code_sha": code_sha, "recorded_at": at}]
    pages = [dict(p, binding_id=bid, recorded_at=at) for p in page_rows_]
    rows = [{"binding_id": bid, "page": r["page"], "page_ordinal": r["page_ordinal"],
             "row_ordinal": r["row_ordinal"], "symbol": r["symbol"], "asset_class": r["asset_class"],
             "kept": bool(r["kept"]), "duplicate_of_page": (r["duplicate_of"] or (None, None))[0],
             "duplicate_of_row": (r["duplicate_of"] or (None, None))[1], "row_json": r["row_json"],
             "row_sha256": r["row_sha256"], "recorded_at": at} for r in res["rows"]]
    return {TABLE_ROWS: rows, TABLE_PAGES: pages, TABLE_RUNS: runs}


def _norm(v: Any, typ: str) -> Any:
    """R1: one canonical value per schema type, whether it is Python's or BigQuery's REST text."""
    if v is None:
        return None
    if typ == "BOOLEAN":
        if isinstance(v, bool):
            return v
        if str(v).lower() in ("true", "false"):
            return str(v).lower() == "true"
        raise Stop("a boolean read back as something else")
    if typ == "INTEGER":
        if isinstance(v, bool):
            raise Stop("an integer read back as a boolean")
        return int(str(v))
    if typ == "TIMESTAMP":
        t = parse_time(v)
        if t is None:
            raise Stop("a timestamp did not read back")
        return stamp(t)
    if typ == "DATE":
        return str(v)[:10]
    return str(v)


def digest_rows(rows: Sequence[Dict[str, Any]], table: str) -> str:
    """Every selected field must be PRESENT (a missing nullable field is not a NULL), normalised by its type."""
    types = {f["name"]: f["type"] for f in SCHEMAS[table]}
    out = []
    for r in rows:
        missing = [f for f in FIELDS[table] if f not in r]
        if missing:
            raise Stop(f"{table}: a field did not read back")
        out.append(encoded([_norm(r[f], types[f]) for f in FIELDS[table]]).decode())
    return sha(sorted(out))


def sql_readback(project: str, dataset: str, table: str, bid: str) -> str:
    if not re.fullmatch(r"v6b-[0-9a-f]{24}", bid) or table not in SCHEMAS:
        raise Stop("a read this script does not make")
    def col(f: str, typ: str) -> str:
        if typ == "TIMESTAMP":
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', `{f}`, 'UTC') AS `{f}`"
        if typ == "DATE":
            return f"CAST(`{f}` AS STRING) AS `{f}`"
        return f"`{f}`"
    cols = ", ".join(col(x["name"], x["type"]) for x in SCHEMAS[table] if x["name"] != "recorded_at")
    return f"SELECT {cols} FROM `{project}.{dataset}.{table}` WHERE binding_id = '{bid}'"


def publish(session: Any, project: str, dataset: str, location: str, tables: Dict[str, List[Dict[str, Any]]],
            rq: Callable[[str], List[Dict[str, Any]]], load: Callable[..., Any]) -> str:
    """Rows and pages loaded and read back first; the run row last, read back too. Append only."""
    bid = tables[TABLE_RUNS][0]["binding_id"]
    existing = rq(sql_readback(project, dataset, TABLE_RUNS, bid))
    if existing:                                                     # R5: reuse only a whole, intact binding
        run = existing[0]
        if len(existing) != 1 or hashlib.sha256(str(run.get("manifest") or "").encode()).hexdigest() \
                != run.get("manifest_sha256") or "v6b-" + str(run.get("manifest_sha256"))[:24] != bid:
            raise Stop("the existing binding is not intact")
        for table in (TABLE_ROWS, TABLE_PAGES, TABLE_RUNS):
            back = rq(sql_readback(project, dataset, table, bid)) if table != TABLE_RUNS else existing
            if len(back) != len(tables[table]) or digest_rows(back, table) != digest_rows(tables[table], table):
                raise Stop(f"the existing binding's {table} is not the evidence")
        return bid
    for table in (TABLE_ROWS, TABLE_PAGES, TABLE_RUNS):
        rows = tables[table]
        if rows:
            load(session, project, dataset, location, table, None, rows, os.getenv("GITHUB_RUN_ID") or "local",
                 schema=SCHEMAS[table], disposition="WRITE_APPEND")
        back = rq(sql_readback(project, dataset, table, bid))
        if len(back) != len(rows) or digest_rows(back, table) != digest_rows(rows, table):
            raise Stop(f"{table} did not read back as written")
    return bid


# --------------------------------------------------------------------- the catch-up and main
def listed_runs(gh: Callable[[str], Any], now: _dt.datetime, hours: int = 30, max_pages: int = 10) -> List[Dict[str, Any]]:
    """R6: every page of the sync's completed runs back to `hours` ago (CI runs can fill a page)."""
    out: List[Dict[str, Any]] = []
    for page in range(1, max_pages + 1):
        got = (gh("/repos/{repo}/actions/workflows/daily_sync.yml/runs?status=completed&per_page=100&page=%d" % page)
               or {}).get("workflow_runs") or []
        out += got
        oldest = min((parse_time(r.get("run_started_at")) for r in got if parse_time(r.get("run_started_at"))),
                     default=None)
        if len(got) < 100 or oldest is None or now - oldest > _dt.timedelta(hours=hours):
            break
    return out


def missed_runs(list_runs: Callable[[], List[Dict[str, Any]]], bound: set, now: _dt.datetime,
                hours: int = 30) -> List[Tuple[str, int]]:
    """PURE over its inputs: successful production syncs of the last `hours` without a binding row."""
    out = []
    for r in list_runs():
        t = parse_time(r.get("run_started_at"))
        key = (str(r.get("id")), r.get("run_attempt"))
        if r.get("conclusion") == "success" and r.get("event") in release.PRODUCTION_EVENTS and t is not None \
                and now - t <= _dt.timedelta(hours=hours) and type(key[1]) is int and key not in bound:
            out.append(key)
    return sorted(out)[-3:]


def main(argv: Optional[Sequence[str]] = None, *, session: Any = None, deps: Optional[Dict[str, Any]] = None) -> int:
    ap = argparse.ArgumentParser(description="B1: publication evidence for one production sync (diagnostic)")
    ap.add_argument("--run-id", default="")
    ap.add_argument("--run-attempt", default="")
    ap.add_argument("--trigger", default="dispatch", choices=("workflow_run", "schedule", "dispatch"))
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--out", default="v6_bind_publication.json")
    args = ap.parse_args(argv)
    deps = deps or {}
    if args.trigger != "dispatch" and not enabled():
        _out(f"{GATE} is off: nothing is read")
        return 0
    project, dataset = arc._env("TFB_BQ_PROJECT"), arc._env("TFB_BQ_DATASET", "tfb_archive")
    location, sid = arc._env("TFB_BQ_LOCATION", "US"), arc._env("DEFAULT_SPREADSHEET_ID")
    if not project or not sid:
        _out("project or workbook not configured: nothing is read")
        return 1
    session = session or arc.make_session()
    rq = deps.get("rq") or (lambda sql: cs.query_all(session, project, location, sql))
    load = deps.get("load") or asd.load
    gh = deps.get("github") or release._github_json
    now = deps.get("now") or (lambda: _dt.datetime.now(UTC))
    read = deps.get("read") or (lambda tab: _get_grid(session, sid, tab))
    if args.write:
        for t in (TABLE_ROWS, TABLE_PAGES, TABLE_RUNS):
            asd.ensure_table(session, project, dataset, t,
                             spec=(SCHEMAS[t], "recorded_at", ["binding_id"], f"TFB v6 B1 publication evidence: {t}"))
    targets: List[Tuple[str, Optional[int]]] = []
    if args.run_id:
        if not re.fullmatch(r"[1-9][0-9]*", args.run_id) or not re.fullmatch(r"[1-9][0-9]*", args.run_attempt or ""):
            _out("a named run needs its id and attempt")
            return 1
        targets.append((args.run_id, int(args.run_attempt)))
    else:
        done = {(str(r["source_run_id"]), int(r["source_attempt"])) for r in
                rq(f"SELECT source_run_id, source_attempt FROM `{project}.{dataset}.{TABLE_RUNS}` "
                   "WHERE source_attempt IS NOT NULL AND reason NOT IN ('writer_active', 'read_failed') "
                   "AND recorded_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 DAY)")} \
            if args.write else set()
        targets = [(a, b) for a, b in missed_runs(lambda: listed_runs(gh, now()), done, now())]
    if not targets:
        _out("no completed sync to bind")
        return 0
    report = []
    started = now()
    for source, attempt in targets:
        spent = (now() - started).total_seconds()
        if spent >= CATCHUP_BUDGET_S:                                   # R6: the whole run fits its job
            _out("the run's time budget is spent; the rest waits for the next slot")
            break
        wait = 0 if args.trigger == "schedule" else int(min(WAIT_MAX_S, CATCHUP_BUDGET_S - spent))
        res = bind(source, attempt, trigger=args.trigger,
                   provenance=deps.get("provenance") or (lambda s: github_attempt_provenance(s, gh)),
                   inflight=deps.get("inflight") or (lambda: release.github_inflight(http_get=gh)),
                   read=read, now=now, sleep=deps.get("sleep") or time.sleep, wait_s=wait)
        tables = rows_of(res, code_sha=os.getenv("GITHUB_SHA") or "local", recorded=now())
        line = {"published": res["publication_verified"], "reason": res["reason"],
                "rows": len(tables[TABLE_ROWS]), "binding_id": tables[TABLE_RUNS][0]["binding_id"],
                "diagnostics": res["diagnostics"], "manifest_sha256": tables[TABLE_RUNS][0]["manifest_sha256"]}
        if args.write:
            line["written"] = publish(session, project, dataset, location, tables, rq, load)
        _out(json.dumps({k: v for k, v in line.items() if k != "diagnostics"}, sort_keys=True))
        _out("diagnostics " + json.dumps(res["diagnostics"], sort_keys=True))
        report.append(line)
    Path(args.out).write_text(json.dumps(report, indent=2, sort_keys=True, default=str), encoding="utf-8")
    return 0


def _get_grid(session: Any, sid: str, tab: str) -> list:  # pragma: no cover - live Sheets read
    from scripts import archive_coherent_snapshot as acs
    try:
        return acs.get_grid(session, sid, tab)
    except acs.Refused as exc:
        raise NotBound("read_failed", str(exc)) from exc


if __name__ == "__main__":  # pragma: no cover
    try:
        sys.exit(main())
    except Stop as exc:
        _out("stopped: " + str(exc))
        sys.exit(1)
    except Exception as exc:  # noqa: BLE001 - R6: an API's text can carry row values; only its type is logged
        _out("stopped: " + type(exc).__name__)
        sys.exit(1)
