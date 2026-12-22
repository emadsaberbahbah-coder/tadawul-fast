#!/usr/bin/env python3
"""The day's decision, written down once before the US open and never changed afterwards. OBSERVE ONLY.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1) lets the system's choices be judged from 4 Jan 2027 on
what was decided before each session: the picks, the names passed over with their reason, the holdings' instructions, the
days without a purchase and the days on which the evidence failed. The action plan's own archive keeps every run; none of
them says which one was the day's decision, on which settings and which code.

WHAT: the last step of the action plan's workflow. scripts/today_action_plan.py leaves its run as a file on the runner
(TFB_RECEIPT_OUT); this script turns it into one receipt:
  who decided       each source by itself: primary (the plan's own list) and rebound_list, with every name of the cut and the
                    row of the plan's ledger word for word; what was recommended apart from its status now. OPEN = BUY. WAIT
                    (the price is over the zone) = WAIT: conditional, no order. EXECUTED = bought already, no new purchase.
                    INVALIDATED and the names passed over = NO BUY. Any other status is evidence that is not whole.
                    The holdings with the exit plan's instruction, the shares it touches and those that remain
  on what           the plan's own publication record (scripts/plan_publication.py): the ledger's rows must be the record's,
                    the settings, the code, the quote times and the events' days are those of the cut. The age of each page,
                    the broker's capture with its digest, the news gate
  with what         the commit, the SHA-256 of each file in FILES, and the settings of SETTINGS_FROM as this run has them
  how ready         six words a day, each PASS, BLOCK or UNKNOWN with its reason; READY only when each is PASS. An
                    indicator: it decides nothing. The broker is compared both ways: a position or an order that only one side
                    knows is a BLOCK. A missing broker reading is UNKNOWN and does not make the day technical
  kind              economic: whole evidence was read, whatever was bought; a verified page that listed no name is a NO BUY.
                    technical: something of WHOLE failed; the receipt names it and is no observation of the picker
  class             "of record" only when nothing of rehearsal_because is left: the registry frozen and its parents' digests
                    met, the cut's settings and code known, a quote time for each purchase, a digest of the capture. Until then
                    every receipt is a rehearsal and says so
Taken from WINDOW_H hours before the open to the open, by the clock of the store, on a session of scripts/us_sessions.py.

ONE DECISION A SESSION, in three appended rows:
  body   the receipt. It is read back whole before anything else
  seal   names the body. Its job has one fixed name a session and kind, which BigQuery takes once. A name that is taken is looked
         up: done - that seal stands; failed for good - the next name; running or not known - this run stops and waits
  proof  the store's time at which the seal was read back. Only a seal that was read back before the open, and not earlier than
         the window, counts. A run that was cut short before the proof is completed by the next one, if it still is before
         the open; the proof says when the seal was seen, not when it was itself written
A body without a counted seal is nothing. A technical receipt yields to a whole one of the same session. Two seals of one kind
on different receipts are a conflict: no decision is read from such a session (Conflict). A session with neither is a technical
day (missing_sessions). What happens to a decision after its seal - a purchase withdrawn before it was made, a stop, a fill -
is an execution record of its own, tied to the receipt; it is never written here.

WHERE: tfb_archive.decision_receipts, private; two kinds of row, body and seal; append-only. The public log says counts
and words only: no symbol, no amount, no setting's value.
SWITCH: TFB_RECEIPT_WRITE is off | on (repository Variable, the owner's; off here and in the workflow). Off: the receipt is
built and judged, nothing is written. It places, changes and cancels no order and changes no page. ROLLBACK: the Variable.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import math
import os
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import plan_publication, us_sessions  # noqa: E402

__version__ = "1.0.0"
FORMAT = "1"
UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TABLE = "decision_receipts"
SCHEMA = [{"name": "session", "type": "DATE", "mode": "REQUIRED"}, {"name": "row_kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "receipt_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "written_at", "type": "TIMESTAMP", "mode": "REQUIRED"}, {"name": "sha256", "type": "STRING", "mode": "REQUIRED"},
          {"name": "body", "type": "STRING"}, {"name": "run_id", "type": "STRING"}, {"name": "script_version", "type": "STRING"}]
WINDOW_H = 4.0
PAGE_MAX_H = {"Exit_Plan": 3.0, "Daily_Plan": 3.0}                                    # a page older than this is not today's evidence
SEAL_TRIES = 3
SETTINGS_FROM = ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan")     # workflows; the step's env copies them (a test)
FILES = ("scripts/daily_plan.py", "scripts/exit_plan.py", "scripts/rebound_watch.py", "scripts/today_action_plan.py",
         "scripts/market_regime.py", "scripts/ibkr_capture.py", "scripts/us_sessions.py", "scripts/decision_receipt.py",
         "scripts/plan_publication.py",
         ".github/workflows/daily_plan.yml", ".github/workflows/exit_plan.yml", ".github/workflows/rebound_watch.yml",
         ".github/workflows/today_action_plan.yml")
REGISTRY = "config/operating_registry_v1.json"
STATUS = {"OPEN": "BUY", "WAIT": "WAIT", "EXECUTED": "EXECUTED", "INVALIDATED": "NO BUY"}
RECOMMENDED = ("Entry", "Zone Low", "Zone High", "Qty", "Stop", "TP1", "TP2", "Rank", "Score", "ROI 12M %")
_ID = re.compile(r"^[A-Za-z0-9_\-]+$")
_REBOUND = re.compile(r"(?:^|· )\s*SECOND SOURCE\b")


def _out(msg: str) -> None:
    print("[decision-receipt] %s" % msg, flush=True)


def _plain(v: Any) -> Any:
    """A value as JSON holds it. A number that is not finite is text, so it can never be read as a number."""
    if isinstance(v, dict):
        return {str(k): _plain(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_plain(x) for x in v]
    if isinstance(v, (set, frozenset)):
        return sorted((_plain(x) for x in v), key=str)
    if isinstance(v, float) and not math.isfinite(v):
        return str(v)
    return v if v is None or isinstance(v, (str, int, float, bool)) else v.isoformat() if hasattr(v, "isoformat") else str(v)


def canonical(v: Any) -> str:
    return json.dumps(_plain(v), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(body: str) -> str:
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def session_open(day: _dt.date) -> Optional[_dt.datetime]:
    """The open of `day` in UTC; None on a closed day and outside the calendar's table: a day it does not know is no session here."""
    if not us_sessions.TABLE_FROM <= day.isoformat() <= us_sessions.TABLE_TO:
        return None
    h = us_sessions.hours(day)
    if h is None:
        return None
    from zoneinfo import ZoneInfo  # noqa: PLC0415
    return _dt.datetime(day.year, day.month, day.day, h[0][0], h[0][1], tzinfo=ZoneInfo("America/New_York")).astimezone(UTC)


def due(now: _dt.datetime) -> Tuple[Optional[_dt.date], str]:
    """(the session a receipt can be taken for now, why not)."""
    from zoneinfo import ZoneInfo  # noqa: PLC0415
    day = now.astimezone(ZoneInfo("America/New_York")).date()
    opens = session_open(day)
    if opens is None:
        return None, "no US session today" if day.isoformat() <= us_sessions.TABLE_TO else "the session calendar ends before today"
    if now >= opens:
        return None, "the session has begun"
    if now < opens - _dt.timedelta(hours=WINDOW_H):
        return None, "more than %g hours before the open" % WINDOW_H
    return day, ""


# --------------------------------------------------------------------------- the receipt (pure)
def source_of(labels: Any) -> str:
    return "rebound_list" if _REBOUND.search(str(labels or "")) else "primary"


def settings(env: Dict[str, str]) -> Dict[str, str]:
    """The settings the step was given: every TFB_ name of the step, as the workflow resolved it."""
    names = [n for n in (env.get("RECEIPT_SETTINGS") or "").split() if n.startswith("TFB_")]
    return {n: env.get(n, "") for n in sorted(names)}


def file_digests(root: Path = ROOT) -> Dict[str, Optional[str]]:
    return {f: hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None for f in FILES}


def registry_stamp(root: Path = ROOT) -> Dict[str, Any]:
    p = root / REGISTRY
    if not p.is_file():
        return {"read": False}
    raw = p.read_bytes()
    reg = json.loads(raw.decode("utf-8"))
    return {"read": True, "id": reg.get("id"), "version": reg.get("version"), "status": reg.get("status"),
            "sha256": hashlib.sha256(raw).hexdigest(), "parents": reg.get("parents") or {}}


def faults(run: Optional[Dict[str, Any]], day: _dt.date, now: _dt.datetime) -> List[str]:
    """What keeps the evidence of the picker from being whole. Empty: an economic receipt."""
    if not run:
        return ["the action plan left no run"]
    out: List[str] = []
    at = _when_iso(run.get("at"))
    if at is None or at > now + _dt.timedelta(minutes=5) or now - at > _dt.timedelta(hours=1):
        out.append("the run of the action plan is not of this hour")
    d, rows = run.get("d") or {}, run.get("ledger") or []
    if d.get("missing"):
        out.append("not read: %s" % ", ".join(d["missing"]))
    record = plan_publication.read(run.get("publication") or [])
    wrong = plan_publication.matches(record, run.get("ledger_grid") or [], day.isoformat())
    made = (record or {}).get("cut") or {}
    if wrong:
        out.append(wrong)
    elif made.get("quality") != "VERIFIED" or not str(made.get("render") or "").strip():
        out.append("the source page was not verified at the cut, or its render is not known")
    else:
        for what, at_ in (("cut", made.get("at")), ("status", (record.get("status") or {}).get("at"))):
            t = _when_iso(at_)
            if t is None or t > now + _dt.timedelta(minutes=5):
                out.append("the time of the %s is missing or in the future" % what)
            elif what == "status" and now - t > _dt.timedelta(hours=PAGE_MAX_H["Daily_Plan"]):
                out.append("the plan was last looked at more than %g hours ago" % PAGE_MAX_H["Daily_Plan"])
    seen: Dict[Tuple[str, str], int] = {}
    for r in rows:
        pick, sym = r.get("Kind") == "PICK", str(r.get("Symbol") or "").strip()
        k = (source_of(r.get("Labels")) if pick else "primary", sym)
        seen[k] = seen.get(k, 0) + 1
        if r.get("Kind") not in ("PICK", "PIPELINE") or not sym:
            out.append("a row of the plan has no name or no kind")
        elif pick:
            status = str(r.get("Status") or "").strip().upper()
            if status not in STATUS:
                out.append("a pick has no verdict (%s)" % (status if status == "CHECK" else "its status is not known"))
            elif status in ("OPEN", "WAIT") and ticket_fault(r):
                out.append("a pick's ticket is not whole: %s" % ticket_fault(r))
    if any(n > 1 for n in seen.values()):
        out.append("a source decided one name twice")
    return sorted(set(out))


def ticket_fault(row: Dict[str, Any]) -> str:
    """The plan's own test of a ticket, and a whole number of shares."""
    from scripts import daily_plan as dp  # noqa: PLC0415 - one rule
    qty = dp.num(row.get("Qty"))
    if qty is None or qty < 1 or qty != int(qty):
        return "not a whole number of shares"
    return dp.ticket_fault(qty, dp.num(row.get("Zone Low")), dp.num(row.get("Zone High")), dp.num(row.get("Stop")))


def _when_iso(v: Any) -> Optional[_dt.datetime]:
    try:
        t = _dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t.astimezone(UTC) if t.tzinfo else None


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def readiness(run: Optional[Dict[str, Any]], fault: Sequence[str], day: _dt.date) -> Dict[str, Dict[str, str]]:
    """Five of the six words; the sixth (the decision recorded) is the seal's own. PASS, BLOCK or UNKNOWN, each with its reason."""
    say = lambda word, why: {"word": word, "why": why}  # noqa: E731
    d = (run or {}).get("d") or {}
    broker, holdings, ages = d.get("broker") or {}, d.get("holdings") or [], d.get("ages") or {}
    out = {"evidence": say("BLOCK", "; ".join(fault)) if fault else say("PASS", "whole and of today")}
    cap = (run or {}).get("capture") or {}
    if not run or not broker or not broker.get("used") or not cap.get("ok"):
        why = str(broker.get("why") or "no reading of the broker")
        out["broker"], out["protection"] = say("UNKNOWN", why), say("UNKNOWN", "the broker's stops were not read")
        return _rest(out, d, day, say)
    ours: Dict[str, float] = {}
    for h in holdings:                                                       # one name can stand in more than one lot
        if str(h.get("symbol") or "").upper().endswith(".US"):
            ours[h["symbol"]] = ours.get(h["symbol"], 0.0) + (float(h["qty"]) if _is_num(h.get("qty")) else math.nan)
    theirs = {k: float(v) for k, v in (cap.get("positions") or {}).items() if _is_num(v) and v}
    off = [k for k in {*ours, *theirs} if not abs(ours.get(k, 0.0) - theirs.get(k, 0.0)) <= 1e-6]
    picks = {str(p.get("symbol")) for p in d.get("picks") or []}
    loose = [k for part in ("stops", "limits", "stops_unsure") for k, v in (cap.get(part) or {}).items() if v and k not in theirs]
    loose += [k for k, v in (cap.get("buys") or {}).items() if v and k not in picks]
    if cap.get("unread"):
        out["broker"] = say("UNKNOWN", "%d order(s) of the capture could not be read" % len(cap["unread"]))
    elif off or loose:
        out["broker"] = say("BLOCK", "%d name(s) with other shares here than at the broker, %d working order(s) that belong to none" % (len(off), len(loose)))
    else:
        out["broker"] = say("PASS", "positions and working orders agree both ways")
    old = ages.get("Exit_Plan")
    cover = {k: sum(float(q) for _px, q in (cap.get("stops") or {}).get(k) or [] if _is_num(q)) for k in theirs}
    bare = [k for k, q in theirs.items() if q < 0 or cover[k] + 1e-6 < q]
    unsure = [k for k in theirs if (cap.get("stops_unsure") or {}).get(k)]
    if not _is_num(old) or old > PAGE_MAX_H["Exit_Plan"]:
        out["protection"] = say("UNKNOWN", "the exit plan is old or has no time")
    elif bare and not unsure and not cap.get("unread"):
        out["protection"] = say("BLOCK", "%d position(s) at the broker without a stop on every share" % len(bare))
    elif bare or unsure or cap.get("unread"):
        out["protection"] = say("UNKNOWN", "%d stop(s) could not be confirmed" % max(1, len(unsure)))
    else:
        out["protection"] = say("PASS", "a confirmed stop on every share of every position at the broker")
    return _rest(out, d, day, say)


def _rest(out: Dict[str, Dict[str, str]], d: Dict[str, Any], day: _dt.date, say: Callable[[str, str], Dict[str, str]]) -> Dict[str, Dict[str, str]]:
    out["calendar"] = say("PASS", "a session of the table, half day" if us_sessions.hours(day)[1] == us_sessions.HALF_CLOSE else
                          "a session of the table")
    out["funding"] = say("BLOCK", "new purchases are on paper") if d.get("paper") else say("UNKNOWN", "no reviewed funding check exists")
    return out


HOLDING = ("symbol", "action", "why", "qty", "stop", "target", "last", "broker_stop", "broker_cover", "broker_qty", "at_broker",
           "broker_unread", "broker_unsure", "review_reason", "closed_at_broker", "open_sells")


def rehearsal_because(run: Optional[Dict[str, Any]], reg: Dict[str, Any], mine: Dict[str, Optional[str]], made: Dict[str, Any], root: Path) -> List[str]:
    """What keeps this receipt from being one of record under O1. Empty: nothing."""
    out = [] if reg.get("read") and reg.get("status") == "frozen" else ["the operating registry is not frozen"]
    for path, sha in (reg.get("parents") or {}).items():
        have = hashlib.sha256((root / path).read_bytes()).hexdigest() if (root / path).is_file() else None
        if sha is None or have != sha:
            out.append("a parent of the registry is not the frozen one")
            break
    if not made.get("commit") or not made.get("settings") or not made.get("files") or None in (made.get("files") or {}).values():
        out.append("the settings or the code of the cut are not known")
    elif any(mine.get(f) not in (None, sha) for f, sha in made["files"].items()):
        out.append("the code has changed since the cut")
    names = made.get("names") or {}
    if any(not (names.get(str(r.get("Symbol") or "").upper()) or {}).get("quote_at") for r in (run or {}).get("ledger") or [] if r.get("Kind") == "PICK"):
        out.append("a pick has no quote time")
    if not ((run or {}).get("capture") or {}).get("sha256"):
        out.append("the broker's capture has no digest")
    return out


def build(run: Optional[Dict[str, Any]], day: _dt.date, now: _dt.datetime, env: Dict[str, str], root: Path = ROOT) -> Dict[str, Any]:
    """The receipt of `day`. Nothing in it is computed anew: rows and words are the plan's and the exit plan's own."""
    fault = faults(run, day, now)
    d = (run or {}).get("d") or {}
    final = {str(r.get("symbol")): r for r in d.get("final") or []}
    picks = {str(p.get("symbol")): p for p in d.get("picks") or []}
    reads = {str(a.get("symbol")): a for a in d.get("agree") or []}
    record = plan_publication.read((run or {}).get("publication") or []) or {}
    made = record.get("cut") or {}
    sources: Dict[str, Dict[str, Any]] = {"primary": {"decisions": []}, "rebound_list": {"decisions": []}}
    for r in (run or {}).get("ledger") or []:
        sym, pick, status = str(r.get("Symbol") or ""), r.get("Kind") == "PICK", str(r.get("Status") or "").strip().upper()
        sources[source_of(r.get("Labels")) if pick else "primary"]["decisions"].append({
            "symbol": sym, "decision": STATUS.get(status, "NOT KNOWN") if pick else "NO BUY",
            "recommended": {k: r.get(k) for k in RECOMMENDED} if pick else None,
            "status_now": status, "waits_for": str(r.get("Waiting For") or r.get("Status Reason") or ""),
            "ledger_row": r, "pages": reads.get(sym) if pick or sym in reads else None,
            "said_on_the_page": (final.get(sym) or {}).get("do"),
            "working_orders": (picks.get(sym) or {}).get("placed") if pick else None})
    for s in sources.values():
        s["bought"] = sum(1 for x in s["decisions"] if x["decision"] == "BUY")
        s["day"] = "technical" if fault else "BUY" if s["bought"] else "NO BUY"
    holdings = []
    for h in d.get("holdings") or []:
        f = final.get(str(h.get("symbol"))) or {}
        touched = f.get("qty")
        holdings.append(dict({k: h.get(k) for k in HOLDING if k in h}, decision=f.get("decision"), quantity_touched=touched,
                             quantity_remaining=h["qty"] - touched if _is_num(h.get("qty")) and _is_num(touched) else h.get("qty"),
                             said_on_the_page=f.get("do"), order=f.get("order")))
    mine, reg = file_digests(root), registry_stamp(root)
    because = rehearsal_because(run, reg, mine, made, root)
    reg = {k: v for k, v in reg.items() if k != "parents"}
    here = settings(env)
    cap = (run or {}).get("capture") or {}
    return {"format": FORMAT, "session": day.isoformat(), "opens": session_open(day).isoformat(), "built_at": now.isoformat(),
            "kind": "technical" if fault else "economic", "faults": fault, "class": "rehearsal" if because else "of record", "rehearsal_because": because,
            "sources": sources, "holdings": holdings, "readiness": readiness(run, fault, day),
            "evidence": {"publication": record or None, "run_at": (run or {}).get("at"), "ages_h": d.get("ages"), "stale": d.get("stale"), "not_read": d.get("missing"),
                         "broker_capture": {k: cap.get(k) for k in ("ok", "reason", "name", "as_of", "sha256", "positions", "stops", "limits", "buys", "stops_unsure", "unread")},
                         "news_gate": {k: (d.get("news") or {}).get(k) for k in ("read", "verdict", "at", "age_h")}},
            "mode": "paper" if d.get("paper") else "unknown", "registry": reg,
            "code": {"commit": env.get("GITHUB_SHA") or None, "files": mine}, "settings_now": here,
            "settings_changed_since_the_cut": sorted(n for n, v in (made.get("settings") or {}).items() if n in here and here[n] != v),
            "script_version": __version__}


# --------------------------------------------------------------------------- the store
class Conflict(RuntimeError):
    """Two seals of one kind on different receipts: the session has no decision until a person has looked."""


class Pending(RuntimeError):
    """A job of this name is running, or its end is not known: nothing more is written now."""


class Store:
    """decision_receipts in BigQuery. add() is one load job with a name of its own: BigQuery takes a job name once."""

    def __init__(self, session: Any, project: str, dataset: str, location: str):
        if not all(_ID.match(x or "") for x in (project, dataset, location)):
            raise RuntimeError("the BigQuery project, dataset or location is missing or malformed")
        self.http, self.project, self.dataset, self.location = session, project, dataset, location

    def ensure(self) -> None:
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        base = "%s/projects/%s/datasets/%s/tables" % (bq.BQ_API, self.project, self.dataset)
        resp = self.http.get("%s/%s" % (base, TABLE), timeout=60)
        if resp.status_code == 200:
            return
        if resp.status_code != 404:
            raise RuntimeError("table %s: %s" % (TABLE, bq._err(resp)))
        resp = self.http.post(base, timeout=60, json={
            "tableReference": {"projectId": self.project, "datasetId": self.dataset, "tableId": TABLE}, "schema": {"fields": SCHEMA},
            "description": "The day's decision, written before the US open and never changed (scripts/decision_receipt.py). "
                           "A body counts only with a seal that was read back before the open (proof)."})
        if resp.status_code not in (200, 201, 409):
            raise RuntimeError("create %s: %s" % (TABLE, bq._err(resp)))

    def add(self, row: Dict[str, Any], job_id: str) -> bool:
        """True when the row went in, False when the job's name is taken."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        try:
            bq._load(self.http, self.project, self.dataset, TABLE, TABLE, self.location, bq.ndjson([row]), job_id, SCHEMA, "WRITE_APPEND")
        except RuntimeError as exc:
            if "already exists" in str(exc).lower():
                return False
            raise
        return True

    def job(self, job_id: str) -> str:
        """done | failed | running | unknown: what became of the job of that name."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        resp = self.http.get("%s/projects/%s/jobs/%s?location=%s" % (bq.BQ_API, self.project, job_id, self.location), timeout=60)
        status = ((resp.json() or {}).get("status") or {}) if resp.status_code == 200 else {}
        if status.get("state") == "DONE":
            return "failed" if status.get("errorResult") else "done"
        return "running" if status.get("state") in ("PENDING", "RUNNING") else "unknown"

    def sql(self, day: str) -> str:
        cols = [c["name"] for c in SCHEMA]
        inner = {"session": "CAST(session AS STRING) AS session", "written_at": "UNIX_MICROS(written_at) AS written_at"}
        return ("SELECT TO_JSON_STRING(STRUCT(%s)) AS row_json, UNIX_MICROS(CURRENT_TIMESTAMP()) AS read_us FROM (SELECT 1 AS one) LEFT JOIN "
                "(SELECT %s FROM `%s.%s.%s` WHERE session = DATE '%s') ON TRUE" % (
                    ", ".join(cols), ", ".join(inner.get(c, c) for c in cols), self.project, self.dataset, TABLE, _dt.date.fromisoformat(day).isoformat()))

    def rows(self, day: str) -> Tuple[List[Dict[str, Any]], _dt.datetime]:
        """(the session's rows, BigQuery's own time of the read). A read that is not whole raises."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        resp = self.http.post("%s/projects/%s/queries" % (bq.BQ_API, self.project), timeout=90, json={
            "query": self.sql(day), "useLegacySql": False, "location": self.location, "timeoutMs": 60000, "useQueryCache": False})
        got = resp.json() or {} if resp.status_code == 200 else {}
        found = got.get("rows") or []
        if got.get("jobComplete") is not True or got.get("errors") or got.get("pageToken") or not found or \
                len(found) != int(got.get("totalRows") or 0):
            raise RuntimeError("the receipts of the session were not read whole: %s" % bq._err(resp))
        rows = [json.loads(r["f"][0]["v"]) for r in found]
        return [dict(r, written_at=_micros(r["written_at"])) for r in rows if r.get("receipt_id")], _micros(found[0]["f"][1]["v"])


def _micros(v: Any) -> _dt.datetime:
    return _dt.datetime(1970, 1, 1, tzinfo=UTC) + _dt.timedelta(microseconds=int(v))


def window_of(day: str) -> Tuple[_dt.datetime, _dt.datetime]:
    opens = session_open(_dt.date.fromisoformat(day))
    if opens is None:
        raise ValueError("no session of the calendar")
    return opens - _dt.timedelta(hours=WINDOW_H), opens


def _bodies(rows: Sequence[Dict[str, Any]], day: str) -> Dict[Tuple[str, str], Dict[str, Any]]:
    """(receipt id, kind) -> the document of each body that is whole and says what its row says."""
    out = {}
    for r in rows:
        if r["row_kind"] == "body" and digest(r.get("body") or "") == r["sha256"] and r["receipt_id"] == receipt_id(day, r["sha256"]):
            doc = json.loads(r["body"])
            if doc.get("session") == day and doc.get("kind") == r["kind"]:
                out[(r["receipt_id"], r["kind"])] = doc
    return out


def receipt_id(day: str, sha: str) -> str:
    return "%s-%s" % (day, sha[:32])


def seal_of(rows: Sequence[Dict[str, Any]], kind: str) -> Optional[Dict[str, Any]]:
    """The seal of one kind, proved or not. Two of them on different receipts: Conflict."""
    seals = [r for r in rows if r["row_kind"] == "seal" and r["kind"] == kind]
    if len({(r["receipt_id"], r["sha256"]) for r in seals}) > 1:
        raise Conflict("two %s seals for one session" % kind)
    return seals[0] if seals else None


def sealed(rows: Sequence[Dict[str, Any]], day: str) -> Dict[str, Dict[str, Any]]:
    """kind -> the document whose seal counts: its body is whole, and a proof says that the seal was read back inside the window."""
    start, opens = window_of(day)
    bodies, out = _bodies(rows, day), {}
    for kind in ("economic", "technical"):
        s = seal_of(rows, kind)
        if s is None or (s["receipt_id"], kind) not in bodies:
            continue
        for r in rows:
            if r["row_kind"] == "proof" and r["kind"] == kind and r["receipt_id"] == s["receipt_id"] and r["sha256"] == s["sha256"]:
                try:
                    seen = _when_iso(json.loads(r.get("body") or "{}").get("seal_read_at"))
                except ValueError:
                    seen = None
                if seen is not None and start <= seen < opens:
                    out[kind] = bodies[(s["receipt_id"], kind)]
    return out


def decision_of(rows: Sequence[Dict[str, Any]], day: str) -> Optional[Dict[str, Any]]:
    """The one decision of a session: the whole receipt, else the technical one, else None (a technical day without a receipt).
    Raises Conflict when two seals of one kind name different receipts."""
    got = sealed(rows, day)
    return got.get("economic") or got.get("technical")


def missing_sessions(have: Sequence[str], first: _dt.date, last: _dt.date) -> List[str]:
    """The sessions from `first` to `last` without a sealed receipt: technical days, never filled in afterwards."""
    days = [first + _dt.timedelta(days=i) for i in range((last - first).days + 1)]
    return [x.isoformat() for x in days if session_open(x) is not None and x.isoformat() not in set(have)]


def _put(store: Any, row: Dict[str, Any], name: str) -> None:
    """One row under a job name that is used once. A taken name: its job is done - the row is there; it failed for good - the
    next name; it runs or is not known - Pending."""
    for n in range(1, SEAL_TRIES + 1):
        if store.add(row, "%s_%d" % (name, n)):
            return
        what = store.job("%s_%d" % (name, n))
        if what == "done":
            return
        if what != "failed":
            raise Pending("a job of this name is %s" % what)
    raise RuntimeError("every job of this name has failed")


def record(store: Any, receipt: Dict[str, Any], run_id: str) -> str:
    """Body, read back, seal, read back, proof, read back. Returns the word of what happened; raises when a step is not known to
    have worked. A seal that an earlier run left without its proof is proved here, whoever's it is."""
    day, kind = receipt["session"], receipt["kind"]
    start, opens = window_of(day)
    stamp = lambda t: t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    base = "tfb_receipt_%%s_%s" % day.replace("-", "")
    rows, now = store.rows(day)
    if now >= opens:
        return "too late: nothing written"
    if now < start:
        return "too early: nothing written"
    got = sealed(rows, day)
    if "economic" in got or (kind == "technical" and "technical" in got):
        return "already sealed: nothing written"
    body = canonical(receipt)
    sha = digest(body)
    row = {"session": day, "kind": kind, "run_id": run_id or None, "script_version": __version__}
    seal = seal_of(rows, kind)
    if seal is None:
        mine = dict(row, receipt_id=receipt_id(day, sha), sha256=sha)
        _put(store, dict(mine, row_kind="body", written_at=stamp(now), body=body), base % "body" + "_" + sha[:32])
        rows, now = store.rows(day)
        if canonical(_bodies(rows, day).get((mine["receipt_id"], kind)) or {}) != body:
            raise RuntimeError("the receipt was not read back whole; it is not sealed")
        if now >= opens:
            return "too late: the body has no seal and does not count"
        _put(store, dict(mine, row_kind="seal", written_at=stamp(now), body=None), base % "seal" + "_" + kind)
        rows, now = store.rows(day)
        seal = seal_of(rows, kind)
        if seal is None:
            raise RuntimeError("the seal was not read back")
    if now >= opens:
        return "too late: the seal was not read back before the open and does not count"
    if (seal["receipt_id"], kind) not in _bodies(rows, day):
        raise RuntimeError("the seal names a body that is not there or not whole")
    proof = dict(row, receipt_id=seal["receipt_id"], sha256=seal["sha256"], row_kind="proof", written_at=stamp(now), body=canonical({"seal_read_at": stamp(now)}))
    _put(store, proof, base % "proof" + "_%s_%s" % (kind, digest(stamp(now) + (run_id or ""))[:12]))
    rows, now = store.rows(day)
    if kind not in sealed(rows, day):
        raise RuntimeError("the proof was not read back")
    return "sealed" if seal["sha256"] == sha else "sealed: the receipt of an earlier run is the decision, this one does not count"


def main(argv: Optional[Sequence[str]] = None, *, now: Optional[_dt.datetime] = None, store: Any = None,
         env: Optional[Dict[str, str]] = None) -> int:
    ap = argparse.ArgumentParser(description="The day's decision, written once before the US open")
    ap.add_argument("--input", required=True, help="the file today_action_plan.py left (TFB_RECEIPT_OUT)")
    a = ap.parse_args(list(argv) if argv is not None else None)
    env, now = dict(os.environ) if env is None else env, now or _dt.datetime.now(UTC)
    day, why = due(now)
    if day is None:
        _out("no receipt now: %s" % why)
        return 0
    run = None
    try:
        run = json.loads(Path(a.input).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _out("the action plan's run was not read: %s" % type(exc).__name__)
    receipt = build(run if isinstance(run, dict) else None, day, now, env)
    _out("%s receipt for %s: %s" % (receipt["kind"], day, "; ".join(
        "%s %d name(s), %d to buy" % (n, len(s["decisions"]), s["bought"]) for n, s in sorted(receipt["sources"].items()))))
    _out("%d holding(s); %d setting(s); registry %s %s" % (len(receipt["holdings"]), len(receipt["settings_now"]),
                                                            receipt["registry"].get("version") or "not read", receipt["registry"].get("status") or ""))
    for f in receipt["faults"]:
        _out("fault: %s" % f)
    _out("class: %s%s" % (receipt["class"], " - " + "; ".join(receipt["rehearsal_because"]) if receipt["rehearsal_because"] else ""))
    _out("ready: %s" % ", ".join("%s %s" % (k, v["word"]) for k, v in receipt["readiness"].items()))
    if (env.get("TFB_RECEIPT_WRITE") or "off").strip().lower() != "on":
        _out("TFB_RECEIPT_WRITE is not on: nothing written")
        return 0
    try:
        if store is None:                                                             # pragma: no cover - needs a real key
            from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
            store = Store(make_session(), env.get("TFB_BQ_PROJECT", ""), env.get("TFB_BQ_DATASET", ""), env.get("TFB_BQ_LOCATION", ""))
            store.ensure()
        word = record(store, receipt, env.get("GITHUB_RUN_ID", ""))
    except Exception as exc:  # noqa: BLE001 - the page is written; a receipt that is not sealed does not count
        _out("NOT RECORDED: %s" % type(exc).__name__)
        print("::warning::Decision receipt: not recorded (%s)" % type(exc).__name__, flush=True)
        return 1
    _out(word)
    return 0


if __name__ == "__main__":
    sys.exit(main())
