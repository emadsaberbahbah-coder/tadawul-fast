#!/usr/bin/env python3
"""The day's decision, written down once before the US open and never changed afterwards. OBSERVE ONLY.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1) lets the system's choices be judged from 4 Jan 2027 on
what was decided before each session: the picks, the names passed over with their reason, the holdings' instructions, the
days without a purchase and the days on which the evidence failed. The action plan's own archive keeps every run; none of
them says which one was the day's decision, on which settings and which code.

WHAT: the last step of the action plan's workflow. scripts/today_action_plan.py leaves its run as a file on the runner
(TFB_RECEIPT_OUT); this script turns it into one receipt:
  who decided       each source by itself: primary (the plan's own list) and rebound_list, with every name of the cut
                    and the row of the plan's ledger word for word; the holdings with the exit plan's instruction, the
                    broker's stop and the orders at work
  on what           the cut's time, render and quality, the age of each page, the time of the broker's capture, the news gate
  with what         the commit, the SHA-256 of each file in FILES, and every setting of SETTINGS_FROM with its value
  how ready         six words a day, each PASS, BLOCK or UNKNOWN with its reason; READY only when each is PASS. An
                    indicator: it decides nothing
  kind              economic: whole evidence was read, whatever was bought. technical: something of WHOLE failed; the
                    receipt names it and is no observation of the picker
A receipt is taken only from WINDOW_H hours before the open to the open, on a session of scripts/us_sessions.py.

ONE DECISION A SESSION: the body is written first; it is read back whole, by BigQuery's own clock before the open; only
then is it sealed. The seal of a whole receipt has one fixed job name a session, which BigQuery takes once: a second whole
receipt cannot be sealed. A body without a seal counts for nothing, so a write that was cut short leaves no decision and
the next run writes again. A technical receipt is sealed under its own name and yields to a whole one of the same
session. A session with neither is a technical day (missing_sessions). Nothing is written for a session that has begun.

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
from typing import Any, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import us_sessions  # noqa: E402

__version__ = "1.0.0"
FORMAT = "1"
UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TABLE = "decision_receipts"
SCHEMA = [{"name": "session", "type": "DATE", "mode": "REQUIRED"}, {"name": "row_kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "receipt_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "at", "type": "TIMESTAMP", "mode": "REQUIRED"}, {"name": "sha256", "type": "STRING", "mode": "REQUIRED"},
          {"name": "body", "type": "STRING"}, {"name": "run_id", "type": "STRING"}, {"name": "script_version", "type": "STRING"}]
WINDOW_H = 4.0
PAGE_MAX_H = {"Exit_Plan": 3.0, "Daily_Plan": 3.0}                                    # a page older than this is not today's evidence
SEAL_TRIES = 3
SETTINGS_FROM = ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan")     # workflows; the step's env copies them (a test)
FILES = ("scripts/daily_plan.py", "scripts/exit_plan.py", "scripts/rebound_watch.py", "scripts/today_action_plan.py",
         "scripts/market_regime.py", "scripts/ibkr_capture.py", "scripts/us_sessions.py", "scripts/decision_receipt.py",
         ".github/workflows/daily_plan.yml", ".github/workflows/exit_plan.yml", ".github/workflows/rebound_watch.yml",
         ".github/workflows/today_action_plan.yml")
REGISTRY = "config/operating_registry_v1.json"
_ID = re.compile(r"^[A-Za-z0-9_\-]+$")
_REBOUND = re.compile(r"(?:^|· )\s*SECOND SOURCE\b")
_STAMP = re.compile(r"(\d{4})-(\d\d)-(\d\d)[ T](\d\d):(\d\d)")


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
            "sha256": hashlib.sha256(raw).hexdigest()}


def _when(v: Any) -> Optional[_dt.datetime]:
    m = _STAMP.search(str(v or ""))
    return _dt.datetime(*[int(x) for x in m.groups()], tzinfo=RIYADH).astimezone(UTC) if m else None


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
    if not rows:
        out.append("the plan has no cut for the session")
    if any(str(r.get("Plan Date") or "")[:10] != day.isoformat() for r in rows):
        out.append("a row of the plan is of another day")
    if len({(r.get("Cut At (Riyadh)"), r.get("Source Render"), r.get("Cut Quality")) for r in rows}) > 1:
        out.append("the plan's rows are of more than one cut")
    if rows and any(str(r.get("Cut Quality") or "") != "VERIFIED" for r in rows):
        out.append("the source pages were not verified at the cut")
    cut = _when(rows[0].get("Cut At (Riyadh)")) if rows else None
    if rows and (cut is None or cut > now):
        out.append("the time of the cut is missing or in the future")
    seen: Dict[Tuple[str, str], int] = {}
    for r in rows:
        k = (source_of(r.get("Labels")) if r.get("Kind") == "PICK" else "primary", str(r.get("Symbol") or ""))
        seen[k] = seen.get(k, 0) + 1
        if r.get("Kind") not in ("PICK", "PIPELINE") or not k[1]:
            out.append("a row of the plan has no name or no kind")
    if any(n > 1 for n in seen.values()):
        out.append("a source decided one name twice")
    age = (d.get("ages") or {}).get("Daily_Plan")
    if not _is_num(age) or age > PAGE_MAX_H["Daily_Plan"]:
        out.append("the plan's page is old or has no time")
    return sorted(set(out))


def _when_iso(v: Any) -> Optional[_dt.datetime]:
    try:
        t = _dt.datetime.fromisoformat(str(v))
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
    if not run or not broker:
        out["broker"] = say("UNKNOWN", "no reading of the broker")
    elif not broker.get("used"):
        out["broker"] = say("UNKNOWN", str(broker.get("why") or "the capture was not used"))
    elif broker.get("unread"):
        out["broker"] = say("UNKNOWN", "%d order(s) of the capture could not be read" % len(broker["unread"]))
    else:
        off = [h for h in holdings if not h.get("at_broker") or not _is_num(h.get("broker_qty")) or not _is_num(h.get("qty"))
               or abs(float(h["broker_qty"]) - float(h["qty"])) > 1e-6]
        out["broker"] = say("BLOCK", "%d holding(s) differ from the broker's shares" % len(off)) if off else \
            say("PASS", "every holding agrees with the broker's shares")
    old = ages.get("Exit_Plan")
    if not run or not broker.get("used"):
        out["protection"] = say("UNKNOWN", "the broker's stops were not read")
    elif not _is_num(old) or old > PAGE_MAX_H["Exit_Plan"]:
        out["protection"] = say("UNKNOWN", "the exit plan is old or has no time")
    else:
        bare = [h for h in holdings if not _is_num(h.get("broker_stop")) or not _is_num(h.get("broker_cover"))
                or not _is_num(h.get("qty")) or float(h["broker_cover"]) + 1e-6 < float(h["qty"])]
        unsure = [h for h in holdings if h.get("broker_unread") or h.get("broker_unsure")]
        out["protection"] = say("BLOCK", "%d holding(s) without a stop on every share" % len(bare)) if bare else \
            say("UNKNOWN", "%d stop(s) could not be confirmed" % len(unsure)) if unsure else \
            say("PASS", "a stop at the broker on every share of every holding")
    out["calendar"] = say("PASS", "a session of the table, half day" if us_sessions.hours(day)[1] == us_sessions.HALF_CLOSE else
                          "a session of the table")
    out["funding"] = say("BLOCK", "new purchases are on paper") if d.get("paper") else say("UNKNOWN", "no reviewed funding check exists")
    return out


HOLDING = ("symbol", "action", "why", "qty", "stop", "target", "last", "broker_stop", "broker_cover", "broker_qty", "at_broker",
           "broker_unread", "broker_unsure", "review_reason", "closed_at_broker", "open_sells")


def build(run: Optional[Dict[str, Any]], day: _dt.date, now: _dt.datetime, env: Dict[str, str], root: Path = ROOT) -> Dict[str, Any]:
    """The receipt of `day`. Nothing in it is computed anew: rows and words are the plan's and the exit plan's own."""
    fault = faults(run, day, now)
    d = (run or {}).get("d") or {}
    final = {str(r.get("symbol")): r for r in d.get("final") or []}
    picks = {str(p.get("symbol")): p for p in d.get("picks") or []}
    reads = {str(a.get("symbol")): a for a in d.get("agree") or []}
    sources: Dict[str, Dict[str, Any]] = {"primary": {"decisions": []}, "rebound_list": {"decisions": []}}
    for r in (run or {}).get("ledger") or []:
        sym, pick = str(r.get("Symbol") or ""), r.get("Kind") == "PICK"
        sources[source_of(r.get("Labels")) if pick else "primary"]["decisions"].append({
            "symbol": sym, "decision": "BUY" if pick and str(r.get("Status") or "").upper() in ("OPEN", "WAIT", "EXECUTED") else "NO BUY",
            "status": str(r.get("Status") or ""), "waits_for": str(r.get("Waiting For") or r.get("Status Reason") or ""),
            "ledger_row": r, "pages": reads.get(sym) if pick or sym in reads else None,
            "said_on_the_page": (final.get(sym) or {}).get("do"),
            "working_orders": (picks.get(sym) or {}).get("placed") if pick else None})
    for s in sources.values():
        s["bought"] = sum(1 for x in s["decisions"] if x["decision"] == "BUY")
        s["day"] = "technical" if fault else "BUY" if s["bought"] else "NO BUY"
    holdings = [dict({k: h.get(k) for k in HOLDING if k in h}, decision=(final.get(str(h.get("symbol"))) or {}).get("decision"),
                     said_on_the_page=(final.get(str(h.get("symbol"))) or {}).get("do"),
                     quantity_touched=(final.get(str(h.get("symbol"))) or {}).get("qty"),
                     order=(final.get(str(h.get("symbol"))) or {}).get("order")) for h in d.get("holdings") or []]
    row0 = ((run or {}).get("ledger") or [{}])[0]
    return {"format": FORMAT, "session": day.isoformat(), "opens": session_open(day).isoformat(), "built_at": now.isoformat(),
            "kind": "technical" if fault else "economic", "faults": fault, "sources": sources, "holdings": holdings,
            "readiness": readiness(run, fault, day),
            "evidence": {"cut_at": row0.get("Cut At (Riyadh)"), "render": row0.get("Source Render"), "quality": row0.get("Cut Quality"),
                         "run_at": (run or {}).get("at"), "ages_h": d.get("ages"), "stale": d.get("stale"), "not_read": d.get("missing"),
                         "broker_capture": {k: (d.get("broker") or {}).get(k) for k in ("used", "why", "at", "market_h", "unread")},
                         "news_gate": {k: (d.get("news") or {}).get(k) for k in ("read", "verdict", "at", "age_h")}},
            "mode": "paper" if d.get("paper") else "unknown", "registry": registry_stamp(root),
            "code": {"commit": env.get("GITHUB_SHA") or None, "files": file_digests(root)}, "settings": settings(env),
            "script_version": __version__}


# --------------------------------------------------------------------------- the store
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
                           "A body counts only with a seal."})
        if resp.status_code not in (200, 201, 409):
            raise RuntimeError("create %s: %s" % (TABLE, bq._err(resp)))

    def add(self, row: Dict[str, Any], job_id: str) -> bool:
        """True when the row went in, False when the job's name was used before."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        try:
            bq._load(self.http, self.project, self.dataset, TABLE, TABLE, self.location, bq.ndjson([row]), job_id, SCHEMA, "WRITE_APPEND")
        except RuntimeError as exc:
            if "already exists" in str(exc).lower():
                return False
            raise
        return True

    def rows(self, day: str) -> Tuple[List[Dict[str, Any]], _dt.datetime]:
        """(the session's rows, BigQuery's own time of the read). A read that is not whole raises."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        cols = [c["name"] for c in SCHEMA]
        sql = ("SELECT TO_JSON_STRING(STRUCT(%s)) AS j, UNIX_MICROS(CURRENT_TIMESTAMP()) AS t FROM (SELECT 1) LEFT JOIN "
               "(SELECT CAST(session AS STRING) AS session, row_kind, receipt_id, kind, UNIX_MICROS(at) AS at, sha256, body, run_id, "
               "script_version FROM `%s.%s.%s` WHERE session = DATE '%s') ON TRUE" % (
                   ", ".join(cols), self.project, self.dataset, TABLE, _dt.date.fromisoformat(day).isoformat()))
        resp = self.http.post("%s/projects/%s/queries" % (bq.BQ_API, self.project), timeout=90, json={
            "query": sql, "useLegacySql": False, "location": self.location, "timeoutMs": 60000, "useQueryCache": False})
        got = resp.json() or {} if resp.status_code == 200 else {}
        found = got.get("rows") or []
        if got.get("jobComplete") is not True or got.get("errors") or got.get("pageToken") or not found or \
                len(found) != int(got.get("totalRows") or 0):
            raise RuntimeError("the receipts of the session were not read whole: %s" % bq._err(resp))
        rows = [json.loads(r["f"][0]["v"]) for r in found]
        when = _dt.datetime(1970, 1, 1, tzinfo=UTC) + _dt.timedelta(microseconds=int(found[0]["f"][1]["v"]))
        rows = [dict(r, at=_dt.datetime(1970, 1, 1, tzinfo=UTC) + _dt.timedelta(microseconds=int(r["at"]))) for r in rows
                if r.get("receipt_id")]
        return rows, when


def sealed(rows: Sequence[Dict[str, Any]], day: str) -> Dict[str, Dict[str, Any]]:
    """kind -> the body its seal holds, for the seals that count: before the open, on a body that is there and whole."""
    opens = session_open(_dt.date.fromisoformat(day))
    bodies = {(r["receipt_id"], r["sha256"]): r for r in rows if r["row_kind"] == "body" and digest(r.get("body") or "") == r["sha256"]}
    out: Dict[str, Dict[str, Any]] = {}
    for s in sorted((r for r in rows if r["row_kind"] == "seal"), key=lambda r: (r["at"], r["receipt_id"])):
        b = bodies.get((s["receipt_id"], s["sha256"]))
        if b is None or opens is None or s["at"] >= opens or b["kind"] != s["kind"] or s["kind"] in out:
            continue
        doc = json.loads(b["body"])
        if doc.get("session") == day and doc.get("kind") == s["kind"]:
            out[s["kind"]] = doc
    return out


def decision_of(rows: Sequence[Dict[str, Any]], day: str) -> Optional[Dict[str, Any]]:
    """The one decision of a session: the whole receipt, else the technical one, else None (a technical day without a receipt)."""
    got = sealed(rows, day)
    return got.get("economic") or got.get("technical")


def missing_sessions(have: Sequence[str], first: _dt.date, last: _dt.date) -> List[str]:
    """The sessions from `first` to `last` without a sealed receipt: technical days, never filled in afterwards."""
    days = [first + _dt.timedelta(days=i) for i in range((last - first).days + 1)]
    return [x.isoformat() for x in days if session_open(x) is not None and x.isoformat() not in set(have)]


def record(store: Any, receipt: Dict[str, Any], run_id: str) -> str:
    """Body, read back, seal, read back. Returns the word of what happened; raises when a step is not known to have worked."""
    day, kind = receipt["session"], receipt["kind"]
    opens = session_open(_dt.date.fromisoformat(day))
    rows, now = store.rows(day)
    if opens is None or now >= opens:
        return "too late: nothing written"
    got = sealed(rows, day)
    if "economic" in got or (kind == "technical" and "technical" in got):
        return "already sealed: nothing written"
    body = canonical(receipt)
    sha = digest(body)
    rid = "%s-%s" % (day, sha[:20])
    row = {"session": day, "receipt_id": rid, "kind": kind, "sha256": sha, "run_id": run_id or None, "script_version": __version__}
    stamp = lambda t: t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731
    store.add(dict(row, row_kind="body", at=stamp(now), body=body), "tfb_receipt_body_%s_%s" % (day.replace("-", ""), sha[:32]))
    rows, now = store.rows(day)
    if not any(r["row_kind"] == "body" and r["receipt_id"] == rid and r["sha256"] == sha and r.get("body") == body for r in rows):
        raise RuntimeError("the receipt was not read back whole; it is not sealed")
    if now >= opens:
        return "too late: the body has no seal and does not count"
    for n in range(1, SEAL_TRIES + 1):                                                # a name burnt by a failed job leaves the next one
        went = store.add(dict(row, row_kind="seal", at=stamp(now), body=None), "tfb_receipt_seal_%s_%s_%d" % (day.replace("-", ""), kind, n))
        rows, now = store.rows(day)
        held = sealed(rows, day).get(kind)
        if held is not None:
            if canonical(held) != body:
                return "already sealed by another run: this one does not count"
            return "sealed" if now < opens else "too late: the seal was not read back before the open"
        if went:
            raise RuntimeError("the seal was not read back")
        if now >= opens:
            return "too late: the body has no seal and does not count"
    raise RuntimeError("no seal could be written")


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
    _out("%d holding(s); %d setting(s); registry %s %s" % (len(receipt["holdings"]), len(receipt["settings"]),
                                                            receipt["registry"].get("version") or "not read", receipt["registry"].get("status") or ""))
    for f in receipt["faults"]:
        _out("fault: %s" % f)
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
