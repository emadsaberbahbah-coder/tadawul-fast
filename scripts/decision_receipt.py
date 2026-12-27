#!/usr/bin/env python3
"""The day's decision, written down once before the US open and never changed afterwards. OBSERVE ONLY.

v1.0.7 (2026-12-27) - A PROTECTIVE ORDER IS PROVED, AND STILL WORKS (ChatGPT's review of ef1a6536; with scripts/ibkr_capture.py 1.6.0). The word on
the protection of the holdings reads the broker's orders as they can be believed at the time of the run: a stop that was a day order, or
whose time in force was not stated, is not confirmed once a session has closed since the capture. A working purchase whose remainder the
broker does not state is to be verified, whatever its whole size. And a security is one word on both sides, the broker's QQA.B and the
book's QQA-B.US; QQA.US and QQAB.US are others. The receipt keeps the two new parts of the capture ("day_stops", "buys_unsure").

v1.0.6 (2026-12-27) - WHO GRANTED IT, AND ON WHAT (P1-1 and P1-2 of ChatGPT's review of the freeze tool at d3cfbc1d: "Make the evidence of the
actual authorization durable and bound to that authorization"). A receipt holds what was read when it was built. Its seal and its proof rest
on later readings of the calendar, and a proof may be written by a run that completes an earlier run's seal. The body of a proof names both now, in
"by": the receipt of the run that proves it, by id and digest, and, of each reading of the calendar that this run made, in their order, the
digest of the settings and the files of the calendar's run (made_by). And each list of a receipt names the earlier cut that settled it, "settled_by", or none. A
note for the freeze: no decision, no seal, no proof and no withdrawal is judged by it.

v1.0.5 (2026-12-24) - THE CALENDAR AS IT STANDS WHEN THE DAY IS SEALED (P1-1 of ChatGPT's review of 0ee57970: "Preserve the
cut. Require current publication evidence through the first economic seal of each source. An existing valid economic seal remains governed
by the existing withdrawal rules."). The step reads the calendar's page, its run's record and the mark of the last run that asked
(calendar_now), and holds the main list's purchases to them (daily_plan.calendar_since): a run that asked and published nothing after the cut, an answer that was no report, a
report or a dividend that no look has acted on, and under a frozen registry a run with other settings or code, make the day of the main list
technical. It reads them once more just before the first economic seal of that list, and again just before its first proof, whoever wrote the
seal (record): what has changed since is sealed by the next run of the step, not by this one. The receipt keeps
what it read ("calendar_now"); a decision that is sealed already follows the plan's withdrawals, as before, whatever the calendar says since. A
seal without its proof has authorized nothing: it is proved by a run whose own receipt speaks for that list and stands by the same picks with
the same tickets (as_before). And what allowed a purchase is not asked of what withdraws it (faults(stops=True), withdrawn_since): a price
that has crossed its stop needs the plan's record and whole tables of prices - and the price, its time and the stop say that it has, not the
words of the status (crossings, daily_plan.stop_crossed), nor what else a later look says: a call's time, a pick beside it without a verdict,
the prices of another look, a money column of the lots. That the pick was bought comes before its stop: a look whose lots name it and cannot say
so withdraws nothing (P1-2 of its review of 3b824b62; daily_plan.unsaid_lots), nor does an earlier look while the last one cannot say so; it gives the pick no verdict, so it
authorizes nothing, and it keeps no other pick's withdrawal back (P1-1 and P1-2 of its review of 27a64105). Neither the tables nor the price of such a look bear on
what a later one says (verdicts; P1-1 of its review of 4c22b9b2). The first look on whole prices that shows a crossing is kept on the plan's record until the withdrawal is proved,
and a withdrawal that was written is proved by any later run (unproved). (P1-1 to P1-3 of ChatGPT's reviews of b30e26fd and of eaf15b1a.) What
is proved is what the last reading holds, seal and whole body, and what this run stands by - also a seal that landed while it was at work
(P1-1 and P1-2 of its review of ef43203f). And a run stands by a seal only from the same record of the plan's day, or from one that goes on from it
in every letter (goes_on): the same tickets on a tab that was put back to an earlier look, or of a day cut in another way, prove nothing.
The first economic proof of a session and class has ONE job name, which BigQuery takes once (record, _put): a proof whose load was under way when
the other list was proved took the decision over when it ended, by its earlier reading. While a job of that name runs, or its end is not known,
no list is proved; a list that comes when the other one is proved is held to it, as before (P1-1 of ChatGPT's review of ad15fd36).
What the plan has withdrawn is written before anything more is granted, at every reading of the store, each purchase by itself (record,
withdraw; its reviews of 365e9dfd, bdfc33ba, da09f1f8, 6d1a28f1 and 2c768ec7).
A write that grants and does not end takes no withdrawal with it: the store is read again, and before the open the purchases that the plan has
withdrawn of what is proved by then are written; the run then stops as it did (record; the P1 of its review of 8cec5573).
v1.0.4 (2026-12-24) - a main list whose cut does not say what the dividend evidence of a candidate was has decided nothing (daily_plan 1.40.0).
v1.0.3 (2026-12-24) - THE FIRST SESSION OF THE REGISTRY (ChatGPT's requirement before the freeze). A receipt is of record only for a
session on or after starts.first_session of the frozen registry; before it, and with no such session named, it is a rehearsal. klass_of()
and registry_fault() take the session: the daily plan asks for its plan day, the step after the open for the session that has begun. The
earnings calendar's run is a producer of the registry like the others: it holds its settings and its files, and a cut of record that
rested on a calendar made with other ones is a technical day of the main list. A frozen registry names the files of every producer, or its
day is a rehearsal (the bot's finding on #1364: without the calendar's files the day was of record and technical at once).
v1.0.2 (2026-12-23) - MISSING EVIDENCE OF THE SELECTION IS NO DECISION (ChatGPT's ruling of 23 Dec 2026, with daily_plan 1.38.0 and
plan_publication 1.1.0). A source that needed the forecast record at the cut and did not have it whole has a technical day
(plan_publication.source_faults); the rebound list is held with it when it was bought from with the seats that the main list left, as for
any other fault of that list. A name of the main list that was judged on an earnings calendar whose provider had given nothing makes the
main list's day technical: an UNKNOWN date on a calendar that answered is an observation on paper, one on a calendar that failed is not. A
cut that does not say what the earnings evidence of its candidates was is held the same way. No seal, readiness word or log line changes.
After ChatGPT's review of that correction (fa11e129, P1-1, P1-2, P1-4): the receipt asks plan_publication.technical() the question that
the plan asked at the cut, and the two answers must be one. A DIAGNOSTIC row - a name that a list would have picked on a day when its
evidence was not whole - is no pick and no NO BUY: its decision reads NO DECISION and its list's day is technical, whatever else the
cut says. A failed earnings answer counts where the name had to be judged on it (earn_needed; a cut that does not say is held as one
in which it was), and a profit test that decides and whose numbers were not there counts for the list of its name, the rebound list too.
After ChatGPT's review of da2b4d5e (P1-1, P1-2; "record and verify the grounds for dropping a right"), still 1.0.2:
THE GROUNDS ARE READ TWICE. A right of the proved decision is kept or dropped by what the LEDGER of that session holds of its name
(ledger_facts: how many rows, and of one row its kind, its list and its status; plan_publication.kept_of judges them). The cut says
what it read; this step reads that ledger for itself (read_ledger, in main() - only when the proved decision gives a right at all)
and retention_fault() takes the cut's word only when it is the ledger's: a cut that dropped a pick on a ground its row does not show,
kept one on a row that keeps nothing, or read another ledger than the one that stands, has decided nothing - and neither has a day
whose ledger could not be read here. receipt_id() is plan_publication.receipt_name(): one rule names a receipt, for the store and
for the cut's own check of the tab. After the review of 91494745: a row under the technical day's label is of no list
(ledger_facts: "technical") - a PICK that is OPEN on a day that recommended nothing keeps no place and makes the ledger a contradiction.
After ChatGPT's reviews of that correction (5b57d31b, then a66133c9: P1-1 to P1-3, rulings A to C), still 1.0.2:
THE PROVED DECISION IS WHAT THE NEXT CUT KEEPS PICKS BY. The plan's own judgement of its record ("accepted", in the head before this
one) proved nothing: a day whose receipt was sealed technical still gave its pick a place, and a later look could take a place from a
whole seal. proved_of(rows, session, rehearsal) says, from the STORE's own rows, of each list the first receipt that was sealed for it
on whole evidence (sealed, seal_of), its picks with their decisions and sealed quantities, and the purchases that were proved withdrawn
before the open (withdrawals_of). After every run inside the window - and once more after the open, when nothing is sealed any longer -
the step leaves that entry in the workbook's tab of proved decisions (leave_proved; plan_publication.PROVED_TAB), where the plan's next
cut reads it without a store. preceding_session() is the scheduled session before a plan day: a weekend gives nothing and no session
is bridged. klass_of() says whether this run decides of record or rehearses: the two give each other nothing.
THE RECEIPT HOLDS THE CUT TO ITS STORE, NOT TO THE TAB. main() reads the store for the session before (a run that writes; a run that
only looks reads the tab) and retention_fault() holds what the cut says it kept - the session, the class, the right of every name,
what it kept and what it left out - to plan_publication.rights() of that entry: a cut that kept a pick or a quantity without the
proof, or kept nothing where a decision was proved, makes both lists technical. A store that cannot be read proves nothing.
The ages of the forecast record and of every earnings clearance are measured again at the cut's own time, and (P1-5 of a66133c9)
every word of the calendar but a block is held to the page being its run's own (plan_publication.technical, names_fault).
No seal, kind, readiness word or log line of the receipt changes.

v1.0.1 (2026-12-23) - A HOLDING THE EXIT PLAN DID NOT READ HAS NO LEVEL TO HOLD THE BROKER'S STOP AGAINST. exit_plan 1.16.0 gives
such a row CHECK and the ledger's stop of record; the action plan marks the holding (exit_not_read). Protection then counts its stop
with those that could not be read (UNKNOWN), and no longer reports a raise pending against a figure that is not today's. A share
without any stop stays a BLOCK. The holding's lot in the receipt carries the mark.
A HOLDING THE STATE RULE HOLDS IS HELD AGAINST THAT RULE'S FLOOR. On such a row the exit plan keeps the first stop above the price and
says "the state rule does not sell it while the close stays above <floor>"; it reads a broker's stop at the floor as ALIGNED. The
receipt compared that stop with the first stop and reported STOP_RAISE_PENDING where nothing is to be raised. No other word changes.

v1.0.0 (2026-12-23) - WHY: config/operating_registry_v1.json (O1) lets the system's choices be judged from 4 Jan 2027 on
what was decided before each session: the picks, the names passed over with their reason, the holdings' instructions, the
days without a purchase and the days on which the evidence failed. The action plan's own archive keeps every run; none of
them says which one was the day's decision, on which settings and which code.

WHAT: the last step of the action plan's workflow. scripts/today_action_plan.py leaves its run as a file on the runner
(TFB_RECEIPT_OUT); this script turns it into one receipt:
  who decided       each source by itself: primary (the plan's own list) and rebound_list, with every name of the cut. "original"
                    is the row as it was first cut, "ledger_row" and "status_now" are what the ledger says now. OPEN = BUY. WAIT
                    (the price is over the zone) = WAIT: conditional, no order. EXECUTED = bought already, no new purchase.
                    INVALIDATED and the names passed over = NO BUY. Any other status is evidence that is not whole.
                    The holdings with the exit plan's instruction; only a sale lowers what remains
  on what           the plan's own publication record (scripts/plan_publication.py): the ledger's rows must be those of the first
                    cut but for their status, the main page's table must have been whole, and each pick must have been a whole
                    ticket sized on a price with a time of its own before the cut. The broker's capture with its digest, the news gate
  with what         the commit, the SHA-256 of each file in FILES, and the settings of SETTINGS_FROM as this run has them
  how ready         six words a day, each PASS, BLOCK or UNKNOWN with its reason; READY only when each is PASS. An
                    indicator: it decides nothing. The broker is compared both ways. Protection passes only with a confirmed stop at
                    the exit plan's level on exactly the shares held: more is a BLOCK like less, and what cannot be read is
                    UNKNOWN. A missing broker reading is UNKNOWN and does not make the day technical
  kind              each source has a day of its own: BUY, NO BUY, technical (its evidence was not whole: no observation of it) or OFF.
                    economic: every source in force was whole; a verified page whose table counts no name is a NO BUY. technical:
                    one was not; the receipt names it, and the day of a source that was whole still is what it is
  class             "of record" when the registry is frozen, names every file of the decision, meets the files here and holds the
                    settings; then a cut by other code or other settings is a fault. Else a rehearsal. A rehearsal is stored under kinds of its
                    own: it never takes the seal of a decision of record, and decision_of() never gives one for the other
Taken from WINDOW_H hours before the open to the open, by the clock of the store, on a session of scripts/us_sessions.py.

ONE DECISION A SESSION FOR EACH SOURCE, in appended rows of one session, one receipt and one whole digest. Each source is sealed by the
first receipt on which its own evidence was whole, whatever the other one did; what fails or recovers there changes nothing here:
  body   the receipt. It is read back whole before anything else
  seal   names the body. Its job has one fixed name a session and kind, which BigQuery takes once. A name that is taken is looked
         up: done - that seal stands; failed for good - the next name; running or not known - this run stops and waits
  proof  the job that read the seal back and when that job had ENDED (a query's own clock stands still at its start). Only a seal that
         was read back before the open, and not earlier than the window, counts. A run that was cut short before the proof is
         completed by the next one, if it still is before the open
A body without a counted seal is nothing. A receipt on which a source failed is sealed as technical once; that source's day stays technical
until a later receipt is sealed for it. Two seals of one kind on different receipts are a conflict: no decision is read from such a
session (Conflict). A session without any seal is a technical day (missing_sessions).
AFTER THE SEAL the decision stays as it is. A purchase that the plan itself withdraws before the open (INVALIDATED, at a later look of
the same chain) gets a row of its own, "withdrawal", tied to that source's seal and with a proof like it: withdrawals_of(). Read back after the open it does not count: the order was
working. What happens later - a stop, a fill - is written elsewhere (scripts/paper_ledger.py), tied to the receipt.

WHERE: tfb_archive.decision_receipts, private, append-only. The public log says counts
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
import time
from pathlib import Path
from typing import Any, Callable, Collection, Dict, List, Optional, Sequence, Tuple

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import ibkr_capture, plan_publication, us_sessions  # noqa: E402

__version__ = "1.0.7"
FORMAT = "1"
DIV_STATES = ("CLEAR", "DUE", "UNKNOWN")                                              # 1.0.4: daily_plan.dividend_evidence
EARN_STATES = ("CLEAR", "BLOCK", "UNKNOWN")                                          # 1.0.2: daily_plan.earnings_state
UTC = _dt.timezone.utc
RIYADH = _dt.timezone(_dt.timedelta(hours=3))
TABLE = "decision_receipts"
SCHEMA = [{"name": "session", "type": "DATE", "mode": "REQUIRED"}, {"name": "row_kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "receipt_id", "type": "STRING", "mode": "REQUIRED"}, {"name": "kind", "type": "STRING", "mode": "REQUIRED"},
          {"name": "written_at", "type": "TIMESTAMP", "mode": "REQUIRED"}, {"name": "sha256", "type": "STRING", "mode": "REQUIRED"},
          {"name": "body", "type": "STRING"}, {"name": "run_id", "type": "STRING"}, {"name": "script_version", "type": "STRING"}]
WINDOW_H = plan_publication.WINDOW_H
SOURCES = ("primary", "rebound_list")
WHOLE_DAYS = ("BUY", "NO BUY")                                                          # a day of a source on whole evidence
PRODUCER_MAX_H = {"exit_plan": 3.0, "rebound_watch": 120.0}                             # how old the run that made a page may be when it is read
PRODUCERS = ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan", "calendar_sync")      # 1.0.3: the calendar's run too: a pick of the main list rests on it
QUOTE_MAX_H = 96.0                                                                      # no older price sizes a pick, whatever the plan allows
CAPTURE_MAX_H = 30.0                                                                    # an older capture is no reading of the broker
_SYMBOL = re.compile(r"^[A-Z0-9][A-Z0-9.\-]*\.[A-Z]{1,6}$")
REHEARSAL = "rehearsal-"                                                                # the names of a rehearsal's own kinds
KINDS = tuple(ns + k for ns in ("", REHEARSAL) for k in (*SOURCES, "technical"))
PAGE_MAX_H = {"Exit_Plan": 3.0, "Daily_Plan": 3.0}                                    # a page older than this is not today's evidence
SEAL_TRIES = 3
SETTINGS_FROM = ("daily_plan", "exit_plan", "rebound_watch", "today_action_plan")     # workflows; the step's env copies them (a test)
FILES = ("scripts/daily_plan.py", "scripts/exit_plan.py", "scripts/rebound_watch.py", "scripts/today_action_plan.py",
         "scripts/market_regime.py", "scripts/ibkr_capture.py", "scripts/us_sessions.py", "scripts/decision_receipt.py",
         "scripts/plan_publication.py", "core/symbols/security.py", "core/symbols/normalize.py",
         ".github/workflows/daily_plan.yml", ".github/workflows/exit_plan.yml", ".github/workflows/rebound_watch.yml",
         ".github/workflows/today_action_plan.yml")
REGISTRY = "config/operating_registry_v1.json"
SALES = ("SELL", "SELL HALF", "TAKE PROFIT")                                              # what lowers a holding
STATUS = {"OPEN": "BUY", "WAIT": "WAIT", "EXECUTED": "EXECUTED", "INVALIDATED": "NO BUY"}
UNSAID = "a pick has no verdict: the lots name it and do not say whether it was bought"      # daily_plan.unsaid_lots, on the last look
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


BEGUN = "the session has begun"


def due(now: _dt.datetime) -> Tuple[Optional[_dt.date], str]:
    """(the session a receipt can be taken for now, why not)."""
    from zoneinfo import ZoneInfo  # noqa: PLC0415
    day = now.astimezone(ZoneInfo("America/New_York")).date()
    opens = session_open(day)
    if opens is None:
        return None, "no US session today" if day.isoformat() <= us_sessions.TABLE_TO else "the session calendar ends before today"
    if now >= opens:
        return None, BEGUN
    if now < opens - _dt.timedelta(hours=WINDOW_H):
        return None, "more than %g hours before the open" % WINDOW_H
    return day, ""


# --------------------------------------------------------------------------- the receipt (pure)
def source_of(labels: Any) -> str:
    return "rebound_list" if _REBOUND.search(str(labels or "")) else "primary"


def ledger_facts(rows: Sequence[Dict[str, Any]], names: Any) -> Dict[str, Dict[str, Any]]:
    """1.0.2 (P1-2 of ChatGPT's review of da2b4d5e): {name: {"count", "kind", "source", "status"}} - what the ledger of ONE session holds
    for each of `names`: how many rows carry the name, and of a single row its kind, whose list it is and its status. rows: that
    session's rows by column name. The plan's cut and the day's receipt each read it for themselves (plan_publication.kept_of judges it).
    A row under the technical label is of no list ("technical"), whatever its kind and status say: a pick that is open on a day that
    recommended nothing contradicts itself (ChatGPT's review of 91494745)."""
    out: Dict[str, Dict[str, Any]] = {}
    for name in sorted({str(n).strip().upper() for n in names or ()}):
        mine = [r for r in rows if str(r.get("Symbol") or "").strip().upper() == name]
        one = mine[0] if len(mine) == 1 else None
        out[name] = {"count": len(mine), "kind": str(one.get("Kind") or "").strip() if one else None,
                     "source": ("technical" if plan_publication.is_technical(one.get("Labels")) else source_of(one.get("Labels"))) if one else None,
                     "status": str(one.get("Status") or "").strip().upper() if one else None}
    return out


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
            "first_session": (reg.get("starts") or {}).get("first_session"), "sha256": hashlib.sha256(raw).hexdigest(), "parents": reg.get("parents") or {}, "settings": reg.get("settings") or {}}


def registry_fault(reg: Dict[str, Any], root: Path, day: _dt.date) -> List[str]:
    """What keeps a decision of the session `day` from being one of record under O1: the registry is frozen, `day` is not before the first
    session that it is for, it names every file the decision comes from with its digest, those are the files here, and it holds the
    settings. Empty: nothing. It is judged without any evidence of the day, so a day whose evidence fails is a technical day of record
    and not a rehearsal. 1.0.3: a registry that was frozen for 4 January made a decision of 24 December one of record."""
    out = [] if reg.get("read") and reg.get("status") == "frozen" else ["the operating registry is not frozen"]
    if not out:
        try:
            first = _dt.date.fromisoformat(str(reg.get("first_session")))
        except ValueError:
            first = None
        if first is None or session_open(first) is None:
            out.append("the registry names no first session")
        elif day < first:
            out.append("the session is before the registry's first one")
    parents = reg.get("parents") or {}
    every = {*FILES, *plan_publication.FILES, *(f for x in plan_publication.PRODUCERS.values() for f in x)}      # 1.0.3: and the files of the runs that made the pages: the calendar's, the exit plan's, the rebound list's
    short = [f for f in sorted(every) if not parents.get(f)] + [f for f, sha in parents.items() if not sha]
    if short:
        out.append("the registry does not name every file of the decision")
    elif any(sha != (hashlib.sha256((root / f).read_bytes()).hexdigest() if (root / f).is_file() else None) for f, sha in parents.items()):
        out.append("a parent of the registry is not the frozen one")
    if not all((reg.get("settings") or {}).get(p) for p in PRODUCERS):
        out.append("the registry does not hold the settings of every producer")
    return out


def names_faults(record: Dict[str, Any], now: _dt.datetime) -> Tuple[Dict[str, List[str]], Dict[str, List[str]]]:
    """What is wrong with the tickets, the prices, the calls and the highs that the names of each source were judged on: ({source: at the cut}, {source: at
    the last look}). Each is held to the moment it was used, and a fault of one source's name says nothing of the other source (P1-1 of
    3f265a87). A rebound list that the market did not ask for was not judged."""
    made, status = record.get("cut") or {}, record.get("status") or {}
    at, end, sizing = _when_iso(made.get("at")), _when_iso(status.get("used_at") or status.get("at")) or now, made.get("sizing") or {}
    asked = bool(((made.get("sources") or {}).get("rebound_list") or {}).get("page_sha256"))
    oldest = _dt.timedelta(hours=min(QUOTE_MAX_H, sizing["quote_max_h"]) if _is_num(sizing.get("quote_max_h")) and sizing["quote_max_h"] > 0 else QUOTE_MAX_H)
    first: Dict[str, List[str]] = {s: [] for s in SOURCES}
    last: Dict[str, List[str]] = {s: [] for s in SOURCES}
    ended = {m.get("row") for m in record.get("transitions") or [] if m.get("to") in ("INVALIDATED", "EXECUTED") and m.get("at") != status.get("at")}      # not judged again
    unsaid = (record.get("looks") or [{}])[-1].get("unsaid") or []            # not judged at all by the last look
    for n, row in enumerate(plan_publication.originals(made)):
        pick, sym = row.get("Kind") == "PICK", row.get("Symbol") or ""
        source = source_of(row.get("Labels")) if row.get("Kind") in ("PICK", plan_publication.DIAGNOSTIC) else "primary"      # a diagnostic row is of its own list
        x, y = (sizing.get("names") or {}).get(sym) or {}, (status.get("names") or {}).get(sym) or {}
        t = _when_iso(x.get("quote_at"))
        if pick and (ticket_fault(row) or not re.fullmatch(r"[1-9]\d*", str(row.get("Rank") or ""))):      # P1-7 of 3809db5c: whatever became of it
            first[source].append("a pick's ticket was not whole at the cut: %s" % (ticket_fault(row) or "no rank"))
        if pick and (not _is_num(x.get("price")) or x["price"] <= 0 or t is None):
            first[source].append("a pick was sized on a price that has no value or no time")
        elif pick and at is not None and (t > at or at - t > oldest):
            first[source].append("a pick was sized on a price of a later time than the cut, or too old for it")
        if at is not None and (_when_iso(x.get("row_at")) or at) > at:
            first[source].append("a call or a high that the cut was made on is of a later time than the cut")
        if pick and n not in ended and sym.upper() not in unsaid and any((_when_iso(y.get(c)) or end) > end for c in ("quote_at", "row_at")):
            last[source].append("a price or a call of the last look is of a later time than the look")
    for source, part in (made.get("considered") or {}).items():                # taken or turned away: each name was judged by its price (P1-3 of 7353ffd9)
        if source not in first or (source == "rebound_list" and not asked):
            continue
        times = [_when_iso(x.get("quote_at")) for x in part.values() if x.get("price") is not None]
        if any(t is None or at is None or t > at or at - t > oldest for t in times):
            first[source].append("a candidate was judged on a price without a time, of a later time than the cut, or too old for it")
        if at is not None and any((_when_iso(x.get("row_at")) or at) > at for x in part.values()):
            first[source].append("a call or a high that the cut was made on is of a later time than the cut")
        if source == "primary" and any(x.get("earn") not in EARN_STATES for x in part.values()):      # 1.0.2: the rebound list has a rule of its own
            first[source].append("the cut does not say what the earnings evidence of a candidate was")
        elif source == "primary" and any((x.get("dividend") or {}).get("state") not in DIV_STATES for x in part.values()):      # 1.0.4
            first[source].append("the cut does not say what the dividend evidence of a candidate was")
        elif plan_publication.names_fault(made, source):                       # an answer that a name needed, or a number of its profit test, was not there
            first[source].append(plan_publication.names_fault(made, source))
    return first, last


def verdicts(record: Dict[str, Any]) -> List[Dict[str, Any]]:
    """1.0.5 PURE: the changes of a status that rest on something. A look whose lots could not say whether a pick was bought (daily_plan.unsaid_lots)
    gave it CHECK for that reason alone: it read neither the tables of that look nor the price beside it, and no fault of theirs is one of
    what the plan says later."""
    silent = {(x.get("at"), sym) for x in record.get("looks") or [] for sym in x.get("unsaid") or []}
    return [m for m in record.get("transitions") or [] if m.get("to") != "CHECK" or (m.get("at"), str(m.get("symbol")).upper()) not in silent]


def cut_faults(record: Dict[str, Any], reg: Dict[str, Any], now: _dt.datetime, stops: bool = False) -> List[str]:
    """What is not known, or not possible, of the settings, the code, the tables, the render and the cash that the day was cut and looked at
    on: a fault of both sources. The names are names_faults(). stops: see faults()."""
    made, out = record.get("cut") or {}, []
    files_, said, frozen = made.get("files") or {}, made.get("settings") or {}, reg.get("status") == "frozen"
    looks = record.get("looks") or []
    looks = looks[max([n for n, x in enumerate(looks) if x.get("made")], default=0):]      # of this cut; an earlier empty one is judged by settled() alone (P1-3 of d493f427)
    if not made.get("commit") or not said or set(files_) != set(plan_publication.FILES) or None in files_.values():
        out.append("the settings or the code of the cut are not known")
    elif not looks or any(x.get("settings_sha256") != plan_publication._sha(said) for x in looks):
        out.append("a look of the day used other settings than the cut")
    if frozen and files_:
        if any((reg.get("parents") or {}).get(f) != sha for f, sha in files_.items()) or any(x.get("files_sha256") != plan_publication._sha(files_) for x in looks):
            out.append("the day was cut or looked at by other code than the registry's")
        if said != ((reg.get("settings") or {}).get("daily_plan") or {}):
            out.append("the day was cut with other settings than the registry's")
    at, sizing = _when_iso(made.get("at")), made.get("sizing") or {}
    cash = sizing.get("cash") or {}
    render = _riyadh(made.get("render"), made.get("render_at"))
    changed = {m.get("at") for m in verdicts(record)}                         # what the plan says of a row now was given by the last look, or by one that changed it
    damaged = [plan_publication.tables_fault(made.get("tables")), *(x.get("tables_fault", "not said") for n, x in enumerate(looks) if x.get("made") or x.get("at") in changed or n == len(looks) - 1)]
    if stops:                                                                 # each price that has crossed its stop is held to the tables of its own look (crossings)
        damaged = []
    out += [w for w in damaged[:1] if w] or ["a look that the day's status rests on: %s" % w for w in damaged if w][:1]
    if at is not None and (render is None or render > at or render.astimezone(RIYADH).date() != at.astimezone(RIYADH).date()):
        out.append("the main page's render has no time of that day before the cut")
    if made.get("state") == "cut" or ((made.get("sources") or {}).get("rebound_list") or {}).get("read"):      # bought or turned away: both were sized on it
        source, seen = str(cash.get("from") or ""), _when_iso(cash.get("capture_as_of"))
        day = str(cash.get("snapshot_day") or "")
        if not source or not _is_num(cash.get("sar")):
            out.append("the cash of the cut is not known")
        elif source.startswith("IBKR") and (seen is None or (at is not None and (seen > at or at - seen > _dt.timedelta(hours=96)))):
            out.append("the cash of the cut is from a capture without a time before it")
        elif source.startswith("snapshot") and (not re.fullmatch(r"\d{4}-\d\d-\d\d", day) or (at is not None and day > at.astimezone(RIYADH).date().isoformat())):
            out.append("the cash of the cut is from a snapshot without a day before it")
    return out


def _riyadh(minute: Any, second: Any = None) -> Optional[_dt.datetime]:
    """The time of a render: to the second as the page gives it, else the end of its minute; None when the two are not one time."""
    try:
        t = _dt.datetime.strptime(str(minute), "%Y-%m-%d %H:%M").replace(tzinfo=RIYADH)
        if len(str(second or "")) <= 16:
            return t + _dt.timedelta(seconds=59) if not second or str(second) == str(minute) else None
        s = _dt.datetime.strptime(str(second), "%Y-%m-%d %H:%M:%S").replace(tzinfo=RIYADH)
        return s if s.replace(second=0) == t else None
    except ValueError:
        return None


def faults(run: Optional[Dict[str, Any]], day: _dt.date, now: _dt.datetime, reg: Optional[Dict[str, Any]] = None, klass: Optional[str] = None,
           proved: Any = None, since: Optional[Dict[str, Any]] = None, stops: bool = False) -> Dict[str, List[str]]:
    """What keeps the evidence of each source from being whole: {"primary": [...], "rebound_list": [...]}; a source that is switched off
    is not in it. A fault of the plan's record or of the cut is a fault of both. stops (1.0.5; P1-2 of ChatGPT's review of b30e26fd: "Separate
    the evidence required to authorize a purchase from the evidence required to withdraw an existing purchase"): only what a purchase
    that is sealed already can be withdrawn on when its price has crossed its stop: the plan's record, whole and in its order, of the very cut. Not
    what allowed it (the calendar, the dividends, the decision of the session before), and not what else the later looks say - the time of
    a call, a pick beside it without a verdict, the prices of another look, how long ago the last one was (P1-3 of its review of eaf15b1a and
    what follows from it). The price itself, its time and the tables of its own look are held by crossings()."""
    both: List[str] = []
    if not run:
        return {s: ["the action plan left no run"] for s in SOURCES}
    at = _when_iso(run.get("at"))
    if at is None or at > now or now - at > _dt.timedelta(hours=1):
        both.append("the run of the action plan is not of this hour")
    record = plan_publication.read(run.get("publication") or [])
    looked = _when_iso(((record or {}).get("status") or {}).get("at"))
    if at is not None and (at >= session_open(day) or (looked is not None and at < looked)):      # the plan's look, this run, the store: one after the other, before the open
        both.append("the run of the action plan began after the open, or before the plan's last look")
    if "_Daily_Plan" in ((run.get("d") or {}).get("missing") or []):          # the other pages are no evidence of a purchase
        both.append("not read: _Daily_Plan")
    return record_faults(record, run.get("ledger_grid") or [], day, now, reg or {}, both, klass, proved, since, stops)


def settled(record: Dict[str, Any], day: _dt.date, reg: Dict[str, Any], klass: Optional[str] = None, proved: Any = None) -> Dict[str, str]:
    """{source: when} of the sources that have decided NO BUY for the day: an empty cut that stood in the window and passed, for that source,
    every rule that a receipt holds a cut to, at its own last look and still at the opening of the window. One that failed any of them decides nothing (P1-2 of 7353ffd9)."""
    out: Dict[str, str] = {}
    if session_open(day) is None:                                             # a day without a session has no window: nothing stood in one
        return out
    all_ = canonical(record.get("looks") or [])[:-1]
    for e in [*(record.get("earlier") or []), *([record["stood"]] if record.get("stood") else [])]:
        made, status = e.get("cut") or {}, e.get("status") or {}
        then, header = _when_iso(status.get("at")), (made.get("original") or {}).get("header") or []
        if made.get("state") != "empty" or then is None or not e.get("looks") or not all_.startswith(canonical(e["looks"])[:-1]):
            continue                                                          # its looks are the first of this day's looks, or it is of another day's line
        then = max(then, window_of(day.isoformat())[0])                        # it had to be good evidence when the window opened, not only when it was made
        old = dict(record, cut=made, status=status, looks=e.get("looks"), transitions=[], earlier=[], stood=None, broken="")
        for source, why in record_faults(old, [header], day, then, reg, [], klass, proved).items():
            if not why:
                out.setdefault(source, str(made.get("at")))
    return out


def record_faults(record: Optional[Dict[str, Any]], grid: Sequence[Sequence[Any]], day: _dt.date, now: _dt.datetime, reg: Dict[str, Any], both: List[str],
                  klass: Optional[str] = None, proved: Any = None, since: Optional[Dict[str, Any]] = None, stops: bool = False) -> Dict[str, List[str]]:
    """What the plan's own record says against each source; `both` begins with what the run itself has against both. since (1.0.5): the
    calendar as this step read it (calendar_now). klass, proved: the
    class of this run's receipt and the proved decision of the session before (retention_fault); a cut that is judged without them - an
    earlier empty cut, in settled() - kept nothing and is not held to them."""
    opens = session_open(day)
    wrong = plan_publication.matches(record, grid, day.isoformat())
    made = (record or {}).get("cut") or {}
    own: Dict[str, List[str]] = {"primary": [], "rebound_list": []}
    if wrong:
        both.append(wrong)
    elif made.get("quality") != "VERIFIED" or not str(made.get("render") or "").strip():
        both.append("the source page was not verified at the cut, or its render is not known")
    else:
        disorder = order_fault(record, opens)
        if disorder:
            both.append(disorder)
        kept_wrong = retention_fault(record, day, klass, proved) if klass and not stops else ""      # 1.0.2 (P1-1 to P1-3 of a66133c9): a place, or a size, carried over without the proof of it
        if kept_wrong:
            both.append(kept_wrong)
        for what, at_ in (("cut", made.get("at")), ("status", (record.get("status") or {}).get("at"))):
            t = _when_iso(at_)
            if t is None or t > now or t >= opens:
                both.append("the time of the %s is missing or in the future" % what)
            elif what == "status" and not stops and now - t > _dt.timedelta(hours=PAGE_MAX_H["Daily_Plan"]):
                both.append("the plan was last looked at more than %g hours ago" % PAGE_MAX_H["Daily_Plan"])
        later = cut_faults(record, reg or {}, now, stops)                    # of this cut; a source that has decided on an earlier one is not touched
        whole = plan_publication.source_faults(record)
        own = {s: [w] if w else [] for s, w in whole.items()}
        list_ = (made.get("sources") or {}).get("rebound_list") or {}
        if "rebound_list" in own and list_.get("page_sha256"):               # its page was read at the cut: made by whom, when and with what?
            own["rebound_list"] += producer_fault("rebound_watch", list_.get("producer"), list_["page_sha256"], _when_iso(made.get("at")), reg or {})
        if "primary" in own:                                                 # 1.0.3: the earnings evidence of the main list is the calendar's: made by the frozen code and settings?
            own["primary"] += calendar_fault(((made.get("evidence") or {}).get("calendar") or {}).get("producer"), reg or {})
        first, last = names_faults(record, now)
        for source in own:
            own[source] += first.get(source, [])
        again = plan_publication.technical(made)                              # 1.0.2: what the plan itself could see at the cut; the two must be one word
        if isinstance(made.get("disposition"), dict) and made["disposition"] != again:
            both.append("the cut's own word on which list was technical is not what its evidence gives")
        for source in own:
            own[source] += [again[source]] if again.get(source) else []
        if own["primary"] and list_.get("read") and list_.get("page_sha256") and "rebound_list" in own:
            own["rebound_list"].append("it was bought from with the seats that the primary list left, and that list's evidence was not whole")
        for source in own if not stops else ():
            own[source] += last.get(source, [])
        if "primary" in own:                                                 # 1.0.5: after the seats - what the rebound list was left, it was left at the cut
            own["primary"] += since_faults(since, plan_publication.by_name(grid, day.isoformat()), reg or {})
        done = settled(record, day, reg, klass, proved)
        own = {s: [] if s in done else [*later, *v] for s, v in own.items()}
        moved: Dict[int, List[str]] = {}
        for m in verdicts(record) if not stops else ():
            wrong = transition_fault(m)
            if wrong:
                moved.setdefault(m.get("row"), []).append(wrong)
        unsaid = (record.get("looks") or [{}])[-1].get("unsaid") or []
        seen: Dict[Tuple[str, str], int] = {}
        buys: Dict[str, set] = {}
        for n, (first, r) in enumerate(zip(plan_publication.originals(made), plan_publication.by_name(grid, day.isoformat()))):      # the verified rows alone (P1-4)
            pick, sym = first["Kind"] == "PICK", first["Symbol"]
            source = source_of(first["Labels"]) if first["Kind"] in ("PICK", plan_publication.DIAGNOSTIC) else "primary"
            own_word = plan_publication.security_key(sym)                      # 1.0.5 (P1-2 of ecee1f95): the security, however a row spells it
            seen[(source, own_word)] = seen.get((source, own_word), 0) + 1
            if pick:
                buys.setdefault(own_word, set()).add(source)
            if source in done:
                continue                                                      # that source has decided: no name
            say = own.setdefault(source, []).append
            for w in moved.get(n, []):
                say(w)
            if first["Kind"] not in ("PICK", "PIPELINE", plan_publication.DIAGNOSTIC) or not _SYMBOL.match(sym):
                both.append("a row of the plan has no name or no kind")
            elif first["Kind"] == plan_publication.DIAGNOSTIC:                # 1.0.2 (P1-1 of fa11e129): never a NO BUY of a list that decided nothing
                say("the plan made no recommendation of this list: its evidence was not whole at the cut, and the names it would have picked are diagnostic rows")
                if r["Status"].strip() or not plan_publication.is_technical(first["Labels"]):
                    say("a diagnostic row carries a status, or does not say why its list's day is technical")
            elif plan_publication.is_technical(first["Labels"]) != bool(again.get(source)):
                say("a row says that its list's day is technical and the cut's evidence does not, or the other way round")
            elif pick and not stops:
                status = r["Status"].upper()
                if status not in STATUS:
                    say(UNSAID if sym.upper() in unsaid else "a pick has no verdict (%s)" % (status if status == "CHECK" else "its status is not known"))
        if any(n > 1 for n in seen.values()):
            both.append("a source decided one name twice")
        if any(len(x) > 1 for x in buys.values()):
            both.append("the two lists buy one security")
    return {s: sorted({*both, *v}) for s, v in own.items()}


def preceding_session(day: _dt.date) -> Optional[_dt.date]:
    """The last scheduled session of the calendar before `day` - the session whose proved decision a cut of `day` may keep picks from
    (ruling A on a66133c9). A plan day that is no session (the plan is cut on Saturdays and Sundays too) has the same one as the session
    that follows it: a weekend's own look gives no right, and no missed session is bridged."""
    for n in range(1, 11):
        if session_open(day - _dt.timedelta(days=n)) is not None:
            return day - _dt.timedelta(days=n)
    return None


def klass_of(reg: Dict[str, Any], root: Path, day: _dt.date) -> str:
    """"of record" when the registry binds this code on the session `day` and nothing speaks against it, else "rehearsal": the two never
    give each other anything."""
    return "rehearsal" if registry_fault(reg, root, day) else "of record"


def proved_of(rows: Sequence[Dict[str, Any]], day: str, rehearsal: bool = False) -> Dict[str, Any]:
    """1.0.2 (P1-1 to P1-3 of ChatGPT's review of a66133c9; rulings B and C): the PROVED decision of a session as the store holds it, in
    the few words that the plan's next cut needs: of each list whose own day was sealed on whole evidence, the first receipt that was
    sealed for it (its id and digest), its picks with the decision and the quantity of the sealed rows, and the purchases that were
    withdrawn - and proved withdrawn - before the open. A list without a seal of its own is not in it: a technical seal proves no
    decision, and it yields to the first whole one. Nothing here is judged anew: sealed(), seal_of() and withdrawals_of() say it.
    Raises Conflict when two seals of one kind name different receipts."""
    ns = REHEARSAL if rehearsal else ""
    have = {k[len(ns):]: v for k, v in sealed(rows, day).items() if k.startswith(REHEARSAL) is rehearsal}
    gone = withdrawals_of(rows, day, rehearsal)
    out: Dict[str, Any] = {"session": day, "class": "rehearsal" if rehearsal else "of record", "sources": {}}
    refused = second_authority(rows, day, rehearsal)                           # 1.0.5: what gives no authority keeps no place either
    for source in SOURCES:
        doc = have.get(source)
        if doc is None or source in refused:
            continue
        seal, said = seal_of(rows, ns + source), doc["sources"][source]
        out["sources"][source] = {
            "day": said["day"], "receipt_id": seal["receipt_id"], "sha256": seal["sha256"], "built_at": doc.get("built_at"),
            "picks": [{"row": x.get("row"), "symbol": str(x.get("symbol") or "").upper(), "decision": x.get("decision"), "qty": (x.get("recommended") or {}).get("Qty")}
                      for x in said.get("decisions") or [] if x.get("recommended") is not None],
            "withdrawn": {sym.upper(): when for (src, sym), when in sorted(gone.items()) if src == source}}
    return out


def retention_fault(record: Dict[str, Any], day: _dt.date, klass: str, proved: Any) -> str:
    """'' when what the cut kept from the session before is exactly what that session's PROVED decision gives the primary list; else what
    is wrong. proved: that session's entry as the store itself holds it ({"store": entry or None}; {"error": ...} when it could not be
    read), or - a run that writes nothing reads no store - as the tab says it ({"tab": entry or None}); None: nothing was read, and no
    decision is known to be proved (a cut that kept nothing passes, one that kept anything does not). The cut must say the
    session, the class, the right of every name and what it did with each; a cut that kept a name without the right, kept another
    quantity than the sealed one, or left out a name that had the right, selected on something that was never proved."""
    said = ((record.get("cut") or {}).get("evidence") or {}).get("retention")
    if not isinstance(said, dict) or not all(isinstance(said.get(k), dict) for k in ("rights", "names", "dropped")):
        return "the cut does not say which picks it kept from the session before, and by what right"
    before = preceding_session(day)
    if said.get("session") != (before.isoformat() if before else None) or said.get("class") != klass:
        return "the cut kept its picks by another session, or another class of decision, than the one before this day"
    proved = {"tab": None} if proved is None else proved                      # nothing was read for this judgement: no decision is known to be proved
    if not isinstance(proved, dict) or proved.get("error") or not ("store" in proved or "tab" in proved):
        return "the proved decision of the session before could not be read, so what the cut kept cannot be held to it"
    entry = proved.get("store") if "store" in proved else proved.get("tab")
    want, _why = plan_publication.rights(entry, "primary")

    def plain(d: Dict[str, Any]) -> Dict[str, Optional[float]]:
        return {str(n).upper(): plan_publication.whole_number(q) for n, q in d.items()}
    if plain(said["rights"]) != want:
        return "what the cut held to be the rights of the session before is not what that session's proved decision gives"
    by = (((entry or {}).get("sources") or {}).get("primary") or {}) if want else {}
    if (said.get("receipt_id"), said.get("sha256")) != (by.get("receipt_id"), by.get("sha256")):      # the receipt that the cut names is the one that was sealed for the list
        return "the receipt that the cut kept its picks by is not the one that was sealed for the main list in the session before"
    # P1-1 and P1-2 of da2b4d5e: what the cut kept and what it dropped are what the ledger of that session gives - one row a right, a
    # pick of the main list, OPEN or WAIT to keep, EXECUTED or INVALIDATED to drop (plan_publication.kept_of) - and the grounds that the
    # cut says it read there are the ones that this step reads there itself (main(): proved["ledger"]; ledger_facts)
    names, dropped, fault = plan_publication.kept_of(want, said.get("rows"))
    if plain(said["names"]) != names or {str(n).upper(): str(w) for n, w in said["dropped"].items()} != dropped or str(said.get("fault") or "") != fault:
        return "the cut kept a pick, or a quantity, that the proved decision of the session before does not give - or left one out without the grounds for it"
    if want:
        seen = proved.get("ledger")
        if not isinstance(seen, dict) or "error" in seen:
            return "the ledger of the session before could not be read, so the grounds on which the cut kept or dropped a pick cannot be held to it"
        if seen != said.get("rows"):
            return "what the cut says it read of the ledger of the session before is not what that ledger holds"
    return fault


def order_fault(record: Dict[str, Any], opens: _dt.datetime) -> str:
    """'' when the record's moments follow each other to the second and lie before the open: each look after the one before it, each look's
    prices used after the look before it and not after its own end, the cut inside the look that made it and before the prices of that
    look, each change at a look and on that look's prices (P1-5 of 4e3a0559 and of da0d4ce1)."""
    status, looks = record.get("status") or {}, record.get("looks") or []
    at, used = [_when_iso(x.get("at")) for x in looks], [_when_iso(x.get("used_at") or x.get("at")) for x in looks]
    cut, by = _when_iso((record.get("cut") or {}).get("at")), [n for n, x in enumerate(looks) if x.get("made")]
    moves = [(_when_iso(m.get("at")), _when_iso(m.get("used_at") or m.get("at"))) for m in record.get("transitions") or []]
    last = (_when_iso(status.get("at")), _when_iso(status.get("used_at") or status.get("at")))
    if not looks or not by or None in [*at, *used, cut, *last, *(t for m in moves for t in m)]:
        return "a moment of the day's record is missing"
    before = [None, *at[:-1]]
    if (any(u > a or (b is not None and u < b) for a, u, b in zip(at, used, before)) or not cut <= used[by[-1]] or (before[by[-1]] is not None and cut < before[by[-1]])
            or [m[0] for m in moves] != sorted(m[0] for m in moves) or any(m not in list(zip(at, used))[by[-1]:] for m in moves) or last != (at[-1], used[-1])):
        return "the moments of the day's record do not follow each other"
    if at[-1] >= opens:
        return "the day's record goes on after the open"
    return ""


def transition_fault(m: Dict[str, Any]) -> str:
    """Was a status given on what was known at that look? A price of a later time makes the change invalid for good: a clean price at a
    later look does not repair what the first one decided (P1-4 of def76202)."""
    used, seen = _when_iso(m.get("used_at") or m.get("at")), _when_iso(m.get("quote_at"))
    if used is None:
        return "a change of a status has no time"
    why = str(m.get("why") or "")
    if why.startswith("withdrawn after the cut:") and "since its report of" not in why and _when_iso(m.get("row_at")) is None:      # it rests on the row: the call, the risk or the high (P1-2 of 3f265a87)
        return "a pick was withdrawn on a call or a high without a time"
    if (_when_iso(m.get("row_at")) or used) > used:                           # what the withdrawal rule reads: the call, the high (P1-1 of d493f427)
        return "a status was given on a call or a high of a later time than its look"
    if m.get("price") is None:
        return "a status was given without a price" if str(m.get("to") or "").upper() in ("OPEN", "WAIT") else ""
    return "a status was given on a price without a time" if seen is None else "a status was given on a price of a later time than its look" if seen > used else ""


def producer_fault(name: str, said: Optional[Dict[str, Any]], page: str, read_at: Optional[_dt.datetime], reg: Dict[str, Any]) -> List[str]:
    """Is the page that was read the one this producer's record speaks of, made before it was read and not long before, by every file it
    needs? Under a frozen registry also: with the registry's settings and code?"""
    if said is None:
        return ["the run of %s that made its page is not known" % name]
    at, files_ = _when_iso(said.get("at")), said.get("files") or {}
    if not page or said.get("page_sha256") != page:
        return ["the page of %s is not the one that its record speaks of" % name]
    if at is None or read_at is None or at > read_at or read_at - at > _dt.timedelta(hours=PRODUCER_MAX_H[name]):
        return ["the page of %s was made later than it was read, or too long before" % name]
    if set(files_) != set(plan_publication.PRODUCERS[name]) or None in files_.values() or not said.get("settings"):
        return ["the settings or the code of %s are not known" % name]
    if reg.get("status") == "frozen" and (said["settings"] != (reg.get("settings") or {}).get(name) or any((reg.get("parents") or {}).get(f) != sha for f, sha in files_.items())):
        return ["%s ran with other settings or code than the registry's" % name]
    return []


def calendar_fault(said: Any, reg: Dict[str, Any]) -> List[str]:
    """1.0.3: under a frozen registry, was the calendar that the cut rested on made with the registry's settings and code? Whose page it is,
    how old, and what its run harvested is plan_publication.calendar_state()'s to say, frozen or not."""
    if reg.get("status") != "frozen":
        return []
    files_ = said.get("files") if isinstance(said, dict) else None
    if not files_ or not said.get("settings") or set(files_) != set(plan_publication.PRODUCERS["calendar_sync"]):
        return ["the settings or the code of calendar_sync are not known"]
    if said["settings"] != (reg.get("settings") or {}).get("calendar_sync") or any((reg.get("parents") or {}).get(f) != sha for f, sha in files_.items()):
        return ["calendar_sync ran with other settings or code than the registry's"]
    return []


def since_faults(since: Optional[Dict[str, Any]], rows: Sequence[Dict[str, Any]], reg: Dict[str, Any]) -> List[str]:
    """1.0.5 PURE: what the calendar as it stands now (calendar_now) has against sealing the main list's decision - the one rule of the receipt and
    of the last look before the seal. A frozen registry's settings and code are asked of that run as of the cut's. A purchase that the plan
    has withdrawn, or that was made, is no longer one to be authorized."""
    if since is None:
        return []
    if since.get("fault") != "":
        return ["the earnings calendar as it stands now: %s" % (since.get("fault") or "not read")]
    over = {str(r.get("Symbol") or "").strip().upper() for r in rows if r.get("Kind") == "PICK" and str(r.get("Status") or "").strip().upper() in ("INVALIDATED", "EXECUTED")}
    return calendar_fault(since.get("producer"), reg) + [
        "a pick is not borne out by the calendar as it stands now, and no look of the plan has withdrawn it: %s" % w for s, w in sorted((since.get("names") or {}).items()) if w and s not in over]


def ticket_fault(row: Dict[str, Any]) -> str:
    """The plan's own test of a ticket, and a whole number of shares."""
    from scripts import daily_plan as dp  # noqa: PLC0415 - one rule
    if not re.fullmatch(r"[1-9]\d*(?:\.0+)?", str(row.get("Qty") or "")):      # as it is written: 21.000000001 is not 21
        return "not a whole number of shares"
    qty = dp.num(row.get("Qty"))
    return dp.ticket_fault(qty, dp.num(row.get("Zone Low")), dp.num(row.get("Zone High")), dp.num(row.get("Stop")))


def _when_iso(v: Any) -> Optional[_dt.datetime]:
    try:
        t = _dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return t.astimezone(UTC) if t.tzinfo else None


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def closed_since(a: _dt.datetime, b: _dt.datetime) -> bool:
    """Did a US session close in (a, b]? By the exchange's own table."""
    d = a.astimezone(us_sessions.NEW_YORK).date()
    while d <= b.astimezone(us_sessions.NEW_YORK).date():
        h = us_sessions.hours(d)
        if h and a < _dt.datetime(d.year, d.month, d.day, *h[1], tzinfo=us_sessions.NEW_YORK) <= b:
            return True
        d += _dt.timedelta(days=1)
    return False


def by_security(cap: Dict[str, Any], held: Dict[str, Dict[str, Any]]) -> Tuple[Dict[str, Any], Dict[str, Dict[str, Any]]]:
    """1.0.7 PURE: what the broker lists and what the portfolio holds, each security under one word (plan_publication.security_key): the broker
    writes QQA.B where the book has QQA-B.US, and QQAB.US is another company. A security that the book has under two spellings has their
    shares in all, and no level that its stops could be held against."""
    word = plan_publication.security_key
    theirs = lambda k: word(k + ".US" if re.fullmatch(r"[A-Z0-9]+\.[A-Z]", k) else k)  # noqa: E731 - the capture's QQA.C is the broker's "QQA C": a class, and never an exchange
    lists = {p: {} for p in ("buys", "limits", "stops", "stops_unsure")}      # type: Dict[str, Dict[str, List[Any]]]
    sums = {p: {} for p in ("positions", "day_buys", "buys_unsure")}          # type: Dict[str, Dict[str, Any]]
    for p, out in lists.items():
        for k, rows in (cap.get(p) or {}).items():
            out.setdefault(theirs(k), []).extend(rows or [])
    for p, add in sums.items():
        for k, v in (cap.get(p) or {}).items():
            was = add.get(theirs(k), 0.0)
            add[theirs(k)] = was + v if _is_num(v) and _is_num(was) else None
    own: Dict[str, Dict[str, Any]] = {}
    for k, v in held.items():
        had = own.get(word(k))
        own[word(k)] = v if had is None else dict(v, level=None, qty=had["qty"] + v["qty"] if _is_num(had.get("qty")) and _is_num(v.get("qty")) else None)
    return dict(cap, **lists, **sums), own


def readiness(run: Optional[Dict[str, Any]], fault: Dict[str, List[str]], day: _dt.date, sources: Dict[str, Dict[str, Any]], securities: Dict[str, Dict[str, Any]],
              exits: Sequence[str] = ()) -> Dict[str, Dict[str, str]]:
    """Five of the six words; the sixth (the decision recorded) is the seal's own. PASS, BLOCK or UNKNOWN, each with its reason. A defect
    that is certain is said even beside something that could not be read. sources: the decisions as this receipt has them - they alone
    authorize a purchase. exits: what is wrong with the exit plan's evidence."""
    say = lambda word, why: {"word": word, "why": why}  # noqa: E731
    d = (run or {}).get("d") or {}
    broker, ages = d.get("broker") or {}, d.get("ages") or {}
    wrong = sorted({w for v in fault.values() for w in v})
    out = {"evidence": say("BLOCK", "; ".join(wrong)) if wrong else say("PASS", "whole and of today")}
    cap = (run or {}).get("capture") or {}
    seen, at = _when_iso(cap.get("as_of")), _when_iso((run or {}).get("at"))
    why = ("no reading of the broker" if not run or not broker else str(broker.get("why") or "the capture was not used") if not broker.get("used") or not cap.get("ok") else
           "the capture has no digest" if not cap.get("sha256") else "the capture has no time before this run, or is too old"
           if seen is None or at is None or seen > at or at - seen > _dt.timedelta(hours=CAPTURE_MAX_H) else "")
    if why:
        out["broker"], out["protection"] = say("UNKNOWN", why), say("UNKNOWN", "the broker's stops were not read")
        return _rest(out, d, day, say)
    cap, securities = by_security(ibkr_capture.believed_at(cap, at), securities)      # 1.0.7: a day order is no stop after its session, and one word for every spelling of a security
    ours = {k: v["qty"] for k, v in securities.items() if k.upper().endswith(".US")}
    theirs = {k: float(v) for k, v in (cap.get("positions") or {}).items() if _is_num(v) and v}
    off = [k for k in {*ours, *theirs} if ours.get(k, 0.0) is None or not abs(ours.get(k, 0.0) - theirs.get(k, 0.0)) <= 1e-6]
    defects, unread = [], len(cap.get("unread") or [])
    if off:
        defects.append("%d name(s) with other shares here than at the broker" % len(off))
    loose = [k for part in ("stops", "limits", "stops_unsure") for k, v in (cap.get(part) or {}).items() if v and k not in theirs]
    if loose:
        defects.append("%d working sale(s) of a name that is not held" % len(loose))
    ticket = {plan_publication.security_key(x["symbol"]): x["original"] for s in sources.values() if s["day"] in WHOLE_DAYS for x in s["decisions"] if x["decision"] == "BUY" and x.get("original")}
    unsettled = {plan_publication.security_key(x["symbol"]) for s in sources.values() if s["day"] == "technical" for x in s["decisions"] if x["decision"] == "BUY"}
    over = closed_since(seen, at)                                             # a day order of a session that has closed since is not known to work
    for k, orders in (cap.get("buys") or {}).items():                        # a purchase at the broker is the plan's own: name, shares and price
        if not orders:
            continue
        good = [x for x in orders if len(x) >= 2 and _is_num(x[0]) and x[0] > 0 and _is_num(x[1]) and x[1] > 0]
        known = sum(float(x[1]) for x in orders if len(x) >= 2 and _is_num(x[1]) and x[1] > 0)      # shares count whether their price was read or not
        gone = float((cap.get("day_buys") or {}).get(k) or 0.0) if over else 0.0
        torn = len(good) < len(orders) or gone > 0 or bool((cap.get("buys_unsure") or {}).get(k))      # what can be read of it still counts; 1.0.7: what is left of it is not stated
        unread += torn
        r = ticket.get(k)
        num = lambda c: float(str(r[c]).replace(",", ""))  # noqa: E731
        if r is None and k in unsettled:
            unread += not torn                                               # its source is technical: whether it stands is not known
        elif r is None or ticket_fault(r):
            defects.append("a working purchase that no open ticket of today's plan authorizes")
        elif known - gone > num("Qty") or (not torn and known != num("Qty")) or \
                any(not num("Zone Low") <= float(x[0]) <= num("Zone High") for x in good):
            defects.append("a working purchase of other shares or another price than the plan's")
    for k, orders in (cap.get("limits") or {}).items():                       # all of them together can sell no more than is held
        if k in theirs:
            good = [x for x in orders or [] if len(x) >= 2 and _is_num(x[0]) and _is_num(x[1]) and x[1] > 0]
            unread += len(good) < len(orders or [])
            if sum(float(x[1]) for x in orders or [] if len(x) >= 2 and _is_num(x[1]) and x[1] > 0) > theirs[k] + 1e-6:
                defects.append("working sales of more shares than are held")
    more = "; %d order(s) could not be read or are to be verified" % unread if unread else ""
    out["broker"] = (say("BLOCK", "; ".join(sorted(set(defects))) + more) if defects else say("UNKNOWN", more[2:]) if unread else
                     say("PASS", "positions, purchases and sales agree with the broker's, both ways"))
    old, unsure, bad, blind = ages.get("Exit_Plan"), 0, [], 0
    for k, q in theirs.items():
        orders = (cap.get("stops") or {}).get(k) or []
        unsure += bool((cap.get("stops_unsure") or {}).get(k))
        good = [x for x in orders if len(x) >= 2 and _is_num(x[0]) and x[0] > 0 and _is_num(x[1]) and x[1] > 0]
        torn = len(good) < len(orders) or bool((cap.get("stops_unsure") or {}).get(k)) or bool(cap.get("unread"))
        sec = securities.get(k) or {}
        cover, level = sum(float(x[1]) for x in good), sec.get("level") if "level" in sec else sec.get("stop")
        if (securities.get(k) or {}).get("not_read"):                        # 1.0.1: the exit plan gave no action on it - its stop is the ledger's record, not today's level
            level = None
        shares = sum(float(x[1]) for x in orders if len(x) >= 2 and _is_num(x[1]) and x[1] > 0)      # of every confirmed stop, its price read or not (P1-3 of da0d4ce1)
        if shares - 1e-6 > q or q < 0:
            bad.append("STOPS_ON_MORE_SHARES_THAN_HELD")
        elif cover + 1e-6 < q and not torn:
            bad.append("SHARES_WITHOUT_A_STOP")
        if good and _is_num(level) and min(float(x[0]) for x in good) < level - 0.005:
            bad.append("STOP_RAISE_PENDING")
        blind += torn and not unsure or (bool(good) and not _is_num(level))
    if bad:
        out["protection"] = say("BLOCK", "; ".join("%s: %d position(s)" % (w, bad.count(w)) for w in sorted(set(bad))) + (
            "; %d stop(s) could not be read or confirmed" % (blind + unsure) if blind + unsure else ""))
    elif exits:
        out["protection"] = say("UNKNOWN", "; ".join(exits))
    elif not _is_num(old) or old > PAGE_MAX_H["Exit_Plan"]:
        out["protection"] = say("UNKNOWN", "the exit plan is old or has no time")
    elif blind or unsure:
        out["protection"] = say("UNKNOWN", "%d stop(s) could not be read or confirmed" % (blind + unsure))
    else:
        out["protection"] = say("PASS", "a confirmed stop at the exit plan's level on exactly the shares of every position")
    return _rest(out, d, day, say)


STATE_PAUSE = re.compile(r"the state rule does not sell it while the close stays above ([0-9][0-9,]*(?:\.[0-9]+)?)")     # the action plan's own pattern (a test)


def _level(h: Dict[str, Any]) -> Any:
    """1.0.1: the level a broker's stop on this holding is held against - its stop, or on a row the exit plan's state rule holds, that
    rule's floor (read from the row's Why, as the action plan reads it)."""
    m = STATE_PAUSE.search(str(h.get("why") or ""))
    try:
        return float(m.group(1).replace(",", "")) if m else h.get("stop")
    except ValueError:
        return h.get("stop")


def securities_of(d: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """The holdings, once a security whatever its lots (P1-8 of 1df5c93c: two lots of one name sold twelve shares of ten): the shares in
    all, the highest stop of record, and the shares that the instruction touches as the final decision page gives them. Shares that are
    not known leave the quantity unknown."""
    out: Dict[str, Dict[str, Any]] = {}
    final = {str(r.get("symbol")): r for r in d.get("final") or []}
    for h in d.get("holdings") or []:
        x = out.setdefault(str(h.get("symbol") or ""), {"lots": [], "qty": 0.0, "stop": None, "level": None, "not_read": False})
        x["lots"].append(h)
        x["not_read"] = bool(x["not_read"] or h.get("exit_not_read"))         # 1.0.1: one lot the exit plan did not read leaves the security's level unknown
        x["qty"] = None if x["qty"] is None or not _is_num(h.get("qty")) else x["qty"] + h["qty"]
        x["stop"] = max(v for v in (x["stop"], h.get("stop")) if _is_num(v)) if any(_is_num(v) for v in (x["stop"], h.get("stop"))) else None
        x["level"] = max(v for v in (x["level"], _level(h)) if _is_num(v)) if any(_is_num(v) for v in (x["level"], _level(h))) else None
    for sym, x in out.items():
        f = final.get(sym) or {}
        touched: Any = f.get("qty") if f.get("decision") in SALES else 0      # the page's own figure for the whole position: one allocation, two readers
        known = _is_num(touched) and _is_num(x["qty"]) and 0 <= touched <= x["qty"]
        x.update(decision=f.get("decision"), do=f.get("do"), order=f.get("order"), touched=touched if known else None, left=x["qty"] - touched if known else None)
    return out


def _rest(out: Dict[str, Dict[str, str]], d: Dict[str, Any], day: _dt.date, say: Callable[[str, str], Dict[str, str]]) -> Dict[str, Dict[str, str]]:
    out["calendar"] = say("PASS", "a session of the table, half day" if us_sessions.hours(day)[1] == us_sessions.HALF_CLOSE else
                          "a session of the table")
    out["funding"] = say("BLOCK", "new purchases are on paper") if d.get("paper") else say("UNKNOWN", "no reviewed funding check exists")
    return out


HOLDING = ("symbol", "action", "why", "qty", "stop", "target", "last", "broker_stop", "broker_cover", "broker_qty", "at_broker",
           "broker_unread", "broker_unsure", "review_reason", "closed_at_broker", "open_sells", "exit_not_read")


def build(run: Optional[Dict[str, Any]], day: _dt.date, now: _dt.datetime, env: Dict[str, str], root: Path = ROOT, proved: Any = None, since: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """The receipt of `day`. Nothing in it is computed anew: rows and words are the plan's and the exit plan's own. proved: the proved
    decision of the session before, as this step read it (main(): {"store": ...} of a run that writes, {"tab": ...} of one that only
    looks, {"error": ...}); without it a cut that kept anything cannot be held to it (retention_fault). since: calendar_now()."""
    reg = registry_stamp(root)
    klass = klass_of(reg, root, day)
    fault, plain, bare = faults(run, day, now, reg, klass, proved, since), faults(run, day, now, reg, klass, proved), faults(run, day, now, reg, klass, proved, stops=True)
    d = (run or {}).get("d") or {}
    final = {str(r.get("symbol")): r for r in d.get("final") or []}
    picks = {str(p.get("symbol")): p for p in d.get("picks") or []}
    reads = {str(a.get("symbol")): a for a in d.get("agree") or []}
    record = plan_publication.read((run or {}).get("publication") or []) or {}
    made = record.get("cut") or {}
    rows, first = plan_publication.by_name((run or {}).get("ledger_grid") or [], day.isoformat()), plan_publication.originals(made)
    sources: Dict[str, Dict[str, Any]] = {s: {"decisions": []} for s in SOURCES}
    done = settled(record, day, reg, klass, proved) if record else {}
    for n, r in enumerate(rows):
        sym, pick, status = r.get("Symbol") or "", r.get("Kind") == "PICK", (r.get("Status") or "").upper()
        shown = r.get("Kind") == plan_publication.DIAGNOSTIC                  # 1.0.2: a name of a list whose day the plan itself held to be technical
        source = source_of(r.get("Labels")) if pick or shown else "primary"
        if source in done:                                                    # its decision of the day was made on an earlier whole cut: no name
            sources[source]["cut_after_its_no_buy"] = sources[source].get("cut_after_its_no_buy", 0) + 1
            continue
        was = first[n] if n < len(first) and first[n].get("Symbol") == sym and not bare.get(source) else None
        sources[source]["decisions"].append({
            "row": n, "symbol": sym, "decision": STATUS.get(status, "NOT KNOWN") if pick else "NO DECISION" if shown else "NO BUY",
            "original": was, "recommended": {k: was.get(k) for k in RECOMMENDED} if pick and was else None,
            "status_now": status, "waits_for": str(r.get("Waiting For") or r.get("Status Reason") or ""),
            "ledger_row": r, "pages": reads.get(sym) if pick or sym in reads else None,
            "said_on_the_page": (final.get(sym) or {}).get("do"),
            "working_orders": (picks.get(sym) or {}).get("placed") if pick else None})
    for name, s in sources.items():
        s["settled_by"] = done.get(name)                                      # 1.0.6: when the earlier cut was made that decided this list, as settled() found it with the class and the rights of this run
        s["bought"] = sum(1 for x in s["decisions"] if x["decision"] == "BUY")
        s["faults"] = fault.get(name, [])
        s["day"] = "OFF" if name not in fault else "technical" if fault[name] else "BUY" if s["bought"] else "NO BUY"
        if fault.get(name) and not bare[name]:                                # it authorizes nothing; what a purchase that is sealed already can be withdrawn on (withdrawn_since):
            s["withdraws_on"] = "a stop" if set(plain[name]) - {UNSAID} else "any change"      # where only the calendar as it stands NOW speaks against the list, or the lot of a pick beside it, whatever the plan's own chain says
    held = securities_of(d)
    holdings = [{"symbol": sym, "lots": [{k: h.get(k) for k in HOLDING if k in h} for h in x["lots"]], "qty": x["qty"], "stop": x["stop"], "decision": x["decision"],
                 "quantity_touched": x["touched"], "quantity_remaining": x["left"], "said_on_the_page": x["do"], "order": x["order"]} for sym, x in held.items()]
    mine, wrong = file_digests(root), sorted({w for v in fault.values() for w in v})
    because, here = registry_fault(reg, root, day), settings(env)
    late = producer_fault("exit_plan", plan_publication.read_producer(((run or {}).get("producers") or {}).get("exit_plan") or [], "exit_plan"),
                                                                                (run or {}).get("exit_page_sha256") or "", _when_iso((run or {}).get("at")), reg)
    if "Exit_Plan" in (d.get("missing") or []):
        late.append("not read: Exit_Plan")
    if reg.get("status") == "frozen" and any(here.get(k) != v for k, v in ((reg.get("settings") or {}).get("today_action_plan") or {}).items()):
        late.append("today_action_plan ran with other settings than the registry's")
    producers = {p: plan_publication.read_producer(((run or {}).get("producers") or {}).get(p) or [], p) for p in ("exit_plan", "rebound_watch")}
    reg = {k: v for k, v in reg.items() if k not in ("parents", "settings")}
    cap = (run or {}).get("capture") or {}
    return {"format": FORMAT, "session": day.isoformat(), "opens": session_open(day).isoformat(), "built_at": now.isoformat(),
            "kind": "technical" if wrong else "economic", "faults": wrong, "class": "rehearsal" if because else "of record", "rehearsal_because": because,
            "sources": sources, "holdings": holdings, "holdings_faults": late, "readiness": readiness(run, fault, day, sources, held, late),
            "evidence": {"publication": record or None, "calendar_now": since, "producers": producers, "run_at": (run or {}).get("at"), "ages_h": d.get("ages"), "stale": d.get("stale"), "not_read": d.get("missing"),
                         "broker_capture": {k: cap.get(k) for k in ("ok", "reason", "name", "as_of", "sha256", "positions", "stops", "limits", "buys", "day_buys", "stops_unsure", "unread", "day_stops", "buys_unsure")},
                         "news_gate": {k: (d.get("news") or {}).get(k) for k in ("read", "verdict", "at", "age_h", "fault", "companies")}},
            "mode": "paper" if d.get("paper") else "unknown", "registry": reg,
            "code": {"commit": env.get("GITHUB_SHA") or None, "files": mine}, "settings_now": here,
            "settings_changed_since_the_cut": sorted(n for n, v in (made.get("settings") or {}).items() if n in here and here[n] != v),
            "code_changed_since_the_cut": sorted(f for f, sha in (made.get("files") or {}).items() if f in mine and mine[f] != sha),
            "script_version": __version__}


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
        return ("SELECT TO_JSON_STRING(STRUCT(%s)) AS row_json FROM (SELECT 1 AS one) LEFT JOIN "
                "(SELECT %s FROM `%s.%s.%s` WHERE session = DATE '%s') ON TRUE" % (
                    ", ".join(cols), ", ".join(inner.get(c, c) for c in cols), self.project, self.dataset, TABLE, _dt.date.fromisoformat(day).isoformat()))

    def rows(self, day: str) -> Tuple[List[Dict[str, Any]], _dt.datetime, str]:
        """(the session's rows, when BigQuery had finished reading them, the job that read them). A query's own clock stands still at
        its start, so the time is the end of the completed job; a read that is not whole, or whose end is not known, raises."""
        from scripts import archive_to_bigquery as bq  # noqa: PLC0415
        resp = self.http.post("%s/projects/%s/queries" % (bq.BQ_API, self.project), timeout=90, json={
            "query": self.sql(day), "useLegacySql": False, "location": self.location, "timeoutMs": 60000, "useQueryCache": False})
        got = resp.json() or {} if resp.status_code == 200 else {}
        found = got.get("rows") or []
        if got.get("jobComplete") is not True or got.get("errors") or got.get("pageToken") or not found or \
                len(found) != int(got.get("totalRows") or 0):
            raise RuntimeError("the receipts of the session were not read whole: %s" % bq._err(resp))
        rows = [json.loads(r["f"][0]["v"]) for r in found]
        ref = got.get("jobReference") or {}
        name = ref.get("jobId") or ""
        done = self.http.get("%s/projects/%s/jobs/%s?location=%s" % (bq.BQ_API, self.project, name, ref.get("location") or self.location), timeout=60) if name else None
        said = done.json() or {} if done is not None and done.status_code == 200 else {}
        status, end = said.get("status") or {}, (said.get("statistics") or {}).get("endTime")
        if status.get("state") != "DONE" or status.get("errorResult") or not str(end or "").isdigit():
            raise RuntimeError("the end of the reading job is not known")
        return [dict(r, written_at=_micros(r["written_at"])) for r in rows if r.get("receipt_id")], _micros(int(end) * 1000), name


def _micros(v: Any) -> _dt.datetime:
    return _dt.datetime(1970, 1, 1, tzinfo=UTC) + _dt.timedelta(microseconds=int(v))


def window_of(day: str) -> Tuple[_dt.datetime, _dt.datetime]:
    opens = session_open(_dt.date.fromisoformat(day))
    if opens is None:
        raise ValueError("no session of the calendar")
    return opens - _dt.timedelta(hours=WINDOW_H), opens


def row_kind_of(receipt: Dict[str, Any]) -> str:
    """The kind a receipt is stored under. A rehearsal has kinds of its own: it never takes the seal of a decision of record (P1-5)."""
    return ("" if receipt.get("class") == "of record" else REHEARSAL) + receipt["kind"]


def _bodies(rows: Sequence[Dict[str, Any]], day: str) -> Dict[Tuple[str, str], Tuple[Dict[str, Any], _dt.datetime]]:
    """(receipt id, digest) -> (the document, when it was written) of each body that is whole and says what its row says."""
    out = {}
    for r in rows:
        if r["row_kind"] == "body" and r["session"] == day and digest(r.get("body") or "") == r["sha256"] and r["receipt_id"] == receipt_id(day, r["sha256"]):
            doc = json.loads(r["body"])
            if doc.get("session") == day and row_kind_of(doc) == r["kind"]:
                out[(r["receipt_id"], r["sha256"])] = (doc, r["written_at"])
    return out


def speaks_for(doc: Dict[str, Any], kind: str) -> bool:
    """May this document be sealed as `kind`? A source's kind: that source's own day was whole. technical: one in force was not."""
    ns = REHEARSAL if kind.startswith(REHEARSAL) else ""
    if (doc.get("class") == "of record") is bool(ns):
        return False
    what = kind[len(ns):]
    return doc.get("kind") == "technical" if what == "technical" else ((doc.get("sources") or {}).get(what) or {}).get("day") in WHOLE_DAYS


def goes_on(old: Optional[Dict[str, Any]], new: Optional[Dict[str, Any]]) -> bool:
    """1.0.5 PURE: is `new` the record of the plan's day that `old` is, or what later looks of the same day made of it? Nothing that a look has written
    down is ever taken back or written another way (plan_publication.follow), so the looks, the changes of a status, the prices that crossed a
    stop and the empty cuts of the old record are the first ones of the new, in every letter, and the cut is the same one - or the old one was
    empty, and the new record keeps it among those that were cut again. Without a look more it is the same record or another history."""
    a, b = old or {}, new or {}
    if not a.get("cut") or a.get("broken") or b.get("broken") or a.get("format") != b.get("format") or a.get("plan_date") != b.get("plan_date"):
        return False
    if len(b.get("looks") or []) <= len(a.get("looks") or []):
        return canonical(a) == canonical(b)
    if any(canonical((b.get(k) or [])[: len(a.get(k) or [])]) != canonical(a.get(k) or []) for k in ("looks", "transitions", "crossings", "earlier")):
        return False
    kept = [e.get("cut") for e in b.get("earlier") or []] if a["cut"].get("state") == "empty" else []
    return any(canonical(a["cut"]) == canonical(c) for c in (b.get("cut"), *kept))


def as_before(rows: Sequence[Dict[str, Any]], day: str, kind: str, receipt: Dict[str, Any]) -> bool:
    """1.0.5 PURE: does `receipt` stand by the picks of the body that the seal of `kind` names - the same rows and names, each to be bought or
    waiting as it was, on the same tickets, by the same record of the plan's day or one that goes on from it (goes_on)? "The current receipt must
    authorize the same purchases and tickets" (ChatGPT's ruling on its review of eaf15b1a). A waiting pick counts with them: it keeps its place
    in the next cut (plan_publication.RETAINED). The same tickets of another cut, or of a record that has lost a look, are not that seal's: what
    is proved is its whole body, with the evidence in it."""
    s = seal_of(rows, kind)
    found = _bodies(rows, day).get((s["receipt_id"], s["sha256"])) if s is not None else None
    source = kind[len(REHEARSAL):] if kind.startswith(REHEARSAL) else kind
    if found is None or source not in SOURCES:
        return found is not None
    picks = lambda doc: canonical([[x.get("row"), x.get("symbol"), x.get("decision"), x.get("original")] for x in doc["sources"][source].get("decisions") or [] if x.get("decision") in plan_publication.RETAINED])  # noqa: E731
    published = lambda doc: (doc.get("evidence") or {}).get("publication")  # noqa: E731
    return picks(found[0]) == picks(receipt) and goes_on(published(found[0]), published(receipt))


def receipt_id(day: str, sha: str) -> str:
    return plan_publication.receipt_name(day, sha)


def seal_of(rows: Sequence[Dict[str, Any]], kind: str) -> Optional[Dict[str, Any]]:
    """The seal of one kind, proved or not. Two of them on different receipts: Conflict."""
    seals = [r for r in rows if r["row_kind"] == "seal" and r["kind"] == kind]
    if len({(r["receipt_id"], r["sha256"]) for r in seals}) > 1:
        raise Conflict("two %s seals for one session" % kind)
    return seals[0] if seals else None


def _read_at(row: Dict[str, Any], day: str) -> Optional[_dt.datetime]:
    """When the reading job of a proof had ended, if that is inside the window and the proof names the job; else None."""
    start, opens = window_of(day)
    try:
        said = json.loads(row.get("body") or "{}")
        seen = _when_iso(said.get("read_at"))
    except (ValueError, AttributeError):
        return None
    return seen if seen is not None and said.get("job") and start <= seen < opens and seen <= row["written_at"] else None


def sealed(rows: Sequence[Dict[str, Any]], day: str) -> Dict[str, Dict[str, Any]]:
    """kind -> the document whose seal counts. Body, seal and proof name one session, one kind, one receipt and one whole digest,
    they come in that order, and the job that read the seal back had ended inside the window."""
    return {kind: doc for kind, (doc, _at) in _proved(rows, day).items()}


def _proved(rows: Sequence[Dict[str, Any]], day: str) -> Dict[str, Tuple[Dict[str, Any], _dt.datetime]]:
    """kind -> (the document whose seal counts, the first reading that proved it)."""
    start, _opens = window_of(day)
    bodies, out = _bodies(rows, day), {}
    for kind in KINDS:
        s = seal_of(rows, kind)
        found = bodies.get((s["receipt_id"], s["sha256"])) if s is not None and s["session"] == day else None
        if found is None or not speaks_for(found[0], kind) or not start <= found[1] <= s["written_at"]:
            continue
        for r in rows:
            if r["row_kind"] == "proof" and (r["session"], r["kind"], r["receipt_id"], r["sha256"]) == (day, kind, s["receipt_id"], s["sha256"]):
                seen = _read_at(r, day)
                if seen is not None and s["written_at"] <= seen:
                    out[kind] = (found[0], min(seen, out[kind][1]) if kind in out else seen)
    return out


SECOND_AUTHORITY = "the %s's decision, proved before, holds one of its securities: a security has one authority a session"


def authority(doc: Dict[str, Any], source: str) -> Dict[str, str]:
    """1.0.5 PURE: {security: the name it has there} of the picks that a list's decision gives a right to: a purchase, one that was made already,
    and a pick that waits and keeps its place (plan_publication.RETAINED). A name without a ticket, a pipeline row, has none."""
    said = ((doc.get("sources") or {}).get(source) or {}).get("decisions") or []
    return {plan_publication.security_key(x.get("symbol")): str(x.get("symbol")) for x in said if x.get("decision") in (*plan_publication.RETAINED, "EXECUTED")}


def second_authority(rows: Sequence[Dict[str, Any]], day: str, rehearsal: bool = False) -> Dict[str, str]:
    """1.0.5 PURE: {list: why} of a list whose seal counts and gives no authority all the same - the other list's decision of this session and class
    holds one of its securities, under any spelling, and was proved first (of two proofs of one moment the main list's). ChatGPT's review of
    f24b1f11, P1-1: "Two separately proved receipts can authorize the same security twice ... Preserve the earlier proved authority. Refuse
    conflicting new authority. Detect an already contradictory stored pair independently in the decision and retention readers." record()
    refuses such a seal before it is written or proved; this is for a pair that stands in the store all the same."""
    ns = REHEARSAL if rehearsal else ""
    got = _proved(rows, day)
    a, b = (got.get(ns + s) for s in SOURCES)
    if a is None or b is None or not set(authority(a[0], SOURCES[0])) & set(authority(b[0], SOURCES[1])):
        return {}
    first, later = SOURCES if a[1] <= b[1] else SOURCES[::-1]
    return {later: SECOND_AUTHORITY % plan_publication.LISTS[first]}


def decision_of(rows: Sequence[Dict[str, Any]], day: str, rehearsal: bool = False) -> Optional[Dict[str, Any]]:
    """The one decision of a session, each source from the first receipt that was sealed for it; a source without one has a technical day.
    None: a session without any seal that counts. "parts" names, for each source, its receipt and the evidence of that receipt. Of
    record unless a rehearsal is asked for by name: one is never given for the other. Raises Conflict when two seals of one kind
    name different receipts."""
    ns = REHEARSAL if rehearsal else ""
    got = {k[len(ns):]: v for k, v in sealed(rows, day).items() if k.startswith(REHEARSAL) is rehearsal}
    if not got:
        return None
    refused = second_authority(rows, day, rehearsal)                           # 1.0.5: a security has one authority a session
    got = {k: v for k, v in got.items() if k not in refused}
    base = next(got[k] for k in (*SOURCES, "technical") if k in got)
    sources, parts = {}, {}
    for s in SOURCES:
        doc = got.get(s)
        if s in refused:
            sources[s] = {"decisions": [], "bought": 0, "day": "technical", "faults": [refused[s]]}
            continue
        if doc is not None:
            sources[s] = doc["sources"][s]
            parts[s] = {"receipt_id": seal_of(rows, ns + s)["receipt_id"], "built_at": doc["built_at"], "evidence": doc["evidence"]}
            continue
        said = (got.get("technical") or base)["sources"].get(s) or {}
        sources[s] = {"decisions": [], "bought": 0, "day": "OFF"} if said.get("day") == "OFF" else {
            "decisions": said.get("decisions") or [] if said.get("day") == "technical" else [], "bought": 0, "day": "technical", "faults": said.get("faults") or ["no seal of it counts"]}
    return dict(base, sources=sources, parts=parts, kind="technical" if any(x["day"] == "technical" for x in sources.values()) else "economic",
                faults=sorted({f for x in sources.values() if x["day"] == "technical" for f in x["faults"]}))


def withdrawals_of(rows: Sequence[Dict[str, Any]], day: str, rehearsal: bool = False) -> Dict[Tuple[str, str], str]:
    """{(source, symbol): when} of the purchases of the session's decision that were withdrawn before the open: the plan's own
    INVALIDATED, written after that source's seal and read back before the open. The decision itself stays as it is, and what becomes
    of the other source changes nothing of it."""
    out: Dict[Tuple[str, str], str] = {}
    have = sealed(rows, day)
    for source in SOURCES:
        kind = (REHEARSAL if rehearsal else "") + source
        if kind not in have:
            continue
        seal = seal_of(rows, kind)
        for r in rows:
            if (r["row_kind"], r["session"], r["kind"], r["receipt_id"]) == ("withdrawal", day, kind, seal["receipt_id"]) and r["written_at"] >= seal["written_at"] \
                    and digest(r.get("body") or "") == r["sha256"]:
                said = json.loads(r["body"])
                seen = [t for p in rows if (p["row_kind"], p["session"], p["kind"], p["receipt_id"], p["sha256"]) == ("withdrawal_proof", day, kind, seal["receipt_id"], r["sha256"])
                        for t in [_read_at(p, day)] if t is not None and t >= r["written_at"]]
                if seen and said.get("receipt_id") == seal["receipt_id"] and said.get("source") == source:
                    key = (source, said["symbol"])
                    out[key] = min(out.get(key, "9999"), min(seen).isoformat())
    return out


def missing_sessions(have: Sequence[str], first: _dt.date, last: _dt.date) -> List[str]:
    """The sessions from `first` to `last` without a sealed receipt: technical days, never filled in afterwards."""
    days = [first + _dt.timedelta(days=i) for i in range((last - first).days + 1)]
    return [x.isoformat() for x in days if session_open(x) is not None and x.isoformat() not in set(have)]


def _put(store: Any, row: Dict[str, Any], name: str) -> bool:
    """One row under a job name that is used once. A taken name: its job is done - a row is there; it failed for good - the
    next name; it runs or is not known - Pending. True: this call's row went in. False: the job of that name had put its row there
    before, and where a name is shared that row may be another's."""
    for n in range(1, SEAL_TRIES + 1):
        if store.add(row, "%s_%d" % (name, n)):
            return True
        what = store.job("%s_%d" % (name, n))
        if what == "done":
            return False
        if what != "failed":
            raise Pending("a job of this name is %s" % what)
    raise RuntimeError(EXHAUSTED)


EXHAUSTED = "every job of this name has failed"


def record(store: Any, receipt: Dict[str, Any], run_id: str, still: Optional[Callable[[], List[str]]] = None, seen: Optional[List[Any]] = None) -> str:
    """The purchases that the plan has withdrawn since, and then the day's receipt, sealed and proved (_record()).
    WHAT IS WITHDRAWN COMES BEFORE WHAT IS GRANTED (P1-1 of ChatGPT's review of 365e9dfd: "service withdrawals that are already established
    before beginning unrelated grants"), AT EVERY READING OF THE STORE (look()): a proof that was under way may show in any of them, and the grant
    that comes next can lose its answer or take the last minute. What a reading and this receipt take back is written there and then, before the
    open, and the store is read again, with its clock, before anything else. A withdrawal that could not be written ends the run, and
    nothing is granted by it.
    A WRITE THAT GRANTS AND DOES NOT END TAKES NO WITHDRAWAL WITH IT (P1 of its review of 8cec5573: "A pending grant can prevent an
    already justified withdrawal from being recorded"). A body, a seal or a proof whose job runs, whose end is not known, whose name another
    job took since the last reading, or whose every job failed, stops what this run grants, as before. A proof may have ended since: the store is
    read again and, before the open, the purchases that the plan has withdrawn of what that reading proves are written by withdraw()'s own
    rules. Then the stop is raised as it was. The withdrawal work's own stop is answered with nothing more."""
    day = receipt["session"]
    start, opens = window_of(day)
    rows, now, job = store.rows(day)
    if now >= opens:
        return "too late: nothing written"
    if now < start:
        return "too early: nothing written"
    said = (receipt.get("evidence") or {})
    moments = [said.get("run_at"), receipt.get("built_at"), ((said.get("publication") or {}).get("status") or {}).get("at"), (said.get("broker_capture") or {}).get("as_of")]
    if any(m and (_when_iso(m) or opens) > now for m in moments):             # the plan's look, the capture, the run and the receipt all came before the store's own clock
        return "nothing written: a moment of the day's evidence is of a later time than the store's clock"
    told: List[str] = []
    own: List[Exception] = []                                                 # a stop of the withdrawal work itself

    def look(read: Optional[Tuple[List[Dict[str, Any]], _dt.datetime, str]] = None) -> Tuple[List[Dict[str, Any]], _dt.datetime, str]:
        rows_, now_, job_ = read or store.rows(day)
        while now_ < opens:
            try:
                what = withdraw(store, receipt, rows_, now_, run_id)
            except Exception as stop:
                own.append(stop)
                raise
            if what == NOTHING:
                break
            told.append(what)                                                 # also what another run did: the last look at the calendar is as old for it
            rows_, now_, job_ = store.rows(day)                                # and this one may show another proof
        return rows_, now_, job_

    def word_of(word: str) -> str:
        for what in told:
            if what == ELSEWHERE:                                             # none of this run's work: no word of it
                continue
            word = word[: -len(NOTHING)] + what if word.endswith(NOTHING) else "%s; %s" % (word, what)
        return word
    first = look((rows, now, job))
    if first[1] >= opens:
        own_word = next((x for x in told if x != ELSEWHERE), "")
        return own_word if own_word.startswith("too late") else word_of("too late: nothing granted")
    try:
        return word_of(_record(store, receipt, run_id, still, first, look, told, seen))
    except RuntimeError as stop:
        if any(stop is x for x in own) or not (isinstance(stop, Pending) or stop.args[:1] == (EXHAUSTED,)):
            raise
        n, behind = len(told), None
        try:
            look()
        except Exception as later:  # noqa: BLE001 - the stop of the grant is the one that is raised, this one behind it
            behind = later
        for what in told[n:]:
            if what == ELSEWHERE:
                continue
            _out("%s, while a write of this run did not end" % what)
        if behind is not None:
            raise stop from behind
        raise


def _record(store: Any, receipt: Dict[str, Any], run_id: str, still: Optional[Callable[[], List[str]]],
            read: Tuple[List[Dict[str, Any]], _dt.datetime, str], look: Callable[[], Tuple[List[Dict[str, Any]], _dt.datetime, str]],
            told: List[str], seen: Optional[List[Any]] = None) -> str:
    """What record() grants: the word of it. read: the reading that it goes on from, in the window; look(): each later one, and
    told: what was withdrawn at them (record()).
    still (1.0.5): what the calendar has against the main list's purchases NOW, read just before that list's first economic seal, and again
    before its first proof, whoever wrote the seal: only a proof makes it one that authorizes, and "no first economic authority is granted
    against a known outstanding calendar attempt" (P1-1 of ChatGPT's review of eaf15b1a). Anything but nothing leaves the list for the
    next run of the step.
    Body, read back; a seal for each source that is whole and has none yet (else the technical one), read back; proofs, read back.
    seen (1.0.6): the readings of the calendar that this run has made so far, to which still() adds its own; a proof names them (made_by()).
    Returns the word of what happened; raises when a step is not known to have worked. A seal that an earlier run left without its
    proof is proved here, when this run's own receipt speaks for that list: "An unproved seal has established no economic authority" (P1-1 of
    ChatGPT's review of b30e26fd) - and when it stands by the same picks, with the same tickets (as_before): a purchase that waits or was
    withdrawn since would have its first authority through the older seal (P1-2 of its review of eaf15b1a). Else that seal stays without a
    proof, and the list without a decision, until a run stands by it again. Of a source that is sealed already only the purchases that the
    plan has withdrawn since are added."""
    day, ns = receipt["session"], "" if receipt.get("class") == "of record" else REHEARSAL
    _start, opens = window_of(day)
    base = "tfb_receipt_%%s_%s" % day.replace("-", "")
    rows, now, _job = read
    got = sealed(rows, day)
    want = [ns + s for s in SOURCES if speaks_for(receipt, ns + s) and ns + s not in got]
    moved = [k for k in want if seal_of(rows, k) is not None and not as_before(rows, day, k, receipt)]
    if moved:
        want = [k for k in want if k not in moved]
        _out("a seal that an earlier run left is not proved: it names other picks or tickets than this receipt (%s)" % ", ".join(k[len(ns):] for k in moved))

    def barred(kinds: Sequence[str], proved: Dict[str, Dict[str, Any]]) -> List[str]:
        """The lists of `kinds` whose picks in this receipt hold a security that the other list's proved decision holds (authority())."""
        out = []
        for k in kinds:
            mine = k[len(ns):]
            other = next((x for x in SOURCES if x != mine), None) if mine in SOURCES else None
            if other and ns + other in proved and set(authority(receipt, mine)) & set(authority(proved[ns + other], other)):
                out.append(k)
                _out("the %s is not sealed: %s" % (plan_publication.LISTS[mine], SECOND_AUTHORITY % plan_publication.LISTS[other]))
        return out
    second = barred(want, got)
    want = [k for k in want if k not in second]
    if any(receipt["sources"][s]["day"] == "technical" and ns + s not in got for s in SOURCES) and ns + "technical" not in got:
        want.append(ns + "technical")
    left = [k for k in (ns + "technical",) if k not in got and k not in want and seal_of(rows, k) is not None]      # a list's own seal that an earlier run left is proved by a run that speaks for that list
    if not want and not left:
        return "%s: %s" % ("not proved" if moved else "refused: the other list holds the security" if second else "already sealed", NOTHING)
    body = canonical(receipt)
    sha = digest(body)
    row = {"session": day, "run_id": run_id or None, "script_version": __version__}
    new = [k for k in want if seal_of(rows, k) is None]
    if new:
        mine = dict(row, receipt_id=receipt_id(day, sha), sha256=sha)
        _put(store, dict(mine, kind=row_kind_of(receipt), row_kind="body", written_at=_stamp(now), body=body), base % "body" + "_%s_%s" % (row_kind_of(receipt), sha[:32]))
        rows, now, _job = look()
        if canonical((_bodies(rows, day).get((mine["receipt_id"], sha)) or ({},))[0]) != body:
            raise RuntimeError("the receipt was not read back whole; it is not sealed")
        if now >= opens:
            return "too late: the body has no seal and does not count"
    if still is not None and ns + "primary" in new and still():
        want, new = ([k for k in x if k != ns + "primary"] for x in (want, new))
        _out("the main list is not sealed: the earnings calendar has changed since; the next run of the step reads it anew")
        if not want and not left:
            return "not sealed: the body does not count; %s" % NOTHING
    if new:
        for k in new:
            _put(store, dict(mine, kind=k, row_kind="seal", written_at=_stamp(now), body=None), base % "seal" + "_" + k)
        rows, now, _job = look()
        if any(seal_of(rows, k) is None for k in new):
            raise RuntimeError("a seal was not read back")
    if now >= opens:
        return "too late: the seal was not read back before the open and does not count"
    seals = {k: seal_of(rows, k) for k in want + left}
    while still is not None and ns + "primary" in seals:
        if still():                                                           # a run of the calendar that began after the seal was written is an outstanding attempt all the same
            del seals[ns + "primary"]
            _out("the main list's seal is not proved: the earnings calendar has changed since; the next run of the step reads it anew")
        n = len(told)
        rows, now, _job = look()                                              # the proof is of a reading after that look, before the open
        if now >= opens:
            return "too late: the seal was not read back before the open and does not count"
        if len(told) == n:                                                    # else a withdrawal was written meanwhile: the calendar is asked once more
            break
    # what is proved is what THE LAST reading holds, seal and whole body, for its job is the one that the proof names (P1-2 of ChatGPT's review of ef43203f)
    if any(s is None or seal_of(rows, k) is None or (seal_of(rows, k)["receipt_id"], seal_of(rows, k)["sha256"]) != (s["receipt_id"], s["sha256"]) or (s["receipt_id"], s["sha256"]) not in _bodies(rows, day) for k, s in seals.items()):
        raise RuntimeError("the last reading does not hold a seal, or not its whole body: it proves nothing")
    # and each of them is one that this run stands by: a seal whose job was slow may be another run's (P1-1 of the same review: its name was taken, and _put() took it for this run's own)
    other = [k for k in seals if k != ns + "technical" and not as_before(rows, day, k, receipt)]
    if other:
        seals = {k: s for k, s in seals.items() if k not in other}
        _out("a seal that another run wrote is not proved: it names other picks or tickets than this receipt (%s)" % ", ".join(k[len(ns):] for k in other))
    proved = sealed(rows, day)
    seals = {k: s for k, s in seals.items() if k not in barred(list(seals), proved)}      # the other list may have been proved since: by the last reading
    if not seals:
        return "not proved: the seal does not count; %s" % NOTHING
    # THE FIRST ECONOMIC PROOF OF A SESSION AND CLASS IS WRITTEN UNDER ONE JOB NAME, WHICH BIGQUERY TAKES ONCE (P1-1 of ChatGPT's review of
    # ad15fd36: "make the grant of economic authority durable across interrupted proof writes. A competing proof must wait while the earlier
    # conflicting grant remains outstanding"). The last reading is no judge of a proof whose load has not ended: a list whose proof was under
    # way, its caller without an answer, had its authority from an earlier reading than the list that was proved meanwhile, and took it over
    # when the load ended. Now a list is proved in one of two ways only. A list of this session and class is proved in the last reading: then
    # the other one was held to it just above, and its proof has a name of its own. None is: then the proof goes under the name that the two
    # lists share, and whoever has that name is the first. A job of that name that runs, or whose end is not known, stops this run (Pending);
    # one that is done and not this call's own may be the other list's, and the next run of the step reads it and judges by it.
    first = None if any(ns + x in proved for x in SOURCES) else next((k for k in seals if k[len(ns):] in SOURCES), None)
    by = {"receipt_id": receipt_id(day, sha), "sha256": sha, "calendar": None if seen is None else [made_by(x) for x in seen]}      # 1.0.6: whose run grants it, and every reading of the calendar up to here
    for k, s in seals.items():
        proof = dict(row, kind=k, receipt_id=s["receipt_id"], sha256=s["sha256"], row_kind="proof", written_at=_stamp(now), body=canonical({"read_at": _stamp(now), "job": _job, "by": by}))
        if k != first:
            _put(store, proof, base % "proof" + "_%s_%s" % (k, digest(_stamp(now) + (run_id or ""))[:12]))
        elif not _put(store, proof, base % "first" + "_" + ns + "authority"):
            raise Pending("the first proof of the session was written by another job since the last reading: the next run of the step reads it")
    rows, now, _job = look()
    if not set(seals) <= set(sealed(rows, day)):
        raise RuntimeError("a proof was not read back")
    return "sealed" if all(s["sha256"] == sha for s in seals.values()) else "sealed: a receipt of an earlier run is the decision"


def made_by(since: Any) -> str:
    """1.0.6 PURE: the digest of the settings and the files that the calendar's run was made with, as one reading of it (calendar_now()) names them; "" when it names none."""
    said = since.get("producer") if isinstance(since, dict) else None
    if not isinstance(said, dict) or not said.get("settings") or not said.get("files"):
        return ""
    return digest(canonical({"files": said["files"], "settings": said["settings"]}))


def _stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


NOTHING = "nothing written"
ELSEWHERE = "withdrawn by another run meanwhile"                              # withdraw(): nothing of its own, and its caller's reading is not the last one any more


def withdrawn_since(decided: Dict[str, Any], later: Dict[str, Any], source: str, by: _dt.datetime) -> List[str]:
    """PURE: the purchases of `source` in the sealed receipt that the plan took back afterwards, by its own chain: the later record is of the
    same cut, begins with every look of the sealed one and goes on from there, and the last thing it says of that row is
    INVALIDATED, at a look after the sealed one. An earlier snapshot that arrives late says nothing (P1-1 of def76202). 1.0.5: a calendar that
    fails after the seal takes no withdrawal away, and a price that has crossed its stop needs nothing of what allowed the purchase. by: the clock of
    the store: a look or a price after it, or after the open, proves nothing before it (P1-5 of 7353ffd9)."""
    a, b = [((x.get("evidence") or {}).get("publication") or {}) for x in (decided, later)]
    if not a.get("cut") or canonical(a["cut"]) != canonical(b.get("cut")):
        return []
    looks, more = a.get("looks") or [], b.get("looks") or []
    if len(more) <= len(looks) or canonical(more[: len(looks)]) != canonical(looks):
        return []
    moves, then = b.get("transitions") or [], a.get("transitions") or []
    end, last_look, opens = _when_iso((a.get("status") or {}).get("at")), _when_iso((b.get("status") or {}).get("at")), session_open(_dt.date.fromisoformat(decided["session"]))
    if canonical(moves[: len(then)]) != canonical(then) or end is None or last_look is None or not end < last_look <= by or last_look >= opens:
        return []
    if order_fault(b, opens):
        return []
    own = later["sources"].get(source) or {}                                  # a list whose evidence bears no withdrawal has no `original` in it (build)
    now_said, out, unsaid = {x["row"]: x for x in own.get("decisions") or []}, [], more[-1].get("unsaid") or []
    for x in decided["sources"][source]["decisions"]:
        if str(x["symbol"]).upper() in unsaid:                                # the last look could not say whether it was bought, which comes before any withdrawal: the next one that can decides
            continue
        y = now_said.get(x["row"]) or {}
        mine = [(n, m) for n, m in enumerate(moves) if m.get("row") == x["row"]]
        if not mine or any(m.get("symbol") != x["symbol"] for _n, m in mine) or any(p[1].get("to") != q[1].get("from") for p, q in zip(mine, mine[1:])):
            continue                                                         # not one unbroken line of that row and that name
        n, last = mine[-1]
        at, seen = _when_iso(last.get("at")), _when_iso(last.get("quote_at"))
        if not (x["decision"] == "BUY" and x.get("original") and y.get("symbol") == x["symbol"] and y.get("original") == x["original"] and y.get("status_now") == last.get("to") == "INVALIDATED"
                and n >= len(then) and at is not None and end < at <= last_look):
            continue
        clean = not transition_fault(last) and (last.get("price") is None or seen is not None and seen <= at)
        if clean and own.get("withdraws_on") != "a stop" or crossings(b, x["original"], last):
            out.append(x["symbol"])
    return out


def crossings(record: Dict[str, Any], ticket: Dict[str, Any], last: Dict[str, Any]) -> List[Dict[str, Any]]:
    """1.0.5 PURE: the prices on the plan's record that are at or below the stop of `ticket` (daily_plan.stop_crossed) - the one that the row's
    last change was made on, the one that the record keeps of a later look ("crossings"), and the one of the last look: a pick that a near
    report had already turned away keeps that word when its price crosses the stop an hour later, and the price may come back before the
    next receipt. What the change says as its reason is for a reader (P1-3 of ChatGPT's review of eaf15b1a)."""
    from scripts import daily_plan as dp  # noqa: PLC0415 - one rule
    status, limit = record.get("status") or {}, (((record.get("cut") or {}).get("sizing")) or {}).get("quote_max_h")
    sym = str(ticket.get("Symbol") or "").upper()
    now = (status.get("names") or {}).get(sym) or {}
    kept = [c for c in record.get("crossings") or [] if c.get("row") == last.get("row") and c.get("symbol") == last.get("symbol")]
    whole = {(x.get("at"), x.get("used_at") or x.get("at")) for x in record.get("looks") or []      # unsaid: a look that could not tell whether it was bought, which comes before a stop
             if not plan_publication.price_tables_fault(x.get("tables_fault", "not said")) and sym not in (x.get("unsaid") or [])}
    said = [dict({k: x.get(k) for k in ("at", "price", "quote_at")}, used_at=x.get("used_at") or x.get("at")) for x in (last, *kept, dict(now, at=status.get("at"), used_at=status.get("used_at")))]
    return [dict(x, stop=ticket.get("Stop")) for n, x in enumerate(said) if x not in said[:n] and (x["at"], x["used_at"]) in whole
            and dp.stop_crossed(ticket, x["price"], _when_iso(x["quote_at"]), _when_iso(x["used_at"]), limit)]


def withdrawal_evidence(later: Dict[str, Any], sym: str, source: str = "primary") -> Dict[str, Any]:
    """What a withdrawal rests on, kept with it: the last change of that name, the look it was made at, the prices that crossed its stop and the
    digest of the whole record."""
    pub = ((later.get("evidence") or {}).get("publication")) or {}
    moves = [m for m in pub.get("transitions") or [] if m.get("symbol") == sym]
    ticket = next((x["original"] for x in (((later.get("sources") or {}).get(source)) or {}).get("decisions") or [] if x.get("symbol") == sym and x.get("original")), None)
    return {"publication_sha256": digest(canonical(pub)), "look": (pub.get("looks") or [None])[-1], "transitions": moves,
            "crossed_its_stop": crossings(pub, ticket, moves[-1]) if ticket and moves else []}


def unproved(rows: Sequence[Dict[str, Any]], day: str, kind: str, decided: Optional[Dict[str, Any]], done: Collection[Tuple[str, str]]) -> List[Dict[str, Any]]:
    """1.0.5 PURE: the withdrawals of `kind` that stand in the store without a proof, one for a purchase of the sealed decision (`decided`) that is not
    in `done`: written after the seal, whole, of that very receipt."""
    out, source = {}, kind[len(REHEARSAL):] if kind.startswith(REHEARSAL) else kind
    seal = seal_of(rows, kind) if decided is not None else None
    bought = {x["symbol"] for x in decided["sources"][source]["decisions"] if x["decision"] == "BUY"} if decided is not None else set()
    for r in rows if seal is not None else ():
        if (r["row_kind"], r["session"], r["kind"], r["receipt_id"]) == ("withdrawal", day, kind, seal["receipt_id"]) and r["written_at"] >= seal["written_at"] and digest(r.get("body") or "") == r["sha256"]:
            said = json.loads(r["body"])
            if said.get("receipt_id") == seal["receipt_id"] and said.get("source") == source and said.get("symbol") in bought and (source, said["symbol"]) not in done:
                out.setdefault(said["symbol"], r)
    return list(out.values())


def withdraw(store: Any, receipt: Dict[str, Any], rows: List[Dict[str, Any]], now: _dt.datetime, run_id: str) -> str:
    """The purchases of each source's sealed decision that the plan withdrew since: one row each, read back, and a proof with the time of
    that reading. Only a run whose own evidence is what a withdrawal needs can say so (withdrawn_since). One that such a run wrote and did not
    prove is completed by any later run (unproved), whatever the plan's last look reads: the price may have come back since.
    EACH IS TRIED ONCE, AND NONE HOLDS ANOTHER BACK (P1-2 of ChatGPT's review of 365e9dfd: "A pending or exhausted job for one must leave
    the other eligible for processing while the store remains readable and the window remains open"): after one that could not be written the
    store is read again, and the next one goes on from there; the first failure is raised at the end. WHAT IS DUE IS ASKED OF EVERY READING anew
    (due()): a proof that ended meanwhile brings a purchase that the first reading did not show."""
    day, ns = receipt["session"], "" if receipt.get("class") == "of record" else REHEARSAL
    _start, opens = window_of(day)
    name = "tfb_receipt_%%s_%s_%%s" % day.replace("-", "")
    done, n = set(withdrawals_of(rows, day, bool(ns))), 0
    late = "too late: a withdrawal was not read back before the open and does not count"
    tried: set = set()

    def due() -> Optional[Tuple[str, str, Optional[Dict[str, Any]]]]:
        """The next one that the last reading shows and that was not tried: (source, the purchase, its row where an earlier run left it without a proof)."""
        done.update(withdrawals_of(rows, day, bool(ns)))                      # another job's too: what is proved needs no second proof, and the window is another one's
        have = sealed(rows, day)
        for source in SOURCES:
            decided = have.get(ns + source)
            mine = {json.loads(r["body"])["symbol"]: r for r in unproved(rows, day, ns + source, decided, done)}
            since = withdrawn_since(decided, receipt, source, now) if decided is not None else []
            for sym in (*mine, *since):
                if (source, sym) not in done and (source, sym) not in tried:
                    return source, sym, mine.get(sym)
        return None
    looked = False                                                            # whether the store was read here
    failed, closed, fresh = None, False, True                                 # the first failure; whether a reading was of the open; whether nothing was proved since the last one
    while True:
        one = due()
        if one is None and fresh:
            break
        try:
            if one is None:                                                   # what was written is there; and this reading may show another proof, and with it another purchase
                rows, now, _job = store.rows(day)
                fresh = True
                if not done <= set(withdrawals_of(rows, day, bool(ns))):
                    raise RuntimeError("a withdrawal's proof was not read back")
                if now >= opens:
                    break
                continue
            source, sym, old = one
            tried.add((source, sym))
            kind = ns + source
            if old is not None:
                row, sha = {"session": day, "kind": kind, "run_id": run_id or None, "script_version": __version__, "receipt_id": old["receipt_id"]}, old["sha256"]
            else:
                seal = seal_of(rows, kind)
                row = {"session": day, "kind": kind, "run_id": run_id or None, "script_version": __version__, "receipt_id": seal["receipt_id"]}
                body = canonical({"receipt_id": seal["receipt_id"], "source": source, "symbol": sym, "event": "withdrawn by the plan before the open", "evidence": withdrawal_evidence(receipt, sym, source)})
                sha = digest(body)
                _put(store, dict(row, sha256=sha, row_kind="withdrawal", written_at=_stamp(now), body=body), name % ("withdrawal", kind + "_" + sha[:32]))
            rows, now, job = store.rows(day)
            closed = now >= opens
            if closed:
                break
            if not any(r["row_kind"] == "withdrawal" and r["kind"] == kind and r["sha256"] == sha == digest(r.get("body") or "") for r in rows):
                raise RuntimeError("a withdrawal was not read back")
            looked = True
            done.update(withdrawals_of(rows, day, bool(ns)))
            if (source, sym) in done:                                         # proved by another job while this one was at work
                continue
            _put(store, dict(row, sha256=sha, row_kind="withdrawal_proof", written_at=_stamp(now), body=canonical({"read_at": _stamp(now), "job": job})),
                 name % ("withdrawal_proof", kind + "_" + digest(_stamp(now) + sha + (run_id or ""))[:16]))
            done.add((source, sym))
            n, fresh = n + 1, False
        except Exception as exc:  # noqa: BLE001 - it is raised below, after the others have had their turn
            if one is None:                                                   # the check of what was written: the first failure is the one that is raised, this one behind it
                if failed is not None:
                    raise failed from exc
                raise
            failed = failed or exc
            if due() is None:                                                 # the last reading shows no other one
                continue
            try:
                rows, now, _job = store.rows(day)
            except Exception:  # noqa: BLE001 - the store does not answer: nothing more is written, and the first failure says why
                raise failed from None
            if now >= opens:
                raise failed
    if failed is not None:
        if n:
            _out("%d purchase(s) withdrawn since; another one could not be written" % n)
        raise failed
    if closed:
        return late
    return "%d purchase(s) withdrawn since" % n if n else ELSEWHERE if looked else NOTHING


def _book(book: Any) -> Any:
    if book is not None:
        return book
    from scripts import sheets_quota  # noqa: PLC0415                         # pragma: no cover - needs a real key
    from scripts.run_calendar_sync import _open_book  # noqa: PLC0415         # pragma: no cover
    return sheets_quota.call(_open_book, time.sleep, _out, "opening the workbook")      # pragma: no cover


def calendar_now(made: Any, book: Any, now: _dt.datetime) -> Dict[str, Any]:
    """1.0.5: the earnings calendar as the workbook holds it at `now`, against what the day's cut (made) stands on: daily_plan.calendar_since().
    The page and the dividend tab first, then the run's record, then the mark of the last run that asked: a run that begins or publishes in between is seen. What
    cannot be read is not known, and says so."""
    try:
        from scripts import daily_plan as dp  # noqa: PLC0415
        from scripts import sheets_quota  # noqa: PLC0415
        book = _book(book)
        tab, rng = plan_publication.PAGES["calendar_sync"]
        grid, div = (sheets_quota.call(lambda t=t: dp._read(book, t, rng), time.sleep, _out, "reading the earnings calendar") or [] for t in (tab, "Dividend_Events"))      # noqa: B023
        return dp.calendar_since(made if isinstance(made, dict) else {}, grid, div, *dp.read_calendar_run(book), now)
    except Exception as exc:  # noqa: BLE001 - a calendar that was not read authorizes nothing
        _out("the earnings calendar was not read: %s" % type(exc).__name__)
        return {"at": plan_publication.stamp(now), "fault": "it was not read (%s)" % type(exc).__name__, "names": {}}


def read_proved(book: Any = None) -> Optional[List[Dict[str, Any]]]:
    """The entries of the workbook's tab of proved decisions; None when the tab is not there or not whole. A read that fails raises."""
    from scripts import sheets_quota  # noqa: PLC0415
    from scripts.daily_plan import _read  # noqa: PLC0415
    book = _book(book)
    return plan_publication.proved_read(sheets_quota.call(lambda: _read(book, plan_publication.PROVED_TAB, plan_publication.PROVED_RANGE), time.sleep, _out,
                                                          "reading the proved decisions") or [])


def read_ledger(session: str, book: Any = None) -> List[Dict[str, str]]:
    """The rows of the plan's ledger of one session, by column name, as the workbook holds them now. A read that fails raises."""
    from scripts import daily_plan as dp  # noqa: PLC0415 - the ledger is the plan's: its tab, its columns
    from scripts import sheets_quota  # noqa: PLC0415
    book = _book(book)
    rng = "A1:%s%d" % (dp._col(len(dp.LEDGER_HEADERS)), dp.MAX_LEDGER_ROWS + 1)
    return plan_publication.by_name(sheets_quota.call(lambda: dp._read(book, dp.LEDGER_TAB, rng), time.sleep, _out, "reading the ledger of the session before") or [], session)


def leave_proved(entry: Dict[str, Any], book: Any = None) -> str:
    """1.0.2 (ruling B on a66133c9): the session's proved decision, as the store gave it back (proved_of), into the workbook's own tab
    of proved decisions (plan_publication.PROVED_TAB) - the durable local record that the plan's next cut keeps picks by, so that it
    needs no store. The tab's other sessions stay; the entry of this session and class is replaced by what the store says now: a
    technical seal that a whole one followed, a purchase that was withdrawn since. Returns what it left, in counts: no name."""
    from scripts import sheets_quota  # noqa: PLC0415
    from scripts.daily_plan import write_grid  # noqa: PLC0415
    book = _book(book)
    tab, rng = plan_publication.PROVED_TAB, plan_publication.PROVED_RANGE
    there = read_proved(book)
    words = "; ".join("%s %s, %d pick(s), %d withdrawn" % (name, x["day"], len(x["picks"]), len(x["withdrawn"])) for name, x in sorted(entry["sources"].items())) or "no list has a decision of its own"
    if plan_publication.proved_entry(there, entry.get("session"), str(entry.get("class"))) == entry:
        return words + " (as the tab had it)"
    cells = plan_publication.proved_cells(plan_publication.proved_merge(there, entry))
    if len(cells) > int(rng.rsplit("D", 1)[1]):
        raise RuntimeError("the proved decisions do not fit their tab")
    sheets_quota.call(lambda: write_grid(book, tab, cells, 4, 40), time.sleep, _out, "writing the proved decisions")
    back = plan_publication.proved_entry(read_proved(book), entry.get("session"), str(entry.get("class")))
    if back != entry:
        raise RuntimeError("the proved decision was not read back as it was written")
    return words


def main(argv: Optional[Sequence[str]] = None, *, now: Optional[_dt.datetime] = None, store: Any = None,
         env: Optional[Dict[str, str]] = None, book: Any = None) -> int:
    ap = argparse.ArgumentParser(description="The day's decision, written once before the US open")
    ap.add_argument("--input", required=True, help="the file today_action_plan.py left (TFB_RECEIPT_OUT)")
    a = ap.parse_args(list(argv) if argv is not None else None)
    clock = (lambda: now) if now is not None else (lambda: _dt.datetime.now(UTC))
    env, now = dict(os.environ) if env is None else env, now or _dt.datetime.now(UTC)
    day, why = due(now)
    write = (env.get("TFB_RECEIPT_WRITE") or "off").strip().lower() == "on"
    if day is None:
        _out("no receipt now: %s" % why)
        if why == BEGUN and write:                                            # 1.0.2: nothing is sealed after the open, but what WAS proved before it is left for the next cut
            try:                                                              # once more, whole: a run that failed before the open may not have left its last word
                if store is None:                                             # pragma: no cover - needs a real key
                    from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
                    store = Store(make_session(), env.get("TFB_BQ_PROJECT", ""), env.get("TFB_BQ_DATASET", ""), env.get("TFB_BQ_LOCATION", ""))
                from zoneinfo import ZoneInfo  # noqa: PLC0415
                begun = now.astimezone(ZoneInfo("America/New_York")).date()
                session = begun.isoformat()
                said = proved_of(store.rows(session)[0], session, klass_of(registry_stamp(ROOT), ROOT, begun) == "rehearsal")
                _out("proved decision left for the next cut: %s" % leave_proved(said, book))
            except Exception as exc:  # noqa: BLE001
                _out("the proved decision was NOT left for the next cut: %s" % type(exc).__name__)
        return 0
    run = None
    try:
        run = json.loads(Path(a.input).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _out("the action plan's run was not read: %s" % type(exc).__name__)
    before, klass = preceding_session(day), klass_of(registry_stamp(ROOT), ROOT, day)
    try:                                                                      # 1.0.2: the proved decision of the session before - the cut's kept picks are held to it
        if write:                                                             # as the STORE itself holds it
            if store is None:                                                 # pragma: no cover - needs a real key
                from scripts.archive_to_bigquery import make_session  # noqa: PLC0415
                store = Store(make_session(), env.get("TFB_BQ_PROJECT", ""), env.get("TFB_BQ_DATASET", ""), env.get("TFB_BQ_LOCATION", ""))
                store.ensure()
            proved: Any = {"store": proved_of(store.rows(before.isoformat())[0], before.isoformat(), klass == "rehearsal") if before else None}
        else:                                                                 # a run that writes nothing reads no store: the tab's own word
            proved = {"tab": plan_publication.proved_entry(read_proved(book), before.isoformat() if before else None, klass)}
    except Exception as exc:  # noqa: BLE001 - a decision that cannot be read proves nothing: the cut's kept picks cannot be held to it
        proved = {"error": type(exc).__name__}
        _out("the proved decision of the session before was not read: %s" % type(exc).__name__)
    held_by = plan_publication.rights(proved.get("store") if "store" in proved else proved.get("tab"), "primary")[0] if "error" not in proved else {}
    if held_by:                                                               # P1-2 of da2b4d5e: the grounds for keeping or dropping each right, read here and not taken from the cut
        try:
            proved["ledger"] = ledger_facts(read_ledger(before.isoformat(), book), held_by)
        except Exception as exc:  # noqa: BLE001 - grounds that cannot be read hold nothing: the day's lists have decided nothing
            proved["ledger"] = {"error": type(exc).__name__}
            _out("the ledger of the session before was not read: %s" % type(exc).__name__)
    published = plan_publication.read((run or {}).get("publication") or []) if isinstance(run, dict) else None
    since = calendar_now((published or {}).get("cut"), book, clock())         # 1.0.5: as late as it can be read
    seen = [since]                                                            # 1.0.6: each reading of the calendar that this run rests on, for the proof

    def still() -> List[str]:
        seen.append(calendar_now((published or {}).get("cut"), book, clock()))
        return since_faults(seen[-1], rows_, registry_stamp(ROOT))
    receipt = build(run if isinstance(run, dict) else None, day, now, env, proved=proved, since=since)
    _out("%s receipt for %s: %s" % (receipt["kind"], day, "; ".join(
        "%s %d name(s), %d to buy" % (n, len(s["decisions"]), s["bought"]) for n, s in sorted(receipt["sources"].items()))))
    _out("%d holding(s); %d setting(s); registry %s %s" % (len(receipt["holdings"]), len(receipt["settings_now"]),
                                                            receipt["registry"].get("version") or "not read", receipt["registry"].get("status") or ""))
    for name, s in sorted(receipt["sources"].items()):
        for f in s["faults"]:
            _out("fault (%s): %s" % (name, f))
    for f in receipt["holdings_faults"]:
        _out("fault (holdings): %s" % f)
    _out("class: %s%s" % (receipt["class"], " - " + "; ".join(receipt["rehearsal_because"]) if receipt["rehearsal_because"] else ""))
    _out("ready: %s" % ", ".join("%s %s" % (k, v["word"]) for k, v in receipt["readiness"].items()))
    if not write:
        _out("TFB_RECEIPT_WRITE is not on: nothing written")
        return 0
    try:
        if store is None:
            raise RuntimeError("the store was not opened")
        rows_ = plan_publication.by_name((run or {}).get("ledger_grid") or [], day.isoformat()) if isinstance(run, dict) else []
        word = record(store, receipt, env.get("GITHUB_RUN_ID", ""), still, seen)
    except Exception as exc:  # noqa: BLE001 - the page is written; a receipt that is not sealed does not count
        _out("NOT RECORDED: %s" % type(exc).__name__)
        print("::warning::Decision receipt: not recorded (%s)" % type(exc).__name__, flush=True)
        return 1
    _out(word)
    try:                                                                      # 1.0.2: what is proved now, for the plan's next cut - whatever this run itself wrote
        said = proved_of(store.rows(receipt["session"])[0], receipt["session"], receipt.get("class") != "of record")
        _out("proved decision left for the next cut: %s" % leave_proved(said, book))
    except Exception as exc:  # noqa: BLE001 - the seal stands; without this record the next cut keeps no pick, and its receipt says so
        _out("the proved decision was NOT left for the next cut: %s" % type(exc).__name__)
        print("::warning::Decision receipt: the proved decision was not left for the next cut (%s)" % type(exc).__name__, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
