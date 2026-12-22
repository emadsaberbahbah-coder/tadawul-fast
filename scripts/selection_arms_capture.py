#!/usr/bin/env python3
"""scripts/selection_arms_capture.py - the weekly reading of the quality inputs for the selection arms.

VERSION 1.0.0 (2026-12-22)

WHY
The forward weeks of the selection arms (config/selection_arms_v1.json) need score v6's quality inputs at the formation's
close: return on assets, operating margin or return on equity, and the issuer number. ChatGPT, 22 Dec 2026: score v6's own
capture reads nothing outside its registered windows once the first one has opened, and only two of the 52 weekly
formations fall in one of them. "Provide a separately authorized weekly full capture using v6's reader, without changing
v6's own study."

WHAT IT DOES (research; nothing live reads it)
  Between a week's formation close and 07:30 New York time on its entry day, and only while there is no complete reading of
  that close yet, it reads what score v6's capture reads, with score v6's own functions (scripts/score_v6_capture.py:
  production's list, both calendars, the bars of every name, the fundamentals of every name that closed at 5 USD or more),
  under the same definition of complete.
  own tables    selection_arms_captures (one row a reading, written last), selection_arms_capture_names and
                selection_arms_capture_raw, with the layout of score v6's. Its tables are read, never written.
  no score      nothing is scored: no v6 score exists for a week outside its protocol.
  after v6      in the weeks that score v6 reads, its complete reading is there first and this one does nothing. If it is not,
                this one may read too: it stops at 60 % of the provider's day, and a seal of score v6 may use 95 %.
  complete      also: the prices are the week's own close, 1,000 different issuers at least, each with its number, have both
                quality inputs (registry 1.2.0; score v6's own completeness knows no such line), and the last answer came before 07:30 New York. A reading that is
                not complete leaves its one row with the reason, and no names; the next slot tries again.
  read back     the stored records, each with its symbol, must be what was read before the reading's row is written.
  budget        reserved for every listed name, because a listed price can be stale, and paid for each attempt, retries
                included; what the reservation does not carry is not asked, and counts as failed.

GATE
  TFB_SELECTION_ARMS=off stops it. --record writes; --rehearse reads --limit names (60 when none is given), writes to the
  rehearsal tables, and says that it was limited: no record can rest on it. The log holds counts and times only: no symbol, no provider address, no key.
ENVIRONMENT  EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION, TFB_DEEP_EODHD_MAX_SHARE
EXIT  0 nothing to do or a complete reading (a rehearsal: read and stored), 1 not complete or stopped, 2 a usage error.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import re
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

sys.path.insert(0, str(Path(__file__).resolve().parent))

import archive_symbol_deep as asd  # noqa: E402  same folder: the table and load helpers, and the provider's budget
import score_v6_capture as cap  # noqa: E402  the reader; none of its tables is written here
import score_v6_shadow as v6  # noqa: E402  the frozen protocol
import selection_arms as arms  # noqa: E402  the registry, the scheduled weeks and the question for a reading

LAST_START = _dt.timedelta(hours=1)                    # a reading takes 35 to 55 minutes: none begins later than this before the deadline
REHEARSAL_NAMES = 60
MOST_TRIES = int(cap.SOURCE_SETTINGS["capture"]["attempts"])
_ABOUT = "Selection arms: the weekly reading of the quality inputs (selection_arms_capture.py); append-only; "
SPECS = ((cap.SCHEMA_ATTEMPTS, None, ["mode"], _ABOUT + "one row a reading, written last"),
         (cap.SCHEMA_NAMES, None, ["capture_id"], _ABOUT + "one row a listed name; the record is what score v6 would be handed"),
         (cap.SCHEMA_RAW, None, ["capture_id", "grp"], _ABOUT + "every provider answer as downloaded"))
TABLES = (*arms.SOURCES[1], "selection_arms_capture_raw")
REHEARSAL = (*arms.LIMITED, "selection_arms_rehearsal_capture_raw")


def _out(text: str) -> None:
    print(f"[selection_arms_capture v{__version__}] {text}", flush=True)


def load(io: arms.Weeks, table: str, spec: Tuple[Any, ...], rows: Sequence[Dict[str, Any]], run_id: str) -> int:
    """Append the rows, in parts of at most score v6's own size."""
    done, part, size = 0, [], 0
    for r in [*rows, None]:
        weight = len(r.get("payload") or r.get("record") or "") + 800 if r else 0
        if part and (r is None or size + weight > cap.RAW_CHUNK_BYTES):
            done += asd.load(io.session, io.project, io.dataset, io.location, table, None, part, run_id, schema=spec[0], disposition="WRITE_APPEND")
            part, size = [], 0
        if r:
            part.append(r)
            size += weight
    return done


class Metered:
    """The provider, with a reservation: each attempt at a name's fundamentals is paid from it, retries included, and none
    is begun that it could not carry to its last retry."""

    def __init__(self, source: Any, units: int) -> None:
        self.source, self.left, self.refused = source, units, 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self.source, name)

    def fundamentals(self, symbol: str) -> Dict[str, Any]:
        if self.left < MOST_TRIES * cap.COST_FUNDAMENTALS:
            self.refused += 1
            return {"status": "failed", "text": "", "http": None, "tries": 0, "endpoint": "none: the reservation is used up", "params": None}
        ans = self.source.fundamentals(symbol)
        self.left -= cap.COST_FUNDAMENTALS * max(1, int(ans.get("tries") or 1))
        return ans


def why_not(week: Optional[Tuple[str, str, _dt.datetime]], now: _dt.datetime) -> str:
    """Why nothing is read now, before any question is asked; empty when a reading may be due."""
    if week is None:
        return "no week is open for a reading"
    late = now >= week[2] - arms.BEFORE_OPEN - LAST_START
    return f"{week[0]}: too late to begin: a reading counts until 07:30 New York time" if late else ""


def issuers_read(res: Dict[str, Any], proto: Dict[str, Any], day: str) -> int:
    """How many different issuers, each with its number, have both quality inputs, by score v6's own reading of them."""
    def pairs() -> Any:
        for rec in res["records"]:
            if (v6.num(rec.get("close")) or 0.0) > 0:
                vals, _why = v6.raw_inputs(rec, proto, day)
                yield vals["Q1"], vals["Q2"], rec.get("issuer_number")
    return arms.issuers_read(pairs())


def run(io: arms.Weeks, source_for: Callable[[Dict[str, Any]], Any], reg: Dict[str, Any], proto: Dict[str, Any],
        now_fn: Callable[[], _dt.datetime], budget: Callable[[int, float, str], Tuple[bool, str]], limit: int = 0,
        sleep: Callable[[float], None] = time.sleep) -> int:
    now = now_fn()
    week = arms.open_week(reg, now, io.rehearsal)
    why = why_not(week, now)
    if why or week is None:
        _out(why)
        return 0
    f, _entry, opens = week
    deadline = opens - arms.BEFORE_OPEN
    tables = REHEARSAL if io.rehearsal else TABLES
    if not io.rehearsal and io.reading(f, deadline, proto):
        _out(f"{f}: a complete reading of this close is there already")
        return 0
    listed, snapshot_at = cap.production(io.session, io.project, io.dataset, io.location)
    most = limit if io.rehearsal else 0
    # every listed name may have to be asked: a listed price can be stale, and the captured close decides
    units = (min(len(listed), most) if most else len(listed)) * cap.COST_FUNDAMENTALS + (MOST_TRIES - 1) * cap.COST_FUNDAMENTALS
    ok, note = budget(units, asd.max_share(), now.strftime("%Y-%m-%d"))
    _out(f"{f}: {len(listed)} names listed; {note}")
    if not ok:
        _out("the provider's day cannot carry a reading now; nothing was read")
        return 1
    source = Metered(source_for(cap.SOURCE_SETTINGS), units)
    res = cap.capture(source, listed, proto=proto, mode="weekly", window=None, snapshot_at=snapshot_at,
                      now_fn=now_fn, sleep=sleep, limit=most)
    if res["complete"] and (res["price_date"] != f or res["finished_at"] >= deadline):
        res["complete"] = False
        res["reason"] = "the last completed session is not the week's close" if res["price_date"] != f else "the reading ended after 07:30 New York time on the entry day"
    elif res["complete"] and issuers_read(res, proto, f) < (least := 1 if most else arms.ISSUERS_LEAST):
        res["complete"] = False                                    # an outage, not a market without companies
        res["reason"] = f"fewer than {least} different issuers have both quality inputs"
    elif res["complete"] and most:
        res["reason"] = f"limited to {most} names"                 # as score v6 says it: whole for what was asked, and no record's reading
    run_id, commit = os.environ.get("GITHUB_RUN_ID") or "", os.environ.get("GITHUB_SHA") or ""
    capture_id = "sa-%s-%s" % (res["started_at"].strftime("%Y%m%dT%H%M%SZ"), uuid.uuid4().hex[:8])
    day = res["started_at"].strftime("%Y-%m-%d")
    manifest = cap.build_manifest(res, proto=proto, capture_id=capture_id, mode="weekly", window=None, snapshot_at=snapshot_at, commit=commit)
    names = [cap.name_row(n, res, capture_id, day) for n in listed]
    records = [n["record"] for n in names if n["record"] is not None]
    manifest["records_digest"] = v6.records_digest([{**json.loads(r), "capture_id": capture_id} for r in records])      # as score v6's scorer has it
    c = res["counts"]
    _out(f"price date {res.get('price_date')}; bars read {c.get('read')}, fundamentals read {c.get('candidates')}, failed {c.get('failed')}; "
         f"{units - source.left} of the {units} units reserved were used" + (f", {source.refused} names were not asked for want of units" if source.refused else ""))
    for table, spec in zip(tables, SPECS):
        asd.ensure_table(io.session, io.project, io.dataset, table, spec=spec)
    if res["complete"]:
        for x in res["raw"]:
            x.update(capture_id=capture_id, capture_date=day)
        load(io, tables[2], SPECS[2], res["raw"], run_id)
        load(io, tables[1], SPECS[1], names, run_id)
        back = [(str(r["symbol"]), str(r["record"])) for r in io.query(f"SELECT symbol, record FROM `{io.project}.{io.dataset}.{tables[1]}` WHERE capture_id = '{capture_id}' AND record IS NOT NULL")]
        if sorted(back) != sorted((n["symbol"], n["record"]) for n in names if n["record"] is not None):
            raise arms.Stop("the records were not read back whole; the reading is not recorded")
    row = {"capture_id": capture_id, "mode": "weekly", "window_no": None, "started_at": cap.jt.stamp(res["started_at"]), "finished_at": cap.jt.stamp(res["finished_at"]),
           "price_date": res.get("price_date"), "complete": bool(res["complete"]), "v5_valid": False, "v5_run_bound": None, "sealed": False, "qualified": False,
           "reason": res.get("reason"), "listed": c.get("listed"), "candidates": c.get("candidates"), "failed": c.get("failed"), "eligible": None, "scored": None,
           "pooled": None, "coverage_ok": None, "protocol_version": str(proto.get("version")), "protocol_sha256": proto["_sha256"],
           "script_version": __version__, "scorer_version": v6.__version__, "code_commit": commit or None,
           "manifest_sha256": v6.digest(manifest), "manifest": v6.canonical(manifest).decode("ascii"), "run_id": run_id or None}
    if load(io, tables[0], SPECS[0], [row], run_id) != 1:
        raise arms.Stop("the reading's row was not loaded")
    _out(("complete and stored" if res["complete"] else "NOT complete") + (f": {res['reason']}" if res["reason"] else ""))
    return 0 if res["complete"] else 1


def main(argv: Optional[Sequence[str]] = None, session: Any = None, source_for: Optional[Callable[[Dict[str, Any]], Any]] = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(_dt.timezone.utc)) -> int:
    ap = argparse.ArgumentParser(description="The weekly reading of the quality inputs for the selection arms.")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--record", action="store_true", help="read the open week's inputs and store them")
    mode.add_argument("--rehearse", action="store_true", help="read a few names into the rehearsal tables")
    ap.add_argument("--limit", type=int, default=REHEARSAL_NAMES, help="a rehearsal's number of names")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_SELECTION_ARMS", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_SELECTION_ARMS is off: nothing was read")
        return 0
    token = (os.environ.get("EODHD_API_KEY") or "").strip()
    if source_for is None and not token:
        _out("EODHD_API_KEY is missing")
        return 2
    try:
        import archive_market_series as ams
        reg, proto = arms.registry(), v6.load_protocol()
        io = arms.Weeks(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                        os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"), args.rehearse)
        read = source_for or (lambda settings: cap.V6Source(token, settings, now_fn=now_fn))
        allowed = lambda planned, share, today: asd.budget_check(token, planned, share, ams._default_opener, today=today)  # noqa: E731
        return run(io, read, reg, proto, now_fn, allowed if source_for is None else lambda *_a: (True, "no provider"), max(1, args.limit))
    except Exception as exc:  # noqa: BLE001 - the public log never carries a provider address, a key or a symbol
        _out("stopped: " + re.sub(r"[A-Z0-9^][A-Z0-9.\-]*\.US\b", "<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
