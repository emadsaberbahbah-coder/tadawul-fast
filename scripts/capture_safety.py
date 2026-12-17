#!/usr/bin/env python3
"""scripts/capture_safety.py - the safeguards shared by the research captures.

VERSION 1.0.0 (2026-12-17)

WHY (joint review by ChatGPT and Claude, 17 Dec 2026)
The v6 collector (score_v6_capture 1.0.2) gained three safeguards after
ChatGPT reproduced its failures; the January test's collector
(january_test_seal) had the same three weaknesses. They live here once, so the
two collectors read BigQuery, check tables and validate the calendar the same
way, and NYSE's calendar is written in one place.

WHAT
- query_all(): waits for a BigQuery job, follows every page, and refuses a read
  shorter than the result's row count, an error, or a further page without a
  job (archive_symbol_deep's shared reader keeps the first page only).
- table_present(): True on 200, False on 404; any other answer stops the run,
  so an outage is never read as "no lock" or "no seal".
- NYSE's sessions, frozen here by value from NYSE's published holiday calendar
  (full-day closures July 2025 to December 2027; early closes are sessions):
  is_nyse_session(), last_completed_session(), nyse_sessions() and
  calendar_mismatch(): a listing's sessions must be exactly NYSE's over a span.

Pure helpers and two HTTP calls; nothing is written. Rollback: revert the
commit that introduced it together with its callers.
"""
from __future__ import annotations

import datetime as _dt
import zoneinfo
from typing import Any, Dict, List, Optional, Sequence

import archive_market_series as ams   # same folder: the BigQuery error text
import archive_symbol_deep as asd     # same folder: the BigQuery API root

__version__ = "1.0.0"

NY = zoneinfo.ZoneInfo("America/New_York")
UTC = _dt.timezone.utc

# NYSE full-day closures, by value from NYSE's published calendar (nyse.com/markets/hours-calendars, read 17 Dec 2026;
# NYSE Group's 2025-2027 calendar of 8 Nov 2024). Early closes (1:00 p.m.) are sessions.
NYSE_TABLE_FROM, NYSE_TABLE_TO = "2025-07-01", "2027-12-31"
NYSE_CLOSURES = frozenset({
    "2025-07-04", "2025-09-01", "2025-11-27", "2025-12-25",
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07",
    "2026-11-26", "2026-12-25",
    "2027-01-01", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06",
    "2027-11-25", "2027-12-24",
})


def ny_moment(day: str, hour: int, minute: int) -> _dt.datetime:
    d = _dt.date.fromisoformat(day)
    return _dt.datetime(d.year, d.month, d.day, hour, minute, tzinfo=NY).astimezone(UTC)


def is_nyse_session(day: str) -> bool:
    d = _dt.date.fromisoformat(day)
    return d.weekday() < 5 and day not in NYSE_CLOSURES


def last_completed_session(now: _dt.datetime) -> str:
    """The last NYSE session whose 16:00 New York close is not after `now`."""
    d = now.astimezone(NY).date()
    while True:
        day = d.isoformat()
        if is_nyse_session(day) and ny_moment(day, 16, 0) <= now:
            return day
        d -= _dt.timedelta(days=1)


def nyse_sessions(last: str, n: int) -> Optional[List[str]]:
    """The n NYSE sessions ending at `last`, from the frozen table; None when they leave the table."""
    if not (NYSE_TABLE_FROM <= last <= NYSE_TABLE_TO):
        return None
    out, d = [], _dt.date.fromisoformat(last)
    while len(out) < n:
        day = d.isoformat()
        if day < NYSE_TABLE_FROM:
            return None
        if is_nyse_session(day):
            out.append(day)
        d -= _dt.timedelta(days=1)
    return out[::-1]


def calendar_mismatch(symbol: str, sessions: Sequence[str], expected: Sequence[str]) -> Optional[str]:
    """A listing's sessions must be exactly NYSE's over the expected span."""
    got = [s for s in sessions if expected[0] <= s <= expected[-1]]
    if got == list(expected):
        return None
    missing = sorted(set(expected) - set(got))[:3]
    extra = sorted(set(got) - set(expected))[:3]
    return "the %s calendar does not match NYSE's sessions (missing %s; not NYSE sessions %s)" % (
        symbol, ", ".join(missing) or "none", ", ".join(extra) or "none")


def _bq_body(resp: Any, what: str) -> Dict[str, Any]:
    if getattr(resp, "status_code", None) != 200:
        raise RuntimeError(f"{what}: {ams._err(resp)}")
    body = resp.json() or {}
    if body.get("errors"):
        raise RuntimeError(f"{what}: " + str(body["errors"][0].get("message") or "failed")[:300])
    return body


def query_all(session: Any, project: str, location: str, sql: str, *, page_rows: int = 5000,
              max_waits: int = 30, label: str = "research-capture") -> List[Dict[str, Any]]:
    """Every row of a query: waits until the job is complete, follows every page, and refuses a read shorter than
    the result's row count (archive_symbol_deep.run_query keeps the first page only and does not wait)."""
    base = f"{asd.BQ_API}/projects/{project}/queries"
    body = _bq_body(session.post(base, timeout=120, json={"query": sql, "useLegacySql": False, "location": location,
                                                          "timeoutMs": 60000, "maxResults": page_rows,
                                                          "labels": {"tfb": label}}), "query")
    job = (body.get("jobReference") or {}).get("jobId")
    loc = (body.get("jobReference") or {}).get("location") or location

    def more(token: Optional[str] = None) -> Dict[str, Any]:
        if not job:
            raise RuntimeError("query: more results exist but the answer carries no job")
        params = {"location": loc, "timeoutMs": 60000, "maxResults": page_rows}
        if token:
            params["pageToken"] = token
        return _bq_body(session.get(f"{base}/{job}", params=params, timeout=120), "query results")

    waits = 0
    while not body.get("jobComplete"):
        waits += 1
        if waits > max_waits:
            raise RuntimeError(f"query: not complete after {max_waits} waits")
        body = more()
    names = [f["name"] for f in ((body.get("schema") or {}).get("fields") or [])]
    total = int(body.get("totalRows") or 0)
    rows = [{n: (c or {}).get("v") for n, c in zip(names, row.get("f") or [])} for row in body.get("rows") or []]
    token = body.get("pageToken")
    while token:
        body = more(token)
        rows.extend({n: (c or {}).get("v") for n, c in zip(names, row.get("f") or [])} for row in body.get("rows") or [])
        token = body.get("pageToken")
    if len(rows) != total:
        raise RuntimeError(f"query: read {len(rows)} of {total} rows")
    return rows


def table_present(session: Any, project: str, dataset: str, table: str) -> bool:
    """True on 200, False on 404; any other answer stops the run (an outage is never "no lock")."""
    resp = session.get(f"{asd.BQ_API}/projects/{project}/datasets/{dataset}/tables/{table}", timeout=60)
    code = getattr(resp, "status_code", None)
    if code == 200:
        return True
    if code == 404:
        return False
    raise RuntimeError(f"table check: {ams._err(resp)}")
