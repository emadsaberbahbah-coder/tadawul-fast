#!/usr/bin/env python3
"""
scripts/sync_watchdog.py
================================================================================
TFB SYNC WATCHDOG -- start a full sync only when none has started for too long
================================================================================
v1.0.0 (2026-11-10)

WHY: daily_sync's own cron ("17 4,12,20" UTC) is delivered 3-9 hours late by
  GitHub (7-10 Nov 2026: the 04:17 slot started 11:09, 11:21 and 12:59 UTC; the
  20:17 slot 23:40, 23:46 and 02:46 UTC; one 12:17 slot never started). Every
  sync takes the decision feed down at its first minute and restores it only
  after every page, the audit and the cockpit render (62-133 minutes measured),
  so a sync that starts at a random hour darkens the board at a random hour:
  - 9 Nov: the 04:17 UTC slot started 15:59 Riyadh and the board was dark
    through the US open (17:30 Riyadh);
  - 10 Nov: the 20:17 UTC slot started 05:46 Riyadh, the 06:22 Riyadh dispatch
    queued behind it, the first run verified at 07:59:47 and the queued run
    superseded it two seconds later.
  daily_sync 1.0.13 therefore drops its cron: the Apps Script dispatcher
  (24_Sync_Dispatch, on the minute) is the clock. This watchdog is the safety
  net for a dispatcher that stops (an expired token, a removed trigger).
WHAT: lists the newest production runs of daily_sync.yml (one filtered read
  per event: schedule and workflow_dispatch, so CI runs never crowd them out). When one is queued or running, or the newest one was
  created at most TFB_SYNC_WATCHDOG_MAX_GAP_H hours ago (default 10, clamped
  4..48; the dispatcher's slots are 8 hours apart), it does nothing. Otherwise
  it dispatches one full sync (run_mode=full_sync, include_portfolio=true),
  the same request the dispatcher sends.
GATE: TFB_SYNC_WATCHDOG = off | observe (say what it would do) | on. The
  workflow maps on. An unreadable run list never dispatches (exit 1, visible).
ROLLBACK: set the repository variable TFB_SYNC_WATCHDOG=off, or restore the
  cron in daily_sync.yml.

v1.1.0 (2026-12-08) [START-FAIL]
WHY: on 7 Dec the dispatcher's 22:22 Riyadh sync (run 47900255376) ended
  startup_failure: GitHub never started it (0 jobs), and a Daily Plan run sent
  one minute earlier stayed queued with no job. v1.0.0 read that run as "the
  newest sync started 0.x h ago" and skipped, so the evening sync was simply
  lost; and a sync stuck in "queued" would have read as active for days. The
  watchdog's own cron was also delivered only 2-3 times a day (7 Dec: 03:46
  and 16:11 UTC), so even a correct rule would have acted hours late.
WHAT:
  - a run that never started does not count as a sync: a startup_failure, or a
    run still "queued" more than TFB_SYNC_WATCHDOG_STUCK_MIN minutes (default
    60, clamped 30..720) while no sync is in progress. A failed sync
    (conclusion failure) still counts as a start, as before.
  - one prompt retry: when the newest production run never started and it was
    created at most TFB_SYNC_WATCHDOG_RETRY_H hours ago (default 3, clamped
    0..6; 0 = no prompt retry), dispatch one full sync. Later than that, the
    10-hour gap rule (measured from the newest sync that did start) decides.
  - no loop: when the two newest production runs both never started, nothing
    is dispatched and the run exits 1 (red, visible): GitHub or daily_sync.yml
    needs a look, and a third request would not help.
  - the workflow also runs after each Consistency Check (the dispatcher sends
    one every hour at :51), so the check no longer waits on GitHub's cron;
    the cron stays as the backstop when the dispatcher itself stops.
  - a stuck queued run is cancelled before its replacement is sent (review on
    PR #1207): read again first, and cancelled only while it is still queued.
    It could otherwise start later and run a second full sync. A cancel that
    fails sends nothing (exit 1).
GATE: unchanged (TFB_SYNC_WATCHDOG off | observe | on). TFB_SYNC_WATCHDOG_RETRY_H
  =0 turns the prompt retry off; the never-started rule has no separate flag
  (a run with no job is not a sync under any setting).
ROLLBACK: TFB_SYNC_WATCHDOG=off, or restore v1.0.0 of this file and its
  workflow.
--------------------------------------------------------------------------------
"""
from __future__ import annotations

import datetime as _dt
import json
import os
import sys
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.1.0"

WORKFLOW_FILE = "daily_sync.yml"
PRODUCTION_EVENTS = ("schedule", "workflow_dispatch")
ACTIVE_STATUSES = ("queued", "in_progress", "pending", "waiting", "requested")
DISPATCH_INPUTS = {"run_mode": "full_sync", "include_portfolio": "true"}
UTC = _dt.timezone.utc


def _out(msg: str) -> None:
    print(f"[sync_watchdog v{__version__}] {msg}", flush=True)


def mode() -> str:
    v = (os.getenv("TFB_SYNC_WATCHDOG") or "off").strip().lower()
    return v if v in ("off", "observe", "on") else "off"


def max_gap_h() -> float:
    try:
        v = float((os.getenv("TFB_SYNC_WATCHDOG_MAX_GAP_H") or "10").strip())
    except Exception:
        v = 10.0
    if v != v:
        v = 10.0
    return max(4.0, min(48.0, v))


def _knob(name: str, default: float, lo: float, hi: float) -> float:
    try:
        v = float((os.getenv(name) or str(default)).strip())
    except Exception:
        v = default
    if v != v:
        v = default
    return max(lo, min(hi, v))


def retry_h() -> float:
    """v1.1.0: hours after a never-started run in which one retry is sent (0 = off)."""
    return _knob("TFB_SYNC_WATCHDOG_RETRY_H", 3.0, 0.0, 6.0)


def stuck_min() -> float:
    """v1.1.0: minutes after which a run still queued (no sync in progress) never started."""
    return _knob("TFB_SYNC_WATCHDOG_STUCK_MIN", 60.0, 30.0, 720.0)


def _parse(ts: Any) -> Optional[_dt.datetime]:
    try:
        return _dt.datetime.strptime(str(ts), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    except Exception:
        return None


def never_started(run: Dict[str, Any], now: _dt.datetime, stuck: Optional[float],
                  running: bool) -> str:
    """PURE (v1.1.0): why this run never started, or "" when it did (or may still).
    startup_failure = GitHub created the run and never gave it a job. A run
    still queued past `stuck` minutes, while no sync is in progress, is stuck
    (7 Dec: a Daily Plan run queued with no job for hours). stuck=None keeps
    v1.0.0: a queued run is active."""
    if str(run.get("conclusion") or "").lower() == "startup_failure":
        return "startup_failure"
    if stuck is not None and not running and str(run.get("status") or "").lower() == "queued":
        t = _parse(run.get("created_at"))
        if t is not None:
            age_min = (now - t).total_seconds() / 60.0
            if age_min > stuck:
                return "queued %d min with no job" % int(age_min)
    return ""


def decide(runs: Sequence[Dict[str, Any]], now: _dt.datetime, gap_h: float,
           retry: float = 0.0, stuck: Optional[float] = None) -> Tuple[str, str]:
    """PURE: ("dispatch" | "skip" | "unknown" | "blocked", reason) from the newest
    runs of daily_sync.yml. Only production events count. A queued or running
    sync, or one started at most gap_h hours ago, means skip. No readable
    production run is "unknown": the caller never dispatches on it.
    v1.1.0: a run that never started (see never_started) is not a sync; the
    newest one gets one retry within `retry` hours; two in a row is "blocked"."""
    prod = [r for r in (runs or []) if r.get("event") in PRODUCTION_EVENTS]
    if not prod:
        return "unknown", "no production run of daily_sync.yml in the list"
    running = any(str(r.get("status") or "").lower() == "in_progress" for r in prod)
    why_not = {id(r): never_started(r, now, stuck, running) for r in prod}
    active = [r for r in prod
              if str(r.get("status") or "").lower() in ACTIVE_STATUSES and not why_not[id(r)]]
    if active:
        return "skip", "a sync is %s (run %s)" % (active[0].get("status"), active[0].get("id"))
    stamps = [(_parse(r.get("created_at")), r) for r in prod]
    stamps = [(t, r) for t, r in stamps if t is not None]
    if not stamps:
        return "unknown", "no readable created_at on the production runs"
    stamps.sort(key=lambda x: x[0], reverse=True)
    newest_t, newest = stamps[0]
    if (now - newest_t).total_seconds() < 0:
        return "unknown", "newest run %s is dated in the future" % newest.get("id")
    lead = []
    for t, r in stamps:
        if not why_not[id(r)]:
            break
        lead.append((t, r))
    if len(lead) >= 2:
        return "blocked", "the %d newest sync runs never started (run %s: %s; run %s: %s) - " \
            "no dispatch until one starts; check daily_sync.yml and GitHub" % (
                len(lead), lead[0][1].get("id"), why_not[id(lead[0][1])],
                lead[1][1].get("id"), why_not[id(lead[1][1])])
    note = ""
    if lead:
        fail_age_h = (now - lead[0][0]).total_seconds() / 3600.0
        if retry > 0 and fail_age_h <= retry:
            return "dispatch", "sync run %s never started (%s) %.1f h ago: one retry (window %.1f h)" % (
                newest.get("id"), why_not[id(newest)], fail_age_h, retry)
        note = "; run %s never started (%s)" % (newest.get("id"), why_not[id(newest)])
    started = [(t, r) for t, r in stamps if not why_not[id(r)]]
    if not started:
        return "unknown", "no sync in the list ever started%s" % note
    st_t, st = started[0]
    age_h = (now - st_t).total_seconds() / 3600.0
    if age_h <= gap_h:
        return "skip", "newest sync (run %s, %s) started %.1f h ago (limit %.1f h)%s" % (
            st.get("id"), st.get("event"), age_h, gap_h, note)
    return "dispatch", "no sync has started for %.1f h (limit %.1f h; newest run %s)%s" % (
        age_h, gap_h, st.get("id"), note)


def stale_queued(runs: Sequence[Dict[str, Any]], now: _dt.datetime,
                 stuck: Optional[float]) -> List[Any]:
    """PURE (v1.1.0): ids of the production runs that never started and are
    still queued - each must be cancelled before a replacement is sent, or it
    could start later and run a second full sync (review on PR #1207). A
    startup_failure is finished and needs nothing."""
    prod = [r for r in (runs or []) if r.get("event") in PRODUCTION_EVENTS]
    running = any(str(r.get("status") or "").lower() == "in_progress" for r in prod)
    return [r.get("id") for r in prod
            if str(r.get("status") or "").lower() == "queued"
            and never_started(r, now, stuck, running).startswith("queued")]


def _api(method: str, path: str, token: str, body: Optional[Dict[str, Any]] = None,
         opener=urllib.request.urlopen) -> Tuple[int, Any]:  # pragma: no cover - network
    base = (os.getenv("GITHUB_API_URL") or "https://api.github.com").rstrip("/")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method, headers={
        "Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "tfb-sync-watchdog"})
    with opener(req, timeout=30) as resp:
        raw = resp.read().decode("utf-8") or "null"
        return int(resp.status), json.loads(raw)


def main(argv: Optional[Sequence[str]] = None, *, api=_api, now: Optional[_dt.datetime] = None) -> int:
    m = mode()
    gap = max_gap_h()
    retry, stuck = retry_h(), stuck_min()
    if m == "off":
        _out("off (TFB_SYNC_WATCHDOG) - nothing read, nothing dispatched")
        return 0
    repo = (os.getenv("GITHUB_REPOSITORY") or "").strip()
    token = (os.getenv("GITHUB_TOKEN") or "").strip()
    ref = (os.getenv("TFB_SYNC_WATCHDOG_REF") or "main").strip() or "main"
    if not repo or not token:
        _out("ERROR: GITHUB_REPOSITORY or GITHUB_TOKEN missing - nothing dispatched")
        return 1
    # One filtered read per production event: daily_sync.yml also runs on every
    # push and pull request, so an unfiltered first page can hold CI runs only
    # (review on PR #950) and the watchdog would then never see a sync.
    runs: List[Dict[str, Any]] = []
    try:
        for ev in PRODUCTION_EVENTS:
            _code, payload = api(
                "GET", f"/repos/{repo}/actions/workflows/{WORKFLOW_FILE}/runs?event={ev}&per_page=10", token)
            runs.extend(list((payload or {}).get("workflow_runs") or []))
    except Exception as e:  # noqa: BLE001
        _out(f"ERROR: cannot list the sync runs ({type(e).__name__}) - nothing dispatched")
        return 1
    t_now = now or _dt.datetime.now(UTC)
    verdict, why = decide(runs, t_now, gap, retry, stuck)
    _out(f"mode {m} | retry {retry:g} h | stuck {stuck:g} min | {verdict}: {why}")
    if verdict in ("unknown", "blocked"):
        return 1
    if verdict != "dispatch":
        return 0
    stale = stale_queued(runs, t_now, stuck)
    if m == "observe":
        if stale:
            _out("observe: would cancel the stuck run(s) %s first" % ", ".join(str(x) for x in stale))
        _out("observe: would dispatch one full sync")
        return 0
    for rid in stale:
        # v1.1.0: read the run again; cancel only while it is still queued, so a
        # sync that has just started is never cancelled.
        try:
            _c, cur = api("GET", f"/repos/{repo}/actions/runs/{rid}", token)
            status = str((cur or {}).get("status") or "").lower()
            if status == "queued":
                api("POST", f"/repos/{repo}/actions/runs/{rid}/cancel", token, {})
                _out(f"cancelled stuck run {rid} (queued with no job)")
            elif status in ACTIVE_STATUSES:
                _out(f"run {rid} is {status} now - nothing dispatched")
                return 0
            else:
                _out(f"run {rid} is {status or 'gone'} now - not cancelled")
        except Exception as e:  # noqa: BLE001
            _out(f"ERROR: cannot cancel stuck run {rid} ({type(e).__name__}) - nothing dispatched")
            return 1
    try:
        code, _ = api("POST", f"/repos/{repo}/actions/workflows/{WORKFLOW_FILE}/dispatches", token,
                      {"ref": ref, "inputs": dict(DISPATCH_INPUTS)})
    except Exception as e:  # noqa: BLE001
        _out(f"ERROR: dispatch failed ({type(e).__name__})")
        return 1
    _out(f"dispatched one full sync on {ref} (HTTP {code})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
