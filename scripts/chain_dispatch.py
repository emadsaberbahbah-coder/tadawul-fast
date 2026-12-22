#!/usr/bin/env python3
"""
scripts/chain_dispatch.py
================================================================================
TFB CHAIN DISPATCH -- start the next steps after a collector run that a
workflow (not a person, not a cron) started
================================================================================
v1.3.0 (2026-12-22) [SELECTION-ARMS-CHAIN]
  WHY: scripts/selection_arms.py records each week's lists before the entry open, and it needs the archive's last
       capture for them. An archive run that Collector Catch-up started raises no workflow_run event, so the week
       would wait for a clock slot, which GitHub delivers late or not at all. WHAT: bq_archive.yml's chain now
       also starts selection_arms_record.yml (it writes only when the owner's variable TFB_SELECTION_ARMS_WRITE
       says so, and never after an entry open). The other dispatches are unchanged.
v1.2.1 (2026-12-19) [V6-BIND-NOT-CHAINED]
  WHY: scripts/v6_bind_publication.py (B1 of the score v6 readiness work, diagnostic, off by default) follows the
       sync by workflow_run; K1 holds every such step in CHAIN or in NOT_CHAINED with a reason (ChatGPT, 19 Dec: a
       research catch-up covers a sync the watchdog started). WHAT: table only. Nothing this script dispatches
       changes.
v1.2.0 (2026-12-18) [SEL-Q4-CHAIN]
  WHY: ChatGPT's registration ruling on #1293 (18 Dec): a sync the watchdog starts raises no workflow_run event, so
       the trial sealer would not capture after it and that evening's formation would be MISSING; its 11:47 UTC
       backstop falls inside the morning sync. WHAT: daily_sync.yml's chain now also starts sel_q4_seal.yml, as a
       writing run (still gated by its own variables) with this run's id and attempt - an input value
       '{run_attempt}' is GITHUB_RUN_ATTEMPT - so the sealer waits for that exact run to complete before it
       captures. It leaves NOT_CHAINED. The other dispatches are unchanged.
v1.1.1 (2026-12-18) [SEL-Q4-NOT-CHAINED]
  WHY: scripts/sel_q4_seal.py (trial SEL-Q4-LR-01's formation sealer, off by default) follows the sync by
       workflow_run, and K1 holds every step that follows an upstream either in CHAIN or in NOT_CHAINED with a
       reason. WHAT: table only - sel_q4_seal.yml is left out on purpose: it is off until the trial is
       registered, and its own weekday slots run it; whether a sync the watchdog starts should start the sealer is
       decided with the trial's registration. Nothing this script dispatches changes.
v1.1.0 (2026-12-08) [SYNC-CHAIN]
  WHY: the gap 1.0.0 named: the sync watchdog (scripts/sync_watchdog.py) starts the full sync with the workflow
       token, so a sync it starts chains nothing either - no Daily Plan refresh, no surface or coverage audit, no
       outcome audit after it.
  WHAT: daily_sync.yml gets the same last job. A sync the workflow token started, whose sync job ran (success or
       failure - the final job vetoes pre-render, so a healthy sync can end red), starts the Daily Plan, the
       Decision Surface Freshness audit, the Full Refresh Coverage audit and the Sync Outcome Audit (with run_id =
       this run; the Daily Plan with post_sync=true, so it waits for the sync's render as a workflow_run does).
       Two steps that follow the sync are left out on purpose (NOT_CHAINED): the archive (its own cron
       and the catch-up start it) and Release After Sync (no dispatch trigger; the decision feed is released by
       release_decision_feed.yml's own slots, its gates unchanged). An input value '{run_id}' is replaced by this
       run's id.
v1.0.0 (2026-12-08) [BOT-CHAIN]

WHY (owner, 8 Dec 2026 09:51 Riyadh: "morning sessions review health check
  analysis deep review check errors in system"). The morning check found the
  day's Decision Ledger, Adaptive Book, Selection Audit and BigQuery Snapshots
  skipped, and Regime Shadow, Paper Book, Forecast Record, Call Outcomes and
  Selection Scenarios not started:
  - the archive's 23:05 UTC cron had not been delivered by 06:55 UTC. Collector
    Catch-up started a write run at 04:32 UTC (run 47987359946, success), but
    GitHub raises no workflow_run event for a run started with the workflow
    token (GITHUB_TOKEN), so nothing chained after it. The only after-archive
    runs of the day were the skipped ones that follow the sync (04:48 UTC);
  - the same on 3 and 4 Dec (the ledger waited for the cron run delivered at
    11:29 UTC), and every day for the Symbol Deep Data and Market Series runs
    the catch-up starts: the chained steps wait for the late cron run, or miss
    the day when GitHub drops it.
WHAT: called by the last job of an upstream workflow, and only when that run
  was started through workflow_dispatch by the workflow token
  (github.triggering_actor == github-actions[bot]), was a full write run, and
  succeeded. It dispatches, on main, each step that follows the upstream by
  workflow_run (CHAIN), with the inputs of a writing run. A dispatch made with
  the workflow token does start a run (GitHub's one exception), and that run's
  own chain job carries the chain one step further (Decision Ledger ->
  Adaptive Book). Runs started by a person or by a cron are untouched: GitHub
  chains them itself. Every chained step rewrites or freezes its own day, so a
  late cron run arriving afterwards only repeats the day, as it does now.
  One failed dispatch does not stop the others; the run ends red after all.
GATE: TFB_CHAIN_DISPATCH = off | observe (say what it would start) | on (the
  workflows default on). Rollback: the repository variable
  TFB_CHAIN_DISPATCH=off.
LOGS: workflow file names and HTTP codes only - no amount, quantity, account
  or holding.
Not a licensed financial adviser; the owner decides and executes every trade.
--------------------------------------------------------------------------------
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

__version__ = "1.3.0"
SCRIPT_VERSION = __version__

BOT = "github-actions[bot]"
WRITE: Dict[str, str] = {"write": "true"}      # a BigQuery writer's dispatch is a dry run unless write=true
NONE: Dict[str, str] = {}                      # dry_run defaults to false: an empty request writes

# upstream workflow file -> the steps that follow it by workflow_run, each with the inputs of a writing run.
# Mirrors the workflow_run triggers of those files (tests/test_chain_dispatch.py checks both directions).
CHAIN: Dict[str, Tuple[Tuple[str, Dict[str, str]], ...]] = {
    "bq_archive.yml": (
        ("decision_ledger.yml", NONE),
        ("selection_audit.yml", NONE),
        ("bq_snapshots.yml", WRITE),
        ("selection_arms_record.yml", NONE),                              # 1.3.0
    ),
    "bq_symbol_deep.yml": (
        ("bq_snapshots.yml", WRITE),
        ("call_outcomes.yml", NONE),
        ("challenger_books.yml", WRITE),
        ("forecast_record.yml", NONE),
        ("markets_board.yml", NONE),
        ("paper_book.yml", NONE),
        ("regime_shadow.yml", WRITE),
        ("selection_scenarios.yml", NONE),
    ),
    "bq_markets.yml": (
        ("bq_snapshots.yml", WRITE),
        ("call_outcomes.yml", NONE),
        ("forecast_record.yml", NONE),
        ("markets_board.yml", NONE),
        ("paper_book.yml", NONE),
        ("regime_shadow.yml", WRITE),
        ("selection_audit.yml", NONE),
    ),
    "decision_ledger.yml": (
        ("adaptive_book.yml", NONE),
    ),
    "daily_sync.yml": (                                                   # 1.1.0 [SYNC-CHAIN]
        ("daily_plan.yml", {"post_sync": "true"}),                      # waits for the render (Codex P2 on #1214)
        ("decision_surface_freshness.yml", NONE),
        ("full_refresh_coverage.yml", NONE),
        ("sync_outcome_audit.yml", {"run_id": "{run_id}"}),
        ("sel_q4_seal.yml", {"write": "true", "run_id": "{run_id}", "run_attempt": "{run_attempt}"}),   # 1.2.0
    ),
}

# 1.1.0: steps that follow an upstream by workflow_run and are left out of its chain on purpose, with the reason
NOT_CHAINED: Dict[str, Dict[str, str]] = {
    "daily_sync.yml": {
        "bq_archive.yml": "its own cron and Collector Catch-up start it",
        "release_after_sync.yml": "no dispatch trigger; release_decision_feed.yml's own slots release the feed",
        "v6_bind_publication.yml": "diagnostic research evidence (B1), off by default; its own catch-up slots bind "
                                   "a sync the watchdog started",
    },
}


def _out(msg: str) -> None:
    print(f"[chain_dispatch v{__version__}] {msg}", flush=True)


def mode() -> str:
    v = (os.getenv("TFB_CHAIN_DISPATCH") or "off").strip().lower()
    return v if v in ("off", "observe", "on") else "off"


def plan(upstream: str, run_id: str = "", run_attempt: str = "") -> List[Tuple[str, Dict[str, str]]]:
    """PURE: the (workflow file, inputs) dispatches that follow `upstream`; [] for a file not in CHAIN. 1.1.0: an
    input value '{run_id}' is this run's id; 1.2.0: '{run_attempt}' is this run's attempt."""
    fill = {"{run_id}": run_id, "{run_attempt}": run_attempt}
    return [(f, {k: fill.get(v, v) for k, v in inp.items()})
            for f, inp in CHAIN.get(os.path.basename(str(upstream or "").strip()), ())]


def started_by_bot(actor: str, event: str) -> bool:
    """PURE: the only runs this script acts for - a workflow_dispatch by the workflow token. GitHub raises
    workflow_run for every other production run itself."""
    return str(event or "").strip() == "workflow_dispatch" and str(actor or "").strip() == BOT


def _api(method: str, path: str, token: str, body: Optional[Dict[str, Any]] = None,
         opener=urllib.request.urlopen) -> Tuple[int, Any]:  # pragma: no cover - network
    base = (os.getenv("GITHUB_API_URL") or "https://api.github.com").rstrip("/")
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method, headers={
        "Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "tfb-chain-dispatch"})
    with opener(req, timeout=30) as resp:
        raw = resp.read().decode("utf-8") or "null"
        return int(resp.status), json.loads(raw)


def selftest() -> int:
    ok = True
    for up, steps in CHAIN.items():
        files = [f for f, _ in steps]
        if not steps or len(set(files)) != len(files) or up in files:
            ok = False
            _out(f"selftest: {up} has an empty, repeated or self-referencing chain")
        for f, inp in steps:
            if not f.endswith(".yml") or not all(isinstance(k, str) and isinstance(v, str) for k, v in inp.items()):
                ok = False
                _out(f"selftest: {up} -> {f} is not a workflow file with string inputs")
    if plan("unknown.yml") != [] or plan(".github/workflows/bq_archive.yml") != plan("bq_archive.yml"):
        ok = False
    if not started_by_bot(BOT, "workflow_dispatch") or started_by_bot(BOT, "schedule") or \
            started_by_bot("someone", "workflow_dispatch"):
        ok = False
    _out("selftest: " + ("PASS" if ok else "FAIL"))
    return 0 if ok else 1


def main(argv: Optional[Sequence[str]] = None, *, api=_api) -> int:
    ap = argparse.ArgumentParser(description="Start the steps that follow a collector run a workflow started.")
    ap.add_argument("--upstream", default="", help="the upstream workflow file, e.g. bq_archive.yml")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(list(argv) if argv is not None else None)
    if a.selftest:
        return selftest()
    m = mode()
    up = os.path.basename(a.upstream.strip())
    if m == "off":
        _out(f"off (TFB_CHAIN_DISPATCH) - nothing started after {up or 'the run'}")
        return 0
    steps = plan(up, (os.getenv("GITHUB_RUN_ID") or "").strip(), (os.getenv("GITHUB_RUN_ATTEMPT") or "").strip())
    if any(v == "" for _, inp in steps for v in inp.values()):
        _out("ERROR: %s needs this run's id and attempt (GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT) - nothing started" % up)
        return 1
    if not steps:
        _out(f"ERROR: {up or '(none)'} has no chain - nothing started")
        return 1
    actor = (os.getenv("GITHUB_TRIGGERING_ACTOR") or "").strip()
    event = (os.getenv("GITHUB_EVENT_NAME") or "").strip()
    if not started_by_bot(actor, event):
        _out(f"{up}: run started by {event or '?'} ({'a person or a cron' if actor != BOT else actor}) - "
             "GitHub chains it itself; nothing started")
        return 0
    names = ", ".join(f for f, _ in steps)
    if m == "observe":
        _out(f"observe: {up} would start {len(steps)} step(s): {names}")
        return 0
    repo = (os.getenv("GITHUB_REPOSITORY") or "").strip()
    token = (os.getenv("GITHUB_TOKEN") or "").strip()
    ref = (os.getenv("TFB_CHAIN_DISPATCH_REF") or "main").strip() or "main"
    if not repo or not token:
        _out("ERROR: GITHUB_REPOSITORY or GITHUB_TOKEN missing - nothing started")
        return 1
    failed: List[str] = []
    for f, inp in steps:
        body: Dict[str, Any] = {"ref": ref}
        if inp:
            body["inputs"] = dict(inp)
        try:
            code, _ = api("POST", f"/repos/{repo}/actions/workflows/{f}/dispatches", token, body)
        except Exception as e:  # noqa: BLE001
            failed.append(f)
            _out(f"ERROR: {f} not started ({type(e).__name__})")
            continue
        if 200 <= int(code) < 300:
            _out(f"started {f} on {ref} (HTTP {code})")
        else:
            failed.append(f)
            _out(f"ERROR: {f} not started (HTTP {code})")
    _out(f"{up}: {len(steps) - len(failed)} of {len(steps)} step(s) started" +
         (f"; not started: {', '.join(failed)}" if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
