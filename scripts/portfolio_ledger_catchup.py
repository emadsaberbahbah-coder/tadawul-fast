#!/usr/bin/env python3
"""Bring My_Portfolio back in step with the cost-basis ledger before the final audit.

VERSION 1.0.0 (2026-12-11) -- A LEDGER ENTRY MADE DURING A SYNC NO LONGER ENDS THE RUN RED

WHY (run 48627356032, the 22:22 Riyadh sync of 10 Dec 2026): the portfolio leg
rebuilt My_Portfolio from _Portfolio_CostBasis in the first two minutes of the
run ("sourced N active holding(s)"). The ledger is kept by hand, and entries
were recorded while the Global_Markets leg was still running. An hour later the
final coverage audit read the ledger again, found one active holding that the
page did not carry (three failure lines, all for that one holding) and the run
ended coverage_failed: the decision feed was not promoted and the digest read
NOT ACTIONABLE. Nothing was wrong with the page when it was built; the page and
the ledger were read an hour apart.

WHAT: one step at the end of the recovery job, after every page is written and
before the final audit job starts. It reads the ledger and My_Portfolio through
the coverage audit's own code (ledger_symbols, audit_grid), so "in step" is
exactly what the final audit tests:
  - an active ledger holding that the page does not carry,
  - an active holding with no positive quantity on the page,
  - an active holding with no positive cost on the page.
When one of these is found:
  observe - one line "would replay" and the report; nothing is written.
  enforce - ONE replay of the sync's own portfolio leg, the command the
            core-pages leg runs first in every sync,
              run_dashboard_sync.py --keys MY_PORTFOLIO --start-cell A1 --no-clear
            then one more read; the report says whether the page is in step.
ROWS THE REPLAY CANNOT REMOVE: the leg writes in place (--no-clear) and does not
clear below its block, so a rebuild with fewer holdings leaves the old last
rows. Such a row is counted, never called in step:
  - a holding the ledger no longer lists as active: the audit warns on it;
  - a second row of an active holding (the block moved up over it): the audit
    FAILS on a duplicate symbol. The state is then stale_rows before a replay
    and replayed_stale_rows_remain after one, never in_step.
The report names the one action that removes them: the workbook menu Portfolio
Ledger > Sync Portfolio from Ledger.

NEVER THE CAUSE OF A RED RUN: every outcome exits 0 - an unreadable ledger, a
failed or timed-out replay, an unexpected error. The final audit stays the only
judge of the run.

PUBLIC REPOSITORY: no holding symbol, quantity or cost is printed or written.
The log and the JSON report carry counts and the audit's own fingerprint of the
active ledger (count + sha256, the value the final audit already prints), so
the two reads of one run can be compared. The replay's output is the portfolio
leg's own log with every symbol of the ledger and of the page replaced by
"[holding]" before it is printed (the leg's read-back line can name one).

GATE: TFB_PORTFOLIO_CATCHUP = off | observe | enforce (explicit words; any
other value reads as off). The replay needs TFB_PORTFOLIO_REBUILD on in the
same job: it is what makes the leg read the ledger. Without it enforce reports
and does not replay. TFB_PORTFOLIO_CATCHUP_TIMEOUT_S bounds the replay (default
600 seconds, clamped 60..1800).
Rollback: TFB_PORTFOLIO_CATCHUP=off, or remove the step.

WHAT IT DOES NOT CLOSE: the final audit job waits for the cockpit render before
it reads (about 8 minutes on 10 Dec, 35 at most). A ledger entry made in that
wait is still seen by the audit and not by the page. The window shrinks from
the whole run to that wait; the two fingerprints tell which case a red run is.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
for _path in (REPO_ROOT, REPO_ROOT / "scripts"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from scripts import audit_full_refresh_coverage as cov  # noqa: E402

VERSION = "1.0.0"
LEDGER = "_Portfolio_CostBasis"
PAGE = "My_Portfolio"
TASK_KEY = "MY_PORTFOLIO"
MODES = ("off", "observe", "enforce")
MODE_ENV = "TFB_PORTFOLIO_CATCHUP"
REBUILD_ENV = "TFB_PORTFOLIO_REBUILD"
TIMEOUT_ENV = "TFB_PORTFOLIO_CATCHUP_TIMEOUT_S"
TIMEOUT_DEFAULT_S, TIMEOUT_MIN_S, TIMEOUT_MAX_S = 600.0, 60.0, 1800.0
KILL_GRACE_S = 10.0
MENU_ACTION = "workbook menu Portfolio Ledger > Sync Portfolio from Ledger"

# The ledger comparison alone. The clock, the row floor of the day and the name
# and price coverage of My_Portfolio stay with the final audit.
COMPARE_RULE = cov.Rule(PAGE, 1, None, 0, 0, 0, True, True)

Redactor = Callable[[str], str]
Launcher = Callable[[Sequence[str], Mapping[str, str], float, Redactor], "tuple[Optional[int], bool]"]
REDACTED = "[holding]"


def make_redactor(symbols: "Sequence[str]") -> Redactor:
    """A line filter that replaces every given symbol (any letter case), and its
    code before the exchange suffix when that code stands alone in capitals, by
    REDACTED."""
    full = sorted({str(x).strip().upper() for x in symbols if str(x).strip()}, key=len, reverse=True)
    stems = sorted({x.rsplit(".", 1)[0] for x in full if "." in x} - set(full) - {""}, key=len, reverse=True)
    patterns = [re.compile(r"(?<![A-Za-z0-9])" + re.escape(x) + r"(?![A-Za-z0-9])", re.I) for x in full]
    # A bare code is a holding too. It is matched in capitals and as a whole word
    # only, so a setting's name, an ordinary word or a number inside a decimal
    # (a duration, a ratio) is left as it is.
    patterns += [re.compile(r"(?<![A-Za-z0-9._-])" + re.escape(x) + r"(?![A-Za-z0-9_-]|\.[0-9])") for x in stems]

    def redact(line: str) -> str:
        for pattern in patterns:
            line = pattern.sub(REDACTED, line)
        return line
    return redact


def catchup_mode(env: Optional[Mapping[str, str]] = None) -> str:
    """off | observe | enforce. Explicit words only: '1', 'true' or a typo read as off."""
    value = str((os.environ if env is None else env).get(MODE_ENV) or "").strip().lower()
    return value if value in MODES else "off"


def rebuild_armed(env: Optional[Mapping[str, str]] = None) -> bool:
    """The words run_dashboard_sync._portfolio_rebuild_enabled accepts (pinned by a test)."""
    value = str((os.environ if env is None else env).get(REBUILD_ENV) or "0").strip().lower()
    return value in {"1", "true", "on", "yes"}


def replay_timeout_s(env: Optional[Mapping[str, str]] = None) -> float:
    raw = str((os.environ if env is None else env).get(TIMEOUT_ENV) or "").strip()
    try:
        value = float(raw) if raw else TIMEOUT_DEFAULT_S
    except ValueError:
        value = TIMEOUT_DEFAULT_S
    if value != value or value <= 0:      # NaN or a non-positive bound
        value = TIMEOUT_DEFAULT_S
    return max(TIMEOUT_MIN_S, min(TIMEOUT_MAX_S, value))


def replay_command(backend: str, sheet_id: str, report: Path) -> "tuple[str, ...]":
    """The portfolio leg of daily_sync.yml (run_sync_group "--no-clear" "MY_PORTFOLIO")."""
    return (sys.executable, str(REPO_ROOT / "scripts" / "run_dashboard_sync.py"),
            "--backend", backend, "--sheet-id", sheet_id, "--keys", TASK_KEY,
            "--start-cell", "A1", "--json-out", str(report), "--no-clear")


def stream_replay(command: Sequence[str], env: Mapping[str, str], timeout_s: float,
                  redact: Redactor) -> "tuple[Optional[int], bool]":
    """Run the leg, printing its output through `redact`. Returns (exit code, timed out)."""
    process = subprocess.Popen(list(command), cwd=REPO_ROOT, env=dict(env), stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True, bufsize=1)
    timed_out = threading.Event()

    def stop() -> None:
        timed_out.set()
        process.terminate()
        try:
            process.wait(KILL_GRACE_S)
        except subprocess.TimeoutExpired:
            process.kill()

    timer = threading.Timer(timeout_s, stop)
    timer.daemon = True
    timer.start()
    try:
        assert process.stdout is not None
        for line in process.stdout:
            print(redact(line), end="")
        code = process.wait()
    finally:
        timer.cancel()
    return code, timed_out.is_set()


async def compare(reader: Any, sheet_id: str, registry: Any, *, now: Optional[datetime] = None,
                  limit: int = cov.DEFAULT_MAX_ROWS) -> "tuple[dict, frozenset]":
    """One read of the ledger and of the page, judged by the audit's own code.

    Returns (read, symbols). `read` carries counts only and is the public form. state:
    in_step | out_of_step | stale_rows | ledger_unreadable | ledger_empty | page_unreadable.
    out_of_step = a replay can cure it; stale_rows = nothing to cure, but a symbol is on
    the page more than once (the audit fails on it and a replay cannot remove a row).
    `symbols` (the ledger's active symbols and the page's) is for the redactor alone
    and is never printed, returned to a caller outside this module or written."""
    now = now or datetime.now(timezone.utc)
    active, ledger_warnings = cov.ledger_symbols(await cov.read(reader, sheet_id, LEDGER, limit))
    fingerprint = cov.public_payload({"active_holdings": active})["active_holdings"]
    out = {"state": "", "ledger_active": fingerprint["count"], "ledger_sha256": fingerprint["sha256"],
           "page_rows": None, "holdings_to_cure": 0, "missing_from_page": 0, "no_quantity": 0,
           "no_cost": 0, "not_in_ledger": 0, "on_page_twice": 0}
    if ledger_warnings:
        return out | {"state": "ledger_unreadable"}, frozenset(active)
    if not active:
        return out | {"state": "ledger_empty"}, frozenset()
    grid = await cov.read(reader, sheet_id, PAGE, limit)
    result = cov.audit_grid(grid, COMPARE_RULE, list(registry.get_sheet_headers(PAGE)), now, active)
    if not result.header_row:
        return out | {"state": "page_unreadable"}, frozenset(active)
    cure = set(result.missing_portfolio) | set(result.missing_qty) | set(result.missing_cost)
    state = "out_of_step" if cure else ("stale_rows" if result.duplicates else "in_step")
    return (out | {"state": state, "page_rows": result.rows,
                   "holdings_to_cure": len(cure), "missing_from_page": len(result.missing_portfolio),
                   "no_quantity": len(result.missing_qty), "no_cost": len(result.missing_cost),
                   "not_in_ledger": len(result.extra_portfolio), "on_page_twice": len(result.duplicates)},
            frozenset(active) | frozenset(result.extra_portfolio))


def describe(read: dict) -> str:
    """One public line for one read: counts and the fingerprint's first 12 characters."""
    rows = "n/a" if read["page_rows"] is None else read["page_rows"]
    return ("state=%s | ledger active=%s (sha256 %s) | page rows=%s | to cure=%s "
            "(missing from page=%s, no quantity=%s, no cost=%s) | on page, not active in ledger=%s "
            "| on page more than once=%s"
            % (read["state"], read["ledger_active"], read["ledger_sha256"][:12], rows,
               read["holdings_to_cure"], read["missing_from_page"], read["no_quantity"],
               read["no_cost"], read["not_in_ledger"], read["on_page_twice"]))


def stale_action(read: dict) -> str:
    """The sentence for rows a replay cannot remove, or '' when the page has none."""
    if read["on_page_twice"]:
        return ("%s holding(s) are on %s more than once: the final audit fails on a duplicate symbol and a replay "
                "cannot remove a row. To remove the old rows: %s." % (read["on_page_twice"], PAGE, MENU_ACTION))
    if read["not_in_ledger"]:
        return ("%s row(s) on %s are not active in the ledger (a warning in the final audit). To remove them: %s."
                % (read["not_in_ledger"], PAGE, MENU_ACTION))
    return ""


def run_catchup(*, sheet_id: str, backend: str, mode: str, reader: Any = None, registry: Any = None,
                launcher: Optional[Launcher] = None, env: Optional[Mapping[str, str]] = None,
                now: Optional[datetime] = None, replay_report: Optional[Path] = None) -> dict:
    """Compare, replay once when armed and needed, compare again. Never raises on a
    workbook or replay fault: the outcome names it."""
    env = dict(os.environ if env is None else env)
    report: dict = {"script_version": VERSION, "mode": mode,
                    "generated_at_utc": (now or datetime.now(timezone.utc)).isoformat(),
                    "before": None, "replay": None, "after": None, "outcome": "", "action": ""}
    if mode == "off":
        report["outcome"] = "off"
        return report
    if not sheet_id:
        report["outcome"] = "not_checked: spreadsheet ID missing"
        return report
    try:
        reader = reader or cov.resolve_reader()
        registry = registry or cov.resolve_registry()
        if reader is None or registry is None:
            report["outcome"] = "not_checked: Sheets reader or schema registry unavailable"
            return report
        before, symbols = asyncio.run(compare(reader, sheet_id, registry, now=now))
    except Exception as exc:  # noqa: BLE001 - a read fault is reported, never raised
        report["outcome"] = "not_checked: %s" % type(exc).__name__
        return report
    report["before"] = before
    if before["state"] != "out_of_step":
        report["outcome"] = before["state"]
        if before["state"] in ("in_step", "stale_rows"):
            report["action"] = stale_action(before)
        return report
    wait = "The next sync rebuilds %s from the ledger; to bring it in step now: %s." % (PAGE, MENU_ACTION)
    if mode == "observe":
        report["outcome"] = "would_replay"
        report["action"] = wait
        return report
    if not rebuild_armed(env) or not backend:
        report["outcome"] = ("replay_unavailable: %s is off" % REBUILD_ENV if backend
                             else "replay_unavailable: backend URL missing")
        report["action"] = wait
        return report
    replay_report = replay_report or Path("portfolio-ledger-catchup-runner.json")
    child_env = dict(env)
    child_env["TFB_SYNC_PAGE_ORDER"] = PAGE
    timeout_s = replay_timeout_s(env)
    replay: dict = {"exit_code": None, "timed_out": False, "timeout_s": timeout_s, "error": ""}
    report["replay"] = replay
    print("[PF-CATCHUP v%s %s] replaying the portfolio leg once (bound %.0f s); its output follows, symbols hidden"
          % (VERSION, mode, timeout_s), flush=True)
    try:
        code, timed_out = (launcher or stream_replay)(replay_command(backend, sheet_id, replay_report),
                                                      child_env, timeout_s, make_redactor(sorted(symbols)))
        replay.update(exit_code=code, timed_out=bool(timed_out))
    except Exception as exc:  # noqa: BLE001
        replay["error"] = type(exc).__name__
    try:
        after, _symbols = asyncio.run(compare(reader, sheet_id, registry, now=now))
    except Exception as exc:  # noqa: BLE001
        report["outcome"] = "replayed_not_verified: %s" % type(exc).__name__
        report["action"] = wait
        return report
    report["after"] = after
    if after["state"] == "in_step":
        report["outcome"] = "in_step_after_replay"
        report["action"] = stale_action(after)
    elif after["state"] == "stale_rows":       # cured, and the shorter block left an old row of an active holding
        report["outcome"] = "replayed_stale_rows_remain"
        report["action"] = stale_action(after)
    else:
        report["outcome"] = "still_out_of_step"
        report["action"] = wait
    return report


def public_lines(report: dict) -> "list[str]":
    """What the log and the step summary show: counts, never a holding."""
    tag = "[PF-CATCHUP v%s %s]" % (VERSION, report["mode"])
    lines = []
    if report["before"]:
        lines.append("%s before: %s" % (tag, describe(report["before"])))
    if report["replay"]:
        replay = report["replay"]
        lines.append("%s replay of the portfolio leg: exit=%s timed_out=%s%s"
                     % (tag, replay["exit_code"], str(replay["timed_out"]).lower(),
                        " error=%s" % replay["error"] if replay["error"] else ""))
    if report["after"]:
        lines.append("%s after: %s" % (tag, describe(report["after"])))
    lines.append("%s outcome: %s" % (tag, report["outcome"]))
    if report["action"]:
        lines.append("%s %s" % (tag, report["action"]))
    return lines


def annotation(report: dict) -> str:
    """One GitHub annotation, or '' when the page is in step and nothing was done."""
    outcome = report["outcome"]
    tag = "[PF-CATCHUP v%s %s]" % (VERSION, report["mode"])
    if outcome == "in_step_after_replay":
        return "::notice::%s %s was replayed once and is in step with the ledger." % (tag, PAGE)
    if outcome in ("off", "in_step", "ledger_empty"):
        return ""
    if outcome == "would_replay":
        return ("::warning::%s %s holding(s) in the ledger are not complete on %s; enforce would replay "
                "the portfolio leg once. The final audit fails on this page while that holds. %s"
                % (tag, report["before"]["holdings_to_cure"], PAGE, report["action"]))
    return "::warning::%s %s. The final audit decides. %s" % (tag, outcome, report["action"])


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backend", default=os.getenv("TARGET_URL", ""))
    parser.add_argument("--sheet-id", default=os.getenv("TARGET_SHEET_ID") or os.getenv("DEFAULT_SPREADSHEET_ID", ""))
    parser.add_argument("--json-out", default="")
    parser.add_argument("--replay-report", default="portfolio-ledger-catchup-runner.json")
    args = parser.parse_args(argv)
    try:
        report = run_catchup(sheet_id=args.sheet_id, backend=args.backend, mode=catchup_mode(),
                             replay_report=Path(args.replay_report))
    except Exception as exc:  # noqa: BLE001 - this step must never fail the job
        report = {"script_version": VERSION, "mode": catchup_mode(), "before": None, "replay": None,
                  "after": None, "outcome": "not_checked: %s" % type(exc).__name__, "action": ""}
    lines = public_lines(report)
    for line in lines:
        print(line)
    note = annotation(report)
    if note:
        print(note)
    if args.json_out:
        try:
            Path(args.json_out).write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        except OSError as exc:
            print("::warning::[PF-CATCHUP v%s] report not written: %s" % (VERSION, type(exc).__name__))
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        try:
            with open(summary, "a", encoding="utf-8") as handle:
                handle.write("### Portfolio ledger catch-up\n\n" + "\n".join("- " + line for line in lines) + "\n\n")
        except OSError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
