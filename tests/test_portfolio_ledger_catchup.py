"""tests/test_portfolio_ledger_catchup.py - portfolio_ledger_catchup 1.0.0.

WHY (2026-12-11)
----------------
Run 48627356032 ended coverage_failed because the cost-basis ledger was edited
between the portfolio leg (minute 2 of the run) and the final audit (minute
62): one active holding was in the ledger and not on My_Portfolio. The step
tested here finds that state after the last page write and, when armed,
replays the portfolio leg once.

Pinned here:
  C1  the gate takes explicit words only; the rebuild switch is read exactly
      as run_dashboard_sync reads it; the replay bound is clamped
  C2  the comparison is the final audit's: on every scenario the state is
      out_of_step exactly when the real My_Portfolio audit rule fails on one
      of its three ledger lines, and the counts are the audit's counts
  C3  the 10 Dec case end to end with the REAL portfolio leg: a holding sold
      and a holding bought after the page was built; observe reports and
      launches nothing; enforce launches the leg once, the page is in step
      and the real audit rule passes on it
  C4  enforce does not replay without the rebuild switch or a backend; a row
      the ledger no longer lists is counted, not replayed for; a second row
      of an active holding (a shorter block written in place) is never called
      in step, before a replay or after one (Codex P2 on #1231)
  C5  a failed, timed-out or crashing replay is an outcome, never an error;
      an unreadable or empty ledger and an unreadable page launch nothing;
      a passing read fault is waited out by the audit's own read
  C6  nothing public names a holding: report, log lines, annotation, summary
  C7  the redactor, and the real child process run through it (exit code,
      output, time-out)
  C8  main() exits 0 on every path, writes the report and the step summary
  C9  the workflow step: where it sits, what it maps, that it cannot fail the
      job, and that the replay command is the sync's own portfolio leg

Every symbol, quantity, price and id is synthetic.
Run: pytest -q tests/test_portfolio_ledger_catchup.py
"""
from __future__ import annotations

import copy
import json
import os
import re
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import audit_full_refresh_coverage as cov  # noqa: E402
from scripts import portfolio_ledger_catchup as pfc  # noqa: E402
from scripts import run_dashboard_sync as sync  # noqa: E402
from tests.test_portfolio_active_targets import (  # noqa: E402
    HEADERS, HOLDINGS, NOW, SYMBOLS, cell, ledger, quote_row, run_portfolio,
)

SOLD = "SYNB.US"
BOUGHT = "SYNQ.US"
EXPECTED_ACTIVE_AFTER = [SOLD, BOUGHT]      # sorted: the block the leg writes when the two other holdings are sold
BOUGHT_COST, BOUGHT_QTY = 40.625, 4.375
BACKEND = "https://backend.example.invalid"
SHEET = "synthetic-spreadsheet-id"
WORKFLOW = _REPO / ".github" / "workflows" / "daily_sync.yml"
AUDIT_RULE = next(rule for rule in cov.rules() if rule.page == pfc.PAGE)
LEDGER_LINES = ("active ledger symbols missing: ", "missing/non-positive quantity: ",
                "missing/non-positive cost: ")


def ledger_after_trades(*, buy=True, sell=True, sold=(SOLD,)):
    """The harness ledger after its owner recorded a sale and a purchase."""
    grid = ledger()
    if sell:
        for row in grid[4:]:
            if str(row[0]).upper() in sold:
                row[3] = "Sold"
    if buy:
        grid.append([BOUGHT.lower(), "Synthetic holding", "usd", "Active", "2026-01-02", BOUGHT_COST, BOUGHT_QTY])
    return grid


def respond(payload, _writer):
    """The backend answers for the symbols the real leg asked for."""
    return [quote_row(symbol) for symbol in payload["symbols"]]


def real_leg(monkeypatch, grid, prior=None):
    """The production portfolio runner over a synthetic ledger and page."""
    result, writer, payloads = run_portfolio(monkeypatch, grid=grid, prior=prior, response_factory=respond)
    assert result.status == "success", result.error
    return copy.deepcopy(writer.published), payloads


class Workbook:
    """The two ranges the step reads, served as copies."""

    def __init__(self, ledger_grid, page_rows):
        self.grids = {pfc.LEDGER: ledger_grid, pfc.PAGE: [HEADERS] + copy.deepcopy(page_rows)}
        self.reads = []

    def reader(self, _sheet_id, a1):
        self.reads.append(a1)
        value = self.grids[a1.split("!")[0]]
        if isinstance(value, Exception):
            raise value
        return copy.deepcopy(value)

    def set_page(self, rows):
        self.grids[pfc.PAGE] = [HEADERS] + copy.deepcopy(rows)


def in_place(old_rows, new_rows):
    """What a --no-clear write leaves: the new block, then the old rows under it."""
    return copy.deepcopy(new_rows) + copy.deepcopy(old_rows[len(new_rows):])


def final_audit(book):
    """What the final audit says of the same two grids (the real rule and code)."""
    active, warnings = cov.ledger_symbols(book.grids[pfc.LEDGER])
    assert not warnings
    return cov.audit_grid(copy.deepcopy(book.grids[pfc.PAGE]), AUDIT_RULE, HEADERS, NOW, active)


def ledger_failures(result):
    return [line for line in result.failures if line.startswith(LEDGER_LINES)]


def private_strings(book):
    """Every string the public outputs must not carry."""
    symbols = {str(row[0]).upper() for row in book.grids[pfc.LEDGER][4:] if row and row[0]}
    page = book.grids[pfc.PAGE]
    if not isinstance(page, Exception):
        symbols |= {str(row[0]).upper() for row in page[1:] if row and row[0]}
    symbols |= {symbol.rsplit(".", 1)[0] for symbol in symbols}
    return symbols | {"8.125", "27.125", "10.875", str(BOUGHT_COST), str(BOUGHT_QTY)}


def assert_public(book, *texts):
    for text in texts:
        for secret in private_strings(book):
            assert secret not in text and secret.lower() not in text, (secret, text[:200])


def run(book, mode, *, launcher=None, env=None, backend=BACKEND, tmp_path=None):
    launches = []

    def counting(command, child_env, timeout_s, redact):
        launches.append((tuple(command), dict(child_env), timeout_s, redact))
        return launcher(command, child_env, timeout_s, redact) if launcher else (0, False)

    report = pfc.run_catchup(
        sheet_id=SHEET, backend=backend, mode=mode, reader=book.reader, launcher=counting,
        env={pfc.REBUILD_ENV: "1", **(env or {})}, now=NOW,
        replay_report=(tmp_path or Path(".")) / "synthetic-runner-report.json")
    return report, launches


@pytest.fixture(autouse=True)
def no_real_waits(monkeypatch):
    """The audit's read waits 30 to 65 seconds on a passing fault; a test names its own wait."""
    monkeypatch.setattr(cov, "_transient_wait", lambda _exc, _attempt: None)


@pytest.fixture()
def built(monkeypatch):
    """A page the real leg built from the ledger, before any later entry."""
    rows, payloads = real_leg(monkeypatch, ledger())
    assert payloads[0]["symbols"] == SYMBOLS and len(rows) == len(SYMBOLS)
    return rows


# --- C1 ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("value,expected", [
    ("off", "off"), ("observe", "observe"), ("enforce", "enforce"), (" Enforce ", "enforce"), ("OBSERVE", "observe"),
    ("", "off"), ("1", "off"), ("true", "off"), ("on", "off"), ("yes", "off"), ("enforced", "off"), ("observe,enforce", "off"),
])
def test_c1_the_gate_takes_explicit_words_only(value, expected):
    assert pfc.catchup_mode({pfc.MODE_ENV: value}) == expected
    assert pfc.catchup_mode({}) == "off"


@pytest.mark.parametrize("value", ["1", "true", "TRUE", " on ", "yes", "0", "", "off", "no", "false", "enforce", "2"])
def test_c1_the_rebuild_switch_is_read_as_the_sync_reads_it(monkeypatch, value):
    monkeypatch.setenv(pfc.REBUILD_ENV, value)
    assert pfc.rebuild_armed() is sync._portfolio_rebuild_enabled()
    assert pfc.rebuild_armed({pfc.REBUILD_ENV: value}) is sync._portfolio_rebuild_enabled()
    monkeypatch.delenv(pfc.REBUILD_ENV)
    assert pfc.rebuild_armed() is sync._portfolio_rebuild_enabled() is False


@pytest.mark.parametrize("value,expected", [
    ("", 600.0), ("600", 600.0), ("90", 90.0), ("5", 60.0), ("0", 600.0), ("-3", 600.0), ("99999", 1800.0),
    ("nan", 600.0), ("inf", 1800.0), ("ten", 600.0), (" 120.5 ", 120.5),
])
def test_c1_the_replay_bound_is_clamped(value, expected):
    assert pfc.replay_timeout_s({pfc.TIMEOUT_ENV: value}) == expected
    assert pfc.replay_timeout_s({}) == 600.0


# --- C2 ----------------------------------------------------------------------------------------

def scenarios(built):
    """name -> (ledger grid, page rows)."""
    def edited(header, value, symbol=SYMBOLS[0]):
        rows = copy.deepcopy(built)
        next(row for row in rows if cell(row, "Symbol") == symbol)[HEADERS.index(header)] = value
        return rows
    return {
        "in step": (ledger(), built),
        "bought and sold after the build": (ledger_after_trades(), built),
        "bought after the build": (ledger_after_trades(sell=False), built),
        "sold after the build": (ledger_after_trades(buy=False), built),
        "quantity blank on the page": (ledger(), edited("Position Qty", "")),
        "quantity zero on the page": (ledger(), edited("Position Qty", 0)),
        "cost blank on the page": (ledger(), edited("Avg Cost", "")),
        "cost negative on the page": (ledger(), edited("Avg Cost", -1)),
        "two rows short": (ledger(), built[:1]),
        "page has no row": (ledger(), []),
        "first holding sold, the block moved up": (ledger_after_trades(buy=False, sold=(SYMBOLS[0],)),
                                                   in_place(built, built[1:])),
    }


EXPECTED = {   # state, to cure, missing, no quantity, no cost, not in ledger, on the page twice
    "in step": ("in_step", 0, 0, 0, 0, 0, 0),
    "bought and sold after the build": ("out_of_step", 1, 1, 1, 1, 1, 0),   # run 48627356032
    "bought after the build": ("out_of_step", 1, 1, 1, 1, 0, 0),
    "sold after the build": ("in_step", 0, 0, 0, 0, 1, 0),
    "quantity blank on the page": ("out_of_step", 1, 0, 1, 0, 0, 0),
    "quantity zero on the page": ("out_of_step", 1, 0, 1, 0, 0, 0),
    "cost blank on the page": ("out_of_step", 1, 0, 0, 1, 0, 0),
    "cost negative on the page": ("out_of_step", 1, 0, 0, 1, 0, 0),
    "two rows short": ("out_of_step", 2, 2, 2, 2, 0, 0),
    "page has no row": ("out_of_step", 3, 3, 3, 3, 0, 0),
    "first holding sold, the block moved up": ("stale_rows", 0, 0, 0, 0, 0, 1),
}


@pytest.mark.parametrize("name", sorted(EXPECTED))
def test_c2_the_comparison_is_the_final_audits(built, name):
    book = Workbook(*scenarios(built)[name])
    report, launches = run(book, "observe")
    read = report["before"]
    assert (read["state"], read["holdings_to_cure"], read["missing_from_page"], read["no_quantity"],
            read["no_cost"], read["not_in_ledger"], read["on_page_twice"]) == EXPECTED[name]
    audit = final_audit(book)
    twice = [line for line in audit.failures if line.startswith("duplicate symbols: ")]
    assert (read["state"] == "out_of_step") is bool(ledger_failures(audit))
    assert (read["state"] == "stale_rows") is (bool(twice) and not ledger_failures(audit))
    assert (read["state"] == "in_step") is not (ledger_failures(audit) or twice)       # in step: neither line
    assert (read["missing_from_page"], read["no_quantity"], read["no_cost"], read["not_in_ledger"],
            read["on_page_twice"]) == (len(audit.missing_portfolio), len(audit.missing_qty), len(audit.missing_cost),
                                       len(audit.extra_portfolio), len(audit.duplicates))
    assert read["page_rows"] == audit.rows and not launches
    assert book.reads == [pfc.LEDGER + "!A1:EZ20050", pfc.PAGE + "!A1:EZ20050"]     # the audit's own two ranges


def test_c2_the_fingerprint_is_the_one_the_final_audit_prints(built):
    book = Workbook(ledger_after_trades(), built)
    report, _ = run(book, "observe")
    active, _warnings = cov.ledger_symbols(book.grids[pfc.LEDGER])
    printed = cov.public_payload(cov.Report("synthetic", "***", "synthetic", active).payload())["active_holdings"]
    assert printed == {"count": report["before"]["ledger_active"], "sha256": report["before"]["ledger_sha256"]}
    assert printed["count"] == 3 and len(printed["sha256"]) == 64


def test_c2_the_clock_and_the_coverage_floors_stay_with_the_final_audit(built):
    stale = [quote_row(symbol, stamp="2026-10-01T00:00:00Z") for symbol in SYMBOLS]
    injected, _ = sync._inject_portfolio_holdings(HEADERS, stale, sync._read_cost_basis(
        SimpleNamespace(read_values=lambda *_a, **_k: ledger()), "offline"))
    book = Workbook(ledger(), injected)
    report, launches = run(book, "enforce")
    assert report["outcome"] == "in_step" and not launches            # a stale page is not this step's business
    audit = final_audit(book)
    assert audit.failures and not ledger_failures(audit)              # and the final audit still fails on it
    assert (pfc.COMPARE_RULE.max_age_h, pfc.COMPARE_RULE.min_fresh, pfc.COMPARE_RULE.portfolio) == (None, 0, True)


# --- C3 ----------------------------------------------------------------------------------------

def test_c3_observe_reports_the_10_dec_case_and_launches_nothing(built):
    book = Workbook(ledger_after_trades(), built)
    before = copy.deepcopy(book.grids)
    report, launches = run(book, "observe")
    assert report["outcome"] == "would_replay" and report["replay"] is None and report["after"] is None
    assert not launches and book.grids == before
    assert pfc.MENU_ACTION in report["action"] and "next sync" in report["action"]
    audit = final_audit(book)                                          # the run as it ended on 10 Dec
    assert [line.split(":")[0] for line in ledger_failures(audit)] == [
        "active ledger symbols missing", "missing/non-positive quantity", "missing/non-positive cost"]
    assert audit.missing_portfolio == audit.missing_qty == audit.missing_cost == [BOUGHT]
    assert audit.extra_portfolio == [SOLD] and audit.rows == 3


def test_c3_enforce_replays_the_real_leg_once_and_the_audit_passes(built, monkeypatch, tmp_path):
    book = Workbook(ledger_after_trades(), built)
    assert final_audit(book).status == "FAIL"
    asked = []

    def launcher(command, child_env, timeout_s, redact):
        assert command == pfc.replay_command(BACKEND, SHEET, tmp_path / "synthetic-runner-report.json")
        assert command[-1] == "--no-clear" and command[command.index("--keys") + 1] == "MY_PORTFOLIO"
        assert child_env["TFB_SYNC_PAGE_ORDER"] == "My_Portfolio" and child_env[pfc.REBUILD_ENV] == "1"
        assert timeout_s == 600.0 and redact("attr(1): %s" % BOUGHT) == "attr(1): [holding]"
        rows, payloads = real_leg(monkeypatch, book.grids[pfc.LEDGER], prior=built)   # the production runner
        asked.extend(payloads[0]["symbols"])
        book.set_page(in_place(built, rows))
        return 0, False

    report, launches = run(book, "enforce", launcher=launcher, tmp_path=tmp_path)
    assert len(launches) == 1 and asked == sorted(set(SYMBOLS) - {SOLD} | {BOUGHT})
    assert report["outcome"] == "in_step_after_replay" and report["action"] == ""
    assert report["replay"] == {"exit_code": 0, "timed_out": False, "timeout_s": 600.0, "error": ""}
    assert report["before"]["state"] == "out_of_step" and report["after"]["state"] == "in_step"
    assert report["after"]["not_in_ledger"] == 0 and report["after"]["page_rows"] == 3
    assert report["after"]["ledger_sha256"] == report["before"]["ledger_sha256"]
    audit = final_audit(book)                                          # the same audit, after the replay
    assert audit.status == "PASS" and not audit.failures and not audit.warnings
    row = next(row for row in book.grids[pfc.PAGE][1:] if cell(row, "Symbol") == BOUGHT)
    assert (cell(row, "Position Qty"), cell(row, "Avg Cost")) == (BOUGHT_QTY, BOUGHT_COST)
    assert pfc.annotation(report).startswith("::notice::[PF-CATCHUP v1.0.0 enforce] My_Portfolio was replayed once")


def test_c3_a_page_in_step_is_left_alone_in_every_mode(built):
    for mode in ("observe", "enforce"):
        book = Workbook(ledger(), built)
        report, launches = run(book, mode)
        assert report["outcome"] == "in_step" and report["action"] == "" and not launches
        assert pfc.annotation(report) == "" and len(book.reads) == 2


def test_c3_off_reads_nothing(built):
    book = Workbook(RuntimeError("must not be read"), built)
    report, launches = run(book, "off")
    assert report["outcome"] == "off" and report["before"] is None and not launches and not book.reads
    assert pfc.public_lines(report) == ["[PF-CATCHUP v1.0.0 off] outcome: off"] and pfc.annotation(report) == ""


# --- C4 ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("env,backend,outcome", [
    ({pfc.REBUILD_ENV: "0"}, BACKEND, "replay_unavailable: TFB_PORTFOLIO_REBUILD is off"),
    ({pfc.REBUILD_ENV: ""}, BACKEND, "replay_unavailable: TFB_PORTFOLIO_REBUILD is off"),
    ({}, "", "replay_unavailable: backend URL missing"),
])
def test_c4_enforce_does_not_replay_what_it_cannot_cure(built, env, backend, outcome):
    book = Workbook(ledger_after_trades(), built)
    report, launches = run(book, "enforce", env=env, backend=backend)
    assert report["outcome"] == outcome and not launches and report["replay"] is None
    assert pfc.MENU_ACTION in report["action"] and pfc.annotation(report).startswith("::warning::")


def test_c4_a_row_the_ledger_no_longer_lists_is_counted_and_the_action_named(built):
    book = Workbook(ledger_after_trades(buy=False), built)
    report, launches = run(book, "enforce")
    assert report["outcome"] == "in_step" and not launches             # the audit warns here and does not fail
    assert report["action"].startswith("1 row(s) on My_Portfolio are not active in the ledger")
    assert pfc.MENU_ACTION in report["action"] and pfc.annotation(report) == ""
    assert final_audit(book).status == "WARN"


def test_c4_a_row_left_below_the_new_block_is_named_after_the_replay(built):
    book = Workbook(ledger_after_trades(sell=False), built)
    bought = quote_row(BOUGHT, qty=BOUGHT_QTY, cost=BOUGHT_COST)

    def launcher(*_args):                                              # one holding sold while the leg ran:
        book.grids[pfc.LEDGER] = ledger_after_trades()                 # a --no-clear write keeps its row
        book.set_page(built + [bought])
        return 0, False

    report, launches = run(book, "enforce", launcher=launcher)
    assert len(launches) == 1 and report["outcome"] == "in_step_after_replay"
    assert report["after"]["not_in_ledger"] == 1 and pfc.MENU_ACTION in report["action"]
    assert report["after"]["ledger_sha256"] != report["before"]["ledger_sha256"]


def test_c4_a_shorter_block_that_leaves_a_duplicate_is_not_called_in_step(built, monkeypatch):
    # Codex P2 on #1231: two holdings sold and one bought while the run was under way. The new block is one row
    # shorter, the in-place write leaves the old last row, and that row is a second row of an active holding.
    book = Workbook(ledger_after_trades(sold=tuple(SYMBOLS[:2])), built)
    assert EXPECTED_ACTIVE_AFTER == [SOLD, BOUGHT] and SOLD == SYMBOLS[2]

    def launcher(*_args):
        rows, payloads = real_leg(monkeypatch, book.grids[pfc.LEDGER], prior=built)   # the production runner
        assert payloads[0]["symbols"] == EXPECTED_ACTIVE_AFTER and len(rows) == 2
        book.set_page(in_place(built, rows))
        return 0, False

    report, launches = run(book, "enforce", launcher=launcher)
    assert len(launches) == 1 and report["before"]["state"] == "out_of_step"
    assert report["outcome"] == "replayed_stale_rows_remain" and report["after"]["state"] == "stale_rows"
    assert (report["after"]["holdings_to_cure"], report["after"]["on_page_twice"], report["after"]["page_rows"]) == (0, 1, 3)
    assert report["action"].startswith("1 holding(s) are on My_Portfolio more than once: the final audit fails")
    assert pfc.MENU_ACTION in report["action"]
    assert pfc.annotation(report).startswith("::warning::[PF-CATCHUP v1.0.0 enforce] replayed_stale_rows_remain.")
    audit = final_audit(book)                                          # and the final audit does fail, on that line
    assert audit.status == "FAIL" and audit.duplicates == [SOLD] and not ledger_failures(audit)


def test_c4_a_duplicate_already_on_the_page_is_named_and_not_replayed_for(built):
    book = Workbook(ledger_after_trades(buy=False, sold=(SYMBOLS[0],)), in_place(built, built[1:]))
    for mode in ("observe", "enforce"):
        report, launches = run(book, mode)
        assert report["outcome"] == "stale_rows" and not launches and report["replay"] is None
        assert report["action"].startswith("1 holding(s) are on My_Portfolio more than once")
        assert pfc.annotation(report).startswith("::warning::[PF-CATCHUP v1.0.0 %s] stale_rows." % mode)


# --- C5 ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("result,replay,note", [
    ((2, False), {"exit_code": 2, "timed_out": False, "error": ""}, "exit=2 timed_out=false"),
    ((-15, True), {"exit_code": -15, "timed_out": True, "error": ""}, "exit=-15 timed_out=true"),
    (OSError("synthetic launch fault"), {"exit_code": None, "timed_out": False, "error": "OSError"},
     "exit=None timed_out=false error=OSError"),
])
def test_c5_a_replay_that_does_not_cure_is_an_outcome_not_an_error(built, result, replay, note):
    book = Workbook(ledger_after_trades(), built)

    def launcher(*_args):
        if isinstance(result, Exception):
            raise result
        return result

    report, launches = run(book, "enforce", launcher=launcher)
    assert len(launches) == 1 and report["outcome"] == "still_out_of_step"
    assert {key: report["replay"][key] for key in replay} == replay
    assert report["after"]["state"] == "out_of_step" and pfc.MENU_ACTION in report["action"]
    assert any(note in line for line in pfc.public_lines(report))
    assert pfc.annotation(report).startswith("::warning::[PF-CATCHUP v1.0.0 enforce] still_out_of_step.")


def test_c5_a_read_that_fails_after_the_replay_is_named(built):
    book = Workbook(ledger_after_trades(), built)

    def launcher(*_args):
        book.grids[pfc.PAGE] = TimeoutError("synthetic read time-out")
        return 0, False

    report, launches = run(book, "enforce", launcher=launcher)
    assert len(launches) == 1 and report["outcome"] == "replayed_not_verified: TimeoutError"
    assert report["after"] is None and report["replay"]["exit_code"] == 0


@pytest.mark.parametrize("ledger_grid,page,outcome", [
    ([["no header here"], ["x", "y"]], None, "ledger_unreadable"),
    (RuntimeError("synthetic ledger fault"), None, "not_checked: RuntimeError"),
    ([["Symbol", "Status", "Shares"], ["SYNA.US", "Sold", 3], ["SYNB.US", "Active", 0]], None, "ledger_empty"),
    (None, [["a title and nothing else"]], "page_unreadable"),
    (None, TimeoutError("synthetic page fault"), "not_checked: TimeoutError"),
])
def test_c5_what_cannot_be_read_is_never_replayed(built, ledger_grid, page, outcome):
    book = Workbook(ledger_after_trades() if ledger_grid is None else ledger_grid, built)
    if page is not None:
        book.grids[pfc.PAGE] = page
    report, launches = run(book, "enforce")
    assert report["outcome"] == outcome and not launches and report["replay"] is None
    note = pfc.annotation(report)
    assert note == "" if outcome == "ledger_empty" else note.startswith("::warning::")


def test_c5_a_passing_read_fault_is_waited_out_by_the_audits_own_read(monkeypatch, built):
    book = Workbook(ledger_after_trades(), built)
    faults, waits = [TimeoutError("synthetic time-out"), TimeoutError("synthetic time-out")], []
    plain = book.reader

    def flaky(sheet_id, a1):
        if a1.startswith(pfc.PAGE) and faults:
            book.reads.append(a1)
            raise faults.pop()
        return plain(sheet_id, a1)

    async def no_sleep(seconds):
        waits.append(seconds)

    from scripts import sheets_quota
    monkeypatch.setattr(cov, "_transient_wait", sheets_quota.wait_for_read)      # the production rule
    monkeypatch.setattr(cov.asyncio, "sleep", no_sleep)
    report = pfc.run_catchup(sheet_id=SHEET, backend=BACKEND, mode="observe", reader=flaky, now=NOW)
    assert report["outcome"] == "would_replay" and waits == list(sheets_quota.READ_WAITS)
    assert book.reads == [pfc.LEDGER + "!A1:EZ20050"] + [pfc.PAGE + "!A1:EZ20050"] * 3
    faults.extend([TimeoutError("synthetic time-out")] * 3)                       # one more than the read allows
    assert pfc.run_catchup(sheet_id=SHEET, backend=BACKEND, mode="observe", reader=flaky, now=NOW)["outcome"] == (
        "not_checked: TimeoutError")


def test_c5_no_sheet_id_or_no_reader_is_reported(monkeypatch, built):
    book = Workbook(ledger(), built)
    assert pfc.run_catchup(sheet_id="", backend=BACKEND, mode="enforce", reader=book.reader)["outcome"] == (
        "not_checked: spreadsheet ID missing")
    monkeypatch.setattr(cov, "resolve_reader", lambda: None)
    assert pfc.run_catchup(sheet_id=SHEET, backend=BACKEND, mode="enforce")["outcome"] == (
        "not_checked: Sheets reader or schema registry unavailable")
    assert not book.reads


# --- C6 ----------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(EXPECTED))
@pytest.mark.parametrize("mode", ["observe", "enforce"])
def test_c6_nothing_public_names_a_holding(built, name, mode):
    book = Workbook(*scenarios(built)[name])
    report, _ = run(book, mode, launcher=lambda *_a: (2, False))
    text = json.dumps(report, ensure_ascii=False)
    assert_public(book, text, "\n".join(pfc.public_lines(report)), pfc.annotation(report))
    for read in (report["before"], report["after"]):
        if read:
            assert set(read) == {"state", "ledger_active", "ledger_sha256", "page_rows", "holdings_to_cure",
                                 "missing_from_page", "no_quantity", "no_cost", "not_in_ledger", "on_page_twice"}
            assert all(isinstance(read[key], (int, type(None))) for key in read if key not in ("state", "ledger_sha256"))


def test_c6_an_error_text_is_not_printed(built):
    book = Workbook(RuntimeError("cannot read %s for %s" % (pfc.LEDGER, SYMBOLS[0])), built)
    report, _ = run(book, "enforce")
    assert report["outcome"] == "not_checked: RuntimeError"
    assert SYMBOLS[0] not in json.dumps(report) + "".join(pfc.public_lines(report)) + pfc.annotation(report)


# --- C7 ----------------------------------------------------------------------------------------

def test_c7_the_redactor_hides_symbols_and_bare_codes_only():
    redact = pfc.make_redactor(["ZZAA.US", "7777.SR", "qq.us", "PLAIN", "", " "])
    assert redact("attr(2): ZZAA.US, 7777.SR") == "attr(2): [holding], [holding]"
    assert redact("symbol=zzaa.us ok; PLAIN and plain") == "symbol=[holding] ok; [holding] and [holding]"
    assert redact("took 7777.0ms for 7777 and QQ, not QQQ, TFB_QQ, QQ-1 or qq") == (
        "took 7777.0ms for [holding] and [holding], not QQQ, TFB_QQ, QQ-1 or qq")
    assert redact("rows=9 XZZAA.US status=success") == "rows=9 XZZAA.US status=success"
    assert pfc.make_redactor([])("nothing to hide ZZAA.US") == "nothing to hide ZZAA.US"


def test_c7_the_real_child_is_printed_through_the_redactor(capfd):
    code = "print('attr(1): SYNA.US'); print('rows=3 7010.SR SYNA'); import sys; sys.exit(3)"
    result = pfc.stream_replay([sys.executable, "-c", code], dict(os.environ), 60.0,
                               pfc.make_redactor(["SYNA.US", "7010.SR"]))
    out = capfd.readouterr().out
    assert result == (3, False)
    assert out.splitlines() == ["attr(1): [holding]", "rows=3 [holding] [holding]"]


def test_c7_a_child_that_hangs_is_stopped_at_the_bound(capfd):
    code = "import time; print('started', flush=True); time.sleep(120)"
    began = time.monotonic()
    exit_code, timed_out = pfc.stream_replay([sys.executable, "-c", code], dict(os.environ), 1.0, lambda line: line)
    assert timed_out is True and exit_code != 0 and time.monotonic() - began < 30
    assert capfd.readouterr().out.splitlines() == ["started"]


def test_c7_the_command_is_the_sync_script_with_the_portfolio_arguments(tmp_path):
    command = pfc.replay_command(BACKEND, SHEET, tmp_path / "r.json")
    assert command[0] == sys.executable and Path(command[1]) == _REPO / "scripts" / "run_dashboard_sync.py"
    assert list(command[2:]) == ["--backend", BACKEND, "--sheet-id", SHEET, "--keys", "MY_PORTFOLIO",
                                 "--start-cell", "A1", "--json-out", str(tmp_path / "r.json"), "--no-clear"]
    assert any(task.key == "MY_PORTFOLIO" and task.sheet_name == "My_Portfolio" for task in sync._default_tasks())


# --- C8 ----------------------------------------------------------------------------------------

def run_main(monkeypatch, tmp_path, capsys, book, mode, *, raises=None):
    summary, out = tmp_path / "summary.md", tmp_path / "report.json"
    monkeypatch.setenv(pfc.MODE_ENV, mode)
    monkeypatch.setenv(pfc.REBUILD_ENV, "1")
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setattr(cov, "resolve_reader", lambda: book.reader)
    monkeypatch.setattr(pfc, "stream_replay", lambda *_a: (2, False))
    if raises is not None:
        monkeypatch.setattr(pfc, "run_catchup", lambda **_k: (_ for _ in ()).throw(raises))
    code = pfc.main(["--backend", BACKEND, "--sheet-id", SHEET, "--json-out", str(out),
                     "--replay-report", str(tmp_path / "runner.json")])
    printed = capsys.readouterr().out
    return code, printed, json.loads(out.read_text(encoding="utf-8")), (summary.read_text(encoding="utf-8")
                                                                       if summary.exists() else "")


def test_c8_main_reports_and_exits_zero_in_observe(monkeypatch, tmp_path, capsys, built):
    book = Workbook(ledger_after_trades(), built)
    code, printed, report, summary = run_main(monkeypatch, tmp_path, capsys, book, "observe")
    assert code == 0 and report["outcome"] == "would_replay" and report["script_version"] == "1.0.0"
    lines = printed.splitlines()
    assert lines[0].startswith("[PF-CATCHUP v1.0.0 observe] before: state=out_of_step | ledger active=3 (sha256 ")
    assert lines[0].endswith("| page rows=3 | to cure=1 (missing from page=1, no quantity=1, no cost=1) "
                             "| on page, not active in ledger=1 | on page more than once=0")
    assert "(sha256 %s)" % report["before"]["ledger_sha256"][:12] in lines[0]      # the log shows the first 12
    assert report["before"]["ledger_sha256"] not in printed and len(report["before"]["ledger_sha256"]) == 64
    assert lines[1] == "[PF-CATCHUP v1.0.0 observe] outcome: would_replay"
    assert lines[-1].startswith("::warning::[PF-CATCHUP v1.0.0 observe] 1 holding(s) in the ledger are not complete")
    assert sum(line.startswith("::") for line in lines) == 1
    assert summary.startswith("### Portfolio ledger catch-up\n\n- [PF-CATCHUP v1.0.0 observe] before: ")
    assert_public(book, printed, summary, json.dumps(report))


@pytest.mark.parametrize("mode,outcome", [("enforce", "still_out_of_step"), ("off", "off"), ("typo", "off")])
def test_c8_main_exits_zero_whatever_the_outcome(monkeypatch, tmp_path, capsys, built, mode, outcome):
    book = Workbook(ledger_after_trades(), built)
    code, printed, report, _summary = run_main(monkeypatch, tmp_path, capsys, book, mode)
    assert code == 0 and report["outcome"] == outcome
    assert ("replay of the portfolio leg: exit=2" in printed) is (mode == "enforce")
    first = printed.splitlines()[0]                                   # said before the leg's own output begins
    assert (first == "[PF-CATCHUP v1.0.0 enforce] replaying the portfolio leg once (bound 600 s); "
            "its output follows, symbols hidden") is (mode == "enforce")


def test_c8_main_exits_zero_on_an_unexpected_error(monkeypatch, tmp_path, capsys, built):
    book = Workbook(ledger_after_trades(), built)
    code, printed, report, _summary = run_main(monkeypatch, tmp_path, capsys, book, "enforce",
                                               raises=ValueError("synthetic %s" % SYMBOLS[0]))
    assert code == 0 and report["outcome"] == "not_checked: ValueError"
    assert "::warning::[PF-CATCHUP v1.0.0 enforce] not_checked: ValueError." in printed
    assert SYMBOLS[0] not in printed


def test_c8_a_report_that_cannot_be_written_does_not_fail_the_step(monkeypatch, tmp_path, capsys, built):
    monkeypatch.setenv(pfc.MODE_ENV, "observe")
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(cov, "resolve_reader", lambda: Workbook(ledger(), built).reader)
    assert pfc.main(["--sheet-id", SHEET, "--json-out", str(tmp_path / "no-such-folder" / "report.json")]) == 0
    assert "report not written: FileNotFoundError" in capsys.readouterr().out


# --- C9 ----------------------------------------------------------------------------------------

STEP = "📒 Bring My_Portfolio in step with the ledger"
RECOVER = "🧯 Recover only pages that did not refresh"
SUPERSEDE = "Supersede released decision feed (P0-1)"
UPLOAD = "📤 Upload recovery plan and summary"


def workflow():
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def test_c9_the_step_is_the_last_page_step_of_the_recovery_job():
    job = workflow()["jobs"]["recover-missing-market-pages"]
    names = [step.get("name") for step in job["steps"]]
    assert names.count(STEP) == 1
    at = names.index(STEP)
    assert names[at - 1] == RECOVER and names[at + 1] == UPLOAD and names.index(SUPERSEDE) < at
    step = job["steps"][at]
    assert "if" not in step                               # only when the supersede and the recovery succeeded
    assert step["continue-on-error"] is True and step["timeout-minutes"] == 40
    assert step["env"] == {
        "TFB_PORTFOLIO_CATCHUP": "${{ vars.TFB_PORTFOLIO_CATCHUP || 'observe' }}",
        "TFB_PORTFOLIO_CATCHUP_TIMEOUT_S": "${{ vars.TFB_PORTFOLIO_CATCHUP_TIMEOUT_S || '600' }}",
    }
    assert step["run"].split() == [
        "set", "-euo", "pipefail", "python", "scripts/portfolio_ledger_catchup.py", "\\",
        "--backend", '"$TARGET_URL"', "\\", "--sheet-id", '"$TARGET_SHEET_ID"', "\\",
        "--json-out", "portfolio-ledger-catchup.json"]
    assert str(job["env"]["TFB_PORTFOLIO_REBUILD"]) == "1"   # what makes the replayed leg read the ledger
    assert {"TARGET_URL", "TARGET_SHEET_ID", "BACKEND_TOKEN"} <= set(job["env"])
    upload = job["steps"][names.index(UPLOAD)]
    assert "portfolio-ledger-catchup.json" in upload["with"]["path"].split() and upload["if"] == "always()"
    assert "portfolio-ledger-catchup-runner.json" not in WORKFLOW.read_text(encoding="utf-8")   # the leg's own report stays on the runner


def test_c9_no_other_job_or_workflow_runs_the_step():
    found = []
    for path in sorted(WORKFLOW.parent.glob("*.yml")):
        for name, job in (yaml.safe_load(path.read_text(encoding="utf-8")).get("jobs") or {}).items():
            for step in job.get("steps") or []:
                if "scripts/portfolio_ledger_catchup.py" in str(step.get("run", "")):
                    found.append((path.name, name))
    assert found == [("daily_sync.yml", "recover-missing-market-pages")]


def test_c9_the_replay_is_the_sync_jobs_own_portfolio_leg(tmp_path):
    sync_step = next(step for step in workflow()["jobs"]["sync-dashboard"]["steps"]
                     if "run_sync_group()" in str(step.get("run", "")))
    script = sync_step["run"]
    line = next(text for text in script.splitlines() if "local -a C=(python scripts/run_dashboard_sync.py" in text)
    assert 'run_sync_group "--no-clear" "$PORTFOLIO_KEYS"' in script and '[ -n "$EXTRA" ] && C+=("$EXTRA")' in script
    assert 'if [ "$k" = "MY_PORTFOLIO" ]; then' in script
    leg = re.findall(r"--[a-z-]+", line) + ["--no-clear"]
    command = pfc.replay_command(BACKEND, SHEET, tmp_path / "r.json")
    assert [token for token in command if token.startswith("--")] == leg
    assert "--start-cell A1" in line and command[command.index("--start-cell") + 1] == "A1"


def test_c9_version_and_header():
    text = (_REPO / "scripts" / "portfolio_ledger_catchup.py").read_text(encoding="utf-8")
    assert pfc.VERSION == "1.0.0" and "VERSION 1.0.0 (2026-12-11)" in text
    assert "# VERSION 1.0.19 (2026-12-11) -- THE PORTFOLIO PAGE CATCHES UP WITH THE LEDGER\n" in WORKFLOW.read_text(
        encoding="utf-8")
    ci = (WORKFLOW.parent / "ci.yml").read_text(encoding="utf-8")
    assert "            tests/test_portfolio_ledger_catchup.py \\\n" in ci        # the blocking lean lane runs this file
    assert ("VERSION 1.1.157 (2026-12-11) -- THE PORTFOLIO PAGE CATCHES UP WITH THE LEDGER" in ci
            or "(1.1.157, 2026-12-11: THE PORTFOLIO PAGE CATCHES UP WITH THE LEDGER)" in ci)
