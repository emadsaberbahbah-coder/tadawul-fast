#!/usr/bin/env python3
"""tests/test_sync_readiness_committed.py - run_dashboard_sync v6.75.0 READINESS-RESULT.

WHY (2026-12-09)
----------------
The readiness write is fail-open. On 8-9 Dec three syncs ended with their keys
not written, and the run's own report was the same as a healthy run's: the one
sign was an annotation in the log. v6.75.0 makes the writer say what happened
and puts it into the report's summary and one log line. Observability only.

Pinned here:
  R1  a clean write returns True; so does a write that heals on a retry
  R2  a key block that is never read returns False, and so does a write that
      never lands; nothing new is annotated
  R3  the layout self-check refusal returns False
  R4  a page key or the diagnostic with no free slot returns False, and the
      unit names the key it could not place; the other keys are still written;
      a key missed on a failed attempt and placed on the next is committed
  R5  the writer that did not run returns None: gate off, no writer, no service
  R6  the final feed is not a readiness key: a preserved veto is still True
  R7  what is read and written is what v6.74.0 read and wrote (same calls)
  R8  the summary carries the field only when the writer ran; the log line
  R9  the real main flow reports and logs what the writer returned, leaves the
      v6.74.0 report when the writer did not run, and cannot be sunk by it
  R10 version pins and the header

Every sheet, run id and value is synthetic.
Run: pytest -q tests/test_sync_readiness_committed.py
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import run_dashboard_sync as sync  # noqa: E402
from tests.test_sync_insights_publication import (  # noqa: E402
    CURRENT_HEADERS, CURRENT_KEYS, CURRENT_ROW, HEADERS, VALID_ROW,
)
from tests.test_sync_verdict_retry import (  # noqa: E402
    BLOCK, NOW, OLD, RUN, STAMP, Clock, FakeSheets, _grid, _timeout,
)

READY = "UPSTREAM_READY | run=%s | %s | ML:OK GM:OK CFX:OK MF:OK | final_acceptance=not_issued" % (RUN, STAMP)
PAGE_VALUE = "OK | cov=100.0 | run=%s | %s" % (RUN, STAMP)


@pytest.fixture(autouse=True)
def _defaults(monkeypatch):
    monkeypatch.delenv("TFB_SYNC_VERDICT_RETRIES", raising=False)
    monkeypatch.delenv("TFB_SYNC_VERDICT_DEADLINE_S", raising=False)


def _result(page="Global_Markets"):
    result = sync.TaskResult(key="synthetic", sheet_name=page, status="success",
                             start_utc="2026-12-09T03:25:57+00:00", symbols_requested=100)
    result._stamp_meta = {"requested": 100, "pre_persist_rows": 100, "klg_kept": 0}
    return result


def publish(monkeypatch, fake, clock, *, pages=("Global_Markets",), gate="1", service="fake"):
    """The 6.74.0 suite's publish(), returning what the writer returns."""
    monkeypatch.setenv("TFB_SYNC_UPSTREAM_VERDICT", gate)
    monkeypatch.setenv("TFB_SYNC_CAPACITY_STATUS", "0")
    monkeypatch.setenv("GITHUB_RUN_ID", RUN)
    monkeypatch.delenv("TFB_SYNC_VERDICT_PAGES", raising=False)
    monkeypatch.delenv("TFB_SYNC_VERDICT_MAX_AGE_MIN", raising=False)
    writer = sync.SheetsWriter()
    monkeypatch.setattr(writer, "_get_service", lambda: fake if service == "fake" else service)
    monkeypatch.setattr(sync, "time", SimpleNamespace(time=lambda: NOW, sleep=clock.sleep,
                                                      monotonic=clock.monotonic))
    monkeypatch.setattr(sync, "_status_ts_str", lambda: STAMP)
    return sync._write_upstream_verdict(writer, "synthetic-sheet", [_result(p) for p in pages])


# ---------------------------------------------------------------- R1 -------
def test_r1_a_clean_write_is_committed(monkeypatch, capsys):
    clock = Clock()
    fake = FakeSheets(_grid(), clock)
    assert publish(monkeypatch, fake, clock) is True
    assert fake.value("TFB Feed Global_Markets") == PAGE_VALUE
    assert fake.value("TFB Upstream Feed Diagnostic") == READY
    out = capsys.readouterr().out
    assert "::error::" not in out and "::warning::" not in out and "::notice::" not in out


def test_r1b_a_write_that_heals_on_a_retry_is_committed(monkeypatch, capsys):
    clock = Clock(call_s=120.0)
    fake = FakeSheets(_grid(), clock, block_errors=[_timeout(), _timeout()])
    assert publish(monkeypatch, fake, clock) is True
    assert fake.value("TFB Upstream Feed Diagnostic") == READY and clock.sleeps == [5.0, 15.0]
    assert "readiness keys for run %s written on attempt 3 of 6." % RUN in capsys.readouterr().out


def test_r1c_every_page_of_the_run_counts(monkeypatch):
    clock = Clock()
    grid = _grid(gm_run=RUN)
    for row in grid[1:5]:
        row[1] = "OK | cov=100.0 | run=%s | 2026-12-08 07:26:04+03:00" % OLD      # every page key is the run before
    fake = FakeSheets(grid, clock)
    pages = ("Market_Leaders", "Global_Markets", "Commodities_FX", "Mutual_Funds")
    assert publish(monkeypatch, fake, clock, pages=pages) is True
    assert [fake.value("TFB Feed " + p) for p in pages] == [PAGE_VALUE] * 4
    assert fake.value("TFB Upstream Feed Diagnostic") == READY


# ---------------------------------------------------------------- R2 -------
def test_r2_a_key_block_that_is_never_read_is_not_committed(monkeypatch, capsys):
    clock = Clock(call_s=120.0)
    fake = FakeSheets(_grid(), clock, block_errors=[_timeout()] * 8)
    assert publish(monkeypatch, fake, clock) is False
    assert fake.count("update") == 0
    assert fake.value("TFB Feed Global_Markets") == "OK | cov=100.0 | run=%s | 2026-12-08 07:26:04+03:00" % OLD
    out = capsys.readouterr().out
    assert out.count("::error::") == 1 and "were NOT written (the key block was not read" in out


def test_r2b_a_write_that_never_lands_is_not_committed(monkeypatch, capsys):
    clock = Clock()
    fake = FakeSheets(_grid(), clock, update_errors={"TFB Feed Global_Markets": [_timeout()] * 40})
    assert publish(monkeypatch, fake, clock) is False
    out = capsys.readouterr().out
    assert out.count("::error::") == 1 and "were NOT written (a write failed" in out


def test_r2c_a_non_transient_fault_is_not_committed(monkeypatch):
    clock = Clock()
    fake = FakeSheets(_grid(), clock, block_errors=[PermissionError("The caller does not have permission")])
    assert publish(monkeypatch, fake, clock) is False and clock.sleeps == []


# ---------------------------------------------------------------- R3 -------
def test_r3_the_layout_self_check_refusal_is_not_committed(monkeypatch, capsys):
    clock = Clock()
    grid = [row for row in _grid() if row[0] != "Backend URL"]                    # no known global key
    fake = FakeSheets(grid, clock)
    assert publish(monkeypatch, fake, clock) is False
    assert fake.count("update") == 0 and "self-check failed" in capsys.readouterr().out


# ---------------------------------------------------------------- R4 -------
def _full_grid(without):
    """A key block with no free slot, and without the given key."""
    grid = [row for row in _grid() if row[0] != without]
    grid += [["Synthetic Key %02d" % i, "x"] for i in range(60 - len(grid))]
    assert len(grid) == 60
    return grid


@pytest.mark.parametrize("key", ["TFB Feed Global_Markets", "TFB Upstream Feed Diagnostic"])
def test_r4_a_readiness_key_with_no_free_slot_is_not_committed(monkeypatch, capsys, key):
    clock = Clock()
    fake = FakeSheets(_full_grid(key), clock)
    assert publish(monkeypatch, fake, clock) is False
    assert fake.value(key) is None                                              # it could not be placed
    assert "no free L-slot for '%s'" % key in capsys.readouterr().out          # the v6.74.0 warning, unchanged
    other = "TFB Upstream Feed Diagnostic" if key.startswith("TFB Feed") else "TFB Feed Global_Markets"
    assert fake.count("update", other) == 1                                     # the other key is still written


def test_r4b_the_unit_names_the_key_it_could_not_place(monkeypatch):
    monkeypatch.setenv("TFB_SYNC_CAPACITY_STATUS", "0")
    monkeypatch.setenv("GITHUB_RUN_ID", RUN)
    monkeypatch.setattr(sync, "time", SimpleNamespace(time=lambda: NOW, sleep=lambda s: None, monotonic=lambda: 0.0))
    monkeypatch.setattr(sync, "_status_ts_str", lambda: STAMP)
    missed = []
    fake = FakeSheets(_full_grid("TFB Feed Global_Markets"), Clock())
    assert sync._write_upstream_verdict_once(fake, "synthetic-sheet", [_result()], None, missed) is True
    assert missed == ["TFB Feed Global_Markets"]                                # the unit's own return is v6.74.0's
    missed = []
    fake = FakeSheets(_full_grid("TFB Upstream Feed Diagnostic"), Clock())
    assert sync._write_upstream_verdict_once(fake, "synthetic-sheet", [_result()], None, missed) is True
    assert missed == ["TFB Upstream Feed Diagnostic"]
    missed = []
    assert sync._write_upstream_verdict_once(FakeSheets(_grid(), Clock()), "synthetic-sheet", [_result()], None, missed) is True
    assert missed == []
    # without the list the unit is called exactly as v6.74.0 called it
    for key in ("TFB Feed Global_Markets", "TFB Upstream Feed Diagnostic"):
        assert sync._write_upstream_verdict_once(FakeSheets(_full_grid(key), Clock()),
                                                 "synthetic-sheet", [_result()]) is True


class _FreesASlot(FakeSheets):
    """A workbook in which a slot comes free while the first attempt is failing."""

    def _fail(self, queue):
        for i, row in enumerate(self.grid):
            if row and row[0] == "Synthetic Key 00":
                self.grid[i] = []
                break
        super()._fail(queue)


def test_r4c_a_key_missed_on_a_failed_attempt_and_placed_on_the_next_is_committed(monkeypatch, capsys):
    clock = Clock()
    fake = _FreesASlot(_full_grid("TFB Feed Global_Markets"), clock,
                       update_errors={"TFB Upstream Feed Diagnostic": [_timeout(), _timeout()]})
    assert publish(monkeypatch, fake, clock) is True                            # each attempt is judged on its own
    assert fake.value("TFB Feed Global_Markets") == PAGE_VALUE and fake.value("TFB Upstream Feed Diagnostic") == READY
    out = capsys.readouterr().out
    assert out.count("no free L-slot for 'TFB Feed Global_Markets'") == 1       # the first attempt only
    assert "written on attempt 2 of 6." in out


# ---------------------------------------------------------------- R5 -------
def test_r5_a_writer_that_did_not_run_returns_none(monkeypatch):
    clock = Clock()
    fake = FakeSheets(_grid(), clock)
    for gate in ("0", "off", ""):
        assert publish(monkeypatch, fake, clock, gate=gate) is None
    assert publish(monkeypatch, fake, clock, service=None) is None              # no Sheets service
    assert fake.calls == []                                                     # nothing was read or written
    monkeypatch.setenv("TFB_SYNC_UPSTREAM_VERDICT", "1")
    assert sync._write_upstream_verdict(None, "synthetic-sheet", [_result()]) is None


# ---------------------------------------------------------------- R6 -------
def test_r6_a_preserved_final_veto_does_not_make_the_keys_uncommitted(monkeypatch):
    clock = Clock()
    veto = "NOT_ACTIONABLE(final_publication) | run=%s | decision_failed" % OLD
    fake = FakeSheets(_grid(feed=veto), clock)
    assert publish(monkeypatch, fake, clock) is True
    assert fake.value("TFB Decision Feed") == veto and fake.count("update", "TFB Decision Feed") == 0
    # a failed page: the keys are written (they say FAILED) - committed is about the write, not the verdict
    failed = sync.TaskResult(key="synthetic", sheet_name="Global_Markets", status="failed",
                             start_utc="2026-12-09T03:25:57+00:00", error="synthetic failure")
    writer = sync.SheetsWriter()
    fake = FakeSheets(_grid(feed="EXECUTABLE | run=%s | %s | ML:OK GM:OK CFX:OK MF:OK" % (OLD, STAMP)), clock)
    monkeypatch.setattr(writer, "_get_service", lambda: fake)
    assert sync._write_upstream_verdict(writer, "synthetic-sheet", [failed]) is True
    assert fake.value("TFB Upstream Feed Diagnostic").startswith("NOT_ACTIONABLE(")
    assert fake.value("TFB Decision Feed").startswith("NOT_ACTIONABLE(")        # downgraded, as before


# ---------------------------------------------------------------- R7 -------
def test_r7_the_same_reads_and_writes_as_v6740(monkeypatch):
    clock = Clock()
    fake = FakeSheets(_grid(), clock)
    publish(monkeypatch, fake, clock)
    assert fake.calls == [("get", BLOCK), ("update", "TFB Feed Global_Markets"),
                          ("update", "TFB Upstream Feed Diagnostic")]


# ---------------------------------------------------------------- R8 -------
def test_r8_the_summary_carries_the_field_only_when_the_writer_ran():
    base = sync.RunSummary().to_dict()
    assert "readiness_committed" not in base and list(base)[-1] == "total_rows_failed"      # v6.74.0's keys
    assert list(base) == ["version", "start_utc", "end_utc", "duration_ms", "total_tasks", "success", "partial",
                          "failed", "skipped", "total_rows_written", "total_rows_failed"]
    for value in (True, False):
        s = sync.RunSummary()
        s.readiness_committed = value
        d = s.to_dict()
        assert d["readiness_committed"] is value and list(d)[-1] == "readiness_committed"
        assert {k: v for k, v in d.items() if k != "readiness_committed"}.keys() == base.keys()
    assert sync.RunSummary().readiness_committed is None and base["version"] == "6.76.0"


def test_r8b_the_log_line():
    tag = "[UPSTREAM-VERDICT v6.76.0]"
    assert sync._readiness_line(True, RUN) == "%s readiness_committed=true | run=%s" % (tag, RUN)
    assert sync._readiness_line(False, RUN) == "%s readiness_committed=false | run=%s" % (tag, RUN)
    assert sync._readiness_line(None, RUN) == "" and sync._readiness_line(True, "local").endswith("| run=local")


# ---------------------------------------------------------------- R9 -------
_UNPATCHED = object()


def run_main(tmp_path, caplog, *, writer_returns=_UNPATCHED, writer_raises=None, env=None):
    """The real main_async on one synthetic page (the harness of tests/test_sync_insights_publication.py), with
    only the outside clients replaced - and, when asked, the readiness writer. Returns (exit code, report, log)."""
    class Backend:
        async def get_json(self, _path):
            return {"status": "ready"}, None, 200

        async def post_json(self, _path, _payload):
            return {"headers": list(CURRENT_HEADERS), "keys": list(CURRENT_KEYS),
                    "rows": [dict(zip(CURRENT_KEYS, CURRENT_ROW))]}, None, 200

        async def close(self):
            pass

    class Writer:
        def __init__(self):
            self.table = [list(HEADERS), list(VALID_ROW)]

        def _get_service(self):
            return object()

        def read_values(self, *_a, **_k):
            return deepcopy(self.table)

        def write_table(self, _sheet_id, _page, _start, headers, rows):
            self.table = [list(headers), *deepcopy(rows)]
            return len(rows)

        def clear_from(self, *_a):
            pass

    calls = []

    def fake_writer(sheets, spreadsheet_id, results):
        calls.append((spreadsheet_id, [r.sheet_name for r in results]))
        if writer_raises is not None:
            raise writer_raises
        return writer_returns

    report_path = tmp_path / ("report_%d.json" % len(list(tmp_path.iterdir())))
    task = sync.TaskSpec("INSIGHTS_ANALYSIS", "Insights_Analysis", "analysis", max_symbols=0, expects_rows=True)
    patches = [patch.dict("os.environ", {"TFB_SYNC_DECISION_GUARD": "0", **(env or {})}, clear=True),
               patch.object(sync, "BackendClient", return_value=Backend()),
               patch.object(sync, "SheetsWriter", return_value=Writer()),
               patch.object(sync, "_default_tasks", return_value=[task])]
    if writer_returns is not _UNPATCHED or writer_raises is not None:
        patches.append(patch.object(sync, "_write_upstream_verdict", side_effect=fake_writer))
    caplog.clear()
    caplog.set_level(logging.INFO, logger=sync.logger.name)
    for item in patches:
        item.start()
    try:
        code = asyncio.run(sync.main_async(["--sheet-id", "synthetic", "--backend", "https://synthetic.invalid",
                                            "--keys", "INSIGHTS_ANALYSIS", "--no-lock", "--start-cell", "A1",
                                            "--json-out", str(report_path)]))
    finally:
        for item in reversed(patches):
            item.stop()
    lines = [(r.levelname, r.getMessage()) for r in caplog.records if "readiness_committed" in r.getMessage()]
    return code, json.loads(report_path.read_text(encoding="utf-8")), lines, calls


def test_r9_the_run_reports_and_logs_what_the_writer_returned(tmp_path, caplog):
    tag = "[UPSTREAM-VERDICT v6.76.0]"
    code, report, lines, calls = run_main(tmp_path, caplog, writer_returns=True, env={"GITHUB_RUN_ID": RUN})
    assert code == 0 and report["summary"]["readiness_committed"] is True
    assert lines == [("INFO", "%s readiness_committed=true | run=%s" % (tag, RUN))]
    assert calls == [("synthetic", ["Insights_Analysis"])]                      # called once, with the run's results
    assert list(report) == ["summary", "results"] and report["summary"]["success"] == 1
    code, report, lines, _ = run_main(tmp_path, caplog, writer_returns=False)
    assert code == 0 and report["summary"]["readiness_committed"] is False      # fail-open: the exit code is the pages'
    assert lines == [("WARNING", "%s readiness_committed=false | run=local" % tag)]


def test_r9b_a_writer_that_did_not_run_leaves_the_v6740_report(tmp_path, caplog):
    code, report, lines, calls = run_main(tmp_path, caplog, writer_returns=None)
    assert code == 0 and lines == [] and len(calls) == 1
    assert list(report["summary"]) == ["version", "start_utc", "end_utc", "duration_ms", "total_tasks", "success",
                                       "partial", "failed", "skipped", "total_rows_written", "total_rows_failed"]
    # the real writer with its gate off (the default): the same report, no line, nothing read
    code, report, lines, _ = run_main(tmp_path, caplog)
    assert code == 0 and "readiness_committed" not in report["summary"] and lines == []


def test_r9c_a_crash_in_the_writer_reads_false_and_cannot_sink_the_run(tmp_path, caplog):
    code, report, lines, calls = run_main(tmp_path, caplog, writer_raises=RuntimeError("synthetic crash"))
    assert code == 0 and report["summary"]["readiness_committed"] is False and len(calls) == 1
    assert lines == [("WARNING", "[UPSTREAM-VERDICT v6.76.0] readiness_committed=false | run=local")]
    assert any("pass skipped (error: synthetic crash)" in r.getMessage() for r in caplog.records)


def test_r9d_the_line_stands_before_sync_done_and_the_exit_code_reads_the_pages_alone():
    src = inspect.getsource(sync.main_async)
    call = "summary.readiness_committed = _write_upstream_verdict(sheets, spreadsheet_id, results)"
    assert src.count(call) == 1 and src.count("_write_upstream_verdict(") == 1
    i_line = src.index("_readiness_line(summary.readiness_committed,")
    i_done = src.index('"SYNC DONE | success=%d partial=%d failed=%d skipped=%d | rows_written=%d | duration_ms=%.2f"')
    i_report = src.index('report = {"summary": summary.to_dict(), "results": [x.to_dict() for x in results]}')
    assert src.index(call) < i_line < i_done < i_report                          # SYNC DONE itself is unchanged
    tail = src[i_report:]
    assert "if summary.failed > 0:\n            return 2" in tail and "readiness_committed" not in tail


# ---------------------------------------------------------------- R10 ------
def test_r10_version_pins_header_and_lane():
    assert sync.SCRIPT_VERSION == "6.76.0"          # 6.76.0 (2026-12-11): HOLDINGS-MASK + PF-TAIL; this result is unchanged
    vd = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("run_dashboard_sync", "6.76.0", "dashboard sync")' in vd
    src = (_REPO / "scripts" / "run_dashboard_sync.py").read_text(encoding="utf-8")
    head = src[:3200]                                # 6.76.0: one more section stands above
    assert "DASHBOARD SYNC RUNNER (v6.76.0)" in head
    assert "v6.75.0 - the result says whether the readiness keys were committed (2026-12-09)" in head
    assert "v6.74.0 - the readiness keys survive a busy workbook (2026-12-09)" in src[:4300]
    assert "# v6.75.0 (2026-12-09) - READINESS-RESULT" in src
    ci = (_REPO / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_sync_readiness_committed.py" in ci
    assert "VERSION 1.1.155 (2026-12-09) -- THE SYNC RESULT NAMES ITS READINESS WRITE" in ci or (
        "(1.1.155, 2026-12-09: THE SYNC RESULT NAMES ITS READINESS WRITE)" in ci)


def test_r10b_this_file_is_ascii():
    assert all(ord(c) < 128 for c in Path(__file__).read_text(encoding="utf-8"))
