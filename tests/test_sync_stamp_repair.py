#!/usr/bin/env python3
"""tests/test_sync_stamp_repair.py - run_dashboard_sync v6.72.0 STAMP-REPAIR.

WHY (2026-11-10)
----------------
Run 42621566901 (9 Nov, 15:59 Riyadh) wrote all 6,601 Global_Markets rows,
then logged "[STATUS-STAMP v6.71.0] stamp FAILED for Global_Markets after 4
attempt(s) (could not read _Status key column - TimeoutError: The read
operation timed out)" between 17:01 and 17:05 Riyadh. _Status kept the morning
run 42556077749, the Top_10 cockpit withheld every render that evening
("Global_Markets source run 42556077749 differs from cohort 42621566901"),
wrote no receipt, and the final publication audit failed. Reads of the same
workbook worked again from about 17:11. v6.72.0 queues the payload of a stamp
that failed on a transient error and writes it once more at the end of the run.

Pinned here (the Google API double is the one tests/test_sync_status_stamp_retry
uses; the functions under test are the real module functions):
  R1 gate off: an exhausted stamp queues nothing; the end-of-run pass makes no
     call and no sleep (v6.71.0 behaviour)
  R2 gate on: the exhausted stamp is queued with the exact payload it built and
     a ::notice:: says so; the "stamp FAILED" warning text is unchanged
  R3 the repair pass writes that same payload to the page's row after the
     waits 20 s then 40 s, and reports "stamp written"
  R4 a non-transient stamp error is not queued
  R5 the repair budget ends the pass with "still NOT written" and nothing written
  R6 a non-transient error inside the repair stops that page at once
  R7 the queue is emptied by the pass (a second pass does nothing), and one page
     keeps one entry (latest payload wins)
  R8 the budget is clamped 60..900, garbage falls back to 480
  R9 the end-of-run call sits after the escalation pass and before the
     upstream verdict in main_async
  R10 version pins

Run: pytest -q tests/test_sync_stamp_repair.py
"""
from __future__ import annotations

import inspect
import sys
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import run_dashboard_sync as sync  # noqa: E402
from tests.test_sync_status_stamp_retry import FakeSheets  # noqa: E402

PAYLOAD = ["Global_Markets", "2026-11-09 17:01:00+03:00", "SUCCESS",
           "[STATUS-STAMP v6.73.0] leg=success run=42621566901", "backend:run_dashboard_sync",
           "", 6601, 115, 3885711, 0]
GRID = [["Page"], ["Market_Leaders"], ["Global_Markets"], ["Mutual_Funds"]]
RES = object()


def _timeout():
    return TimeoutError("The read operation timed out")


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("TFB_SYNC_STATUS_STAMP", "1")
    monkeypatch.setenv("TFB_SYNC_STATUS_STAMP_PAGES", "")
    monkeypatch.delenv("TFB_SYNC_STATUS_STAMP_RETRIES", raising=False)
    monkeypatch.delenv("TFB_SYNC_STATUS_STAMP_DEADLINE_S", raising=False)
    monkeypatch.delenv("TFB_SYNC_STAMP_REPAIR", raising=False)
    monkeypatch.delenv("TFB_SYNC_STAMP_REPAIR_BUDGET_S", raising=False)
    monkeypatch.setattr(sync, "_status_stamp_row", lambda page, res, n: list(PAYLOAD))
    clock = {"t": 1000.0, "sleeps": []}

    def _sleep(s):
        clock["sleeps"].append(s)
        clock["t"] += s

    monkeypatch.setattr(sync.time, "sleep", _sleep)
    monkeypatch.setattr(sync.time, "monotonic", lambda: clock["t"])
    del sync._STAMP_REPAIR_QUEUE[:]
    yield clock
    del sync._STAMP_REPAIR_QUEUE[:]


def _exhaust(api):
    """The in-place stamp gives up after its 4 attempts (all read timeouts)."""
    sync._stamp_page_status(api, "sid", "Global_Markets", RES, 115)


def test_r1_gate_off_queues_nothing_and_repair_is_inert(env, capsys):
    api = FakeSheets(GRID, read_errors=[_timeout() for _ in range(4)])
    _exhaust(api)
    assert sync._STAMP_REPAIR_QUEUE == []
    calls_before, sleeps_before = list(api.calls), list(env["sleeps"])
    assert sync._repair_failed_stamps(api, "sid") == {}
    assert api.calls == calls_before and env["sleeps"] == sleeps_before
    out = capsys.readouterr().out
    assert "STAMP-REPAIR" not in out and out.count("stamp FAILED") == 1


def test_r2_gate_on_queues_the_exact_payload(env, monkeypatch, capsys):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    api = FakeSheets(GRID, read_errors=[_timeout() for _ in range(4)])
    _exhaust(api)
    assert sync._STAMP_REPAIR_QUEUE == [("Global_Markets", PAYLOAD)]
    out = capsys.readouterr().out
    assert ("::warning::[STATUS-STAMP v6.76.1] stamp FAILED for Global_Markets after 4 attempt(s)"
            in out)
    assert "::notice::[STAMP-REPAIR v6.76.1] Global_Markets stamp queued for the end-of-run repair" in out


def test_r3_repair_writes_the_same_payload_after_waits(env, monkeypatch, capsys):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    api = FakeSheets(GRID, read_errors=[_timeout() for _ in range(4)])
    _exhaust(api)
    env["sleeps"].clear()
    api.calls.clear()
    api.read_errors = [_timeout()]                    # first repair read still times out
    out_map = sync._repair_failed_stamps(api, "sid")
    assert [c[0] for c in api.calls] == ["get", "get", "update"]
    assert ("update", "'_Status'!A3:J3") in api.calls
    assert api.grid[2] == PAYLOAD
    assert env["sleeps"] == [20.0, 40.0]
    assert out_map["Global_Markets"]["repaired"] is True
    assert out_map["Global_Markets"]["attempts"] == 2
    assert out_map["Global_Markets"]["where"] == "row 3"
    out = capsys.readouterr().out
    assert ("::notice::[STAMP-REPAIR v6.76.1] Global_Markets _Status stamp written (row 3) "
            "after 2 repair attempt(s)") in out
    assert "still NOT written" not in out
    assert sync._STAMP_REPAIR_QUEUE == []


def test_r4_non_transient_stamp_error_is_not_queued(env, monkeypatch):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    api = FakeSheets(GRID, read_errors=[ValueError("Unable to parse range: '_Status'!A:A")])
    _exhaust(api)
    assert sync._STAMP_REPAIR_QUEUE == []


def test_r5_budget_ends_the_pass_with_nothing_written(env, monkeypatch, capsys):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR_BUDGET_S", "60")   # waits 20 + 40 fit, 60 more does not
    api = FakeSheets(GRID, read_errors=[_timeout() for _ in range(4)])
    _exhaust(api)
    env["sleeps"].clear()
    api.calls.clear()
    api.read_errors = [_timeout() for _ in range(9)]
    out_map = sync._repair_failed_stamps(api, "sid")
    assert env["sleeps"] == [20.0, 40.0]
    assert [c[0] for c in api.calls] == ["get", "get"]
    assert api.grid[2] == ["Global_Markets"]           # untouched
    assert out_map["Global_Markets"]["repaired"] is False
    out = capsys.readouterr().out
    assert ("::warning::[STAMP-REPAIR v6.76.1] Global_Markets _Status stamp still NOT written "
            "after 2 repair attempt(s)") in out
    assert "cohort mismatch" in out


def test_r6_non_transient_repair_error_stops_at_once(env, monkeypatch):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    sync._stamp_repair_enqueue("Global_Markets", PAYLOAD)
    api = FakeSheets(GRID, read_errors=[PermissionError("The caller does not have permission")])
    out_map = sync._repair_failed_stamps(api, "sid")
    assert [c[0] for c in api.calls] == ["get"]
    assert env["sleeps"] == [20.0]
    assert out_map["Global_Markets"]["repaired"] is False
    assert "PermissionError" in out_map["Global_Markets"]["last_error"]


def test_r7_queue_is_emptied_and_one_entry_per_page(env, monkeypatch):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", "1")
    first = list(PAYLOAD)
    later = list(PAYLOAD)
    later[2] = "PARTIAL"
    assert sync._stamp_repair_enqueue("Global_Markets", first) is True
    assert sync._stamp_repair_enqueue("Global_Markets", later) is True
    assert sync._STAMP_REPAIR_QUEUE == [("Global_Markets", later)]
    api = FakeSheets(GRID)
    sync._repair_failed_stamps(api, "sid")
    assert api.grid[2] == later and sync._STAMP_REPAIR_QUEUE == []
    api.calls.clear()
    assert sync._repair_failed_stamps(api, "sid") == {} and api.calls == []


def test_r7b_enqueue_refuses_while_off(env):
    assert sync._stamp_repair_enqueue("Global_Markets", PAYLOAD) is False
    assert sync._STAMP_REPAIR_QUEUE == []


@pytest.mark.parametrize("raw,want", [("", 480.0), ("30", 60.0), ("300", 300.0),
                                      ("5000", 900.0), ("x", 480.0), ("nan", 480.0)])
def test_r8_budget_clamped(monkeypatch, raw, want):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR_BUDGET_S", raw)
    assert sync._stamp_repair_budget_s() == want


@pytest.mark.parametrize("raw,want", [("", False), ("0", False), ("off", False), ("1", True),
                                      ("true", True), ("ON", True), ("yes", True)])
def test_r8b_gate_values(monkeypatch, raw, want):
    monkeypatch.setenv("TFB_SYNC_STAMP_REPAIR", raw)
    assert sync._stamp_repair_enabled() is want


def test_r9_end_of_run_call_order():
    src = inspect.getsource(sync.main_async)
    i_esc = src.index("_apply_stale_skip_escalation(results, sheets, spreadsheet_id)")
    i_rep = src.index("_repair_failed_stamps(sheets, spreadsheet_id)")
    i_up = src.index("_write_upstream_verdict(sheets, spreadsheet_id, results)")
    assert i_esc < i_rep < i_up


def test_r10_version_pins():
    assert sync.SCRIPT_VERSION == "6.76.1"          # 6.76.0 (2026-12-11): HOLDINGS-MASK + PF-TAIL; STAMP-REPAIR unchanged
    src = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("run_dashboard_sync", "6.76.1", "dashboard sync")' in src
    head = (_REPO / "scripts" / "run_dashboard_sync.py").read_text(encoding="utf-8")[:8200]                  # 6.76.0: one more section above
    assert "v6.72.0 - a _Status stamp that times out is written again at the end of the" in head
    assert "v6.71.0 - FW-2 keeps a witnessed row whose P/E is only stale (2026-10-29)" in head


# 6.76.1. The Last Updated cells are separate from the _Status receipt.
@pytest.mark.parametrize("stamp,riyadh,expected", [
    ("2026-12-17T20:12:35.134188+00:00", False, "2026-12-17T20:12:35.134188"),
    ("2026-12-17T20:12:35Z", True, "2026-12-17T20:12:35"),
    ("2026-12-18 01:12:35+03:00", False, "2026-12-17T22:12:35"),
    ("2026-12-17T15:12:35-05:00", False, "2026-12-17T20:12:35"),
    ("2026-12-17 20:12:35", False, "2026-12-17T20:12:35"),
    ("2026-12-18 01:12", True, "2026-12-17T22:12:00"),
    ("2026-12-17", False, "2026-12-17T00:00:00"),
    (45000.5, True, "2023-03-15T09:00:00"),
])
def test_last_updated_clock(stamp, riyadh, expected):
    assert sync._parse_stamp_cell(stamp, riyadh=riyadh).isoformat() == expected


@pytest.mark.parametrize("stamp", [None, False, "", "2026-12-17T99:99:00",
                                   "2026-12-17???", "2026-12-17T12:00+03:90"])
def test_last_updated_rejects_bad_time(stamp):
    assert sync._parse_stamp_cell(stamp) is None


def test_last_updated_utc_freshness_and_order(monkeypatch):
    from datetime import datetime, timezone
    from types import SimpleNamespace

    class Page:
        def read_values(self, book, sheet, a1):
            return {
                "A1:EZ45": [["Symbol", "Last Updated (UTC)"]],
                "A2:A": [["NEW"], ["OLD"]],
                "B2:B": [["2026-12-17T20:12:35.134188+00:00"],
                         ["2026-12-17T19:25:43.095881+00:00"]],
            }[a1]

    args = Page(), "book", "Global_Markets"
    monkeypatch.setattr(sync, "_utc_now", lambda: datetime(2026, 12, 17, 20, 17, tzinfo=timezone.utc))
    assert sync._page_newest_stamp_age_h(*args) == pytest.approx(264.865812 / 3600)
    stamps = sync._page_symbol_stamps(*args)
    assert sync._order_symbols_oldest_first(["NEW", "OLD"], stamps) == ["OLD", "NEW"]

    monkeypatch.setenv("TFB_SYNC_STALE_SKIP_RED", "1")
    monkeypatch.setenv("TFB_SYNC_SKIP_MAX_STALE_H", "30")
    task = SimpleNamespace(sheet_name=args[2], status="skipped", warnings=["guard"], rows_written=0, error="")
    for hour, expected in [(7, "skipped"), (22, "skipped")]:
        monkeypatch.setattr(sync, "_utc_now", lambda: datetime(2026, 12, 18, hour, tzinfo=timezone.utc))
        sync._apply_stale_skip_escalation([task], *args[:2])
        assert task.status == expected
    monkeypatch.setattr(sync, "_utc_now", lambda: datetime(2026, 12, 19, 3, tzinfo=timezone.utc))
    sync._apply_stale_skip_escalation([task], *args[:2])
    assert task.status == "failed"


def test_last_updated_mixed_riyadh_page_and_survivor(monkeypatch):
    from datetime import datetime, timezone

    headers = ["Symbol", "Last Updated (Riyadh)"]
    stamps = [["2026-12-18 01:00:00"], ["2026-12-17T22:30:00Z"]]

    class Page:
        def read_values(self, book, sheet, a1):
            return {"A1:EZ45": [headers], "A2:A": [["A"], ["B"]], "B2:B": stamps}[a1]

    args = Page(), "book", "Global_Markets"
    monkeypatch.setattr(sync, "_utc_now", lambda: datetime(2026, 12, 17, 23, 0, tzinfo=timezone.utc))
    assert sync._page_newest_stamp_age_h(*args) == pytest.approx(0.5)
    times = sync._page_symbol_stamps(*args)
    assert times["A"] < times["B"]
    rows = [["A", stamps[0][0]], ["B", stamps[1][0]]]
    assert sync._name_dedup_survivors(headers, rows, 0, ["A", "B"]) == {"B"}
