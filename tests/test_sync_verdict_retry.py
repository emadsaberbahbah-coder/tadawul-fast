#!/usr/bin/env python3
"""tests/test_sync_verdict_retry.py - run_dashboard_sync v6.74.0 VERDICT-RETRY.

WHY (2026-12-09)
----------------
Runs 48047782012, 48141297972 and 48220463249 wrote and stamped Global_Markets
and then annotated "[UPSTREAM-VERDICT v6.73.0] could not read _Status L:M -
TimeoutError: The read operation timed out". The readiness write made one read
and returned, so 'TFB Feed Global_Markets' and 'TFB Upstream Feed Diagnostic'
kept the run before: the cockpit was never asked to render the new run, the
final audit vetoed it and no release could name it. v6.74.0 tries the read and
the writes after it again, as one unit, on a transient failure.

Pinned here:
  V1  a read that times out twice heals on the third attempt: the keys name
      this run, UPSTREAM_READY is written, the waits are 5 s and 15 s
  V2  a read that times out on every attempt stops after the configured
      attempts with the v6.73.0 ::warning:: and one ::error:: naming the run;
      nothing is written
  V3  the retry budget (TFB_SYNC_VERDICT_DEADLINE_S) stops further attempts
  V4  a non-transient error is not retried (one attempt, no sleep, no clock)
  V5  TFB_SYNC_VERDICT_RETRIES=1 is the v6.73.0 single attempt
  V6  a key write whose answer was lost is not written twice: the next attempt
      reads the block, finds the key and writes it in place
  V7  the busy workbook's "Requested entity was not found" is retried; a
      permission answer is not
  V8  attempts are clamped to 1..8 and the budget to 0..900; garbage falls back
  V9  the page-key time is the first attempt's, whatever the retries take
  V10 a final_publication veto survives the retries untouched
  V11 the layout self-check refusal is not retried, and is never reported as written
  V12 version pins, the header section and both workflow mappings

Run: pytest -q tests/test_sync_verdict_retry.py
"""
from __future__ import annotations

import re
import sys
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import run_dashboard_sync as sync  # noqa: E402

RUN = "48220463249"
OLD = "47978373896"
STAMP = "2026-12-09 07:15:48+03:00"
NOW = 1796789748.0 + 120.0                      # two minutes after STAMP
PAGES = ("Market_Leaders", "Global_Markets", "Commodities_FX", "Mutual_Funds")
BLOCK = "'_Status'!L1:M60"


def _timeout():
    return TimeoutError("The read operation timed out")


def _grid(*, gm_run=OLD, feed="NOT_ACTIONABLE(final_publication) | run=%s | decision_failed" % OLD):
    grid = [["Backend URL", "https://synthetic.invalid"]]
    for page in PAGES:
        run = gm_run if page == "Global_Markets" else RUN
        stamp = "2026-12-08 07:26:04+03:00" if page == "Global_Markets" and gm_run != RUN else STAMP
        grid.append(["TFB Feed " + page, "OK | cov=100.0 | run=%s | %s" % (run, stamp)])
    grid.append(["TFB Upstream Feed Diagnostic", "NOT_ACTIONABLE(aged:GM) | run=%s | %s | GM:AGED" % (RUN, STAMP)])
    if feed is not None:
        grid.append(["TFB Decision Feed", feed])
    return grid


class Clock:
    """monotonic seconds that only this test moves: a failed call costs `call_s`, a sleep its own length."""

    def __init__(self, call_s=0.0):
        self.t = 1000.0
        self.call_s = call_s
        self.sleeps = []
        self.monotonic_calls = 0

    def monotonic(self):
        self.monotonic_calls += 1
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s


class FakeSheets:
    """The Google resource boundary only: values().get / update on '_Status' L:M."""

    def __init__(self, grid, clock, *, block_errors=(), slot_errors=(), update_errors=None,
                 update_lands_before_error=False):
        self.grid = deepcopy(grid)
        self.clock = clock
        self.block_errors = list(block_errors)
        self.slot_errors = list(slot_errors)
        self.update_errors = {k: list(v) for k, v in (update_errors or {}).items()}
        self.update_lands_before_error = update_lands_before_error
        self.calls = []

    def spreadsheets(self):
        return self

    def values(self):
        return self

    def _fail(self, queue):
        err = queue.pop(0)
        self.clock.t += self.clock.call_s
        raise err

    def get(self, **kw):
        def execute():
            self.calls.append(("get", kw["range"]))
            if kw["range"] == BLOCK:
                if self.block_errors:
                    self._fail(self.block_errors)
                return {"values": deepcopy(self.grid)}
            if self.slot_errors:
                self._fail(self.slot_errors)
            slot = int(re.fullmatch(r"'_Status'!L([0-9]+):M\1", kw["range"])[1]) - 1
            return {"values": [deepcopy(self.grid[slot])]}
        return SimpleNamespace(execute=execute)

    def update(self, **kw):
        def execute():
            key, value = kw["body"]["values"][0]
            self.calls.append(("update", key))
            assert kw["valueInputOption"] == "RAW"
            slot = int(re.fullmatch(r"'_Status'!L([0-9]+):M\1", kw["range"])[1]) - 1
            queue = self.update_errors.get(key) or []
            if queue:
                if self.update_lands_before_error:
                    self._land(slot, key, value)
                self._fail(queue)
            self._land(slot, key, value)
            return {"updatedRows": 1}
        return SimpleNamespace(execute=execute)

    def _land(self, slot, key, value):
        while len(self.grid) <= slot:
            self.grid.append([])
        self.grid[slot] = [key, value]

    def append(self, **_kw):
        raise AssertionError("the readiness write must never append")

    def value(self, key):
        return next((row[1] for row in self.grid if row and row[0] == key), None)

    def count(self, kind, what=None):
        return sum(1 for k, w in self.calls if k == kind and (what is None or w == what))


def publish(monkeypatch, fake, clock, *, stamps=(STAMP,), page="Global_Markets"):
    monkeypatch.setenv("TFB_SYNC_UPSTREAM_VERDICT", "1")
    monkeypatch.setenv("TFB_SYNC_CAPACITY_STATUS", "0")
    monkeypatch.setenv("GITHUB_RUN_ID", RUN)
    monkeypatch.delenv("TFB_SYNC_VERDICT_PAGES", raising=False)
    monkeypatch.delenv("TFB_SYNC_VERDICT_MAX_AGE_MIN", raising=False)
    writer = sync.SheetsWriter()
    monkeypatch.setattr(writer, "_get_service", lambda: fake)
    monkeypatch.setattr(sync, "time", SimpleNamespace(time=lambda: NOW, sleep=clock.sleep,
                                                      monotonic=clock.monotonic))
    queue = list(stamps)
    monkeypatch.setattr(sync, "_status_ts_str", lambda: queue.pop(0) if len(queue) > 1 else queue[0])
    result = sync.TaskResult(key="synthetic", sheet_name=page, status="success",
                             start_utc="2026-12-09T03:25:57+00:00", symbols_requested=100)
    result._stamp_meta = {"requested": 100, "pre_persist_rows": 100, "klg_kept": 0}
    sync._write_upstream_verdict(writer, "synthetic-sheet", [result])


@pytest.fixture(autouse=True)
def _defaults(monkeypatch):
    monkeypatch.delenv("TFB_SYNC_VERDICT_RETRIES", raising=False)
    monkeypatch.delenv("TFB_SYNC_VERDICT_DEADLINE_S", raising=False)


# ---------------------------------------------------------------- V1 -------
def test_v1_a_read_that_times_out_twice_heals_on_the_third_attempt(monkeypatch, capsys):
    clock = Clock(call_s=120.0)
    fake = FakeSheets(_grid(), clock, block_errors=[_timeout(), _timeout()])
    publish(monkeypatch, fake, clock)
    assert fake.value("TFB Feed Global_Markets") == "OK | cov=100.0 | run=%s | %s" % (RUN, STAMP)
    assert fake.value("TFB Upstream Feed Diagnostic") == (
        "UPSTREAM_READY | run=%s | %s | ML:OK GM:OK CFX:OK MF:OK | final_acceptance=not_issued" % (RUN, STAMP))
    assert clock.sleeps == [5.0, 15.0] and fake.count("get", BLOCK) == 3
    out = capsys.readouterr().out
    assert out.count("could not read _Status L:M (attempt ") == 2
    assert "(attempt 1/6) — TimeoutError: The read operation timed out; retrying in 5s" in out
    assert "::notice::[UPSTREAM-VERDICT v6.76.0] readiness keys for run %s written on attempt 3 of 6." % RUN in out
    assert "::error::" not in out


def test_v1b_a_first_attempt_that_succeeds_says_nothing_new(monkeypatch, capsys):
    clock = Clock()
    fake = FakeSheets(_grid(), clock)
    publish(monkeypatch, fake, clock)
    assert fake.value("TFB Upstream Feed Diagnostic").startswith("UPSTREAM_READY | run=%s |" % RUN)
    assert clock.sleeps == [] and clock.monotonic_calls == 0 and fake.count("get", BLOCK) == 1
    out = capsys.readouterr().out
    assert "::notice::" not in out and "::error::" not in out and "::warning::" not in out


# ---------------------------------------------------------------- V2 -------
def test_v2_a_read_that_always_times_out_gives_up_loudly_and_writes_nothing(monkeypatch, capsys):
    clock = Clock()
    before = _grid()
    fake = FakeSheets(before, clock, block_errors=[_timeout() for _ in range(9)])
    publish(monkeypatch, fake, clock)
    assert fake.grid == before and fake.count("update") == 0
    assert fake.count("get", BLOCK) == 6 and clock.sleeps == [5.0, 15.0, 30.0, 60.0, 90.0]
    out = capsys.readouterr().out
    assert ("::warning::[UPSTREAM-VERDICT v6.76.0] could not read _Status L:M — TimeoutError: "
            "The read operation timed out\n") in out
    error = [ln for ln in out.splitlines() if ln.startswith("::error::")]
    assert len(error) == 1
    assert ("the readiness keys for run %s were NOT written (the key block was not read, 6 attempt(s))" % RUN
            in error[0])
    assert "the cockpit is not asked to render this run" in error[0]


# ---------------------------------------------------------------- V3 -------
@pytest.mark.parametrize("budget,attempts,sleeps", [
    (None, 6, [5.0, 15.0, 30.0, 60.0, 90.0]),      # 720 s: six attempts of 120 s each still fit
    ("300", 4, [5.0, 15.0, 30.0]),                  # 410 s after the first failure + 60 s > 300 s
    ("290", 4, [5.0, 15.0, 30.0]),                  # 260 s + 30 s is the budget itself: that attempt still starts
    ("0", 1, []),                                   # no budget: the first failure is the last
])
def test_v3_the_retry_budget_stops_further_attempts(monkeypatch, capsys, budget, attempts, sleeps):
    if budget is not None:
        monkeypatch.setenv("TFB_SYNC_VERDICT_DEADLINE_S", budget)
    clock = Clock(call_s=120.0)
    fake = FakeSheets(_grid(), clock, block_errors=[_timeout() for _ in range(9)])
    publish(monkeypatch, fake, clock)
    assert fake.count("get", BLOCK) == attempts and clock.sleeps == sleeps
    assert "%d attempt(s))" % attempts in capsys.readouterr().out


# ---------------------------------------------------------------- V4 -------
@pytest.mark.parametrize("error", [ValueError("synthetic layout fault"), OSError("synthetic Sheets read failure"),
                                   RuntimeError("<HttpError 403 ... The caller does not have permission>")])
def test_v4_a_non_transient_error_is_not_retried(monkeypatch, capsys, error):
    clock = Clock()
    fake = FakeSheets(_grid(), clock, block_errors=[error])
    publish(monkeypatch, fake, clock)
    assert fake.count("get", BLOCK) == 1 and clock.sleeps == [] and clock.monotonic_calls == 0
    assert fake.count("update") == 0
    out = capsys.readouterr().out
    assert "could not read _Status L:M — %s:" % type(error).__name__ in out
    assert "(the key block was not read, 1 attempt(s))" in out


# ---------------------------------------------------------------- V5 -------
def test_v5_one_attempt_is_the_v6730_behaviour(monkeypatch, capsys):
    monkeypatch.setenv("TFB_SYNC_VERDICT_RETRIES", "1")
    clock = Clock()
    fake = FakeSheets(_grid(), clock, block_errors=[_timeout(), _timeout()])
    publish(monkeypatch, fake, clock)
    assert fake.count("get", BLOCK) == 1 and clock.sleeps == [] and fake.count("update") == 0
    assert clock.monotonic_calls == 0                          # the last attempt asks no clock
    out = capsys.readouterr().out
    assert "could not read _Status L:M — TimeoutError: The read operation timed out" in out
    assert "retrying" not in out and "1 attempt(s))" in out


# ---------------------------------------------------------------- V6 -------
def test_v6_a_key_write_whose_answer_was_lost_is_written_in_place_not_twice(monkeypatch, capsys):
    clock = Clock()
    grid = [row for row in _grid() if row[0] != "TFB Feed Global_Markets"]       # the key is new: a blank slot
    fake = FakeSheets(grid, clock, update_lands_before_error=True,
                      update_errors={"TFB Feed Global_Markets": [_timeout(), _timeout()]})
    publish(monkeypatch, fake, clock)
    rows = [row for row in fake.grid if row and row[0] == "TFB Feed Global_Markets"]
    assert rows == [["TFB Feed Global_Markets", "OK | cov=100.0 | run=%s | %s" % (RUN, STAMP)]]
    assert fake.value("TFB Upstream Feed Diagnostic").startswith("UPSTREAM_READY | run=%s |" % RUN)
    # the writer's own two tries (1 s apart), then one retry of the whole unit after 5 s
    assert clock.sleeps == [1.0, 1.0, 5.0] and fake.count("get", BLOCK) == 2
    out = capsys.readouterr().out
    assert "could not write the readiness keys (attempt 1/6) — TimeoutError" in out
    assert "written on attempt 2 of 6" in out and "::error::" not in out


def test_v6b_a_write_that_never_lands_reports_the_failed_write(monkeypatch, capsys):
    monkeypatch.setenv("TFB_SYNC_VERDICT_RETRIES", "2")
    clock = Clock()
    fake = FakeSheets(_grid(), clock,
                      update_errors={"TFB Upstream Feed Diagnostic": [_timeout() for _ in range(4)]})
    publish(monkeypatch, fake, clock)
    out = capsys.readouterr().out
    assert "::warning::[UPSTREAM-VERDICT v6.76.0] write FAILED — TimeoutError: The read operation timed out" in out
    assert "were NOT written (a write failed, 2 attempt(s))" in out
    assert clock.sleeps == [1.0, 1.0, 5.0, 1.0, 1.0]


# ---------------------------------------------------------------- V7 -------
def test_v7_the_busy_workbooks_not_found_is_retried(monkeypatch):
    busy = RuntimeError('<HttpError 404 when requesting https://sheets.googleapis.com/v4/spreadsheets/x/values/y '
                        'returned "Requested entity was not found.". Details: "Requested entity was not found.">')
    assert sync._verdict_is_transient(busy) and not sync._is_transient_write_error(busy)
    assert sync._verdict_is_transient(_timeout())
    assert sync._verdict_is_transient(RuntimeError("<HttpError 503 ... The service is currently unavailable.>"))
    assert not sync._verdict_is_transient(RuntimeError("<HttpError 403 ... The caller does not have permission>"))
    assert not sync._verdict_is_transient(ValueError("upstream verdict layout has a duplicate key"))
    clock = Clock()
    fake = FakeSheets(_grid(), clock, block_errors=[busy])
    publish(monkeypatch, fake, clock)
    assert clock.sleeps == [5.0] and fake.value("TFB Feed Global_Markets").startswith("OK | cov=100.0 | run=" + RUN)


# ---------------------------------------------------------------- V8 -------
@pytest.mark.parametrize("raw,want", [(None, 6), ("", 6), ("x", 6), ("0", 1), ("1", 1), ("4", 4), ("8", 8),
                                      ("99", 8), ("-3", 1)])
def test_v8_attempts_are_clamped(monkeypatch, raw, want):
    if raw is None:
        monkeypatch.delenv("TFB_SYNC_VERDICT_RETRIES", raising=False)
    else:
        monkeypatch.setenv("TFB_SYNC_VERDICT_RETRIES", raw)
    assert sync._verdict_retry_attempts() == want


@pytest.mark.parametrize("raw,want", [(None, 720.0), ("", 720.0), ("x", 720.0), ("nan", 720.0), ("0", 0.0),
                                      ("-5", 0.0), ("300", 300.0), ("900", 900.0), ("5000", 900.0)])
def test_v8b_the_budget_is_clamped(monkeypatch, raw, want):
    if raw is None:
        monkeypatch.delenv("TFB_SYNC_VERDICT_DEADLINE_S", raising=False)
    else:
        monkeypatch.setenv("TFB_SYNC_VERDICT_DEADLINE_S", raw)
    assert sync._verdict_retry_deadline_s() == want
    assert sync._VERDICT_RETRY_BACKOFF_SEC == (5.0, 15.0, 30.0, 60.0, 90.0)


# ---------------------------------------------------------------- V9 -------
def test_v9_the_page_key_time_is_the_first_attempts(monkeypatch):
    later = "2026-12-09 07:22:38+03:00"
    clock = Clock()
    fake = FakeSheets(_grid(), clock, update_errors={"TFB Upstream Feed Diagnostic": [_timeout(), _timeout()]})
    publish(monkeypatch, fake, clock, stamps=(STAMP, later))
    assert fake.value("TFB Feed Global_Markets") == "OK | cov=100.0 | run=%s | %s" % (RUN, STAMP)
    assert fake.value("TFB Upstream Feed Diagnostic").startswith("UPSTREAM_READY | run=%s | %s |" % (RUN, STAMP))
    assert fake.count("get", BLOCK) == 2


# ---------------------------------------------------------------- V10 ------
def test_v10_a_final_veto_survives_the_retries(monkeypatch):
    veto = "NOT_ACTIONABLE(final_publication) | run=%s | 2026-12-08 23:51:00+03:00 | decision_failed" % OLD
    clock = Clock()
    fake = FakeSheets(_grid(feed=veto), clock, block_errors=[_timeout()],
                      update_errors={"TFB Feed Global_Markets": [_timeout(), _timeout()]})
    publish(monkeypatch, fake, clock)
    assert fake.value("TFB Decision Feed") == veto and fake.count("update", "TFB Decision Feed") == 0
    assert fake.value("TFB Feed Global_Markets").startswith("OK | cov=100.0 | run=" + RUN)


def test_v10b_a_failed_page_still_downgrades_a_non_final_feed_once_it_is_read(monkeypatch):
    clock = Clock()
    fake = FakeSheets(_grid(feed="EXECUTABLE | stale"), clock, block_errors=[_timeout()])
    monkeypatch.setenv("TFB_SYNC_UPSTREAM_VERDICT", "1")
    monkeypatch.setenv("TFB_SYNC_CAPACITY_STATUS", "0")
    monkeypatch.setenv("GITHUB_RUN_ID", RUN)
    writer = sync.SheetsWriter()
    monkeypatch.setattr(writer, "_get_service", lambda: fake)
    monkeypatch.setattr(sync, "time", SimpleNamespace(time=lambda: NOW, sleep=clock.sleep,
                                                      monotonic=clock.monotonic))
    monkeypatch.setattr(sync, "_status_ts_str", lambda: STAMP)
    failed = sync.TaskResult(key="synthetic", sheet_name="Global_Markets", status="failed",
                             start_utc="2026-12-09T03:25:57+00:00", symbols_requested=100)
    sync._write_upstream_verdict(writer, "synthetic-sheet", [failed])
    assert fake.value("TFB Decision Feed").startswith("NOT_ACTIONABLE(failed:GM) | run=%s |" % RUN)
    assert fake.count("update", "TFB Decision Feed") == 1 and clock.sleeps == [5.0]


# ---------------------------------------------------------------- V11 ------
def test_v11_the_layout_self_check_refusal_is_not_retried(monkeypatch, capsys):
    clock = Clock()
    fake = FakeSheets([["Wrong", "Block"], [], []], clock)
    publish(monkeypatch, fake, clock)
    assert fake.count("get", BLOCK) == 1 and fake.count("update") == 0 and clock.sleeps == []
    out = capsys.readouterr().out
    assert "self-check failed" in out and "::error::" not in out and "::notice::" not in out


def test_v11b_a_refusal_after_a_retry_is_not_reported_as_written(monkeypatch, capsys):
    clock = Clock()
    fake = FakeSheets([["Wrong", "Block"], [], []], clock, block_errors=[_timeout()])
    publish(monkeypatch, fake, clock)
    assert fake.count("get", BLOCK) == 2 and fake.count("update") == 0 and clock.sleeps == [5.0]
    out = capsys.readouterr().out
    assert "self-check failed" in out and "written on attempt" not in out and "::error::" not in out


# ---------------------------------------------------------------- V12 ------
def test_v12_version_pins_and_header():
    assert sync.SCRIPT_VERSION == "6.76.0"          # 6.76.0 (2026-12-11): HOLDINGS-MASK + PF-TAIL; the retry is unchanged
    src = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("run_dashboard_sync", "6.76.0", "dashboard sync")' in src
    head = (_REPO / "scripts" / "run_dashboard_sync.py").read_text(encoding="utf-8")[:5700]     # 6.76.0: one more section above
    assert "DASHBOARD SYNC RUNNER (v6.76.0)" in head
    assert "v6.74.0 - the readiness keys survive a busy workbook (2026-12-09)" in head
    assert "v6.73.0 - My_Portfolio is served by the enrichment route only" in head


@pytest.mark.parametrize("job", ["sync-dashboard", "recover-missing-market-pages"])
def test_v12b_both_page_writing_jobs_map_the_two_variables(job):
    workflow = yaml.safe_load((_REPO / ".github" / "workflows" / "daily_sync.yml").read_text(encoding="utf-8"))
    env = workflow["jobs"][job]["env"]
    assert env["TFB_SYNC_VERDICT_RETRIES"] == "${{ vars.TFB_SYNC_VERDICT_RETRIES || '6' }}"
    assert env["TFB_SYNC_VERDICT_DEADLINE_S"] == "${{ vars.TFB_SYNC_VERDICT_DEADLINE_S || '720' }}"


def test_v12c_the_writer_is_still_called_last_and_cannot_sink_the_run():
    import inspect
    src = inspect.getsource(sync.main_async)
    i_rep = src.index("_repair_failed_stamps(sheets, spreadsheet_id)")
    i_up = src.index("_write_upstream_verdict(sheets, spreadsheet_id, results)")
    assert i_rep < i_up
    assert "_write_upstream_verdict_once(" in inspect.getsource(sync._write_upstream_verdict)


def test_v12d_this_file_is_ascii_but_for_the_annotation_dash():
    text = Path(__file__).read_text(encoding="utf-8")
    assert {c for c in text if ord(c) > 127} <= {"—"}
