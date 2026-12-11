"""validate_dashboard v1.3.6 + sheets_quota 1.2.0 [BUSY-READ]: a read the busy workbook did not answer is waited out.

Sync run 48220463249 (9 Dec 2026, 06:23 Riyadh) wrote all 6,567 Global_Markets rows. The leg's validator then read
the page back: three 60-second time-outs and "HttpError 404 ... Requested entity was not found" on the workbook the
run had just written. v1.3.5 waited only for a quota answer or a 5xx, so the read fell back to the logical rows,
scope.coverage read "UNKNOWN literal-sheet extent" (exit 2), the leg went red and the tracker step was skipped.
Since v1.3.6 a read that timed out, or that answer, waits 30 s and then 60 s (sheets_quota.wait_for_read), inside
the same two further tries. The tests use fakes only: no network, and no real wait.
"""
from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from scripts import sheets_quota as sq
from scripts import validate_dashboard as vd

ROOT = Path(__file__).resolve().parents[1]
BUSY_TEXT = ('<HttpError 404 when requesting https://sheets.googleapis.com/v4/spreadsheets/x/values/'
             'Global_Markets%21A1%3ADZ20025?majorDimension=ROWS&alt=json returned "Requested entity was not '
             'found.". Details: "Requested entity was not found.">')


class HttpError(Exception):
    """The shape of googleapiclient's HttpError: the status on e.resp.status, the answer in the text."""

    def __init__(self, status, text="x"):
        super().__init__(text if text.startswith("<HttpError") else
                         '<HttpError %d when requesting https://sheets.googleapis.com/v4/... returned "%s">'
                         % (status, text))
        self.resp = type("Resp", (), {"status": status})()


class ReadTimeout(Exception):
    """Named as the HTTP client's read time-out is."""


def busy():
    return HttpError(404, BUSY_TEXT)


def timeout():
    return TimeoutError("The read operation timed out")


class Registry:
    version = "test"

    def normalize(self, page):
        return page

    def headers(self, page):
        return ["Symbol", "Current Price", "Expected ROI 12M"]

    def keys(self, page):
        return ["symbol", "current_price", "expected_roi_12m"]


def _validate(monkeypatch, faults, size=6567):
    """Run the real validate() on Global_Markets; read_range raises `faults` in order, then returns the grid."""
    reg = Registry()
    grid = [reg.headers("Global_Markets")] + [[f"S{i}", 10, 0.1] for i in range(size)]
    calls, waits = [], []
    todo = list(faults)

    def read_range(sid, area):
        calls.append(area)
        if todo:
            raise todo.pop(0)
        end = int(re.search(r"DZ(\d+)$", area).group(1))
        return grid[:end]

    async def no_logical_reader():
        return None

    async def fake_sleep(s):
        waits.append(s)

    monkeypatch.setattr(vd, "_load_registry", lambda: reg)
    monkeypatch.setattr(vd, "_engine_version", lambda: "test")
    monkeypatch.setattr(vd, "_resolve_read_range", lambda: read_range)
    monkeypatch.setattr(vd, "_resolve_get_sheet_rows", no_logical_reader)
    monkeypatch.setattr(vd, "_SLEEP", fake_sleep)
    monkeypatch.delenv("VALIDATE_MAX_ROWS", raising=False)
    cap = vd.create_parser().parse_args([]).max_rows
    results, _ = asyncio.run(vd.validate(pages=["Global_Markets"], sid="test", max_rows=cap))
    return {r.name: r for r in results}, calls, waits, results


# ----------------------------------------------------------------------------- the pure helpers
def test_b1_what_counts_as_a_read_that_got_no_answer():
    assert sq.is_read_timeout(timeout())
    assert sq.is_read_timeout(ReadTimeout("x"))
    assert sq.is_read_timeout(RuntimeError("HTTPSConnectionPool(host='sheets.googleapis.com', port=443): "
                                           "Read timed out. (read timeout=120)"))
    assert not sq.is_read_timeout(HttpError(404, "x")) and not sq.is_read_timeout(ValueError("bad range"))
    assert not sq.is_read_timeout(busy())


def test_b2_only_the_busy_workbooks_answer_is_the_busy_404():
    assert sq.is_busy_not_found(busy())
    assert sq.is_busy_not_found(RuntimeError("APIError: [404]: Requested entity was not found."))
    assert not sq.is_busy_not_found(HttpError(404, "Unable to parse range: Nope!A1"))
    assert not sq.is_busy_not_found(HttpError(404, "Sheet not found")) and not sq.is_busy_not_found(HttpError(404))
    assert not sq.is_busy_not_found(HttpError(403, "The caller does not have permission"))
    assert not sq.is_busy_not_found(timeout())


def test_b3_the_read_waits_and_the_unchanged_helpers():
    assert sq.READ_WAITS == (30.0, 60.0)
    assert [sq.wait_for_read(timeout(), n) for n in (1, 2, 9)] == [30.0, 60.0, 60.0]
    assert [sq.wait_for_read(busy(), n) for n in (0, 1, 2)] == [30.0, 30.0, 60.0]
    assert sq.wait_for_read(HttpError(429, "Quota exceeded"), 1) == sq.WAITS[0] == 65.0       # the quota keeps its wait
    assert sq.wait_for_read(HttpError(503, "x"), 1) == sq.SERVER_WAITS[0] == 15.0             # and the server fault
    assert sq.wait_for_read(HttpError(503, "x"), 2) == 30.0
    for other in (HttpError(400, "Unable to parse range"), HttpError(403, "no"), HttpError(404, "x"),
                  ValueError("bad range"), KeyError("Symbol")):
        assert sq.wait_for_read(other, 1) is None
    # 1.1.0 is unchanged: neither answer is a transient there, and call() still raises both at once
    assert sq.wait_for_transient(timeout(), 1) is None and sq.wait_for_transient(busy(), 1) is None
    for fault in (timeout, busy):
        with pytest.raises(Exception):
            sq.call(lambda f=fault: (_ for _ in ()).throw(f()), lambda s: None, lambda m: None, "x")


# ----------------------------------------------------------------------------- the validator
def test_b4_the_reads_of_9_dec_are_waited_out_and_the_page_is_certified(monkeypatch):
    checks, calls, waits, results = _validate(monkeypatch, [timeout(), busy()])
    assert checks["scope.coverage"].status == "PASS" and checks["scope.coverage"].count == 6567
    assert waits == [30.0, 60.0] and len(calls) == 3 and len(set(calls)) == 1     # the same range, read again
    assert vd._exit_code(results) == 0


@pytest.mark.parametrize("fault,want", [(timeout, [30.0]), (busy, [30.0]), (lambda: ReadTimeout("x"), [30.0])])
def test_b5_one_unanswered_read_is_waited_out(monkeypatch, fault, want):
    checks, calls, waits, results = _validate(monkeypatch, [fault()])
    assert checks["scope.coverage"].status == "PASS" and waits == want and len(calls) == 2
    assert vd._exit_code(results) == 0


def test_b6_a_workbook_that_stays_busy_still_fails(monkeypatch):
    checks, calls, waits, results = _validate(monkeypatch, [timeout(), timeout(), busy()])
    assert waits == [30.0, 60.0] and len(calls) == 3 and vd.READ_RETRIES == 2
    assert not any(r.name == "scope.coverage" and r.status == "PASS" for r in results)
    assert vd._exit_code(results) == 2                                             # never certified without the page


@pytest.mark.parametrize("exc", [HttpError(404, "x"), HttpError(404, "Unable to parse range: Nope!A1"),
                                 HttpError(403, "The caller does not have permission"), ValueError("bad range")])
def test_b7_another_404_and_every_other_error_are_not_retried(monkeypatch, exc):
    checks, calls, waits, results = _validate(monkeypatch, [exc])
    assert waits == [] and len(calls) == 1 and vd._exit_code(results) == 2


def test_b8_mixed_answers_share_the_two_further_tries(monkeypatch):
    checks, calls, waits, results = _validate(monkeypatch, [HttpError(503, "x"), timeout()])
    assert checks["scope.coverage"].status == "PASS" and waits == [15.0, 60.0] and len(calls) == 3


def test_b9_the_decision_surface_read_waits_too(monkeypatch):
    board = [["", "Last run 2026-12-09 08:11:03 | status: OK"],
             ["Rank", "Symbol", "Name", "Price", "Ticket SAR", "Shares"],
             [1, "AAA.US", "Aaa Inc", 10.5, "", ""]]
    calls, waits = [], []
    todo = [timeout()]

    def read_range(sid, rng):
        calls.append(rng)
        if todo:
            raise todo.pop(0)
        return board

    async def fake_sleep(s):
        waits.append(s)

    monkeypatch.setattr(vd, "_SLEEP", fake_sleep)
    monkeypatch.setenv("VALIDATE_T10_INPROGRESS_WAIT_S", "0")
    res = {r.name: r for r in asyncio.run(vd._run_decision_surface("Top_10_Investments", "sid", read_range))}
    assert "decision.read" not in res and res["decision.header_found"].status == "PASS"
    assert waits == [30.0] and len(calls) == 2


def test_b10_an_older_helper_keeps_the_v135_waits(monkeypatch):
    assert vd._transient_wait(timeout(), 1) == 30.0 and vd._transient_wait(busy(), 2) == 60.0
    assert vd._transient_wait(HttpError(500, "x"), 1) == 15.0 and vd._transient_wait(HttpError(404, "x"), 1) is None
    monkeypatch.delattr(sq, "wait_for_read")                                       # sheets_quota 1.1.0
    assert vd._transient_wait(timeout(), 1) is None and vd._transient_wait(busy(), 1) is None
    assert vd._transient_wait(HttpError(500, "x"), 1) == 15.0


def test_b11_versions_manifest_ci_and_purity():
    assert vd.SCRIPT_VERSION == "1.3.7" and sq.__version__ == "1.2.0"   # 2026-12-11: 1.3.6 -> 1.3.7 (pin and head window only)
    head = (ROOT / "scripts/validate_dashboard.py").read_text(encoding="utf-8")[:3800]
    assert "VALIDATOR (v1.3.7)" in head and "v1.3.7 (2026-12-11)" in head and "v1.3.6 (2026-12-09)" in head and "v1.3.5 (2026-11-21)" in head
    assert "VERSION 1.2.0 (2026-12-09)" in (sq.__doc__ or "") and "VERSION 1.1.0 (2026-11-20)" in (sq.__doc__ or "")
    man = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("validate_dashboard", "1.3.7", ' in man and '("sheets_quota", "1.2.0", "sheets quota")' in man
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_validator_read_busy_workbook.py" in ci
    code = (ROOT / "scripts/sheets_quota.py").read_text(encoding="utf-8").split('"""')[2]
    assert "gspread" not in code and "requests" not in code and "import socket" not in code   # pure: no client
