"""release_decision_feed v1.6.1 (27 Dec 2026): a read that meets a busy workbook (HTTP 409, ABORTED) is read again.

WHY. Run 52050144758 (27 Dec 03:23 UTC) ended red at the writer-start supersede: Google Sheets answered the key-block
read with 409 "The operation was aborted", the script had no 409 in its list of passing answers, ended as
"layout_fault" on the first try, and the recovery of the market pages after it was skipped.

Pinned here:
  B1 the rule: a 409 has two more tries, after 30 s and 60 s; any other 4xx has none; the words alone are no conflict
  B2 the answer that scripts/sheets_backoff.py calls a passing conflict is one here too
  B3 the supersede read: two such answers, then a clean read, does its work; three end in exit 3 with no write
  B4 the release read, and the last read before the write: the same
  B5 a WRITE that is answered 409 is not tried again; a release whose window ended during the wait is not written
  B6 version, header and pin

Offline fakes only. Run: pytest -q tests/test_release_busy_read_v161.py
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import release_decision_feed as R  # noqa: E402
from scripts import sheets_backoff  # noqa: E402
from tests import test_release_decision_feed as T  # noqa: E402
from tests.test_release_read_timeout_v151 import Flaky  # noqa: E402
from tests.test_release_write_reread_v160 import LateFault, ctx, release  # noqa: E402,F401


def answer(status, words="The operation was aborted."):
    """What the Google client raises: the status on .resp, the words in the text."""
    e = Exception('<HttpError %s when requesting https://sheets.example/values?alt=json returned "%s". Details: "%s">' % (status, words, words))
    e.resp = SimpleNamespace(status=status)
    return e


BUSY = answer(409)


def supersede(ctx, service):  # noqa: F811
    slept = []
    service.rows[3][11:13] = [T.final.KEY, T.W2_VALUE]
    return R.supersede("synthetic-sheet", T.CURRENT_RUN, attempt="1", service=service, now_utc=ctx.clock["now"], read_sleep=slept.append), slept


# ----------------------------------------------------------------------------- B1, B2
@pytest.mark.parametrize("status", [409, "409"])
def test_b1_a_busy_workbook_has_two_more_tries_and_long_waits(monkeypatch, status):
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    e = answer(status)
    assert [R.may_retry_read(e, n) for n in (0, 1, 2, 3)] == [True, True, False, False]
    assert [R.read_retry_wait(e, n) for n in (1, 2)] == [30.0, 60.0]
    monkeypatch.setenv(R.READ_RETRY_ENV, "0")
    assert R.read_retry_wait(e, 1) == 0.0                                     # "do not wait" stays that


@pytest.mark.parametrize("status", [400, 401, 403, 404, 410, 412])
def test_b1_no_other_refusal_is_read_again(status):
    assert not R.may_retry_read(answer(status), 0)


def test_b1_the_words_and_the_other_faults(monkeypatch):
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    for e in (ValueError("The operation was aborted."), KeyError("409"), Exception("409")):
        assert not R.may_retry_read(e, 0)
    assert [R.may_retry_read(answer(503), n) for n in (0, 1)] == [True, False] and R.read_retry_wait(answer(503)) == 5.0
    odd = answer(503, "sheet 409 is not there")                               # the status decides, not a number in the text
    assert [R.may_retry_read(odd, n) for n in (0, 1)] == [True, False] and R.read_retry_wait(odd) == 5.0
    assert [R.may_retry_read(answer(429), n) for n in (1, 2)] == [True, False] and R.read_retry_wait(answer(429)) == 65.0


def test_b2_the_shared_reader_calls_the_same_answer_a_passing_conflict():
    assert sheets_backoff.is_conflict(BUSY) and R._is_conflict_fault(BUSY)
    assert not sheets_backoff.is_conflict(answer(403)) and not R._is_conflict_fault(answer(403))


def test_b2_the_google_clients_own_error():
    errors, httplib2 = pytest.importorskip("googleapiclient.errors"), pytest.importorskip("httplib2")
    e = errors.HttpError(httplib2.Response({"status": "409"}), b'{"error": {"code": 409, "message": "The operation was aborted.", "status": "ABORTED"}}')
    assert R.may_retry_read(e, 1) and not R.may_retry_read(e, 2) and sheets_backoff.is_conflict(e)


# ----------------------------------------------------------------------------- B3
@pytest.mark.parametrize("times", [0, 1, 2, 3])
def test_b3_the_supersede_read(monkeypatch, tmp_path, times):
    ctx, _ = T.released(monkeypatch, tmp_path)  # noqa: F811
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    service = Flaky(fault=BUSY, times=times)
    out, slept = supersede(ctx, service)
    assert slept == [30.0, 60.0][:times]
    if times < 3:
        assert service.asked == times + 2                                     # the tries, and the read-back of what was written
        assert out["exit_code"] == 0 and len(ctx.updates(service)) == 1 and service.rows[3][12] != T.W2_VALUE
    else:
        assert service.asked == 3
        assert out["exit_code"] == 3 and out["outcome"] == "layout_fault" and out["reasons"] == ["layout_or_read_failed"]
        assert ctx.updates(service) == [] and service.rows[3][12] == T.W2_VALUE


# ----------------------------------------------------------------------------- B4
@pytest.mark.parametrize("times", [1, 2, 3])
def test_b4_the_release_read(ctx, times):  # noqa: F811
    service = Flaky(fault=BUSY, times=times)
    service.rows[3][11:13] = [T.final.KEY, T.W0_VETO]
    out, slept = release(ctx, service)
    assert slept == [30.0, 60.0][:times]
    if times < 3:
        assert out["outcome"] == "released" and len(ctx.updates(service)) == 1
    else:
        assert out["exit_code"] == 3 and out["outcome"] == "layout_fault" and ctx.updates(service) == []


@pytest.mark.parametrize("times", [1, 2, 3])
def test_b4_the_last_read_before_the_write(ctx, times):  # noqa: F811
    service = LateFault(BUSY, times)
    out, slept = release(ctx, service)
    assert slept == [30.0, 60.0][:times]
    if times < 3:
        assert out["outcome"] == "released" and out["write_read_retries"] == times and len(ctx.updates(service)) == 1
    else:
        assert out["reasons"] == ["compare_and_set_read_failed"] and ctx.updates(service) == [] and service.rows[3][12] == T.W0_VETO


# ----------------------------------------------------------------------------- B5
class BusyWrite(T.GoogleValues):
    """Every write is answered 409, and nothing lands."""

    def __init__(self):
        super().__init__()
        self.tried = []

    def _busy(self, **k):
        self.tried.append(k["body"]["values"][0][1])
        raise BUSY

    update = batchUpdate = _busy


def test_b5_a_write_is_never_tried_again(ctx):  # noqa: F811
    """After an unconfirmed release the run writes its own veto, once: that is another value and no second try."""
    service = BusyWrite()
    service.rows[3][11:13] = [T.final.KEY, T.W0_VETO]
    out, slept = release(ctx, service)
    assert [v.split(" | ")[0] for v in service.tried] == ["EXECUTABLE", "NOT_ACTIONABLE(final_publication)"] and slept == []
    assert out["reasons"] == ["release_unconfirmed"] and out["exit_code"] == 3 and not out.get("released") and service.rows[3][12] == T.W0_VETO
    service = BusyWrite()
    out, slept = supersede(ctx, service)
    assert len(service.tried) == 1 and slept == [] and out["reasons"] == ["supersede_unconfirmed"] and out["exit_code"] == 3


@pytest.mark.parametrize("waits", [1, 2])
def test_b5_a_release_whose_window_ended_while_it_waited_is_not_written(ctx, waits):  # noqa: F811
    """The last look is made on the comparison read itself: the wait for a busy workbook buys no time."""
    service, seen = LateFault(BUSY, waits), []

    def later():
        seen.append(1)
        if len(seen) == waits:
            ctx.clock["now"] = ctx.clock["now"] + dt.timedelta(hours=9)
    out, slept = release(ctx, service, on_wait=later)
    assert len(slept) == waits and not out.get("released") and out["exit_code"] != 0 and ctx.updates(service) == [] and service.rows[3][12] == T.W0_VETO, out["reasons"]


# ----------------------------------------------------------------------------- B6
def test_b6_version_header_and_pin():
    assert R.SCRIPT_VERSION == "1.6.1" and "VERSION 1.6.1 (2026-12-27)" in R.__doc__ and "VERSION 1.6.0 (2026-12-23)" in R.__doc__
    assert '("release_decision_feed", "1.6.1", ' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
