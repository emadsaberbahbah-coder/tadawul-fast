"""release_decision_feed v1.5.1 (12 Dec 2026): a read that gets no answer is tried twice more, with longer waits.

WHY. Run 48868573911 (11 Dec 20:25 UTC, the release dispatched one minute after the evening sync ended) finished
exit 3 "layout_fault" on "TimeoutError: The read operation timed out": the key-block read got no answer, the one
retry came 5 s later and got none either, and nothing was released for 110 minutes. A workbook that has just taken
a sync's writes can be busy for minutes.

Pinned here:
  T1 the rule: a time-out gets two retries, after 30 s and 60 s; the quota answer and every other fault are as before
  T2 the waits are the ones every other reader of the workbook uses (scripts/sheets_quota.READ_WAITS)
  T3 the base wait set to 0 still means "do not wait" (the suite's own setting), and never for the quota answer
  T4 the release read: two time-outs, then a clean read, releases; the waits asked for are 30 and 60
  T5 the supersede read: the same; three time-outs in a row fail closed with no write
  T6 a fault that is not a time-out keeps one retry
  T7 version, header and pins

Offline fakes only (the harness of tests/test_release_decision_feed.py).
Run: pytest -q tests/test_release_read_timeout_v151.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import release_decision_feed as R  # noqa: E402
from scripts import sheets_quota  # noqa: E402
from tests import test_release_decision_feed as T  # noqa: E402

TIMEOUT = TimeoutError("The read operation timed out")


def quota_fault():
    e = Exception("<HttpError 429 when requesting x returned \"Quota exceeded for quota metric 'Read requests'\">")
    e.resp = SimpleNamespace(status=429)
    return e


class Flaky(T.GoogleValues):
    """The key-block read fails `times` times with `fault`, then answers."""

    def __init__(self, *a, fault=TIMEOUT, times=2, **k):
        super().__init__(*a, **k)
        self.fault, self.left, self.asked = fault, times, 0

    def get(self, **kwargs):
        if kwargs["range"] == T.final.KEY_RANGE:
            self.asked += 1
            if self.left > 0:
                self.left -= 1
                raise self.fault
        return super().get(**kwargs)


def release(ctx, service, nap):
    """Ctx.release of the harness, with the sleep the release read waits with."""
    return asyncio.run(R.run("synthetic-sheet", T.SOURCE, mode="release", service=service, now_utc=ctx.clock["now"],
                             inflight=ctx.inflight, provenance=ctx.provenance, finalize=None, settle_sleep=nap))


# ----------------------------------------------------------------------------- T1
@pytest.mark.parametrize("fault", [TIMEOUT, TimeoutError("timed out"), Exception("The read operation timed out"),
                                   type("ReadTimeout", (Exception,), {})("no answer in 60 s")])
def test_t1_a_time_out_gets_two_retries(fault, monkeypatch):
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    assert R._is_timeout_fault(fault) and R.is_transient_read_fault(fault)
    assert [R.may_retry_read(fault, n) for n in (0, 1, 2, 3)] == [True, True, False, False]
    assert [R.read_retry_wait(fault, n) for n in (1, 2)] == [30.0, 60.0]
    assert R.read_retry_wait(fault) == 30.0                                   # the first retry when none is named
    assert R.read_retry_wait(fault, 3) == 60.0 and R.read_retry_wait(fault, 0) == 30.0   # out of range: the nearest


def test_t1_every_other_fault_is_as_before(monkeypatch):
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    quota, reset = quota_fault(), ConnectionError("connection reset by peer")
    five = Exception("HttpError 503")
    five.resp = SimpleNamespace(status=503)
    assert not R._is_timeout_fault(quota) and not R._is_timeout_fault(reset) and not R._is_timeout_fault(five)
    assert [R.may_retry_read(quota, n) for n in (0, 1, 2)] == [True, True, False]
    assert [R.read_retry_wait(quota, n) for n in (1, 2)] == [65.0, 65.0]
    for other in (reset, five):
        assert [R.may_retry_read(other, n) for n in (0, 1)] == [True, False]
        assert [R.read_retry_wait(other, n) for n in (1, 2)] == [5.0, 5.0]
    for never in (ValueError("key block layout"), PermissionError("403 caller does not have permission"), KeyError("x")):
        assert not R.may_retry_read(never, 0) and not R._is_timeout_fault(never)
    assert R.TIMEOUT_RETRIES == 2 and R.QUOTA_RETRIES == 2


# ----------------------------------------------------------------------------- T2
def test_t2_the_waits_are_the_shared_readers_waits():
    assert R.TIMEOUT_WAITS == sheets_quota.READ_WAITS == (30.0, 60.0)
    assert len(R.TIMEOUT_WAITS) == R.TIMEOUT_RETRIES
    assert [sheets_quota.wait_for_read(TIMEOUT, n) for n in (1, 2)] == [R.read_retry_wait(TIMEOUT, n) for n in (1, 2)]
    # both waits and three bounded reads fit the release job's own limit
    wf = (ROOT / ".github/workflows/release_decision_feed.yml").read_text(encoding="utf-8")
    assert "timeout-minutes: 30" in wf and sum(R.TIMEOUT_WAITS) < 30 * 60 / 4


# ----------------------------------------------------------------------------- T3
def test_t3_a_base_of_zero_still_means_do_not_wait(monkeypatch):
    monkeypatch.setenv(R.READ_RETRY_ENV, "0")
    assert [R.read_retry_wait(TIMEOUT, n) for n in (1, 2)] == [0.0, 0.0]
    assert R.read_retry_wait(quota_fault()) == 65.0                           # the quota minute is never skipped
    monkeypatch.setenv(R.READ_RETRY_ENV, "45")                                # clamped to 30: the base is the floor
    assert [R.read_retry_wait(TIMEOUT, n) for n in (1, 2)] == [30.0, 60.0]
    monkeypatch.setenv(R.READ_RETRY_ENV, "2")
    assert [R.read_retry_wait(TIMEOUT, n) for n in (1, 2)] == [30.0, 60.0]
    assert R.read_retry_wait(ConnectionError("x")) == 2.0


# ----------------------------------------------------------------------------- T4
def test_t4_the_release_read_survives_two_time_outs(monkeypatch, tmp_path):
    ctx = T.setup(monkeypatch, tmp_path)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)                       # the workflow's own setting: 5 s base
    slept = []

    async def nap(seconds):
        slept.append(seconds)
    service = Flaky(times=2)
    service.rows[3][11:13] = [T.final.KEY, T.W0_VETO]
    result = release(ctx, service, nap)
    assert result["outcome"] == "released" and result["exit_code"] == 0
    assert result["read_retries"] == 2 and "timed out" in result["read_retried"]
    assert slept[:2] == [30.0, 60.0] and service.left == 0


def test_t4_three_time_outs_end_the_release_read(monkeypatch, tmp_path):
    ctx = T.setup(monkeypatch, tmp_path)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    slept = []

    async def nap(seconds):
        slept.append(seconds)
    service = Flaky(times=3)
    service.rows[3][11:13] = [T.final.KEY, T.W0_VETO]
    result = release(ctx, service, nap)
    assert result["exit_code"] == 3 and result["outcome"] == "layout_fault"
    assert result["reasons"] == ["layout_or_read_failed"] and "timed out" in result["fatal"]
    assert result["read_retries"] == 2 and slept == [30.0, 60.0] and service.asked == 3
    assert ctx.updates(service) == []                                         # nothing was written


# ----------------------------------------------------------------------------- T5
def test_t5_the_supersede_read_survives_two_time_outs(monkeypatch, tmp_path):
    ctx, _ = T.released(monkeypatch, tmp_path)
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    service = Flaky(times=2)
    service.rows[3][11:13] = [T.final.KEY, T.W2_VALUE]
    slept = []
    result = R.supersede("synthetic-sheet", T.CURRENT_RUN, attempt="1", service=service,
                         now_utc=ctx.clock["now"], read_sleep=slept.append)
    assert result["exit_code"] == 0 and result["read_retries"] == 2 and slept == [30.0, 60.0]
    service = Flaky(times=3)                                                  # three in a row: fail closed, no write
    service.rows[3][11:13] = [T.final.KEY, T.W2_VALUE]
    slept = []
    result = R.supersede("synthetic-sheet", T.CURRENT_RUN, attempt="1", service=service,
                         now_utc=ctx.clock["now"], read_sleep=slept.append)
    assert result["exit_code"] == 3 and result["reasons"] == ["layout_or_read_failed"] and slept == [30.0, 60.0]
    assert result["read_retries"] == 2 and service.asked == 3 and ctx.updates(service) == []


# ----------------------------------------------------------------------------- T6
def test_t6_a_dropped_connection_keeps_one_retry(monkeypatch, tmp_path):
    ctx, _ = T.released(monkeypatch, tmp_path)
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    service = Flaky(fault=ConnectionError("connection reset by peer"), times=2)
    service.rows[3][11:13] = [T.final.KEY, T.W2_VALUE]
    slept = []
    result = R.supersede("synthetic-sheet", T.CURRENT_RUN, attempt="1", service=service,
                         now_utc=ctx.clock["now"], read_sleep=slept.append)
    assert result["exit_code"] == 3 and result["read_retries"] == 1 and slept == [5.0] and service.asked == 2
    service = Flaky(fault=quota_fault(), times=2)                             # the quota answer: two retries, 65 s
    service.rows[3][11:13] = [T.final.KEY, T.W2_VALUE]
    slept = []
    result = R.supersede("synthetic-sheet", T.CURRENT_RUN, attempt="1", service=service,
                         now_utc=ctx.clock["now"], read_sleep=slept.append)
    assert result["exit_code"] == 0 and slept == [65.0, 65.0]


# ----------------------------------------------------------------------------- T7
def test_t7_version_header_and_pins():
    doc = R.__doc__ or ""
    assert R.SCRIPT_VERSION == "1.5.1" and "VERSION 1.5.1 (2026-12-12)" in doc
    assert "VERSION 1.5.0 (2026-12-11)" in doc                                # the history stays
    assert '("release_decision_feed", "1.5.1", "gated audited decision-feed release (P0-1)")' in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert asyncio.iscoroutinefunction(R.run)                                 # the release read waits with its own sleep
