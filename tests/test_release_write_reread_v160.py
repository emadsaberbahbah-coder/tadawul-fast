"""release_decision_feed v1.6.0 (23 Dec 2026): the last read before the write is tried again too.

WHY. On 22 Dec two accepted releases ended "compare_and_set_read_failed" on the Sheets per-minute quota answer; the
run's first read waits that answer out, the read just before the write did not.

  W1 a quota answer, a time-out and a dropped connection are waited out as on the first read, then released ONCE
  W2 a fault that lasts, or is not transient, is refused with no write, after no more tries than the first read gets
  W3 after a wait a run in flight, or a probe that cannot say, defers with no write
  W4 after a wait a window that has ended is refused with no write
  W5 a cell that changed while waiting is refused: the compared values are those of the first read
  W6 a write or a readback that fails is never tried again
  W7 a run with no fault reads and writes as before; version, pins, CI

Offline fakes only. Run: pytest -q tests/test_release_write_reread_v160.py
"""
from __future__ import annotations

import asyncio
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import release_decision_feed as R  # noqa: E402
from tests import test_release_decision_feed as T  # noqa: E402

TIMEOUT = TimeoutError("The read operation timed out")
DROPPED = ConnectionError("connection reset by peer")


def quota():
    e = Exception("<HttpError 429 when requesting x returned \"Quota exceeded for quota metric 'Read requests'\">")
    e.resp = SimpleNamespace(status=429)
    return e


class LateFault(T.GoogleValues):
    """The key block is read once; the reads after it fail `times` times with `fault`."""

    def __init__(self, fault, times=1, **k):
        super().__init__(**k)
        self.fault, self.left, self.asked = fault, times, 0
        self.rows[3][11:13] = [T.final.KEY, T.W0_VETO]

    def get(self, **kwargs):
        if kwargs["range"] == T.final.KEY_RANGE:
            self.asked += 1
            if self.asked > 1 and self.left > 0:
                self.left -= 1
                raise self.fault
        return super().get(**kwargs)


@pytest.fixture
def ctx(tmp_path, monkeypatch):
    out = T.setup(monkeypatch, tmp_path)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    return out


def release(ctx, service, *, on_wait=None, inflight=None):
    """(result, waits asked for); `on_wait` runs during each wait."""
    waits = []

    async def nap(seconds):
        waits.append(seconds)
        if on_wait:
            on_wait()

    out = asyncio.run(R.run("synthetic-sheet", T.SOURCE, mode="release", service=service,
                            now_utc=lambda: ctx.clock["now"], inflight=inflight or ctx.inflight,
                            provenance=ctx.provenance, finalize=None, settle_sleep=nap))
    return out, waits


@pytest.mark.parametrize("fault,times,waits", [(quota(), 1, [65.0]), (quota(), 2, [65.0, 65.0]), (TIMEOUT, 2, [30.0, 60.0]),
                                               (DROPPED, 1, [5.0])])
def test_w1_a_passing_fault_is_waited_out_and_released_once(ctx, fault, times, waits):
    service = LateFault(fault, times)
    out, slept = release(ctx, service)
    assert out["outcome"] == "released" and out["exit_code"] == 0 and slept == waits
    assert out["write_read_retries"] == times and "publication_error" not in out
    assert len(ctx.updates(service)) == 1 and service.rows[3][12] == T.W2_VALUE


@pytest.mark.parametrize("fault,tries", [(quota(), 3), (TIMEOUT, 3), (DROPPED, 2), (PermissionError("403 no permission"), 1)])
def test_w2_a_fault_that_lasts_is_refused_with_no_write(ctx, fault, tries):
    service = LateFault(fault, 99)
    out, slept = release(ctx, service)
    assert out["exit_code"] == 3 and out["outcome"] == "refused" and out["reasons"] == ["compare_and_set_read_failed"]
    assert service.asked == 1 + tries and len(slept) == tries - 1
    assert ctx.updates(service) == [] and service.rows[3][12] == T.W0_VETO and not out["released"]


@pytest.mark.parametrize("probe_breaks", [False, True])
def test_w3_the_run_looks_again_before_each_new_try(ctx, probe_breaks):
    waited = []

    def inflight():
        if waited and probe_breaks:
            raise RuntimeError("the probe has no answer")
        return [{"id": 7, "status": "in_progress", "path": ".github/workflows/daily_sync.yml"}] if waited else ctx.inflight()

    service = LateFault(quota())
    out, slept = release(ctx, service, on_wait=lambda: waited.append(1), inflight=inflight)
    assert out["exit_code"] == 1 and out["outcome"] == "deferred" and out["deferred"] and len(slept) == 1
    assert out["reasons"] == ["probe_unavailable" if probe_breaks else "production_run_in_flight"]
    assert ctx.updates(service) == [] and service.asked == 2


def test_w4_a_window_that_ended_meanwhile_is_refused(ctx):
    def later():
        ctx.clock["now"] = ctx.clock["now"] + timedelta(minutes=R.RELEASE_TTL_MIN)

    service = LateFault(quota())
    out, _ = release(ctx, service, on_wait=later)
    assert out["exit_code"] == 3 and out["reasons"] == ["release_window_ended"]
    assert ctx.updates(service) == [] and service.asked == 2 and not out["released"]


@pytest.mark.parametrize("cell", [T.W2_VALUE, "NOT_ACTIONABLE(final_publication) | run=90001 | reason=x"])
def test_w5_a_cell_that_changed_meanwhile_is_refused(ctx, cell):
    service = LateFault(quota())

    def another_writer():
        service.rows[3][12] = cell

    out, _ = release(ctx, service, on_wait=another_writer)
    assert out["exit_code"] == 3 and out["outcome"] == "refused" and out["reasons"] == ["compare_and_set_failed"]
    assert ctx.updates(service) == [] and service.rows[3][12] == cell and service.asked == 3


def test_w6_a_write_or_a_readback_that_fails_is_never_tried_again(ctx):
    for broken in ("write", "readback"):
        service = T.GoogleValues(write_error=(broken == "write"))
        service.rows[3][11:13] = [T.final.KEY, T.W0_VETO]
        if broken == "readback":
            plain = service.get

            def get(**kwargs):
                if kwargs["range"].startswith("'_Status'!L") and kwargs["range"] != T.final.KEY_RANGE:
                    raise quota()
                return plain(**kwargs)
            service.get = get
        out, slept = release(ctx, service)
        assert out["outcome"] == "release_unconfirmed" and out["exit_code"] == 3 and slept == [], broken
        assert [u["body"]["values"][0][1] for u in ctx.updates(service)].count(T.W2_VALUE) == 1, broken


def test_w7_no_fault_no_change_and_the_pins(ctx):
    service = LateFault(quota(), 0)
    out, slept = release(ctx, service)
    assert out["outcome"] == "released" and slept == [] and service.asked == 2 and "write_read_retries" not in out
    assert R.SCRIPT_VERSION == "1.6.0" and "VERSION 1.6.0 (2026-12-23)" in R.__doc__ and "VERSION 1.5.1 (2026-12-12)" in R.__doc__
    assert '("release_decision_feed", "1.6.0", ' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_release_write_reread_v160.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
