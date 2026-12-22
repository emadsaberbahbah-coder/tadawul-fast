"""release_decision_feed v1.6.0 (23 Dec 2026): the last read before the write is tried again too.

WHY. On 22 Dec two accepted releases ended "compare_and_set_read_failed" on the Sheets per-minute quota answer; the
run's first read waits that answer out, the read just before the write did not.

  W1 a quota answer, a time-out and a dropped connection are waited out as on the first read, then released ONCE
  W2 a fault that lasts, or is not transient, is refused with no write, after no more tries than the first read gets
  W3 after a wait a run in flight, or a probe that cannot say, defers with no write
  W4 after a wait a window that has ended is refused with no write
  W5 a cell that changed while waiting is refused: the compared values are those of the first read
  W6 a write or a readback that fails is never tried again
  W8 the clock is read again after the comparison read, on every try; 'issued' is that moment and the expiry never moves
  W9 after a wait the strict audits are passed again, on the same receipts
  W10 after a wait the source run is looked up again, with the same attempt
  W11 in automatic mode the comparison read still names the same single source, on every try
  W12 a run that starts during the new audits defers
  W13 the last look is not after the last second at which both audits would still pass; W14 a failed write reports what it tried
  W16 a name that is stamped too far ahead at the audit does not extend it: the first break counts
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
    assert out["exit_code"] in (1, 2, 3) and out["outcome"] == "not_accepted" and not out["released"] and not out["accepted"]
    assert ctx.updates(service) == [] and service.asked == 2


@pytest.mark.parametrize("ahead,writes", [(timedelta(seconds=-1), 1), (timedelta(0), 0), (timedelta(seconds=1), 0)])
@pytest.mark.parametrize("retry", [False, True])
def test_w8_the_clock_is_read_again_after_the_comparison_read(ctx, ahead, writes, retry):
    """ChatGPT P1-3 on 62044994: the comparison read may end after the expiry. On the first try as on a later one."""
    ctx.clock["now"] = T.ANCHOR + timedelta(minutes=R.RELEASE_TTL_MIN, seconds=-60)
    service = LateFault(quota(), 1 if retry else 0)
    plain = service.get

    def slow(**kwargs):
        got = plain(**kwargs)
        if kwargs["range"] == T.final.KEY_RANGE and service.asked == (3 if retry else 2):
            ctx.clock["now"] = T.ANCHOR + timedelta(minutes=R.RELEASE_TTL_MIN) + ahead
        return got
    service.get = slow
    out, _ = release(ctx, service)
    assert len(ctx.updates(service)) == writes and out["released"] is bool(writes)
    if writes:
        cell = service.rows[3][12]
        assert R.t_stamp(ctx.clock["now"]) in cell and "issued=" + R.t_stamp(ctx.clock["now"]) in cell and out["value"] == cell
        assert "expires=" + R.t_stamp(T.ANCHOR + timedelta(minutes=R.RELEASE_TTL_MIN)) in cell         # the expiry never moves
        assert R.sweep_reason(cell, ctx.clock["now"]) is None
    else:
        assert out["reasons"] == ["release_window_ended"] and out["exit_code"] == 3 and service.rows[3][12] == T.W0_VETO


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("late,writes", [(0, 1), (1, 0), (2, 0)])
def test_w13_the_evidence_may_not_pass_its_age_before_the_write(ctx, late, writes, retry):
    """ChatGPT P1 on 84fa5a21: accepted a second before a market page is 30 hours old, written a second after."""
    edge = T.NOW + timedelta(seconds=5 + (65 if retry else 0))                             # its last good second

    def grids():
        sources, portfolio, top10 = T.current_publication_grids()
        row = next(r for r in sources if r[0] == "Global_Markets")
        row[1] = (edge - timedelta(hours=30)).astimezone(T.RIYADH).strftime("%Y-%m-%d %H:%M:%S")
        return sources, portfolio, top10
    ctx.grids = grids
    service = LateFault(quota(), 1 if retry else 0)
    plain = service.get

    def slow(**kwargs):
        got = plain(**kwargs)
        if kwargs["range"] == T.final.KEY_RANGE and service.asked == (3 if retry else 2):
            ctx.clock["now"] = edge + timedelta(seconds=late)
        return got
    service.get = slow
    out, _ = release(ctx, service)
    assert len(ctx.updates(service)) == writes, out["reasons"]
    assert out["reasons"] == ([] if writes else ["evidence_expired"]) or writes


@pytest.mark.parametrize("said,why", [(None, "evidence_deadline_unknown"), ("not a time", "evidence_deadline_unknown"), ("past", "evidence_expired")])
def test_w13_an_audit_that_does_not_say_is_refused(ctx, said, why, monkeypatch):
    plain = T.final.run

    async def run(*a, **k):
        assert k["ahead_s"] == R.EVIDENCE_AHEAD_S
        got = await plain(*a, **k)
        assert got["good_through"] == (T.NOW + timedelta(seconds=900)).isoformat()
        return dict(got, good_through=(T.NOW - timedelta(seconds=1)).isoformat() if said == "past" else said)
    monkeypatch.setattr(T.final, "run", run)
    service = LateFault(quota(), 0)
    out, _ = release(ctx, service)
    assert out["outcome"] == "refused" and out["reasons"] == [why] and ctx.updates(service) == [] and out["value"] is None


def test_w14_a_failed_write_reports_what_it_tried(ctx):
    """ChatGPT P2 on 84fa5a21: after a wait the report still gave the value composed before it."""
    service = LateFault(quota())
    service.write_error = True

    def later():
        ctx.clock["now"] = ctx.clock["now"] + timedelta(seconds=65)
    out, _ = release(ctx, service, on_wait=later)
    sent = [u["body"]["values"][0][1] for u in ctx.updates(service)]
    assert out["outcome"] == "release_unconfirmed" and out["attempted_value"] == sent[0] and out["value"] is None
    assert "issued=" + R.t_stamp(T.NOW + timedelta(seconds=65)) in sent[0]


def test_w15_the_deadline_is_the_last_second_that_passes():
    from datetime import datetime, timezone
    from scripts.audit_full_refresh_coverage import deadline
    t0 = datetime(2026, 7, 31, tzinfo=timezone.utc)
    for last in (0, 1, 59, 449, 450, 451, 899, 900, 5000):
        asked = []

        def passes(at):
            asked.append(at)
            return at <= t0 + timedelta(seconds=last)
        assert deadline(passes, t0, 900) == t0 + timedelta(seconds=min(last, 900)) and len(asked) <= 12
    assert deadline(lambda at: False, t0, 0) == t0


def test_w9_the_strict_audits_are_passed_again_after_a_wait(ctx):
    """ChatGPT P1-1 on 62044994: evidence can pass its age, or a cockpit start again, while the run waits."""
    from tests import test_release_render_hold as H

    def aged():
        ctx.clock["now"] = ctx.clock["now"] + timedelta(hours=30)

    board = H.Board(running=0)
    ctx.grids = board

    def starts_again():
        board.running = 99
    for change in (aged, starts_again):
        ctx.clock["now"] = T.NOW
        service = LateFault(quota())
        out, _ = release(ctx, service, on_wait=change)
        assert out["outcome"] == "not_accepted" and ctx.updates(service) == [] and service.asked == 2 and out["reasons"], change
        assert service.rows[3][12] == T.W0_VETO and out["accepted"] is False


def test_w9_other_receipts_than_those_accepted_are_refused(ctx, monkeypatch):
    first = R.release_window
    seen = []

    def moved(result, now):
        window, why = first(result, now)
        seen.append(1)
        return (dict(window, t10_at=window["t10_at"] + timedelta(minutes=1)) if len(seen) > 1 else window), why
    monkeypatch.setattr(R, "release_window", moved)
    service = LateFault(quota())
    out, _ = release(ctx, service)
    assert out["outcome"] == "not_accepted" and out["reasons"] == ["evidence_changed"] and ctx.updates(service) == []


@pytest.mark.parametrize("change,outcome,reasons", [
    ({"run_attempt": 2}, "refused", ["source_changed"]), ({"status": "in_progress"}, "refused", ["source_not_completed"]),
    ("no answer", "deferred", ["provenance_unavailable"])])
def test_w10_the_source_run_is_looked_up_again(ctx, change, outcome, reasons):
    """ChatGPT P1-2 on 62044994."""
    waited, plain = [], ctx.provenance

    def provenance(source):
        if waited and change == "no answer":
            raise RuntimeError("no answer")
        return T.provenance_ok(source, run=change) if waited else plain(source)
    ctx.provenance = provenance
    service = LateFault(quota())
    out, _ = release(ctx, service, on_wait=lambda: waited.append(1))
    assert out["outcome"] == outcome and out["reasons"] == reasons and ctx.updates(service) == [] and service.asked == 2


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("block", [None, [["TFB Feed Global_Markets", "FULL | run=90002"]], [], [["TFB Feed Global_Markets", "FULL | run=90001 | run=90002"]],
                                   [["TFB Feed Global_Markets", "FULL | run=90001"]] * 2])
def test_w11_in_automatic_mode_the_comparison_read_still_names_the_source(ctx, block, retry):
    """ChatGPT P1-2 on 62044994: another run, no key, two runs in one value, the key twice."""
    service = LateFault(quota(), 1 if retry else 0)
    put = lambda rows: [service.rows[r].__setitem__(slice(11, 13), (rows + [["", ""]] * 2)[r - 5]) for r in (5, 6)]  # noqa: E731
    put([["TFB Feed Global_Markets", "FULL | run=90001"]])
    plain = service.get

    def get(**kwargs):
        if kwargs["range"] == T.final.KEY_RANGE and block is not None and service.asked == (2 if retry else 1):
            put(block)
        return plain(**kwargs)
    service.get = get
    waits = []

    async def nap(seconds):
        waits.append(seconds)
    out = asyncio.run(R.run("synthetic-sheet", "auto", mode="release", service=service, now_utc=lambda: ctx.clock["now"],
                            inflight=ctx.inflight, provenance=ctx.provenance, settle_sleep=nap))
    assert out["source_run_id"] == T.SOURCE and len(waits) == int(retry)
    if block is None:
        assert out["outcome"] == "released" and len(ctx.updates(service)) == 1
    else:
        assert out["outcome"] == "refused" and ctx.updates(service) == []
        assert out["reasons"] == (["compare_and_set_read_failed"] if len(block) == 2 else ["source_changed"])   # a key twice is no layout


def test_w12_a_run_that_starts_during_the_new_audits_defers(ctx):
    calls = []

    def inflight():
        calls.append(1)
        return [{"id": 7, "status": "in_progress"}] if len(calls) == 4 else []             # 1 accept, 2 before the write, 3 after the wait
    service = LateFault(quota())
    out, _ = release(ctx, service, inflight=inflight)
    assert len(calls) == 4 and out["outcome"] == "deferred" and ctx.updates(service) == [] and service.asked == 2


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


def _coverage(ages, monkeypatch, min_fresh=95, ahead=900):
    """The real coverage audit of one page whose names were acquired `ages` seconds ago (below zero: ahead)."""
    from datetime import datetime, timezone
    from scripts import audit_full_refresh_coverage as cov
    now = datetime(2026, 7, 30, 8, 0, 0, tzinfo=timezone.utc)
    head = ["Symbol", "Name", "Current Price", "Last Updated (UTC)", "Data Provider"]
    grid = [head, *[["QQ%05d.US" % i, "Name", 50, (now - timedelta(seconds=a)).isoformat(), "eodhd"] for i, a in enumerate(ages)]]
    rule = cov.Rule("Global_Markets", len(ages), 30, min_fresh, 99, 95)

    async def read(_reader, _sid, page, _limit):
        return grid if page == "Global_Markets" else []
    monkeypatch.setattr(cov, "read", read)
    registry = SimpleNamespace(SCHEMA_VERSION="t", get_sheet_headers=lambda _p: head)
    go = lambda at, ahead_s: asyncio.run(cov.run("sheet-id-long-enough", reader=object(), registry=registry, now=at, policy_rules=[rule], ahead_s=ahead_s))  # noqa: E731
    first = go(now, ahead)
    good = (datetime.fromisoformat(first.good_through) - now).total_seconds() if first.good_through else None
    return first.code, good, lambda s: go(now + timedelta(seconds=s), 0).code


def test_w16_a_name_stamped_ahead_does_not_extend_the_audit(monkeypatch):
    h = 3600
    code, good, later = _coverage([0] * 6186 + [30 * h - 5] + [-970] + [31 * h] * 324, monkeypatch)
    assert (code, good) == (0, 5.0) and later(5) == 0 and later(6) != 0 and later(70) == 0          # it would pass again: not one interval


def test_w16_against_every_second(monkeypatch):
    import random
    rng, seen = random.Random(16), set()
    for _n in range(25):
        n = 20
        ages = [rng.choice([0, 30 * 3600 - rng.randrange(0, 60), 30 * 3600 - rng.randrange(0, 60), -900 - rng.randrange(1, 60), 40 * 3600]) for _ in range(n)]
        code, good, later = _coverage(ages, monkeypatch, min_fresh=rng.choice([30, 50, 60]), ahead=60)
        if code:
            assert good is None
            continue
        first_break = next((s for s in range(61) if later(s)), 61)
        assert good <= first_break - 1
        if not any(a < -900 for a in ages):
            assert good == first_break - 1
        seen.add(good == 60)
    assert seen == {True, False}
