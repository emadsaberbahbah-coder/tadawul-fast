"""Offline review of f9ed2deb4601845ca72ac132898a98eebdfa294b (R17).

Put beside test_sel_q4_seal.py. No credentials, network, real time or returns.
python -m pytest -q tests/test_sel_q4_seal_review_f9ed2deb.py
"""
import datetime as dt
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_sel_q4_seal as fx  # noqa: E402

sq = fx.sq
MORNING = ("777002", 1)
FORMATION = "2026-12-21"


def evening():
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    assert fx.run_at(store, fx.good(), clock, fx.EVENING)[0] == 0
    assert [r["status"] for r in store.t[sq.TABLE_CAPTURES]] == ["complete"]
    return store, clock


def assert_good_seal(store, log):
    assert [(r["formation_date"], r["status"]) for r in store.t[sq.TABLE_SEALS]] == [
        (FORMATION, "VALID_ACTIVE")
    ], log
    assert len(store.t[sq.TABLE_MEMBERS]) == 20
    assert len(store.t[sq.TABLE_CAPTURES]) == 1
    assert not store.t[sq.TABLE_DISCREPANCIES]


def test_control_without_chain():
    store, clock = evening()
    rc, log = fx.run_at(store, fx.good(), clock, "2026-12-22T14:00:00Z")
    assert_good_seal(store, log)
    assert rc == 0


@pytest.mark.parametrize("start,states", [
    ("14:00:00", ["in_progress"]),  # 09:00 NY, full wait ends at the open
    ("14:25:00", ["in_progress"] * 9 + ["completed"]),  # 09:25, reaches two-minute guard
])
def test_closed_capture_window_must_not_delay_a_due_seal(start, states):
    store, clock = evening()
    src = fx.chained([{"id": int(MORNING[0]), "status": s} for s in states])
    slept = []
    rc, log = fx.run_chained(store, src, clock, f"2026-12-22T{start}Z", MORNING, slept)
    assert_good_seal(store, log)
    assert rc == 0 and src.reads == 0 and not slept


@pytest.mark.parametrize("when", [fx.SEAL_AT, "2026-12-22T12:29:55Z"])
def test_github_outage_does_not_skip_sealing(monkeypatch, when):
    # A post-cut outage, or an in-flight pre-cut request failing just after cutoff.
    store, clock = evening()
    clock.set(when)
    monkeypatch.setenv("TFB_SEL_Q4_SEAL", "on")
    src = fx.chained([{}])
    calls = []

    def unavailable(run_id):
        calls.append(run_id)
        clock.t += dt.timedelta(seconds=6)
        raise RuntimeError("GitHub answered HTTP 503")

    src.run_status = unavailable
    rc = sq.main(["--write", "--after-run", MORNING[0], "--after-attempt", "1"],
                 store=store, source=src, now_fn=clock, sleep=lambda s: pytest.fail("unexpected sleep"))
    assert_good_seal(store, "a failed status request must not suppress a due seal")
    assert src.reads == 0
    if calls:
        assert rc != 0  # surface a real upstream error after saving the independent seal


def test_cutoff_crossed_in_poll_loop():
    store, clock = evening()
    src = fx.chained([{"id": int(MORNING[0]), "status": "in_progress"}])
    slept = []
    rc, log = fx.run_chained(store, src, clock, "2026-12-22T12:29:55Z", MORNING, slept)
    assert_good_seal(store, log)
    assert rc == 0 and src.reads == 0
    assert sum(slept) <= 5, "polling continued after the 07:30 NY capture cutoff"


def test_late_completion_after_network_latency_cannot_authorize_capture():
    # Each status GET takes 1s. With fixed 20s sleeps, poll 86 ends at
    # +1786s and the next poll returns completed at +1807s, past 1800s.
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    src = fx.chained([{}])
    deadline = clock() + dt.timedelta(seconds=sq.AFTER_RUN_WAIT_S)

    def status(run_id):
        clock.t += dt.timedelta(seconds=1)
        state = "completed" if clock() > deadline else "in_progress"
        return dict(fx.RUN, status=state)

    src.run_status = status
    rc, log = fx.run_chained(store, src, clock, fx.EVENING, (fx.RUN_ID, 1), [])
    assert src.reads == 0 and not store.t[sq.TABLE_CAPTURES], log
    assert rc == 0 and "UPSTREAM_NOT_COMPLETE" in log


def test_valid_chained_completion_before_cut():
    clock = fx.FakeClock(fx.EVENING)
    store = fx.FakeStore(clock)
    src = fx.chained([{"status": "in_progress"}, {"status": "completed"}])
    rc, log = fx.run_chained(store, src, clock, fx.EVENING, (fx.RUN_ID, 1), [])
    assert rc == 0 and src.reads == 2, log
    assert [r["status"] for r in store.t[sq.TABLE_CAPTURES]] == ["complete"]
