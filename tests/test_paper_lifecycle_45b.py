"""Independent P1 checks for 45b4e3e6. In-memory prices and fabricated weekly signals.

Copy to tests/ and run python -m pytest -q tests/test_paper_lifecycle_45b.py.
The no_bars expiry and non-trading cases express the proposed overlap and pricing rules.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import paper_recommendations as pr  # noqa: E402


SYM = "ZQX.US"
SPY = "SPY.US"
WEEKS = [("2026-10-30", "2026-11-02"), ("2026-11-06", "2026-11-09"),
         ("2026-11-13", "2026-11-16"), ("2026-11-20", "2026-11-23"),
         ("2026-11-27", "2026-11-30"), ("2026-12-04", "2026-12-07")]
ENTRY, EXIT = WEEKS[0][1], WEEKS[4][1]
MARK = "2026-11-16"


def series(*pairs):
    # A zero price in the fixture denotes a zero-volume bar with a positive last close.
    return pr.Bars([dict(date=d, open=p or 100, close=p or 100, adj_close=p or 100,
                         volume=1000 if p else 0) for d, p in pairs])


def collect(deep, hist=None, old=None, asof=EXIT, picks=(0,)):
    form = [dict(formation=f, entry=e, status="final", origin="replay", new=0,
                 reselected=0, blocked=0, names=[(SYM, pr.PAGES[0])] if i in picks else [])
            for i, (f, e) in enumerate(WEEKS) if e <= asof]
    stored = {r["episode_id"]: r for r in pr.episode_rows(old or [], "memory")}
    return pr.ledger(form, WEEKS, pr.make_resolver(deep, hist or {}, asof, WEEKS, stored))


def test_verified_unfilled_allows_another_signal():
    rows = collect({SYM: series((ENTRY, 0), (MARK, 90))}, asof=MARK, picks=(0, 2))
    assert [r["state"] for r in rows] == ["unfilled", "open"]


def test_missing_entry_and_missing_exit_cannot_be_released_by_age():
    # No evidence of either endpoint for the original trade, then another signal after week four.
    later = WEEKS[5][1]
    rows = collect({SYM: series((later, 90))}, asof=later, picks=(0, 5))
    assert [(r["state"], r["blocked"]) for r in rows] == [("no_bars", 1)]


def test_missing_benchmark_backfill_uses_archived_net():
    old = collect({SYM: series((ENTRY, 100), (EXIT, 110))})
    fresh = {SYM: series((ENTRY, 100), (EXIT, 50)), SPY: series((ENTRY, 100), (EXIT, 101))}
    r, = collect(fresh, old=old)
    assert "stored_conflict" in r["flags"]
    assert r["net"] == old[0]["net"]
    assert r["excess_spy"] == pytest.approx(r["net"] - r["spy"])


def test_archived_outcome_can_gain_a_benchmark_even_after_rotation():
    old = collect({SYM: series((ENTRY, 100), (EXIT, 110))})
    r, = collect({SPY: series((ENTRY, 100), (EXIT, 101))}, old=old)
    assert r["state"] == "closed" and r["net"] == old[0]["net"]
    assert r.get("spy") == pytest.approx(.01)


def test_conflict_flag_does_not_disappear_on_identical_rerun():
    deep = {SYM: series((ENTRY, 100), (EXIT, 110))}
    hist = {SYM: series((ENTRY, 100), (EXIT, 80))}
    old = collect(deep, hist)
    assert "source_conflict" in old[0]["flags"]
    r, = collect(deep, hist, old)
    assert "source_conflict" in r["flags"]


def test_current_single_source_mark_wins_over_stale_partial_deep():
    deep = {SYM: series((ENTRY, 100))}
    hist = {SYM: series((ENTRY, 50), (MARK, 55))}
    r, = collect(deep, hist, asof=MARK)
    assert (r["source"], r["marked_on"]) == ("research", MARK)
    assert r["gross"] == pytest.approx(.10)
    assert "source_conflict" not in r["flags"]


def test_benchmark_must_not_fall_through_explicit_zero_volume():
    deep = series((ENTRY, 0), (EXIT, 110))
    hist = series((ENTRY, 50), (EXIT, 55))
    v, _, _ = pr.bench_return((("deep", deep), ("research", hist)), ENTRY, EXIT, False)
    assert v is None


def test_previous_confirmed_entry_survives_source_rotation():
    prior = collect({SYM: series((ENTRY, 100), (MARK, 110))}, asof=MARK)
    assert prior[0]["state"] == "open"
    r, = collect({}, old=prior, asof=EXIT)
    assert r["state"] == "exit_unpriced"
    assert r["entry_px"] == pytest.approx(100)
