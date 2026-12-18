"""paper_recommendations 1.2.3: a frozen benchmark return contradicted by a later verified halt.

Synthetic only. Reuses ChatGPT's lifecycle fixture (tests/test_paper_lifecycle_45b.py).
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_lifecycle_45b import ENTRY, EXIT, SPY, SYM, collect, pr, series  # noqa: E402

RSP = "RSP.US"


def _closed_with_benchmarks():
    stock = {SYM: series((ENTRY, 100), (EXIT, 110))}
    bench = {SPY: series((ENTRY, 100), (EXIT, 104)), RSP: series((ENTRY, 100), (EXIT, 103))}
    prior = collect(dict(stock, **bench))
    assert prior[0]["state"] == "closed"
    assert prior[0]["spy"] == pytest.approx(.04) and prior[0]["rsp"] == pytest.approx(.03)
    return stock, prior


@pytest.mark.parametrize("day", ["entry", "exit"])
def test_a_later_halt_at_a_frozen_benchmark_endpoint_withdraws_it(day):
    stock, prior = _closed_with_benchmarks()
    halted = ENTRY if day == "entry" else EXIT
    r, = collect(stock, {SPY: series((halted, 0))}, old=prior)
    assert r["state"] == "closed" and r["gross"] == pytest.approx(.10)          # the stock itself is untouched
    assert r.get("spy") is None and r.get("excess_spy") is None and r.get("spy_source") is None
    assert {"benchmark_conflict", "stored_conflict", "spy_missing"} <= set(r["flags"])
    assert r["rsp"] == pytest.approx(.03) and r["excess_rsp"] is not None      # the other benchmark stands
    # the halt is remembered: a later source with a clean bar cannot bring the return back
    again, = collect(dict(stock, **{SPY: series((ENTRY, 100), (EXIT, 104))}), old=[r])
    assert again.get("spy") is None and "benchmark_conflict" in again["flags"]


def test_a_halt_off_the_endpoints_leaves_the_frozen_benchmark_alone():
    stock, prior = _closed_with_benchmarks()
    r, = collect(stock, {SPY: series(("2026-11-16", 0))}, old=prior)
    assert r["spy"] == pytest.approx(.04) and "benchmark_conflict" not in r["flags"]


def test_a_carry_with_no_new_evidence_is_unchanged():
    stock, prior = _closed_with_benchmarks()
    r, = collect(stock, old=prior)
    assert r["spy"] == pytest.approx(.04) and r["rsp"] == pytest.approx(.03)
    assert "benchmark_conflict" not in r["flags"] and "stored_conflict" not in r["flags"]
