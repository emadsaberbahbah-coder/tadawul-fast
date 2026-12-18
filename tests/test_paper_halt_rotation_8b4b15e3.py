"""Synthetic evidence-rotation checks for PR 1287, 8b4b15e3.

Copy beside tests/test_paper_lifecycle_45b.py. A hard reconciliation stop
is acceptable for contradictory input. No external services or real prices.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_lifecycle_45b import (  # noqa: E402
    ENTRY, EXIT, MARK, SPY, SYM, WEEKS, collect, pr, series,
)

LATER = WEEKS[5][1]


@pytest.mark.parametrize("confirmed", [True, False])
def test_exit_halt_survives_missing_entry_and_later_backfill(confirmed):
    prior = collect({SYM: series((ENTRY, 100))} if confirmed else {}, asof=MARK)
    assert prior[0]["state"] == ("open" if confirmed else "no_bars")
    try:
        # No current source still has the entry. We do have the exit halt.
        gap = collect({SYM: series((EXIT, 0))}, old=prior)
        assert gap[0]["state"] == ("exit_unpriced" if confirmed else "no_bars")
        # Now the halted date has rotated out of the original source.
        alt = {SYM: series((ENTRY, 100), (EXIT, 110), (LATER, 120))}
        rows = collect({}, alt, old=gap, asof=LATER, picks=(0, 5))
    except pr.Stop:
        return
    assert [(r["state"], r["blocked"]) for r in rows] == [("exit_unpriced", 1)]
    assert rows[0].get("gross") is None


@pytest.mark.parametrize("entry_rotated", [True, False])
def test_halted_mark_cannot_reenter_through_carry(entry_rotated):
    initial = {SYM: series((ENTRY, 100), (MARK, 110))}
    prior = collect(initial, asof=MARK)
    try:
        r, = collect({} if entry_rotated else initial, {SYM: series((MARK, 0))},
                     old=prior, asof=WEEKS[3][1])
    except pr.Stop:
        return
    assert r.get("marked_on") != MARK
    assert r.get("net") is None
    assert r["state"] == "open_unpriced"


def test_known_halted_benchmark_endpoint_cannot_be_backfilled_as_missing():
    stock = {SYM: series((ENTRY, 100), (EXIT, 110))}
    prior = collect(stock, {SPY: series((EXIT, 0))})
    assert prior[0]["state"] == "closed" and prior[0].get("spy") is None
    try:
        r, = collect({SPY: series((ENTRY, 100), (EXIT, 105))}, old=prior)
    except pr.Stop:
        return
    assert r.get("spy") is None and r.get("excess_spy") is None


def test_missing_exit_without_a_halt_can_still_be_resolved():
    prior = collect({SYM: series((ENTRY, 100))}, asof=MARK)
    gap = collect({}, old=prior)
    alt = {SYM: series((ENTRY, 100), (EXIT, 110), (LATER, 120))}
    rows = collect({}, alt, old=gap, asof=LATER, picks=(0, 5))
    assert [r["state"] for r in rows] == ["closed", "open"]
    assert rows[0]["gross"] == pytest.approx(.10)


def test_known_halt_blocks_rollback_but_later_verified_mark_is_valid():
    orig = {SYM: series((ENTRY, 100), (MARK, 110))}
    later = WEEKS[3][1]
    try:
        old = collect(orig, asof=MARK)
        conflict = collect(orig, {SYM: series((MARK, 0))}, old=old, asof=later)
        repeated = collect(orig, old=conflict, asof=later)
        assert repeated[0]["state"] == "open_unpriced"
        good = {SYM: series((ENTRY, 100), (MARK, 110), (later, 120))}
        recovered = collect(good, old=repeated, asof=later)
    except pr.Stop:
        return
    assert recovered[0]["marked_on"] == later
    assert recovered[0]["gross"] == pytest.approx(.20)


def test_benchmark_halts_are_specific_to_instrument_and_endpoint():
    old = collect({SYM: series((ENTRY, 100), (MARK, 110)), SPY: series((MARK, 0))}, asof=MARK)
    later = WEEKS[3][1]
    now = {SYM: series((ENTRY, 100), (MARK, 110)), SPY: series((ENTRY, 100), (MARK, 90), (later, 99)),
           "RSP.US": series((ENTRY, 100), (MARK, 105), (later, 108))}
    carried = collect(now, asof=later, old=old)
    assert carried[0].get("spy") is None and carried[0]["rsp"] == pytest.approx(.05)
    now[SYM] = series((ENTRY, 100), (later, 111))
    fresh = collect(now, asof=later, old=carried)
    assert fresh[0]["spy"] == pytest.approx(-.01)
    assert fresh[0]["rsp"] == pytest.approx(.08)
