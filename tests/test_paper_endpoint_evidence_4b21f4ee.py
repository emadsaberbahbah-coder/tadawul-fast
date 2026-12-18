"""Synthetic cross-source and cross-run regression cases for PR 1287, 4b21f4ee.

Copy beside tests/test_paper_lifecycle_45b.py. These cases accept a hard
reconciliation stop for contradictory evidence. They use no real prices.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_paper_lifecycle_45b import ENTRY, EXIT, MARK, SYM, WEEKS, collect, pr, series  # noqa: E402


LATER = WEEKS[5][1]


def test_exit_halt_in_partial_source_still_blocks_next_trade():
    # Deep sees both opens, but the alternative knows only the exit date.
    deep = {SYM: series((ENTRY, 100), (EXIT, 110), (LATER, 110))}
    hist = {SYM: series((EXIT, 0))}
    try:
        rows = collect(deep, hist, asof=LATER, picks=(0, 5))
    except pr.Stop:
        return
    assert len(rows) == 1
    assert (rows[0]["state"], rows[0]["blocked"]) == ("exit_unpriced", 1)
    assert "halt_conflict" in rows[0]["flags"]
    assert rows[0].get("gross") is None


def test_mark_cannot_use_a_zero_volume_date_in_another_source():
    deep = {SYM: series((ENTRY, 100), (MARK, 110))}
    hist = {SYM: series((MARK, 0))}
    try:
        r, = collect(deep, hist, asof=MARK)
    except pr.Stop:
        return
    assert r.get("marked_on") != MARK
    assert "halt_conflict" in r["flags"]


def test_verified_exit_halt_is_not_silently_reversed_on_rotation():
    old = collect({SYM: series((ENTRY, 100), (EXIT, 0))})
    assert old[0]["state"] == "exit_unpriced" and "exit_halt" in old[0]["flags"]
    now = {SYM: series((ENTRY, 100), (EXIT, 110), (LATER, 110))}
    try:
        rows = collect(now, old=old, asof=LATER, picks=(0, 5))
    except pr.Stop:
        return
    assert [(r["state"], r["blocked"]) for r in rows] == [("exit_unpriced", 1)]


def test_open_mark_never_regresses_when_fresh_history_is_shorter():
    prior = collect({SYM: series((ENTRY, 100), (MARK, 110))}, asof=MARK)
    r, = collect({SYM: series((ENTRY, 100))}, old=prior, asof=WEEKS[3][1])
    assert r["marked_on"] == MARK and "stale_mark" in r["flags"]
    assert r["gross"] == pytest.approx(.10)


def test_previously_confirmed_entry_cannot_silently_reprice():
    prior = collect({SYM: series((ENTRY, 100), (MARK, 110))}, asof=MARK)
    # The same source now doubles just the entry open. Overlapping mark unchanged.
    # A changed adjustment basis needs support. Never mix the old and new bases.
    try:
        r, = collect({SYM: series((ENTRY, 200), (MARK, 110), (EXIT, 120))}, old=prior)
    except pr.Stop:
        return
    assert r["state"] != "closed" or "stored_conflict" in r["flags"] or r["entry_px"] == 100


def test_evidenced_exit_without_halt_still_releases():
    prior = collect({SYM: series((ENTRY, 100), (MARK, 110))}, asof=MARK)
    deep = {SYM: series((ENTRY, 100), (MARK, 110), (EXIT, 120), (LATER, 115))}
    rows = collect(deep, old=prior, asof=LATER, picks=(0, 5))
    assert [r["state"] for r in rows] == ["closed", "open"]
    assert rows[0]["gross"] == pytest.approx(.20)
