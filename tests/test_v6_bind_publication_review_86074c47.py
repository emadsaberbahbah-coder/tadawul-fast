"""Offline B1 review at 86074c47. Place beside the d0b4c415 review file.

A cockpit's render time changes on one observation only. Both source run
declarations, page stamps and both market sweeps stay unchanged.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for directory in (ROOT, ROOT / "scripts", ROOT / "tests"):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

import test_v6_bind_publication_review_d0b4c415 as old  # noqa: E402
from scripts import v6_bind_publication as vb  # noqa: E402


@pytest.mark.parametrize("tab", [old.PF, old.TOP])
@pytest.mark.parametrize("observation", [2, 3], ids=["between", "after"])
@pytest.mark.parametrize("when", [
    pytest.param("2026-12-17 07:25:00", id="prior_attempt"),
    pytest.param("2026-12-19 07:25:00", id="future"),
    pytest.param("2026-02-30 07:25:00", id="invalid_date"),
    pytest.param("2026-12-18 07:26:00", id="changed_within_attempt"),
])
def test_one_cockpit_clock_changes_during_binding(tab, observation, when):
    w = old.World(attempt=2)
    original = w.read
    changed = []

    def read(name):
        grid = original(name)
        if name == tab and w.reads.count(name) == observation:
            grid[1][1] = grid[1][1].replace("2026-12-18 07:25:00", when)
            changed.append(grid)
        return grid

    w.read = read
    result = w.bind()
    assert len(changed) == 1 and when in changed[0][1][1]
    receipt = vb.awaiter.surface_receipt(changed[0])
    assert receipt["consumed_run"] == old.SRC and receipt["state"] == "OK"
    assert result["publication_verified"] is False, result["evidence"].get("cockpits")
    assert result["reason"] in {"unstable", "unpublished", "ambiguous_attempt"}


@pytest.mark.parametrize("attempt", [1, 2])
def test_stable_distinct_cockpit_clocks_are_valid(attempt):
    w = old.World(attempt=attempt)
    cell = w.grids[old.TOP][1]
    cell[1] = cell[1].replace("07:25:00", "07:26:00")
    result = w.bind()
    assert result["publication_verified"] is True, result["evidence"]
    assert result["evidence"]["cockpits"] == {
        old.PF: "2026-12-18T04:25:00.000000Z",
        old.TOP: "2026-12-18T04:26:00.000000Z",
    }
    assert result["bound"] is False
    assert result["scorer_verified"] is None and result["common_vintage_verified"] is None
