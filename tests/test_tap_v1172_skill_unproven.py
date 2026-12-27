#!/usr/bin/env python3
"""
tests/test_tap_v1172_skill_unproven.py - today_action_plan 1.17.2 [SKILL-UNPROVEN]
====================================================================================
ChatGPT's P3 ruling (18 Dec 2026): until the registered historical and forward checks say otherwise, the page says
the picks are not yet proven. Wording only.

    U1  the subtitle under the title carries the clause, after "not an order"
    U2  nothing else on the page moves: every other row reads as it did
    U3  version, header, pins and the lane

All symbols, prices and percentages are invented (the shared fixtures of tests/test_tap_v1170_plan_caution.py).
"""
from __future__ import annotations

from pathlib import Path

from scripts import today_action_plan as tap
from tests.test_tap_v1170_plan_caution import _env, run_page  # noqa: F401  (_env: the autouse fixture)

ROOT = Path(__file__).resolve().parents[1]
CLAUSE = "selection skill unproven: historical and forward validation in progress"


def _sub(values):
    return next(c for r in values for c in r if isinstance(c, str) and c.startswith("Built "))


# ----------------------------------------------------------------------------- U1
def test_u1_the_subtitle_says_the_picks_are_unproven():
    _b, values = run_page()
    sub = _sub(values)
    assert tap.SKILL_UNPROVEN == CLAUSE
    assert sub.endswith("not an order: nothing here places, changes or cancels a trade · " + CLAUSE)
    assert sum(1 for r in values for c in r if isinstance(c, str) and CLAUSE in c) == 1      # said once


# ----------------------------------------------------------------------------- U2
def test_u2_nothing_else_moves(monkeypatch):
    _b, now = run_page()
    monkeypatch.setattr(tap, "SKILL_UNPROVEN", "")
    _b2, before = run_page()
    strip = lambda v: [[c.replace(" · ", "", 1) if isinstance(c, str) and c.startswith("Built ") and c.endswith(" · ")  # noqa: E731
                        else c for c in r] for r in v]
    norm = [[c.replace(" · " + CLAUSE, "") if isinstance(c, str) else c for c in r] for r in now]
    assert norm == [[c[:-3] if isinstance(c, str) and c.startswith("Built ") and c.endswith(" · ") else c for c in r]
                    for r in before] or norm == strip(before)


# ----------------------------------------------------------------------------- U3
def test_u3_version_header_pins_and_the_lane():
    doc = tap.__doc__ or ""
    assert tap.__version__ in ("1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "v1.17.2 (2026-12-18)" in doc
    assert "1.17.2: [SKILL-UNPROVEN] THE PAGE SAYS THE PICKS ARE NOT YET PROVEN" in doc
    assert "v1.17.1 (2026-12-13)" in doc                                                      # the history stays
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (
        ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_tap_v1171_loss_limit_caution.py \\\n"
            "            tests/test_tap_v1172_skill_unproven.py \\\n") in ci
