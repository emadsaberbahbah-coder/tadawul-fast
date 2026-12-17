"""tests/test_scoring_score_only_hold.py - core.scoring 5.12.0 [SCORE-ONLY-HOLD] (4 Dec 2026).

  H1  default (unset, reduce, any other word): the score-only fallbacks are REDUCE / SELL, word for word as 5.11.5
  H2  hold: both fallbacks are HOLD, the original words first and the note after; the ledger still reads the rule
  H3  hold changes nothing else: AVOID, every risk rule, the buy ladder, the quality and floor HOLDs, no score
  H4  the version, the pin and the switch read at call time

Run: pytest -q tests/test_scoring_score_only_hold.py
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core import scoring as sc  # noqa: E402
from scripts import decision_ledger as dl  # noqa: E402

FLOOR = sc._RECO_HOLD_FLOOR


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    monkeypatch.delenv("SCORING_SCORE_ONLY_FALLBACK", raising=False)


def rec(o, r=30.0, c=65.0, roi3=0.0, **kw):
    return sc.compute_recommendation(o, r, c, roi3, **kw)


def rule(reason):
    """The decision ledger's rule for a reason (the patterns in the order SQL tests them)."""
    return next((name for pat, name, _ in dl.RULES if re.search(pat, reason)), "other")


def test_h1_default_is_5_11_5(monkeypatch):
    for word in (None, "reduce", "HOLD ", "off", "1"):
        if word is None:
            monkeypatch.delenv("SCORING_SCORE_ONLY_FALLBACK", raising=False)
        else:
            monkeypatch.setenv("SCORING_SCORE_ONLY_FALLBACK", word)
        mode = sc._score_only_fallback_mode()
        if word == "HOLD ":
            assert mode == "hold"                       # case and spaces are read as the word
            continue
        assert mode == "reduce"
        code, why = rec(FLOOR - 1.0)
        assert code == "REDUCE" and "Score is below preferred quality threshold." in why and "score-only" not in why
        assert rule(why) == "reduce_score_only"
        code, why = rec(45.0)
        assert code == "SELL" and "Weak score profile does not support holding the position." in why
        assert "score-only" not in why
        assert rule(why) == "sell_score_only"


def test_h2_hold(monkeypatch):
    monkeypatch.setenv("SCORING_SCORE_ONLY_FALLBACK", "hold")
    code, why = rec(FLOOR - 1.0)
    assert code == "HOLD" and "Score is below preferred quality threshold (score-only: HOLD, no new capital)." in why
    assert rule(why) == "reduce_score_only"             # the ledger still names the rule; its ladder rating differs
    code, why = rec(50.0)
    assert code == "HOLD" and rule(why) == "reduce_score_only"
    code, why = rec(49.9)
    assert code == "HOLD" and "Weak score profile does not support new capital (score-only: HOLD, no new capital)." in why
    assert rule(why) == "sell_score_only"


def test_h3_hold_changes_nothing_else(monkeypatch):
    cases = [
        dict(o=None), dict(o=10.0), dict(o=60.0, r=95.0, c=30.0), dict(o=50.0, r=88.0), dict(o=65.0, r=80.0),
        dict(o=70.0, r=72.0, roi3=-0.05), dict(o=80.0, r=40.0, c=75.0, roi3=0.20), dict(o=70.0, r=50.0, c=65.0, roi3=0.08),
        dict(o=72.0, r=50.0, c=65.0, roi3=0.0), dict(o=FLOOR + 1.0, r=50.0, c=50.0, roi3=0.0), dict(o=40.0, c=30.0),
    ]
    before = []
    for k in cases:
        o = k.pop("o")
        before.append((o, dict(k), rec(o, **k)))
    monkeypatch.setenv("SCORING_SCORE_ONLY_FALLBACK", "hold")
    for o, k, got in before:
        assert rec(o, **k) == got, (o, k)
    # under hold every score-only fallback is HOLD, from the AVOID floor (15) to the HOLD floor - never a buy
    assert rec(14.9)[0] == "AVOID"
    for o in (15.0, 20.0, 35.0, 42.0, 49.0, 50.0, 52.0, FLOOR - 0.01):
        assert rec(o)[0] == "HOLD", o


def test_h4_version_and_pin():
    assert sc.__version__ == "5.13.0" and sc.RECOMMENDATION_SOURCE_TAG == "scoring.py v5.13.0"   # 5.13.0: the missing-data repair, default off
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert "(\"core.scoring\", \"__version__\", '5.13.0'," in vd
    src = (ROOT / "core" / "scoring.py").read_text(encoding="utf-8")
    assert "WHY v5.12.0" in src and src.count("def _score_only_fallback_mode") == 1
