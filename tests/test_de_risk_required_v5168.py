"""data_engine_v2 5.168.0 [RISK-REQUIRED]: a share with no risk score does not pass the selection rule's risk limit.

Owner, Mon 7 Dec 2026 10:54 Riyadh: "let's move to the next update requirements" - a defect of the morning's review.
The selection rule (v5.161.0) let a row without a risk score through its risk test; the limit is 40 in a calm
market since 6 Dec, and an unmeasured risk counted as under it.

R1  on (the default): no risk score -> WATCHLIST "Selection gate: no risk score" (enforce) / tag no_risk (observe)
R2  off: byte-identical to 5.167.0; a fund is exempt either way; the gate off reads nothing
R3  surface_gate_states reports the knob; the knob's words
"""
from __future__ import annotations

import pytest

from tests.test_de_market_and_selection_gate import (  # noqa: F401  (gate_environment: the autouse env fixture)
    apply, gate_environment, investable_row, tags_of, verdict,
)


# ---------------------------------------------------------------- R1
def test_r1_no_risk_score_fails_the_rule(monkeypatch):
    row = investable_row(risk_score=None)
    assert verdict(apply(row)) == ("INVESTABLE", "INVEST")                        # the gate off: nothing changes
    monkeypatch.setenv("TFB_SELECTION_GATE", "enforce")
    out = apply(row)
    assert verdict(out) == ("WATCHLIST", "WATCH") and out["block_reason"] == "Selection gate: no risk score"
    both = apply(investable_row(risk_score=None, target_mean_price=101.0))
    assert both["block_reason"] == "Selection gate: analyst upside 1.0% < 15%; no risk score"
    assert verdict(apply(investable_row(risk_score=29.0))) == ("INVESTABLE", "INVEST")   # a measured risk under 30
    monkeypatch.setenv("TFB_SELECTION_GATE", "observe")
    obs = apply(row)
    assert verdict(obs) == ("INVESTABLE", "INVEST") and tags_of(obs, "selection_watch") == ["selection_watch:no_risk"]


# ---------------------------------------------------------------- R2
@pytest.mark.parametrize("word", ["off", "0", "false", "NO", " Off "])
def test_r2_off_restores_5167(monkeypatch, word):
    monkeypatch.setenv("TFB_SELECTION_RISK_REQUIRED", word)
    monkeypatch.setenv("TFB_SELECTION_GATE", "enforce")
    row = investable_row(risk_score=None)
    assert verdict(apply(row)) == ("INVESTABLE", "INVEST")


def test_r2_a_fund_is_exempt(monkeypatch):
    monkeypatch.setenv("TFB_SELECTION_GATE", "enforce")
    fund = investable_row(risk_score=None, asset_class="ETF", target_mean_price=None)
    assert verdict(apply(fund)) == ("INVESTABLE", "INVEST")


# ---------------------------------------------------------------- R3
def test_r3_surface_and_words(monkeypatch):
    from core import data_engine_v2 as de
    assert de._selection_risk_required() is True
    for word, want in (("on", True), ("", True), ("enforce", True), ("off", False), ("0", False)):
        monkeypatch.setenv("TFB_SELECTION_RISK_REQUIRED", word)
        assert de._selection_risk_required() is want, word
    monkeypatch.delenv("TFB_SELECTION_RISK_REQUIRED", raising=False)
    assert de.surface_gate_states()["selection_risk_required"] is True
    assert de.__version__ == "5.168.0"
    src = open(de.__file__, encoding="utf-8").read()
    assert "WHY v5.168.0 - A SHARE WITH NO RISK SCORE DOES NOT PASS THE RISK LIMIT" in src
