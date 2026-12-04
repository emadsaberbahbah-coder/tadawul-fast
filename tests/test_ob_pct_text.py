"""opportunity_builder 1.31.1 [PCT-TEXT]: a percent read from text keeps its meaning.

Outside audit for the owner, 4 Dec 2026. A test with the forecast floor at 5 % sized the candidate whose engine
12M forecast arrived as the text "0.5%" (read as 50 %) and blocked the same forecast given as 0.005 (0.5 %).
_to_float dropped the "%" sign, and the converter reads any |v| < 1.5 as a fraction. Bare numbers keep the old
rule, so every live input (the Sheets readers use UNFORMATTED_VALUE and the sheet holds 12M ROI as a fraction)
gives the same result as before.

All symbols, prices and cash are invented; no network.
"""
from __future__ import annotations

import copy
import json
import os
import pickle

import pytest

from core.analysis import opportunity_builder as ob
from decision_evidence_fixtures import observed_price_fields

FX = {"SAR": 1.0}


def row(**changes):
    out = {"symbol": "AAA.SR", "name": "Synthetic AAA", "sector": "Energy", "market": "Tadawul",
           "currency": "SAR", "current_price": 100.0, "intrinsic_value": 130.0,
           "forecast_reliability_score": 82.0, "data_quality_score": 91.0, "risk_bucket": "Moderate",
           "provider_engine_conflict": "No", "volatility_30d": 4.0, "avg_volume_30d": 2_500_000,
           "expected_roi_12m": 24.0, "recommendation_detailed": "STRONG BUY",
           "investability_status": "INVESTABLE", "block_reason": ""}
    out.update(observed_price_fields())
    out.update(changes)
    return out


@pytest.fixture(autouse=True)
def _isolated(monkeypatch):
    for key in list(os.environ):
        if key.startswith(("TFB_OPP_", "TFB_T10_", "TFB_TICKET_")):
            monkeypatch.delenv(key, raising=False)


def cand(source, **crit):
    return ob.normalize_candidate(source, FX, ob.make_criteria(dict({"trust_gate_enabled": False}, **crit)))


def forecast_gate(c, floor):
    crit = ob.make_criteria({"trust_gate_enabled": False, "forecast_gate_enabled": True,
                             "min_engine_roi_pct": floor})
    return next(g for g in ob.evaluate_gates(c, crit) if g["gate"] == "Forecast")


@pytest.mark.parametrize("raw, pct", [
    ("0.5%", 0.5), (0.005, 0.5), ("1.49%", 1.49), ("1.50%", 1.5), ("-0.9%", -0.9), ("150%", 150.0),
    ("▲0.7%", 0.7), ("12%", 12.0), (12.0, 12.0), (0.12, 12.0), ("0.12", 12.0), (0.8, 80.0),
    (None, None), ("n/a", None), ("", None)])
def test_the_forecast_reads_as_a_percent(raw, pct):
    got = ob._engine_roi_to_pct(ob._to_float_pct_aware(raw))
    assert got == (pytest.approx(pct) if pct is not None else None)


def test_the_audit_case_text_and_number_agree():
    # the same 0.5 % forecast: as text with the sign, and as a fraction
    as_text, as_number = cand(row(expected_roi_12m="0.5%")), cand(row(expected_roi_12m=0.005))
    assert ob._engine_roi_to_pct(as_text["engine_roi_12m_pct"]) == pytest.approx(0.5)
    assert ob._engine_roi_to_pct(as_number["engine_roi_12m_pct"]) == pytest.approx(0.5)
    for c in (as_text, as_number):
        g = forecast_gate(c, 5.0)
        assert g["passed"] is False and g["current"] == pytest.approx(0.5)     # below a 5 % floor, both
        assert forecast_gate(c, 0.0)["passed"] is True
    # a percent number keeps the old rule (unchanged behaviour)
    assert ob._engine_roi_to_pct(cand(row(expected_roi_12m=24.0))["engine_roi_12m_pct"]) == pytest.approx(24.0)


def test_a_small_forecast_in_text_is_not_at_the_cap(monkeypatch):
    monkeypatch.setenv("TFB_OPP_CAP_NO_NEW_MONEY", "enforce")
    assert ob._cap_blocks(cand(row(expected_roi_12m="0.5%"))) is False     # 1.31.0 read 50 % >= 34 %
    assert ob._cap_blocks(cand(row(expected_roi_12m="40%"))) is True
    assert ob._cap_blocks(cand(row(expected_roi_12m=0.4))) is True         # a fraction, as before


def test_the_one_day_change_reads_as_a_percent():
    base = {"price": None, "w52_high": None, "w52_low": None, "w52_position_pct": None}
    for raw, want in (("-0.9%", -0.9), (-0.009, -0.9), (-0.9, -90.0), ("-12%", -12.0)):
        c = dict(base, pct_change_1d=ob._to_float_pct_aware(raw))
        out = ob._w52_eval(c, 5.0, 95.0, -8.0)
        assert out["chg"] == pytest.approx(want)
        assert out["fail_shock"] is (want <= -8.0)      # "-0.9%" was a -90 % shock in 1.31.0


def test_the_one_day_change_from_a_row(monkeypatch):
    # the 52-week timing gate reads the row's Percent Change only when armed (observe / enforce)
    monkeypatch.setenv("TFB_T10_W52_TIMING", "observe")
    c = cand(row(percent_change="-0.9%"))
    assert isinstance(c["pct_change_1d"], ob._PctText)
    assert ob._w52_eval(c, 5.0, 95.0, -8.0)["chg"] == pytest.approx(-0.9)
    assert ob._w52_eval(cand(row(percent_change=-0.009)), 5.0, 95.0, -8.0)["chg"] == pytest.approx(-0.9)


def test_the_mark_survives_copies_and_reads_as_a_float():
    v = ob._to_float_pct_aware("0.5%")
    assert isinstance(v, float) and v == 0.5 and ob._to_float(v) is v
    assert isinstance(copy.deepcopy(v), ob._PctText) and isinstance(pickle.loads(pickle.dumps(v)), ob._PctText)
    assert json.dumps({"v": v}) == '{"v": 0.5}' and ob._round1(v) == 0.5
    assert type(ob._to_float_pct_aware(0.5)) is float and type(ob._to_float_pct_aware("0.5")) is float


def test_the_version():
    assert ob.OPPORTUNITY_BUILDER_VERSION == "1.31.1"
