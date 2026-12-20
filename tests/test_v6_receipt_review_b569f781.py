"""PR 1320, b569f781. ZQ-26 ownership, settlement roles and receipt size."""
import asyncio
import sys
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    CASE, PAGE, batch, call, clean_env, de, new_session, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for
from test_v6_receipt_fd2d0d94_regressions import _served

assert receipts_on and clean_env


def setup_mode(mp, mode):
    engine = prepare(mp)
    mp.setenv("TFB_SCORING_SETTLE", mode)
    mp.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    class Clock(t.scoring.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 20, 12, 0, tzinfo=tz)

    mp.setattr(t.scoring, "datetime", Clock)
    return engine


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["control", "active", "forecast", "rating", "source", "shares"])
def test_before_dd(receipts_on, mode, warm, kind):
    """Phase DD must advance only the evidence of its actual input."""
    mp = receipts_on
    engine = setup_mode(mp, mode)
    body = batch()
    sym = body["symbols"][0]
    a = dict(t.SOURCE, symbol=sym, forecast_price_12m=115.)
    if kind in ("control", "active"):
        mp.setenv("TFB_INTRINSIC_DISPLAY_CAP", "1")
        a.update(forecast_source="provider_target", forecast_confidence=.9,
                 intrinsic_value=180., _f7_settlement_active=False)
        b = dict(a, _f7_settlement_active=True)
    elif kind == "forecast":
        a.update(forecast_source="provider_target")
        b = dict(a, forecast_source="phase_ii_synthetic")
    elif kind == "rating":
        a.update(recommendation="BUY")
        b = dict(a, recommendation="SELL")
    elif kind == "source":
        a.update(recommendation="BUY", recommendation_source="engine")
        b = dict(a, recommendation_source="vendor")
    else:
        a.update(market_cap=0., float_shares=None, shares_outstanding=100000000.)
        b = dict(a, shares_outstanding=200000000.)
    assert pr.capture_for_stamp(a)[0] != pr.capture_for_stamp(b)[0]

    async def elsewhere():
        de._compute_scores_canonical_first(b)

    asyncio.run(elsewhere())

    def build():
        de._compute_scores_canonical_first(a)
        if kind != "control":
            a.clear()
            a.update(b)
        de._apply_phase_dd_enhancements(a)
        if kind in ("control", "active"):
            assert a["intrinsic_value"] == (135. if kind == "control" else 180.)
        return de._f7_settle_pass(a, sym, PAGE)

    _, rc = _served(mp, engine, body, warm, build)
    assert rc["coverage"]["scorer_verifiable"] == (kind == "control")


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("flag", [False, 0, True])
def test_first_pass_role(receipts_on, mode, flag):
    """An iterate without a first pass cannot itself be the first pass."""
    engine = setup_mode(receipts_on, mode)

    async def enriched(row, *args):
        return dict(row, _f7_settlement_active=flag)

    engine._apply_yahoo_enrichment_pass = enriched
    body = batch()
    cold, warm = [signed(call(body, i)) for i in (1, 2)]
    first = next(e for e in cold["events"] if e["kind"] == "score")
    assert first["settlement_active"] is bool(flag)
    assert [rc["coverage"]["scorer_verifiable"] for rc in (cold, warm)] == [not flag] * 2


@pytest.mark.parametrize("kind", ["control", "upside", "provider", "decimal", "cap"])
@pytest.mark.parametrize("when", ["fresh", "pending", "stored"])
def test_already_enriched(receipts_on, kind, when):
    """Both real scores have completed Phase DD before the substitution."""
    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    old = dict(t.SOURCE, symbol=sym, last_updated_utc="2026-12-20T11:39:14Z", upside_pct=None)
    new = dict(old)
    if kind == "upside":
        new["upside_pct"] = 2.3
    if kind == "provider":
        new["data_provider"] = "yahoo"
    if kind == "decimal":
        new["provider_note"] = {"input": Decimal("1.2")}
    if kind == "cap":
        new.update(market_cap=0, last_updated_utc="2026-12-20T11:41:14Z")
    expected = pr.capture_for_stamp(new)
    replay = pr.replay_digest(pr.encode_value(de._scoring_compute_scores(new)))

    def score(source):
        row = dict(source)
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def elsewhere():
        return score(new)

    other = asyncio.run(elsewhere())

    async def make():
        row = score(old)
        if when == "stored":
            await engine._cache.set(key, row)
        if kind != "control":
            row.clear()
            row.update(other)
        if when == "pending":
            await engine._cache.set(key, row)
        if when == "fresh":
            pr.current().served_fresh(row)
        return row

    if when != "fresh":
        asyncio.run(make())

    async def root():
        row = await make() if when == "fresh" else await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    if rc["coverage"]["scorer_verifiable"]:
        event = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
        proof = event["stamp"] if when != "fresh" else next(
            e for e in rc["events"] if e["seq"] == event["evidence_seq"])
        assert expected and proof["output_replay_sha256"] == replay and proof["input_sha256"] == expected[0]
    else:
        assert kind != "control"


@pytest.mark.parametrize("field", ["top_factors", "scoring_errors"])
@pytest.mark.parametrize("width", [20, 32000])
def test_e3_batch(receipts_on, field, width):
    """M3 refusal must itself fit M1. The business envelope already exists."""
    original = t.golden.page_rows

    def rows(page, keys):
        return [dict(row, **{field: "ف" * width + str(i)}) for i, row in enumerate(original(page, keys))]

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    assert len(legacy["row_objects"][0][field]) >= width
    session = new_session(t.golden_body(CASE, PAGE))
    results = []
    peak = peak_for(lambda: results.append(pr.finish(legacy, session)))
    out = results[0]
    assert out["row_objects"] == legacy["row_objects"]
    assert out["meta"][pr.META_STATUS] == (pr.STATUS_OK if width == 20 else pr.STATUS_OVERSIZE)
    assert peak <= 8 * 1024 * 1024, peak
