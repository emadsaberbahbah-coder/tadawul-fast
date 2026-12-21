"""Offline regression cases for producer receipt PR 1320 at ea130f03."""
import asyncio
import json
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("field,native,a,b", [
    ("roa", "roa", .01, .18),
    ("return_on_assets", "roa", .01, .18),
    ("returnOnAssets", "roa", .01, .18),
    ("operatingMarginTTM", "operating_margin", .01, .20),
    ("profitMargins", "profit_margin", .01, .15),
    ("debtToEquity", "debt_to_equity", 3., .5),
    ("ai_confidence", "ai_confidence", .01, .28),
    ("expected_return_12m", "expected_roi_12m", .01, .28),
])
def test_settlement_replaced_input(receipts_on, warm, field, native, a, b):
    """The row entering settlement holds a different first pass from the one scored here."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "enforce")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    def first(val):
        row = dict(t.SOURCE, symbol=sym)
        row.pop(native, None)
        row[field] = val
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def elsewhere():
        with pytest.MonkeyPatch.context() as override:
            override.setenv("TFB_SCORING_SETTLE", "off")
            return first(b)

    prior = asyncio.run(elsewhere())
    scores = []

    async def score():
        row = first(a)
        scores.extend((row["overall_score"], prior["overall_score"]))
        row.clear()
        row.update(prior)
        row = de._f7_settle_pass(row, sym, PAGE)
        if warm:
            await engine._cache.set(key, row)
        else:
            pr.current().served_fresh(row)
        return row

    if warm:
        asyncio.run(score())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await score()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] is not None
    assert scores[0] != scores[1]
    assert not rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("field,first,second", [
    ("data_sources", ["eodhd"], ["eodhd", "yahoo"]),
    ("providers", ["eodhd"], ["eodhd", "yahoo"]),
    ("forecast_confidence", .85, .95),
    ("ai_confidence", .85, .95),
])
@pytest.mark.parametrize("when", ["none", "pending", "stored", "carried", "fresh"])
def test_replaced_confidence(receipts_on, when, field, first, second):
    """The five published score fields can agree even though the confidence input changed."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    confidences = []
    expected = []

    def score(value):
        row = dict(t.SOURCE, symbol=sym)
        row[field] = value
        expected.append(pr.capture_for_stamp(row)[0])
        de._compute_scores_canonical_first(row)
        confidences.append(row["confidence_score"])
        return row

    async def init():
        row = score(first)
        if when == "stored":
            await engine._cache.set(key, row)
            hit = await engine.get_enriched_quote_dict(sym, PAGE)
            assert hit is row
        if when != "none":
            other = score(second)
            assert expected[0] != expected[1]
            assert pr.scored_fields(row) == pr.scored_fields(other)
            row.clear()
            row.update(other)
        if when == "carried":
            new = dict(row)
            pr.carry_stamp(row, new)
            row = new
        if when == "fresh":
            pr.current().served_fresh(row)
            return row
        if when != "stored":
            await engine._cache.set(key, row)

    if when != "fresh":
        asyncio.run(init())

    async def root():
        row = await init() if when == "fresh" else await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["confidence_score"] == confidences[-1]
    if when != "none":
        assert confidences[0] != confidences[1]
    if rc["coverage"]["scorer_verifiable"]:
        event = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
        inp = event["stamp"]["input_sha256"] if when != "fresh" else next(
            e["input_sha256"] for e in rc["events"] if e["seq"] == event["evidence_seq"])
        assert inp == expected[-1], confidences
    else:
        assert when != "none"


@pytest.mark.parametrize("field", ["last_error_class", "lastErrorClass", "errorClass", "error_class"])
@pytest.mark.parametrize("structured", [False, True])
def test_warm_diagnostic(receipts_on, field, structured):
    """A cache leader without a collector must enforce the replay rule too."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    row = dict(t.SOURCE, symbol=sym)
    row[field] = {"z": "hi", "a": 1} if structured else "TimeoutError"
    raw = pr.canonical_bytes(pr.encode_value(row))
    replay = pr.replay_digest(pr.encode_value(dict(t.scoring.compute_scores(json.loads(raw)))))

    async def prime():
        de._compute_scores_canonical_first(row)
        await engine._cache.set(key, row)
    asyncio.run(prime())

    async def root():
        hit = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [hit]}

    root_only(receipts_on, root)
    rc = signed(call(body))
    if not structured:
        assert rc["coverage"]["scorer_verifiable"]
    if rc["coverage"]["scorer_verifiable"]:
        stamp = next(e for e in rc["events"] if e["kind"] == "cache_hit")["stamp"]
        assert stamp["input_sha256"] == pr.sha256_hex(raw)
        assert stamp["output_replay_sha256"] == replay


@pytest.mark.parametrize("field,width", [
    ("name", 10), ("name", 23000), ("name", 270000),
    ("industry", 23000), ("industry", 270000),
])
def test_eligible_text(receipts_on, field, width):
    """Check the actual canonical input size and both reads through the ordinary provider."""
    prepare(receipts_on)
    body = batch()
    receipts_on.setenv("TFB_SCORING_SETTLE", "off")
    text = ("س" if width < 200000 else "X") * width
    receipts_on.setitem(t.SOURCE, field, text)
    seen = []
    for i in (1, 2):
        result = call(body, i)
        rc = signed(result)
        if i == 1:
            evidence = pr.decode_evidence(rc["evidence"])
            event = next(e for e in rc["events"] if e["kind"] == "score")
            inp = evidence["inputs"][event["input_sha256"]]
            assert inp[field] == text
            assert len(pr.canonical_bytes(inp)) < pr.MAX_RECORD_RAW_BYTES
            assert event["proof_complete"]
        seen.append((rc["rows"][0]["classification"], rc["coverage"]["scorer_verifiable"]))
    assert seen == [("scored_here", True), ("cached_stamped", True)]


@pytest.mark.parametrize("field", ["scoring_schema_version", "current_price"])
@pytest.mark.parametrize("large", [False, True])
def test_builtin_projection(large, field):
    """Projecting a structured value should obey M1 even when the row is refused."""
    payload = [{"x": "y"}] * (60000 if large else 2)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., field: payload}
    c = pr.Collector(pr._now_ns())
    try:
        if field == "current_price":
            peak = peak_for(lambda: pr.identity_fields(row))
        else:
            peak = peak_for(lambda: c.cache_event("cache_hit", row, "key", 1))
    finally:
        c.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["int64", "float64", "int32", "float32", "uint64", "str_"])
def test_numpy_input(receipts_on, warm, kind):
    """Exercise both branches of the ZQ-26 NumPy rule at the actual scoring boundary."""
    np = pytest.importorskip("numpy")
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def score():
        row = dict(t.SOURCE, symbol=sym, provider_note={"input": getattr(np, kind)(55)})
        de._compute_scores_canonical_first(row)
        if warm:
            await engine._cache.set(key, row)
        else:
            pr.current().served_fresh(row)
        return row

    if warm:
        asyncio.run(score())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await score()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] is not None
    assert rc["coverage"]["scorer_verifiable"] == (kind in ("int64", "float64"))
