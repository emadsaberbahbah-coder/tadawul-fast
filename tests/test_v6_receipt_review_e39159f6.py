"""PR 1320, e39159f6. ZQ-26 provider evidence and final receipt metadata."""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import (
    CASE, PAGE, batch, call, clean_env, new_session, peak_for, pr, receipts_on, root_only, setup_mode, signed, t,
)

assert clean_env and receipts_on


def proxy(mp, mode, meta):
    engine = setup_mode(mp, mode)
    body = batch()

    async def root():
        row = await engine.get_enriched_quote_dict(body["symbols"][0], PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row], "meta": dict(meta)}

    root_only(mp, root)
    return body


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("provider", ["eodhd", {"name": "eodhd"}, "fallback_error"])
def test_provider(receipts_on, mode, provider):
    """The priced source has one origin. Only the explicit fallback label disqualifies it."""
    receipts_on.setitem(t.SOURCE, "data_provider", provider)
    body = proxy(receipts_on, mode, {})
    outputs = [call(body, i) for i in (1, 2)]
    rows = [out["row_objects"][0] for out in outputs]
    assert all(row["data_provider"] == provider and row["current_price"] > 0 for row in rows)
    assert all(row["overall_score"] is not None and not row["scoring_errors"] for row in rows)
    recs = [signed(out) for out in outputs]
    fallback = provider == "fallback_error"
    assert [r["coverage"]["scorer_verifiable"] for r in recs] == [not fallback] * 2
    expected = ["fallback_row"] * 2 if fallback else ["scored_here", "cached_stamped"]
    assert [r["rows"][0]["classification"] for r in recs] == expected


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("field", ["ordinary", pr.META_STATUS, pr.META_RECEIPT, "both"])
def test_overlay_matches_delivery(receipts_on, compact, field):
    """An upstream diagnostic cannot make the newly issued receipt disagree with delivery."""
    meta = {"ordinary": "kept"}
    if field in (pr.META_STATUS, "both"):
        meta[pr.META_STATUS] = "disabled"
    if field in (pr.META_RECEIPT, "both"):
        meta[pr.META_RECEIPT] = {"previous": True}
    body = proxy(receipts_on, "off", meta)
    if compact:
        body["response_shape"] = "market-objects.v1"
    outputs = [call(body, i) for i in (1, 2)]
    assert all(out["meta"]["ordinary"] == "kept" for out in outputs)
    checks = []
    for out in outputs:
        rec = t.receipt_of(out)
        assert rec["coverage"]["scorer_verifiable"] is True
        checks.append(pr.verify(rec, t.KEYS, response=out).reasons)
    assert checks == [[], []]


@pytest.mark.parametrize("requested", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("sub", [False, True])
def test_status_key(receipts_on, requested, enabled, sub):
    """Only observe completed rows, after the route has built its ordinary envelope."""
    target = []

    class Name(str):
        __hash__ = str.__hash__

        def __str__(self):
            return self

        def __eq__(self, other):
            for row in target:
                row["overall_score"] = 0.0
            return str.__eq__(self, other)

    original = t.golden._payload

    def payload(*args):
        data = original(*args)
        key = Name(pr.META_STATUS) if sub else pr.META_STATUS
        data["meta"][key] = "disabled"
        return data

    envelope = t.route._payload_envelope

    def observe(**kw):
        result = envelope(**kw)
        target.append(result["row_objects"][0])
        return result

    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    receipts_on.setattr(t.golden, "_payload", payload)
    receipts_on.setattr(t.route, "_payload_envelope", observe)
    headers = t.opt_in(t.context(t.golden_body(CASE, PAGE))) if requested else None
    out = t.run_golden(CASE, PAGE, receipts_on, headers)
    target.clear()
    assert out["row_objects"][0]["overall_score"] == 80.0


@pytest.mark.parametrize("ready", [False, True])
@pytest.mark.parametrize("size", [25, 350000])
def test_status_peak(receipts_on, size, ready):
    """The upstream metadata and ordinary business envelope exist before tracing starts."""
    original = t.golden._payload

    def payload(*args):
        data = original(*args)
        data["meta"].update({str(i): i for i in range(size)})
        return data

    receipts_on.setattr(t.golden, "_payload", payload)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    session = new_session(t.golden_body(CASE, PAGE))
    if not ready:
        session.ready = False
        session.status = pr.STATUS_DISABLED
    results = []
    peak = peak_for(lambda: results.append(pr.finish(legacy, session)))
    assert results[0]["row_objects"][0]["overall_score"] == 80.0
    assert results[0]["meta"][str(size - 1)] == size - 1
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("requested", [False, True])
@pytest.mark.parametrize("compact", [False, True])
def test_disabled_metadata(receipts_on, requested, compact):
    previous = {"previous": True}
    body = proxy(receipts_on, "off", {pr.META_RECEIPT: previous, "ordinary": "kept"})
    if compact:
        body["response_shape"] = "market-objects.v1"
    receipts_on.setenv(pr.FLAG_ENV, "off")
    out = call(body) if requested else t.engine_call(body)
    meta = out["meta"]
    assert meta["ordinary"] == "kept"
    if requested:
        assert meta[pr.META_STATUS] == pr.STATUS_DISABLED
        assert pr.META_RECEIPT not in meta
    else:
        assert meta[pr.META_RECEIPT] == previous
