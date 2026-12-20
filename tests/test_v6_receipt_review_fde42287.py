"""Offline regression tests for PR 1320 at fde42287. Place beside all three prior reviews."""
import asyncio
import gc
import json
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import (
    CASE, PAGE, clean_env, de, headers, new_session, pr, receipts_on, route, signed, t,
)
from test_v6_receipt_review_966b22b0 import batch, prepare
from test_v6_receipt_review_f3ec0ea7 import call, root_only


def business(out):
    row = out["row_objects"][0]
    return row["overall_score"], row["overall_score_raw"], row["recommendation"]


def reference(mp, mode="off"):
    with pytest.MonkeyPatch.context() as sub:
        sub.setenv("TFB_SCORING_SETTLE", mode)
        sub.setattr(de, "_PR_STAMP_ON", False)
        t.wire_engine_route(sub, t.make_engine(t.Counting()))
        return business(t.engine_call(batch()))


@pytest.mark.parametrize("opted,provenance", [(False, False), (True, False), (False, True), (True, True)])
def test_observation_error_never_changes_business(receipts_on, opted, provenance):
    mp = receipts_on
    expected = reference(mp)
    prepare(mp)
    mp.setattr(de, "_PR_STAMP_ON", provenance)

    def fail(*args, **kwargs):
        raise RuntimeError("synthetic proof failure")

    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(pr, "scoring_proof", fail)
        cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    assert business(cold) == expected
    assert business(warm) == expected
    if opted and pr.META_RECEIPT in cold["meta"]:
        assert signed(cold)["coverage"]["scorer_verifiable"] is False
    assert signed(warm)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("kind", ["control", "missing", "empty", "unchecked"])
def test_computed_weight_proof_must_be_affirmative(receipts_on, kind):
    mp = receipts_on
    prepare(mp)
    real = pr._weights_for

    def weights(*args, **kwargs):
        if kind == "missing":
            return None
        if kind == "empty":
            return {}
        proof = real(*args, **kwargs)
        return dict(proof, reproduces_raw=None) if kind == "unchecked" else proof

    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(pr, "_weights_for", weights)
        cold = call(batch())
    warm = call(batch(), 2)
    assert business(cold) == business(warm)
    for out in (cold, warm):
        assert signed(out)["coverage"]["scorer_verifiable"] == (kind == "control")


@pytest.mark.parametrize("fail_at", [0, 1, 2])
def test_failed_record_cannot_improve_on_reuse(receipts_on, fail_at):
    prepare(receipts_on)
    original = pr.zlib.compress
    calls = []

    def compress(*args, **kwargs):
        calls.append(1)
        if len(calls) == fail_at:
            raise RuntimeError("synthetic record failure")
        return original(*args, **kwargs)

    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(pr.zlib, "compress", compress)
        cold = call(batch())
    warm = call(batch(), 2)
    assert len(calls) >= fail_at
    assert business(cold) == business(warm)
    a, b = signed(cold), signed(warm)
    assert a["coverage"]["scorer_verifiable"] == (fail_at == 0)
    assert b["coverage"]["scorer_verifiable"] == (fail_at == 0)


@pytest.mark.parametrize("kind", ["control", "raise", "empty", "type"])
def test_instrument_method_attempts_are_separate(receipts_on, kind):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    old = asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))[0]

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def first(*args, **kwargs):
        if kind != "control":
            await engine.get_enriched_quotes(body["symbols"], PAGE)
        if kind == "raise":
            raise RuntimeError("synthetic post-fetch failure")
        if kind == "type":
            raise TypeError("synthetic post-fetch retry")
        return []

    async def second(*args, **kwargs):
        return [dict(old, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z")]

    root_only(mp, root)
    engine.get_analysis_rows_batch = first
    engine.get_analysis_quotes_batch = second
    out = call(body)
    assert out["meta"]["engine_method_used"] == "get_analysis_quotes_batch"
    assert out["row_objects"][0]["data_provider"] == "older_provider"
    assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("kind", ["control", "partial", "empty", "scoreless"])
def test_old_score_is_not_overwritten_by_reading_cache(receipts_on, kind):
    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine, page, syms = t._merge_path_engine("fresh", "none")
    current = asyncio.run(engine.get_enriched_quotes(syms, page))
    engine._symbol_snapshots.clear()
    for row in current:
        engine._symbol_snapshots[(page, row["symbol"])] = dict(
            row, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=15.)
    if kind == "scoreless":
        for _, row in engine._cache._data.values():
            for field in pr.SCORED_FIELDS:
                row.pop(field, None)
    original = engine.get_enriched_quotes

    async def fetch(*args, **kwargs):
        rows = await original(*args, **kwargs)
        if kind == "partial":
            return rows[1:]
        return [] if kind == "empty" else rows

    engine.get_enriched_quotes = fetch
    t.wire_engine_route(mp, engine)
    root_only(mp, lambda: engine.get_sheet_rows(page, limit=3, body={}))
    out = call(dict(page=page, symbols=syms, limit=3))
    assert len(out["row_objects"]) == 3
    assert all(row["overall_score"] is not None for row in out["row_objects"])
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (kind == "control")
    if kind != "control":
        assert any(x["classification"] == "unresolved" for x in rc["rows"])


@pytest.mark.parametrize("order", ["a", "b", "ab", "ba"])
def test_duplicate_settlement_pass_is_not_chosen_by_read_order(receipts_on, order):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    engines = {"a": prepare(mp), "b": t.make_engine(t.Counting())}
    sym = "ZQS6.US"

    async def write(profile):
        engine = engines[profile]
        engine._provider_profile_key = lambda: profile
        base = dict(t.SOURCE, symbol=sym, current_price=101., data_provider="eodhd")
        k = 3 if profile == "a" else 4
        # Start settlement on the object that received the first score.
        scored = dict(base)
        de._compute_scores_canonical_first(scored)
        pr.trajectory_run(scored, "published")
        for _ in range(2, k + 1):
            row = dict(base, _f7_settlement_active=True)
            de._compute_scores_canonical_first(row)
        pr.trajectory_run(scored, None)
        row.pop("_f7_settlement_active", None)
        pr.stamp_choice(row, "settled", k)
        day = 17 if profile == "a" else 18
        row["last_updated_utc"] = f"2026-12-{day}T11:00:00Z"
        await engine._cache.set(de._make_cache_key(sym, PAGE, profile), row)

    for profile in "ab":
        asyncio.run(write(profile))

    async def root():
        rows = []
        for profile in order:
            rows.extend(await engines[profile].get_enriched_quotes([sym], PAGE))
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(dict(batch(sym), limit=2))
    rc = signed(out)
    day = 18 if "b" in order else 17
    assert out["row_objects"][0]["last_updated_utc"] == f"2026-12-{day}T11:00:00Z"
    if rc["coverage"]["scorer_verifiable"]:
        seq = rc["rows"][0]["evidence_seq"]
        event = next(e for e in rc["events"] if e["seq"] == seq)
        assert event["stamp"]["settle_pass"] == (4 if "b" in order else 3)
    else:
        assert len(order) > 1


@pytest.mark.parametrize("prime", [False, True])
def test_resolved_setting_change_without_reader_replacement(receipts_on, prime):
    mp = receipts_on
    expected = reference(mp, "enforce")
    assert expected != reference(mp)
    state = ["off"]
    mp.setattr(de, "_f7_settle_mode", lambda: state[0])
    prepare(mp)
    if prime:
        signed(call(batch("ZQPRIME.US")))
    real = route._proxy_callable

    async def proxy(**kw):
        if kw["module_names"][0] != "routes.advanced_analysis":
            return await real(**kw)
        state[0] = "enforce"
        try:
            return await real(**kw)
        finally:
            state[0] = "off"

    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(route, "_proxy_callable", proxy)
        cold = call(batch(), 2)
    warm = call(batch(), 3)
    assert business(cold) == expected
    for out in (cold, warm):
        if business(out) == expected:
            assert signed(out)["coverage"]["scorer_verifiable"] is False


def test_configuration_changes_during_publication(receipts_on):
    mp = receipts_on
    prepare(mp)
    real = de._f7_settle_pass

    def settle(*args, **kwargs):
        with pytest.MonkeyPatch.context() as sub:
            sub.setenv("TFB_SCORING_SETTLE", "observe")
            return real(*args, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(de, "_f7_settle_pass", settle)
        cold = call(batch())
    warm = call(batch(), 2)
    assert business(cold) == business(warm)
    for out in (cold, warm):
        assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("width", [200, 3100000, 4250000])
def test_peak_with_one_large_input(receipts_on, width):
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    pr.finish(legacy, t._populated_session())
    pairs = [(dict(row, provider_note="x" * (width if i == 0 else 200)), patch)
             for i, (row, patch) in enumerate(t._scored_pairs(5))]
    session = new_session(t.golden_body(CASE, PAGE))
    c = session.collector
    gc.collect()
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        for row, patch in pairs:
            seq = c.scoring(row, "canonical", patch, c.capture(row))
            c.written(seq, dict(row, **patch))
        gc.collect()
        out = pr.finish(legacy, session)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()
    assert out["count"] == legacy["count"]
    assert peak <= 8 * 1024 * 1024, (peak, out["meta"][pr.META_STATUS])


@pytest.mark.parametrize("width", [0, 2100])
def test_peak_with_non_ascii_envelope(receipts_on, width):
    mp = receipts_on
    original = t.golden.page_rows

    def rows(page, keys):
        return [dict(row, recommendation_reason="ف" * width + str(i))
                for i, row in enumerate(original(page, keys))]

    mp.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, mp)
    session = t._populated_session()
    gc.collect()
    tracemalloc.start()
    try:
        before = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        out = pr.finish(legacy, session)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()
    assert out["count"] == legacy["count"]
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("case", [CASE, "G8_compact"])
@pytest.mark.parametrize("text", ["ascii-only", "مثال", "東京 😀"])
def test_m3_bound_covers_http_delta(receipts_on, case, text):
    mp = receipts_on
    sessions, built = t._capture_sessions(mp)
    extra = {"request_id": text}
    body = dict(t.golden_body(case, PAGE), **extra)
    base = t.golden.http_case(case, PAGE, mp, extra_body=extra)
    out = t.golden.http_case(case, PAGE, mp, headers(body), extra_body=extra)
    assert built
    signed(json.loads(out))
    assert 0 < len(out) - len(base) <= sessions[-1].added_response_bytes <= 512 * 1024
