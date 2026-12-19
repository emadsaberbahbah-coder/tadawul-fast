"""Offline regression probes for PR 1320 at 966b22b0. Run beside the 32e49dda review."""
import asyncio
import base64
import datetime
import random
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import (
    CASE, PAGE, clean_env, de, headers, new_session, populate, pr,
    receipts_on, route, signed, t,
)


def batch(symbol="ZQGL00.US"):
    return {"page": PAGE, "symbols": [symbol], "limit": 1}


def prepare(mp, delay=0.0):
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine = t.make_engine(t.Counting(), delay=delay)
    t.wire_engine_route(mp, engine)
    return engine


def test_receipt_module_unavailable(clean_env):
    clean_env.setattr(route, "_producer_receipt", None)
    out = t.golden.run_case(CASE, PAGE, clean_env)
    assert t.golden.digest(out) == t.golden.GOLDEN[t.gkey(CASE, PAGE)], out["count"]


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("discarded", [False, True])
def test_instrument_fallback(receipts_on, compact, discarded):
    mp = receipts_on
    sym = "ZQS6.US"
    body = batch(sym)
    if compact:
        body["response_shape"] = route.RESPONSE_SHAPE_COMPACT
    engine = t.make_engine(t.Counting())
    engine._provider_profile_key = lambda: "a"
    row = dict(t.SOURCE, symbol=sym, current_price=101., data_provider="eodhd")
    de._compute_scores_canonical_first(row)
    t._write(engine._cache, de._make_cache_key(sym, PAGE, "a"), row, False)
    t.wire_engine_route(mp, engine)

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            if discarded:
                other = dict(t.SOURCE, symbol=sym, current_price=101., data_provider="yahoo")
                de._compute_scores_canonical_first(other)
                assert pr.scored_fields(row) == pr.scored_fields(other)
            return {"status": "error", "page": PAGE, "row_objects": []}, {"proxy_call_outcome": "ok"}
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)
    rc = signed(t.engine_call(body, headers(body)))
    assert rc["selection"]["dispatch"] == "instrument_mode"
    assert rc["coverage"]["scorer_verifiable"] is False, rc["rows"][0]
    assert rc["rows"][0]["classification"] in ("unresolved", "cached_unstamped")


def test_dedup_keeps_unstamped_winner(receipts_on):
    mp = receipts_on
    sym = "ZQS6.US"
    body = dict(batch(sym), limit=2)
    a = prepare(mp)
    b = t.make_engine(t.Counting())

    async def write(engine, profile, provider, day, stamped):
        engine._provider_profile_key = lambda: profile
        row = dict(t.SOURCE, symbol=sym, current_price=101., data_provider=provider,
                   last_updated_utc=f"2026-12-{day}T11:00:00Z")
        mp.setattr(de, "_PR_STAMP_ON", stamped)
        de._compute_scores_canonical_first(row)
        mp.setattr(de, "_PR_STAMP_ON", True)
        await engine._cache.set(de._make_cache_key(sym, PAGE, profile), row)

    asyncio.run(write(a, "a", "eodhd", 18, False))
    asyncio.run(write(b, "b", "yahoo", 17, True))

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            rows = await b.get_enriched_quotes([sym], PAGE) + await a.get_enriched_quotes([sym], PAGE)
            return {"status": "success", "page": PAGE, "row_objects": rows}, {"proxy_call_outcome": "ok"}
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)
    out = t.engine_call(body, headers(body))
    assert out["count"] == 1 and out["row_objects"][0]["data_provider"] == "eodhd"
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] is False, rc["rows"][0]


@pytest.mark.parametrize("kind", ["control", "weights", "depth"])
@pytest.mark.parametrize("reuse", ["warm", "join"])
def test_proof_cannot_improve_on_reuse(receipts_on, kind, reuse):
    mp = receipts_on
    engine = prepare(mp, .01)
    if kind == "weights":
        mp.setattr(pr, "_weights_for", lambda *a, **k: {"status": "computed", "reproduces_raw": False})
    if kind == "depth":
        actual = engine._apply_yahoo_enrichment_pass

        async def enrich(*args, **kwargs):
            row = await actual(*args, **kwargs)
            note = "hello"
            for _ in range(19):
                note = {"inner": note}
            return dict(row, provider_note=note)

        engine._apply_yahoo_enrichment_pass = enrich
    body = batch()

    async def pair():
        if reuse == "join":
            return await asyncio.gather(*(t.route_call(body, headers(body, i)) for i in (1, 2)))
        return [await t.route_call(body, headers(body, i)) for i in (1, 2)]

    a, b = map(signed, asyncio.run(pair()))
    assert any(e["kind"] == ("join" if reuse == "join" else "cache_hit") for e in b["events"])
    assert a["coverage"]["scorer_verifiable"] == (kind == "control")
    assert b["coverage"]["scorer_verifiable"] == (kind == "control"), b["rows"][0]


@pytest.mark.parametrize("opted", [True, False])
def test_configuration_at_scoring(receipts_on, opted):
    mp = receipts_on
    prepare(mp)
    prime, body = batch("ZQPRIME.US"), batch()
    signed(t.engine_call(prime, headers(prime, 1)))
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    cold = t.engine_call(body, headers(body, 2) if opted else None)
    mp.delenv("TFB_SCORING_SETTLE")
    warm = t.engine_call(body, headers(body, 3))
    rc = signed(warm)
    if cold["row_objects"][0]["overall_score"] == warm["row_objects"][0]["overall_score"]:
        assert rc["coverage"]["scorer_verifiable"] is False, rc["rows"][0]


def test_flow_candle_config(clean_env):
    mp = clean_env
    mp.setenv("TFB_FLOW_SCORE", "on")
    mp.setenv("TFB_CANDLE_STRUCTURE_MOMENTUM", "on")
    eng = t.make_engine(t.Counting())
    bars = [dict(date=str(datetime.date(2026, 5, 1) + datetime.timedelta(days=i)),
                 open=40.+i, high=41.+i, low=39.+i, close=41.+i, volume=10000) for i in range(80)]
    results = []
    for flow, candle in ("00", "10", "01", "11"):
        mp.setenv("TFB_FLOW", flow)
        mp.setenv("TFB_CANDLE_STRUCTURE", candle)
        row = dict(t._scored_row(), _decision_symbol=True)
        row.update(eng._compute_history_patch_from_rows(bars))
        raw = t.scoring.compute_scores(row)["overall_score_raw"]
        results.append((pr.configuration_manifest()["sha256"], raw))
    assert len({h for h, _ in results}) == 4, results


def test_provider_error_is_not_insufficient(clean_env):
    row = dict(t._scored_row(), last_error_class="insufficient_scoring_inputs")
    out, c = t._run_scoring(clean_env, row, collect=True, stamp=False)
    assert out["overall_score_raw"] == 62.83
    assert c.events[0]["weights"]["reproduces_raw"] is True


def test_original_shape_checked(receipts_on):
    extra = {"response_shape": {"token": "synthetic-only"}}
    body = dict(t.golden_body(CASE, PAGE), **extra)
    h = headers(body)
    hashes = []
    orig = pr.request_digest

    def spy(raw):
        hashes.append(1)
        return orig(raw)

    receipts_on.setattr(pr, "request_digest", spy)
    result = t.run_golden(CASE, PAGE, receipts_on, h, extra_body=extra)
    assert not hashes and "producer_receipt" not in result["meta"]


def test_one_authentication(receipts_on):
    prepare(receipts_on)
    calls = []

    def allow(**kwargs):
        calls.append(1)
        return True

    receipts_on.setattr(route, "_auth_passed", allow)
    body = batch()
    signed(t.engine_call(body, headers(body)))
    assert calls == [1]


def test_cancel_during_disconnect_check(receipts_on):
    mp = receipts_on
    prepare(mp)
    body = dict(batch(), limit=2, symbols=t.engine_symbols(PAGE, 2))
    sessions, built = t._capture_sessions(mp)

    async def cancel():
        entered = asyncio.Event()

        async def check(self):
            entered.set()
            await asyncio.Event().wait()

        mp.setattr(route.Request, "is_disconnected", check)
        task = asyncio.create_task(t.route_call(body, headers(body)))
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(cancel())
    c = sessions[0].collector
    assert not built and not sessions[0].ready and c.closed
    assert not c.events and not c.inputs and not c.outputs and not c.evidence_bytes


def test_oversize_peak(receipts_on):
    rng = random.Random(42)
    notes = (base64.b64encode(rng.randbytes(27000)).decode() for _ in range(125))
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    session = new_session(t.golden_body(CASE, PAGE))
    populate(session, notes)
    assert not session.collector.dropped_records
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


def test_bound_applies_after_settlement(receipts_on):
    prepare(receipts_on)

    async def store():
        row = t._s6_row("ZQGL00.US", 101., "eodhd")
        row["scoring_recommendation_source"] = ""
        patch = dict(t.SCORE_SET)
        pr.stamp(row, patch, ("i" * 64, None))
        pending = pr._PENDING.get(asyncio.current_task()) or {}
        if id(row) not in pending:
            return None
        size = len(pr.canonical_bytes(pending[id(row)][1]))
        row["scoring_recommendation_source"] = "x" * max(0, 2047 - size)
        pr.stamp(row, patch, ("i" * 64, None))
        pr.stamp_choice(row, "settled", 3)
        key = "review-stamp-size"
        return pr.lookup_stamp(key, pr.cache_written(key, row))

    kept = asyncio.run(store())
    assert kept is None or len(pr.canonical_bytes(kept)) <= 2048
