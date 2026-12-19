"""Offline PR 1320 checks at f3ec0ea7. Place beside both earlier review files."""
import asyncio
import base64
import gc
import random
import sys
import tracemalloc
from decimal import Decimal
from pathlib import Path

import pytest
from starlette.requests import ClientDisconnect

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import (
    CASE, PAGE, clean_env, de, headers, new_session, pr, receipts_on, route, signed, t,
)
from test_v6_receipt_review_966b22b0 import batch, prepare


def root_only(mp, root):
    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            return await root(), {"proxy_call_outcome": "ok"}
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)


def call(body, i=1):
    return t.engine_call(body, headers(body, i))


@pytest.mark.parametrize("source", ["control", "same", "cross"])
def test_failed_batch_cannot_supply_snapshot_proof(receipts_on, source):
    import core.reviewed_instrument_classes as ric

    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine, page, syms = t._merge_path_engine("fresh", "none")
    fresh = asyncio.run(engine.get_enriched_quotes(syms, page))
    engine._symbol_snapshots.clear()
    old = {x["symbol"]: dict(x, data_provider="older_provider", pe_ttm=15.,
                             last_updated_utc="2026-01-01T00:00:00Z") for x in fresh}
    if source == "cross":
        async def best(sym):
            return old[sym]

        engine._get_best_snapshot_row = best
    else:
        engine._symbol_snapshots.update({(page, k): v for k, v in old.items()})
    real = ric.reviewed_quote_rows
    calls = []

    def review(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1 and source != "control":
            raise RuntimeError("synthetic post-fetch failure")
        return real(*args, **kwargs)

    mp.setattr(ric, "reviewed_quote_rows", review)
    t.wire_engine_route(mp, engine)
    root_only(mp, lambda: engine.get_sheet_rows(page, limit=3, body={}))
    out = call(dict(page=page, symbols=syms, limit=3))
    rc = signed(out)
    assert calls and len(out["row_objects"]) == 3
    expected = "eodhd" if source == "control" else "older_provider"
    assert all(x["data_provider"] == expected for x in out["row_objects"])
    assert rc["coverage"]["scorer_verifiable"] == (source == "control")
    if source != "control":
        assert all(x["classification"] == "unresolved" for x in rc["rows"])


@pytest.mark.parametrize("read_discarded", [False, True])
def test_direct_fallback_is_independent_of_rejected_reads(receipts_on, read_discarded):
    mp = receipts_on
    engine = prepare(mp)
    other = t.make_engine(t.Counting())
    body = batch()
    row = asyncio.run(other.get_enriched_quotes(body["symbols"], PAGE))[0]

    async def direct(*args, **kwargs):
        return [dict(row, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z")]

    async def root():
        if read_discarded:
            await other.get_enriched_quotes(body["symbols"], PAGE)
        return {"status": "error", "page": PAGE, "row_objects": []}

    engine.get_analysis_rows_batch = direct
    root_only(mp, root)
    out = call(body)
    rc = signed(out)
    assert rc["selection"]["dispatch"] == "instrument_mode"
    assert out["row_objects"][0]["data_provider"] == "older_provider"
    assert rc["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("order", ["a", "b", "ab", "ba"])
def test_winning_configuration_independent_of_read_order(receipts_on, order):
    mp = receipts_on
    engines = {"a": prepare(mp), "b": t.make_engine(t.Counting())}
    sym = "ZQS6.US"

    async def write(profile):
        eng = engines[profile]
        eng._provider_profile_key = lambda: profile
        row = dict(t.SOURCE, symbol=sym, current_price=101., data_provider="eodhd")
        with pytest.MonkeyPatch.context() as settings:
            if profile == "b":
                settings.setenv("TFB_FLOW", "on")
            de._compute_scores_canonical_first(row)
        day = 17 if profile == "a" else 18
        row["last_updated_utc"] = f"2026-12-{day}T11:00:00Z"
        await eng._cache.set(de._make_cache_key(sym, PAGE, profile), row)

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
    assert out["count"] == 1
    day = 18 if "b" in order else 17
    assert out["row_objects"][0]["last_updated_utc"] == f"2026-12-{day}T11:00:00Z"
    assert rc["coverage"]["scorer_verifiable"] == (order == "a")


def settle_control(mp, mode):
    """The same request on a separate cold engine, receipts and provenance off, settlement in `mode`."""
    with pytest.MonkeyPatch.context() as sub:
        sub.setenv("TFB_SCORING_SETTLE", mode)
        sub.setattr(de, "_PR_STAMP_ON", False)
        t.wire_engine_route(sub, t.make_engine(t.Counting()))
        return t.engine_call(batch())["row_objects"][0]["overall_score"]


def test_config_restored_before_receipt(receipts_on):
    mp = receipts_on
    enforce = settle_control(mp, "enforce")
    assert enforce != settle_control(mp, "off")
    prepare(mp)
    real = route._proxy_callable

    async def proxy(**kw):
        if kw["module_names"][0] != "routes.advanced_analysis":
            return await real(**kw)
        with pytest.MonkeyPatch.context() as settings:
            settings.setenv("TFB_SCORING_SETTLE", "enforce")
            return await real(**kw)

    mp.setattr(route, "_proxy_callable", proxy)
    out = call(batch())
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] == enforce
    assert rc["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("value", [1, Decimal("1")])
def test_flow_weight_proof_consistent_on_reuse(receipts_on, value):
    mp = receipts_on
    mp.setenv("TFB_FLOW_SCORE", "on")
    mp.setenv("TFB_FLOW", "on")
    engine = prepare(mp)
    actual = engine._apply_yahoo_enrichment_pass

    async def enrich(*args, **kwargs):
        return dict(await actual(*args, **kwargs), decision_symbol=value, flow="STRONG_ACCUMULATION")

    engine._apply_yahoo_enrichment_pass = enrich
    results = [call(batch(), i) for i in (1, 2)]
    assert all(out["row_objects"][0]["overall_score_raw"] == 63.55 for out in results)
    a, b = map(signed, results)
    if isinstance(value, int):
        assert a["coverage"]["scorer_verifiable"] is True
    assert a["coverage"]["scorer_verifiable"] == b["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("fault", ["control", "weights", "digest"])
@pytest.mark.parametrize("reuse", ["warm", "join"])
def test_transient_proof_failure(receipts_on, fault, reuse):
    mp = receipts_on
    prepare(mp, .01)
    body = batch()
    attr = "replay_digest" if fault == "digest" else "_weights_for"
    real = getattr(pr, attr)
    calls = []

    def transient(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            if fault == "weights":
                return {"status": "computed", "reproduces_raw": False}
            if fault == "digest":
                raise ValueError("synthetic replay failure")
        return real(*args, **kwargs)

    mp.setattr(pr, attr, transient)

    async def pair():
        if reuse == "join":
            return await asyncio.gather(*(t.route_call(body, headers(body, i)) for i in (1, 2)))
        return [await t.route_call(body, headers(body, i)) for i in (1, 2)]

    a, b = map(signed, asyncio.run(pair()))
    assert calls
    assert a["coverage"]["scorer_verifiable"] == (fault == "control")
    assert b["coverage"]["scorer_verifiable"] == (fault == "control")


def test_ordinary_leader_missing_replay_digest(receipts_on):
    mp = receipts_on
    prepare(mp)

    def fail(*args, **kwargs):
        raise ValueError("synthetic replay failure")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(pr, "replay_digest", fail)
        cold = t.engine_call(batch())
    warm = call(batch(), 2)
    assert cold["row_objects"][0]["overall_score"] == warm["row_objects"][0]["overall_score"]
    assert signed(warm)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("raises", [False, True])
def test_disconnect_clears_all_provenance(receipts_on, raises):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    prepare(mp)
    sessions, built = t._capture_sessions(mp)

    async def disconnected(self):
        if raises:
            raise ClientDisconnect()
        return True

    mp.setattr(route.Request, "is_disconnected", disconnected)
    try:
        call(batch())
    except ClientDisconnect:
        pass
    c = sessions[0].collector
    assert not built and not sessions[0].ready and c.closed
    c.settle_run({"symbol": "LATE.US"}, "published")
    c.settle_choice({"symbol": "LATE.US"}, "pass1")
    for name in ("events", "inputs", "outputs", "unreplayable", "errors",
                 "_settle_index", "_runs", "_choices", "_lineage"):
        assert not getattr(c, name, None), name


@pytest.mark.parametrize("random_bytes,width", [(0, 200), (800, 47500), (2150, 46000)])
def test_peak_during_capture_through_finish(receipts_on, random_bytes, width):
    rng = random.Random(42)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    pr.finish(legacy, t._populated_session())
    pairs = []
    for row, patch in t._scored_pairs(5):
        note = base64.b64encode(rng.randbytes(random_bytes)).decode().ljust(width, "x")
        pairs.append((dict(row, provider_note=note), patch))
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
