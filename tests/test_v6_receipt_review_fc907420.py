"""Offline regression checks for PR 1320 at fc907420. Place beside the four earlier reviews."""
import asyncio
import base64
import gc
import random
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    CASE, PAGE, batch, business, call, clean_env, de, headers, new_session, pr, prepare, receipts_on,
    reference, root_only, route, signed, t,
)


@pytest.mark.parametrize("hook,opted", [
    ("control", True), ("control", False), ("carry_stamp", False), ("cache_written", False),
    ("carry", True), ("carry_stamp", True), ("cache_event", True), ("cache_written", True),
    ("served_fresh", True), ("settle_run", True), ("set_candidate", True),
    ("check_before_compaction", True),
])
def test_hooks_cannot_change_publication(receipts_on, hook, opted):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    expected = reference(mp, "enforce")
    prepare(mp)
    if hook == "cache_event":
        assert business(call(batch())) == expected
    calls = []

    def broken(*args, **kwargs):
        calls.append(1)
        raise RuntimeError("synthetic receipt failure")

    if hook != "control":
        mp.setattr(pr if hasattr(pr, hook) else pr.Collector, hook, broken)
    out = call(batch(), 2) if opted else t.engine_call(batch())
    assert calls or hook == "control"
    assert len(out["row_objects"]) == 1
    assert business(out) == expected


def snapshot_setup(mp):
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine, page, syms = t._merge_path_engine("fresh", "none")
    current = asyncio.run(engine.get_enriched_quotes(syms, page))
    engine._symbol_snapshots.clear()
    for row in current:
        engine._symbol_snapshots[(page, row["symbol"])] = dict(
            row, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=15.)
    t.wire_engine_route(mp, engine)
    return engine, dict(page=page, symbols=syms, limit=3)


@pytest.mark.parametrize("kind", ["first", "second", "retry"])
def test_discarded_root_signature_attempt_is_not_evidence(receipts_on, kind):
    import routes.advanced_analysis as adv

    mp = receipts_on
    real_proxy = route._proxy_callable
    engine, body = snapshot_setup(mp)
    fetch = engine.get_enriched_quotes
    calls = []

    async def quotes(*args, **kwargs):
        calls.append(1)
        if kind == "second" or len(calls) > 1:
            return []
        return await fetch(*args, **kwargs)

    async def news_veto(rows):
        if kind == "retry" and len(calls) == 1:
            raise TypeError("synthetic helper got an unexpected keyword argument 'page'")

    engine.get_enriched_quotes = quotes
    engine._apply_news_veto = news_veto
    mp.setattr(adv, "core_get_sheet_rows", engine.get_sheet_rows)

    async def no_health(*args, **kwargs):
        return {}

    mp.setattr(adv, "_provider_health_with_budget", no_health)
    mp.setattr(adv, "get_settings_cached", lambda: None)
    mp.setattr(adv, "_auth_passed", lambda **kwargs: True)

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            return await real_proxy(**kwargs)
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", root_proxy)
    out = call(body)
    assert len(calls) == (2 if kind == "retry" else 1)
    assert len(out["row_objects"]) == 3
    assert all(r["data_provider"] == ("eodhd" if kind == "first" else "older_provider")
               for r in out["row_objects"])
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == (kind == "first")


@pytest.mark.parametrize("fail", ["none", "discard_symbol", "begin_attempt", "supply"])
def test_instrumentation_failure_does_not_authenticate_empty_fetch(receipts_on, fail):
    mp = receipts_on
    engine, body = snapshot_setup(mp)
    fetch = engine.get_enriched_quotes

    async def quotes(*args, **kwargs):
        await fetch(*args, **kwargs)
        return []

    def boom(*args, **kwargs):
        raise RuntimeError("synthetic instrumentation failure")

    engine.get_enriched_quotes = quotes
    root_only(mp, lambda: engine.get_sheet_rows(PAGE, limit=3, body={}))
    if fail == "discard_symbol":
        mp.setattr(pr.Collector, "discard_symbol", boom)
    if fail == "begin_attempt":
        mp.setattr(pr, "begin_attempt", boom)
    if fail == "supply":
        mp.setattr(de, "_pr_supply_check", boom)
    out = call(body)
    assert len(out["row_objects"]) == 3
    assert all(r["data_provider"] == "older_provider" for r in out["row_objects"])
    if pr.META_RECEIPT in out["meta"]:
        rc = signed(out)
        assert rc["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("prefetch", [False, True])
def test_per_symbol_call_cannot_lend_another_symbol_its_read(receipts_on, prefetch):
    mp = receipts_on
    engine = prepare(mp)
    syms = t.engine_symbols(PAGE, 2)
    fetch = engine.get_enriched_quotes
    old = asyncio.run(fetch(syms, PAGE))[1]

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def single(symbol, **kwargs):
        if symbol == syms[0]:
            return (await fetch(syms if prefetch else syms[:1], PAGE))[0]
        return dict(old, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z")

    root_only(mp, root)
    for name in ("get_analysis_rows_batch", "get_analysis_quotes_batch", "get_enriched_quotes_batch",
                 "get_quotes_batch", "quotes_batch", "get_enriched_quotes", "get_quotes"):
        setattr(engine, name, None)
    engine.get_enriched_quote_dict = single
    out = call(dict(page=PAGE, symbols=syms, limit=2))
    assert "per-symbol" in out["meta"]["engine_method_used"]
    assert any(r["data_provider"] == "older_provider" for r in out["row_objects"])
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("phase", ["control", "off", "pass1", "pass2"])
def test_entire_publication_configuration(receipts_on, phase):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    expected = reference(mp, "enforce")
    prepare(mp)
    name = "_f7_settle_pass" if phase == "off" else "_compute_scores_canonical_first"
    original = getattr(de, name)
    calls = []

    def switch(*args, **kwargs):
        calls.append(1)
        if phase == "off" or phase == f"pass{len(calls)}":
            with pytest.MonkeyPatch.context() as sub:
                sub.setenv("TFB_SCORING_SETTLE", "off")
                return original(*args, **kwargs)
        return original(*args, **kwargs)

    mp.setattr(de, name, switch)
    cold, warm = call(batch()), call(batch(), 2)
    assert len(calls) >= (2 if phase == "pass2" else 1)
    assert business(cold) == business(warm)
    if phase == "control":
        assert business(cold) == expected
    if phase in ("pass1", "off"):
        assert business(cold) != expected
    for out in (cold, warm):
        assert signed(out)["coverage"]["scorer_verifiable"] == (phase == "control")


def fail(*args, **kwargs):
    raise RuntimeError("synthetic receipt failure")


@pytest.mark.parametrize("which", ["control", "collector", "stamp"])
def test_unresolved_choice_cannot_disappear(receipts_on, which):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    mp.setenv("TFB_SETTLE_UNRESOLVED", "enforce")
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "2")
    expected = reference(mp, "enforce")
    prepare(mp)
    if which == "stamp":
        mp.setattr(pr, "stamp_choice", fail)
    if which == "collector":
        mp.setattr(pr.Collector, "settle_choice", fail)
    cold, warm = call(batch()), call(batch(), 2)
    assert business(cold) == business(warm) == expected
    if which == "control":
        assert any(e.get("choice") == "unresolved_publish" for e in signed(cold)["events"])
    for out in (cold, warm):
        if pr.META_RECEIPT in out["meta"]:
            assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("phase", [1, 2, 3])
def test_proof_failure_in_published_path(receipts_on, phase):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    expected = reference(mp, "enforce")
    prepare(mp)
    real = pr.scoring_proof
    seen = []

    def proof(*args, **kwargs):
        seen.append(1)
        if len(seen) == phase:
            raise RuntimeError("synthetic proof failure")
        return real(*args, **kwargs)

    mp.setattr(pr, "scoring_proof", proof)
    cold, warm = call(batch()), call(batch(), 2)
    assert len(seen) >= phase
    assert business(cold) == business(warm) == expected
    for out in (cold, warm):
        if pr.META_RECEIPT in out["meta"]:
            assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("width", [100, 1100000])
@pytest.mark.parametrize("reuse", ["warm", "join"])
def test_provenance_bound_equal_for_both_leaders(receipts_on, opted, width, reuse):
    engine = prepare(receipts_on, 0.01)
    yahoo = engine._apply_yahoo_enrichment_pass

    async def enrich(*args, **kwargs):
        return dict(await yahoo(*args, **kwargs), provider_note="x" * width)

    engine._apply_yahoo_enrichment_pass = enrich
    body = batch()

    async def pair():
        a = t.route_call(body, headers(body, 1) if opted else None)
        b = t.route_call(body, headers(body, 2))
        if reuse == "join":
            return await asyncio.gather(a, b)
        return await a, await b

    first, second = asyncio.run(pair())
    assert business(first) == business(second)
    if opted and (width == 100 or pr.META_RECEIPT in first["meta"]):
        assert signed(first)["coverage"]["scorer_verifiable"] == (width == 100)
    rc = signed(second)
    assert any(e["kind"] == ("join" if reuse == "join" else "cache_hit") for e in rc["events"])
    assert rc["coverage"]["scorer_verifiable"] == (width == 100)


@pytest.mark.parametrize("kind", ["control", "series", "rates", "nearcap", "jitter"])
def test_peak_with_compound_input(receipts_on, kind):
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    pr.finish(legacy, t._populated_session())
    rng = random.Random(42)
    pairs = []
    for i, (row, patch) in enumerate(t._scored_pairs(5)):
        note = "x" * 200
        if kind == "series" and not i:
            note = list(range(45000))
        if kind == "rates" and not i:
            note = [round(100 * rng.random(), 2) for _ in range(50000)]
        if kind == "nearcap" and i >= 119:
            note = base64.b64encode(rng.randbytes(738000)).decode()
        if kind == "jitter":
            note = base64.b64encode(rng.randbytes(34500)).decode()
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
