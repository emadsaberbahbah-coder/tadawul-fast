"""Offline regression checks for PR 1320 at 9ba8cdbd. Place beside the nine earlier review files."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on,
    root_only, route, signed, t,
)


def supply_engines(mp):
    body = batch()
    syms = body["symbols"]
    previous = t.make_engine(t.Counting())
    previous._provider_profile_key = lambda: "old"
    fetch = previous._fetch_patch

    async def earlier(*args, **kwargs):
        row = await fetch(*args, **kwargs)
        return dict(row, name="Historical Inc.", data_provider="older_provider",
                    last_updated_utc="2026-01-01T00:00:00Z", market_cap=1234567890.0)

    previous._fetch_patch = earlier
    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(de, "_PR_STAMP_ON", False)
        old = asyncio.run(previous.get_enriched_quotes(syms, PAGE))[0]
    live = prepare(mp)
    return live, previous, old, body


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("case", ["old", "live", "control", "loser", "failed", "empty", "rejected_root"])
def test_held_row_must_belong_to_kept_read(receipts_on, warm, case):
    mp = receipts_on
    engine, previous, old, body = supply_engines(mp)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used = []
    prior = []

    async def loser():
        prior.extend(await previous.get_enriched_quotes(syms, PAGE))

    async def winner(*args, **kw):
        if case != "old":
            used.extend(await engine.get_enriched_quotes(syms, PAGE))
        published = used[0] if case == "live" else old
        return [published]

    async def first(*args, **kw):
        await loser()
        if case == "failed":
            raise RuntimeError("discard this method")
        return []

    if case in ("failed", "rejected_root", "empty"):
        async def root():
            if case == "rejected_root":
                await loser()
            return {"status": "error", "page": PAGE, "row_objects": []}

        root_only(mp, root)
        if case in ("failed", "empty"):
            engine.get_analysis_rows_batch = first
            engine.get_analysis_quotes_batch = winner
        else:
            engine.get_analysis_rows_batch = winner
    else:
        async def proxy(**kw):
            if kw["module_names"][0] == "routes.advanced_analysis":
                return {"status": "success", "page": PAGE, "row_objects": await winner()}, {"proxy_call_outcome": "ok"}
            if case == "loser":
                await loser()
            return None, {"proxy_call_outcome": "empty"}

        mp.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    assert out["count"] == 1
    row = out["row_objects"][0]
    if case in ("failed", "rejected_root", "empty", "loser"):
        assert len(prior) == 1 and prior[0]["market_cap"] == row["market_cap"]
    if case != "old":
        assert len(used) == 1
        assert pr.scored_fields(old) == pr.scored_fields(used[0])
        assert old["market_cap"] != used[0]["market_cap"]
    live = case == "live"
    assert row["symbol"] == syms[0]
    assert row["data_provider"] == ("eodhd" if live else "older_provider")
    if case in ("failed", "rejected_root", "empty"):
        assert rc["selection"]["dispatch"] == "instrument_mode"
    else:
        assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == live


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("case", ["live", "old", "unused", "after"])
def test_snapshot_does_not_certify_itself(receipts_on, warm, case):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    engine._bind_rows_reader = lambda: None

    async def stale(*args, **kwargs):
        return [old]

    engine._get_rows_from_external_reader = stale
    fetch = engine.get_enriched_quotes

    async def failed(symbols, page=""):
        raise RuntimeError("no refresh")

    if case != "live":
        engine.get_enriched_quotes = failed

    async def root():
        if case == "unused":
            await fetch(syms, PAGE)
        result = await engine.get_sheet_rows(PAGE, limit=1, body=body)
        if case == "after":
            await fetch(syms, PAGE)
        return result

    root_only(mp, root)
    out = call(body)
    rc = signed(out)
    assert out["count"] == 1 and rc["selection"]["best_source"] == "root_proxy"
    row = out["row_objects"][0]
    assert row["data_provider"] == ("eodhd" if case == "live" else "older_provider")
    assert rc["coverage"]["scorer_verifiable"] == (case == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["live", "old", "discarded"])
def test_untraced_proxy_projection(receipts_on, warm, kind):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used = []
    fields = ("symbol", "current_price", "recommendation", *pr.SCORED_FIELDS)
    reduced = {k: old[k] for k in fields if k in old}

    async def root():
        if kind != "old":
            used.extend(await engine.get_enriched_quotes(syms, PAGE))
        rows = used if kind == "live" else [reduced]
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(body)
    assert out["count"] == 1
    if kind != "old":
        assert len(used) == 1 and used[0]["market_cap"] != old["market_cap"]
        assert all(used[0][k] == v for k, v in reduced.items())
    row = out["row_objects"][0]
    assert row["overall_score"] == old["overall_score"]
    assert row["data_provider"] == ("eodhd" if kind == "live" else None)
    assert signed(out)["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["live", "old", "stale", "ticker", "requested_symbol", "code", "quote"])
def test_engine_only_path_before_projection(receipts_on, warm, kind):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    if warm:
        asyncio.run(fetch(syms, PAGE))

    async def empty(*args, **kwargs):
        return []

    engine._bind_rows_reader = lambda: None
    engine._get_rows_from_external_reader = empty
    engine.list_symbols_for_page = empty
    used = []

    async def quotes(symbols, page=""):
        if kind == "old":
            return [old]
        used.extend(await fetch(symbols, page))
        if kind == "live":
            return used
        if kind == "stale":
            return [old]
        other = {"symbol": "OTHER.US"} if kind == "quote" else "OTHER.US"
        return [dict(old, **{kind: other})]

    engine.get_enriched_quotes = quotes
    root_only(mp, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    assert out["count"] == 1
    if kind != "old":
        assert len(used) == 1 and pr.scored_fields(used[0]) == pr.scored_fields(old)
    row = out["row_objects"][0]
    assert row["symbol"] == syms[0]
    assert row["data_provider"] == ("eodhd" if kind == "live" else "older_provider")
    assert signed(out)["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["live", "old", "stale", "key_only", "nested", "model"])
def test_instrument_map_binding_uses_key_and_value(receipts_on, warm, kind):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used = []

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    class Quote:
        def model_dump(self, mode="python"):
            return dict(old)

    async def provider(*args, **kwargs):
        if kind != "old":
            used.extend(await engine.get_enriched_quotes(syms, PAGE))
        row = dict(used[0] if kind == "live" else old)
        if kind in ("key_only", "nested"):
            for k in ("symbol", "symbol_normalized", "requested_symbol", "ticker"):
                row.pop(k, None)
        result = {syms[0]: Quote() if kind == "model" else row}
        return {"data": result} if kind == "nested" else result

    root_only(mp, root)
    engine.get_analysis_rows_batch = provider
    out = call(body)
    assert out["count"] == 1
    if kind != "old":
        assert len(used) == 1 and pr.scored_fields(used[0]) == pr.scored_fields(old)
    row = out["row_objects"][0]
    assert row["symbol"] == syms[0]
    assert row["data_provider"] == ("eodhd" if kind == "live" else "older_provider")
    rc = signed(out)
    assert rc["selection"]["dispatch"] == "instrument_mode"
    assert out["meta"]["engine_method_used"] == "get_analysis_rows_batch"
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("when", ["steady_low", "steady_high", "during_score"])
def test_scoring_consumed_weight(receipts_on, opted, when):
    mp = receipts_on
    key = "TFB_CANDLE_STRUCTURE_MOMENTUM_WEIGHT"
    mp.setenv("TFB_CANDLE_STRUCTURE_MOMENTUM", "1")
    mp.setenv(key, "0.9" if when == "steady_high" else "0.1")
    page = "Market_Leaders"
    body = dict(symbols=t.engine_symbols(page, 1), page=page, limit=1)
    engine = prepare(mp)
    source = engine._apply_yahoo_enrichment_pass

    async def provider(*a, **kw):
        return dict(await source(*a, **kw), candle_structure="STRONG_BEARISH")

    engine._apply_yahoo_enrichment_pass = provider
    start = de._label_truth_percent_tags
    momentum = t.scoring._apply_structural_momentum
    consumed = []

    def begin(row):
        if when == "during_score":
            mp.setenv(key, "0.9")
        return start(row)

    def restore(*args, **kwargs):
        value = momentum(*args, **kwargs)
        consumed.append(t.scoring._candle_structure_momentum_weight())
        if when == "during_score":
            mp.setenv(key, "0.1")
        return value

    mp.setattr(de, "_label_truth_percent_tags", begin)
    mp.setattr(t.scoring, "_apply_structural_momentum", restore)
    cold = call(body) if opted else t.engine_call(body)
    warm = call(body, 2)
    assert business(cold) == business(warm)
    assert consumed == [0.1 if when == "steady_low" else 0.9]
    receipts = [signed(cold), signed(warm)] if opted else [signed(warm)]
    if opted and receipts[0]["coverage"]["scorer_verifiable"]:
        rc = receipts[0]
        ev = next(e for e in rc["events"] if e.get("path") == "canonical")
        row = pr.decode_evidence(rc["evidence"])["inputs"][ev["input_sha256"]]
        replay = t.scoring.compute_scores(row)
        same = pr.replay_digest(pr.encode_value(replay)) == ev["output_replay_sha256"]
        assert same, (business(cold), replay["overall_score"])
    flags = [rc["coverage"]["scorer_verifiable"] for rc in receipts]
    assert flags == [when != "during_score"] * len(flags)


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("failed_read", [False, True])
def test_manifest_must_resolve_active_setting(receipts_on, opted, failed_read):
    mp = receipts_on
    mp.setenv("TFB_CANDLE_STRUCTURE_MOMENTUM", "1")
    page = "Market_Leaders"
    body = dict(symbols=t.engine_symbols(page, 1), page=page, limit=1)
    engine = prepare(mp)
    source = engine._apply_yahoo_enrichment_pass

    async def provider(*a, **kw):
        return dict(await source(*a, **kw), candle_structure="STRONG_BEARISH")

    engine._apply_yahoo_enrichment_pass = provider
    label = "scoring.candle_structure_momentum_weight"
    if failed_read:
        mp.setattr(pr, "_EFFECTIVE_READERS", tuple(
            (name, mod, "missing_setting" if name == label else attr, invoke)
            for name, mod, attr, invoke in pr._EFFECTIVE_READERS
        ))
    cold = call(body) if opted else t.engine_call(body)
    warm = call(body, 2)
    assert business(cold) == business(warm)
    receipts = [signed(cold), signed(warm)] if opted else [signed(warm)]
    for rc in receipts:
        assert ("value" in rc["e2"]["configuration"]["effective"][label]) != failed_read
    flags = [rc["coverage"]["scorer_verifiable"] for rc in receipts]
    assert flags == [not failed_read] * len(flags)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("width", [8, 800000])
def test_supply_capture_peak_for_nested_key(receipts_on, warm, width):
    mp = receipts_on
    if hasattr(pr, "_SYMBOL_FIELD_NAMES"):
        mp.setattr(pr, "_SYMBOL_FIELD_NAMES", {})
    engine = prepare(mp)
    enrich = engine._apply_yahoo_enrichment_pass
    note = {"س" * width: 1}

    async def provider(*args, **kwargs):
        return dict(await enrich(*args, **kwargs), provider_note=note)

    engine._apply_yahoo_enrichment_pass = provider
    syms = batch()["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    method = "cache_event" if warm else "served_fresh"
    original = getattr(pr.Collector, method)
    peaks = []

    def measure(*args, **kwargs):
        gc.collect()
        tracemalloc.start()
        try:
            start = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            result = original(*args, **kwargs)
            peaks.append(tracemalloc.get_traced_memory()[1] - start)
            return result
        finally:
            tracemalloc.stop()

    mp.setattr(pr.Collector, method, measure)
    collector = pr.Collector(pr._now_ns())
    token = pr._COLLECTOR.set(collector)
    try:
        rows = asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    finally:
        pr._COLLECTOR.reset(token)
    assert len(rows) == 1 and rows[0]["overall_score"] is not None
    assert max(peaks) <= 8 * 1024 * 1024, peaks
