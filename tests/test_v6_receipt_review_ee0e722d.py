"""Offline PR 1320 checks at ee0e722d. Place beside the eight earlier review files."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on, reference,
    root_only, route, signed, t,
)
from test_v6_receipt_review_10a22732 import note_engine


@pytest.mark.parametrize("kind", ["fresh", "old", "ticker", "requested_symbol", "Symbol", "Requested Symbol"])
def test_engine_raw_quote_alias(receipts_on, kind):
    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine, page, syms = t._merge_path_engine("fresh", "none")
    fetch = engine.get_enriched_quotes
    fresh = asyncio.run(fetch(syms, page))
    old = dict(fresh[0], data_provider="older_provider", pe_ttm=11.5, last_updated_utc="2026-01-01T00:00:00Z")

    async def quotes(symbols, page=""):
        if kind == "old":
            return [old] + await fetch(symbols[1:], page)
        live = await fetch(symbols, page)
        if kind != "fresh":
            live[0] = dict(old, **{kind: "OTHER.US"})
        return live

    engine.get_enriched_quotes = quotes
    t.wire_engine_route(mp, engine)
    root_only(mp, lambda: engine.get_sheet_rows(page, limit=3, body={}))
    out = call(dict(page=page, symbols=syms, limit=3))
    rc = signed(out)
    assert out["count"] == 3
    published = next(x for x in out["row_objects"] if x["symbol"] == syms[0])
    assert published["data_provider"] == ("eodhd" if kind == "fresh" else "older_provider")
    assert rc["coverage"]["scorer_verifiable"] == (kind == "fresh")


@pytest.mark.parametrize("kind", ["fresh", "old", "ticker", "code", "instrument", "security",
                                  "symbol_code", "symbol_normalized", "requested-symbol", "quote", "snapshot"])
def test_projected_alias(receipts_on, kind):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(a, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=11.5)

    async def root():
        if kind == "old":
            rows = [old]
        else:
            rows = await engine.get_enriched_quotes(syms, PAGE)
            if kind in ("quote", "snapshot"):
                rows = [{"symbol": syms[0], kind: dict(old, symbol="OTHER.US", requested_symbol="OTHER.US")}]
            elif kind != "fresh":
                rows = [dict(old, **{kind: "OTHER.US"})]
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(body)
    assert out["count"] == 1 and out["row_objects"][0]["symbol"] == syms[0]
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if kind == "fresh" else "older_provider")
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (kind == "fresh")


@pytest.mark.parametrize("field", ["code", "instrument", "requested-symbol", "ticker"])
@pytest.mark.parametrize("kind", ["fresh", "old", "unsliced", "sliced"])
def test_root_alias_before_slice(receipts_on, kind, field):
    import routes.advanced_analysis as adv

    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = dict(batch(), top_n=2, limit=2 if kind == "unsliced" else 1)
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(a, data_provider="older_provider", last_updated_utc="2026-12-18T00:00:00Z", pe_ttm=11.5)
    for key in ("symbol", "Symbol", "ticker", "requested_symbol"):
        old.pop(key, None)
    old[field] = syms[0]
    limits = []

    async def core(*args, **kwargs):
        limits.append(kwargs["limit"])
        if kind == "old":
            return [old]
        row = (await engine.get_enriched_quotes(syms, PAGE))[0]
        row = dict(row, last_updated_utc="2026-12-17T00:00:00Z")
        return [row] if kind == "fresh" else [old, row]

    async def no_health(*args, **kwargs):
        return {}

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            return await real_proxy(**kwargs)
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(adv, "core_get_sheet_rows", core)
    mp.setattr(adv, "_provider_health_with_budget", no_health)
    mp.setattr(adv, "get_settings_cached", lambda: None)
    mp.setattr(adv, "_auth_passed", lambda **kwargs: True)
    mp.setattr(route, "_proxy_callable", root_proxy)
    out = call(body)
    assert limits == [2] and out["count"] == 1
    assert out["row_objects"][0]["symbol"] == syms[0]
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if kind == "fresh" else "older_provider")
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == (kind == "fresh")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("case", ["old", "live", "discarded"])
def test_same_symbol_score_and_price_do_not_prove_supply(receipts_on, warm, case):
    mp = receipts_on
    body = batch()
    syms = body["symbols"]
    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(de, "_PR_STAMP_ON", False)
        previous = t.make_engine(t.Counting())
        fetch = previous._fetch_patch

        async def earlier(*args, **kwargs):
            row = await fetch(*args, **kwargs)
            return dict(row, name="Historical Inc.", data_provider="older_provider",
                        last_updated_utc="2026-01-01T00:00:00Z", market_cap=1234567890.0)

        previous._fetch_patch = earlier
        old = asyncio.run(previous.get_enriched_quotes(syms, PAGE))[0]

    engine = prepare(mp)
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    read = []

    async def root():
        if case != "old":
            read.extend(await engine.get_enriched_quotes(syms, PAGE))
        rows = read if case == "live" else [old]
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(body)
    if case != "old":
        assert len(read) == 1 and read[0]["symbol"] == old["symbol"]
        assert read[0]["current_price"] == old["current_price"]
        assert pr.scored_fields(read[0]) == pr.scored_fields(old)
        assert read[0]["market_cap"] != old["market_cap"]
    assert out["count"] == 1
    expected = read[0] if case == "live" else old
    for key in ("symbol", "data_provider", "market_cap", "overall_score"):
        assert out["row_objects"][0][key] == expected[key]
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == (case == "live")


@pytest.mark.parametrize("case", ["fresh", "indices", "old", "mismatch", "swapped"])
def test_proxy_symbol_map_before_extraction(receipts_on, case):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    name = syms[0]
    seed = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(seed, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=11.5)

    async def root():
        payload = {"status": "success", "page": PAGE, "OTHER.US": old}
        if case == "old":
            return payload
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        if case == "fresh":
            return {"status": "success", "page": PAGE, name: live}
        if case == "indices":
            return {"0": live}
        if case == "swapped":
            payload[name] = dict(live, symbol="OTHER.US", requested_symbol="OTHER.US", ticker="OTHER.US")
        return payload

    root_only(mp, root)
    out = call(body)
    ok = case in ("fresh", "indices")
    assert out["count"] == 1 and out["row_objects"][0]["symbol"] == name
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if ok else "older_provider")
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == ok


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("restore_after", [0, 1, 2])
def test_consumed_mode_bound_to_exact_manifest(receipts_on, opted, restore_after):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    control = reference(mp, "enforce")
    prepare(mp)
    score, mode = de._compute_scores_canonical_first, de._f7_settle_mode
    reads = []

    def start(row):
        if restore_after and not row.get("_f7_settlement_active"):
            mp.setenv("TFB_SCORING_SETTLE", "off")
        return score(row)

    def read():
        actual = mode()
        if actual == "off":
            reads.append(actual)
            if len(reads) == restore_after:
                mp.setenv("TFB_SCORING_SETTLE", "enforce")
        return actual

    mp.setattr(de, "_compute_scores_canonical_first", start)
    mp.setattr(de, "_f7_settle_mode", read)
    cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    assert len(reads) == restore_after
    assert business(cold) == business(warm)
    assert (business(cold) == control) == (restore_after == 0)
    receipts = [signed(cold), signed(warm)] if opted else [signed(warm)]
    for rc in receipts:
        assert rc["e2"]["configuration"]["effective"]["engine.settle_mode"]["value"] == "enforce"
    flags = [rc["coverage"]["scorer_verifiable"] for rc in receipts]
    assert flags == [restore_after == 0] * len(flags)


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("case", ["small", "binary", "set_member", "merge", "mapping_key"])
def test_capture_peak_before_record_refusal(receipts_on, opted, case):
    mp = receipts_on
    if case == "mapping_key":
        note = {"س" * 800000: 1}
    elif case == "merge":
        note = frozenset(chr(65 + i) * 270000 for i in range(34))
    elif case == "binary":
        note = b"x" * 3600000
    else:
        note = {b"x" * (3600000 if case == "set_member" else 36000), b"c"}
    note_engine(mp, {batch()["symbols"][0]: note})
    obj, name = (pr.Collector, "capture") if opted else (pr, "capture_for_stamp")
    capture = getattr(obj, name)
    peaks = []

    def measure(*args, **kwargs):
        gc.collect()
        tracemalloc.start()
        try:
            start = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            result = capture(*args, **kwargs)
            peaks.append(tracemalloc.get_traced_memory()[1] - start)
            return result
        finally:
            tracemalloc.stop()

    mp.setattr(obj, name, measure)
    out = call(batch()) if opted else t.engine_call(batch())
    assert out["count"] == 1 and business(out)[0] is not None
    assert max(peaks) <= 8 * 1024 * 1024, peaks
