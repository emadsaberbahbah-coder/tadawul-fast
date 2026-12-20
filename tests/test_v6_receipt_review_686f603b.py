"""Offline review cases for PR 1320 at 686f603b. Run beside the earlier review files."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on,
    root_only, route, signed, t,
)
from test_v6_receipt_review_9ba8cdbd import supply_engines

PAST = "2026-01-01T00:00:00Z"


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["live", "old", "advancing"])
def test_proxy_binds_the_row_it_actually_extracted(receipts_on, warm, mode):
    """The second projection retained an older row after an empty refresh."""
    engine, _, old, body = supply_engines(receipts_on)
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    if warm:
        asyncio.run(fetch(syms, PAGE))
    engine._bind_rows_reader = lambda: None
    stored, reads = [old], []

    async def snapshot(*args, **kwargs):
        return [dict(stored[-1])]

    async def refresh(symbols, page=""):
        return await fetch(symbols, page) if len(stored) == 1 else []

    engine._get_rows_from_external_reader = snapshot
    engine.get_enriched_quotes = refresh

    class Nested(dict):
        def get(self, key, default=None):
            if key == "rowObjects":
                reads.append(key)
                # At this head the first two reads are for selection, the third
                # is for publication and the fourth is a receipt-only reread.
                if mode == "advancing" and len(reads) > 3:
                    return [self.live]
            return super().get(key, default)

    async def root():
        first = (await engine.get_sheet_rows(PAGE, limit=1, body=body))["rows"][0]
        stored.append(dict(first, last_updated_utc=PAST))
        second = (await engine.get_sheet_rows(PAGE, limit=1, body=body))["rows"][0]
        nested = Nested(rowObjects=[first if mode == "live" else second])
        nested.live = first
        return {"page": PAGE, "status": "success", "data": nested, "results": []}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    actual = out["row_objects"][0]["last_updated_utc"]
    assert (actual == PAST) == (mode != "live")
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), (
        actual, len(reads), rc["rows"][0]["classification"])


@pytest.mark.parametrize("mode", ["live", "kept_symbol", "injected_symbol"])
def test_map_symbol_insertion_keeps_read_origin(receipts_on, mode):
    """Plain dictionaries. A rejected candidate supplies a row under its map key."""
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    sym = body["symbols"][0]
    previous = t.make_engine(t.Counting())
    previous._provider_profile_key = lambda: "previous"
    mp.setattr(pr, "_mono", lambda: 1000.0)
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    retained = dict(original, last_updated_utc=PAST)
    if mode == "injected_symbol":
        del retained["symbol"]
    key = de._make_cache_key(sym, PAGE, "previous")
    t._write(previous._cache, key, retained, False)
    assert pr.lookup_stamp(key, previous._cache._gen[key]) is None
    prior = []

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            prior.append(await previous.get_enriched_quote_dict(sym, PAGE))
            return None, {"proxy_call_outcome": "empty"}
        live = await engine.get_enriched_quote_dict(sym, PAGE)
        selected = live if mode == "live" else prior[0]
        return {"page": PAGE, "status": "success", sym: selected}, {"proxy_call_outcome": "ok"}

    mp.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    assert rc["selection"]["best_source"] == "advanced_proxy"
    row = out["row_objects"][0]
    assert row["symbol"] == sym and (row["last_updated_utc"] == PAST) == (mode != "live")
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), (
        row["last_updated_utc"], rc["rows"][0]["classification"])


@pytest.mark.parametrize("shared", [False, True])
def test_reusing_object_does_not_replace_earlier_read(receipts_on, shared):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    sym = body["symbols"][0]
    previous = t.make_engine(t.Counting())
    previous._provider_profile_key = lambda: "earlier"
    mp.setattr(pr, "_mono", lambda: 1000.0)
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, "earlier")
    t._write(previous._cache, key, original if shared else dict(original), False)
    prior, used = [], []

    async def root():
        prior.append(await previous.get_enriched_quote_dict(sym, PAGE))
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def winner(*args, **kwargs):
        used.append(await engine.get_enriched_quote_dict(sym, PAGE))
        return [prior[0]]

    root_only(mp, root)
    engine.get_analysis_rows_batch = winner
    out = call(body)
    rc = signed(out)
    assert prior[0] == used[0]
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert [e.get("candidate") for e in hits] == ["root_proxy", "instrument"]
    assert hits[0].get("stamp") is None and hits[1].get("stamp") is not None
    assert rc["coverage"]["scorer_verifiable"] is False, rc["rows"][0]["classification"]


@pytest.mark.parametrize("fill", [False, True])
def test_denial_replaces_previously_held_row_at_capacity(fill):
    collector = pr.Collector(pr._now_ns())
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0}
    collector.note_served(row, 1)
    if fill:
        collector.note_derived([{"symbol": "ZQGL01.US"} for _ in range(pr.MAX_SUPPLY_SNAPSHOTS - 1)], {})
    collector.note_derived([row], {})
    assert collector.lineage_of(dict(row)) != frozenset({1})
    assert collector.lineage_of(row) != frozenset({1})


@pytest.mark.parametrize("mode", ["original", "changed", "null", "removed"])
def test_published_price_is_compared_to_the_stamp(receipts_on, mode):
    engine = prepare(receipts_on)
    body = batch()
    row = asyncio.run(engine.get_enriched_quote_dict(body["symbols"][0], PAGE))
    price = row["current_price"]
    assert price is not None
    if mode == "removed":
        del row["current_price"]
    elif mode == "null":
        row["current_price"] = None
    elif mode == "changed":
        row["current_price"] += 1
    out = call(body)
    rc = signed(out)
    hit = next(e for e in rc["events"] if e["kind"] == "cache_hit")
    if hit.get("stamp") is not None:
        assert hit["stamp"]["identity"]["current_price"] == price
    published = out["row_objects"][0]["current_price"]
    if mode in ("removed", "null"):
        assert published is None
    assert rc["coverage"]["scorer_verifiable"] == (mode == "original"), (
        price, published, rc["rows"][0]["classification"])


@pytest.mark.parametrize("a,b", [(1, 1.0), (2**53, 2**53 + 1), (2**53 + 1, float(2**53))])
def test_numeric_equality_preserves_exact_values(a, b):
    assert pr._typed_equal(a, b) == (a == b)


@pytest.mark.parametrize("depth", [2, 16])
@pytest.mark.parametrize("large", [False, True])
def test_changed_nested_data_never_verifies(receipts_on, depth, large):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    row = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))

    def nested(leaf):
        for _ in range(depth):
            leaf = [leaf]
        return leaf

    row["scoring_errors"] = nested("before")
    if large:
        row["_extra"] = "x" * (540 * 1024)

    async def root():
        served = await engine.get_enriched_quotes([sym], PAGE)
        assert served[0]["scoring_errors"] == nested("before")
        served[0]["scoring_errors"] = nested("after")
        return {"page": PAGE, "status": "success", "row_objects": served}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["scoring_errors"] == nested("after")
    assert rc["coverage"]["scorer_verifiable"] is False, rc["rows"][0]["classification"]


@pytest.mark.parametrize("replacement", [1.0, True, "1.0"])
def test_binding_cache_write_checks_score_type(receipts_on, replacement):
    engine = prepare(receipts_on)
    sym = batch()["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    row = dict(t.SOURCE, symbol=sym)

    async def write():
        de._compute_scores_canonical_first(row)
        assert type(row["overall_penalty_factor"]) is float
        assert row["overall_penalty_factor"] == 1.0
        row["overall_penalty_factor"] = replacement
        await engine._cache.set(key, row)

    asyncio.run(write())
    st = pr.lookup_stamp(key, engine._cache._gen[key])
    assert (st is not None) == (type(replacement) is float)


@pytest.mark.parametrize("order", ["ab", "ba"])
@pytest.mark.parametrize("selected", ["a", "b"])
def test_evidence_seq_names_the_returned_generation(receipts_on, order, selected):
    """Two independent stamped writes. Only one of the two hits was published."""
    mp = receipts_on
    body = batch()
    sym = body["symbols"][0]
    engines = {"a": prepare(mp), "b": t.make_engine(t.Counting())}
    generations = {}
    times = {"a": "2026-12-17T11:00:00Z", "b": "2026-12-18T11:00:00Z"}
    mp.setattr(pr, "_mono", lambda: 1000.0)

    class Clock(t.scoring.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 19, 12, 0, tzinfo=tz)

    mp.setattr(t.scoring, "datetime", Clock)

    async def write(profile):
        engine = engines[profile]
        engine._provider_profile_key = lambda: profile
        row = dict(t.SOURCE, symbol=sym)
        de._compute_scores_canonical_first(row)
        row["last_updated_utc"] = times[profile]
        key = de._make_cache_key(sym, PAGE, profile)
        await engine._cache.set(key, row)
        generations[profile] = engine._cache._gen[key]

    for name in "ab":
        asyncio.run(write(name))

    async def root():
        rows = {}
        for name in order:
            rows[name] = (await engines[name].get_enriched_quotes([sym], PAGE))[0]
        return {"page": PAGE, "status": "success", "row_objects": [rows[selected]]}

    root_only(mp, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["last_updated_utc"] == times[selected]
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2 and hits[0]["generation"] != hits[1]["generation"]
    assert hits[0]["stamp"]["input_sha256"] == hits[1]["stamp"]["input_sha256"]
    assert hits[0]["stamp"]["output_replay_sha256"] == hits[1]["stamp"]["output_replay_sha256"]
    if rc["coverage"]["scorer_verifiable"]:
        seq = rc["rows"][0]["evidence_seq"]
        hit = next(e for e in hits if e["seq"] == seq)
        assert hit["generation"] == generations[selected], (order, selected, seq, generations)


def test_wide_row_peak_at_one_million_fields():
    """Stress extension of the 180,000-key case. The row exists before tracing."""
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "current_price": 100.0}
    row.update({str(i): 1 for i in range(1_000_000)})
    collector = pr.Collector(pr._now_ns())
    gc.collect()
    tracemalloc.start()
    try:
        initial = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        collector.served_fresh(row, "key", 1)
        peak = tracemalloc.get_traced_memory()[1] - initial
    finally:
        tracemalloc.stop()
        collector.clear()
    assert peak <= 8 * 1024 * 1024, peak
