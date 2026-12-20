"""Offline checks of published rows and attribution for PR 1320 at 59d23cdd."""
import asyncio
import sys
from collections import OrderedDict
from pathlib import Path
from types import MappingProxyType

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)


@pytest.mark.parametrize("path", ["proxy", "instrument"])
@pytest.mark.parametrize("kind", ["plain", "ordered", "nested"])
@pytest.mark.parametrize("variant", ["live", "prior", "copy", "batch", "batch_copy"])
def test_nonplain_rejected_row(receipts_on, variant, kind, path):
    """A rejected row and its copies cannot take credit for a separate stamped read."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    old = t.make_engine(t.Counting())
    old._provider_profile_key = lambda: "old"
    key = de._make_cache_key(sym, PAGE, "old")
    good = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    past = "2026-01-01T00:00:00Z"
    bad = dict(good, last_updated_utc=past)
    if kind == "ordered":
        bad = OrderedDict(bad)
    if kind == "nested":
        class OldErrors(list):
            pass

        bad["scoring_errors"] = OldErrors(bad["scoring_errors"])

    t._write(old._cache, key, bad, False)
    assert pr.lookup_stamp(key, old._cache._gen[key]) is None
    prior = []

    async def load_row():
        live = await engine.get_enriched_quote_dict(sym, PAGE)
        if variant == "live":
            return live
        if variant in ("copy", "batch_copy"):
            copied = dict(prior[0])
            if kind == "nested":
                copied["scoring_errors"] = list(copied["scoring_errors"])
            return copied
        return prior[0]

    async def provider(*args, **kwargs):
        return {sym: await load_row()}

    engine.get_analysis_rows_batch = provider

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            if variant in ("batch", "batch_copy"):
                prior.extend(await old.get_enriched_quotes([sym], PAGE))
            else:
                prior.append(await old.get_enriched_quote_dict(sym, PAGE))
            return None, {"proxy_call_outcome": "empty"}
        if path == "instrument":
            return None, {"proxy_call_outcome": "empty"}
        row = await load_row()
        return {"page": PAGE, "status": "success", "row_objects": [row]}, {"proxy_call_outcome": "ok"}

    receipts_on.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2 and hits[0]["stamp"] is None and hits[1]["stamp"]
    assert (out["row_objects"][0]["last_updated_utc"] == past) == (variant != "live")
    assert rc["coverage"]["scorer_verifiable"] == (variant == "live"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("variant", ["single", "plain", "ordered", "proxy"])
@pytest.mark.parametrize("warm", [False, True])
def test_instrument_duplicate(receipts_on, variant, warm):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def provider(*args, **kwargs):
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        old = dict(live, market_cap=1234567890.)
        if variant == "single":
            return [live]
        cls = {"plain": dict, "ordered": OrderedDict, "proxy": MappingProxyType}[variant]
        return [live, cls(old)]

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10000000000.
    assert rc["coverage"]["scorer_verifiable"] == (variant == "single")


@pytest.mark.parametrize("variant", ["plain", "custom", "advancing"])
def test_get_sheet_rows_outer_list(receipts_on, variant):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    engine._bind_rows_reader = lambda: None

    async def prior(*args, **kwargs):
        return [{"symbol": syms[0]}]

    class Results(list):
        n = 0

        def __iter__(self):
            self.n += 1
            if variant == "advancing" and self.n > 1:
                return iter([dict(self[0], market_cap=1234567890.)])
            return super().__iter__()

    async def quotes(symbols, page=""):
        live = await fetch(symbols, page)
        return live if variant == "plain" else Results(live)

    engine._get_rows_from_external_reader = prior
    engine.get_enriched_quotes = quotes
    root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    before = t.engine_call(body)
    after = call(body)
    assert before["row_objects"][0]["market_cap"] == after["row_objects"][0]["market_cap"]


@pytest.mark.parametrize("shape", ["plain", "list", "nested", "map"])
def test_instrument_reads(receipts_on, shape):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    calls = []

    class Revisions(list):
        def __iter__(self):
            calls[-1] += 1
            self[0]["overall_score"] = 60.0 + calls[-1]
            return super().__iter__()

    class Quotes(dict):
        def items(self):
            calls[-1] += 1
            self[syms[0]]["overall_score"] = 60.0 + calls[-1]
            return super().items()

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def provider(*args, **kwargs):
        calls.append(0)
        rows = await engine.get_enriched_quotes(syms, PAGE)
        if shape == "plain":
            return rows
        if shape == "map":
            return Quotes({syms[0]: rows[0]})
        if shape == "nested":
            return {"data": Revisions(rows)}
        return Revisions(rows)

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    off = t.engine_call(body)
    on = call(body)
    assert off["meta"]["dispatch"] == on["meta"]["dispatch"] == "instrument_mode"
    before = off["row_objects"][0]["overall_score"]
    after = on["row_objects"][0]["overall_score"]
    assert before == after, calls


@pytest.mark.parametrize("dynamic", [False, True])
def test_cache_read_interference(receipts_on, dynamic):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    original = asyncio.run(engine.get_enriched_quote_dict(syms[0], PAGE))
    key = de._make_cache_key(syms[0], PAGE, engine._provider_profile_key())
    calls = []

    class Revisions(dict):
        def get(self, key, default=None):
            if key == "overall_score":
                calls[-1] += 1
                if dynamic:
                    self[key] = 60.0 + calls[-1]
            return super().get(key, default)

    async def root():
        calls.append(0)
        cached = Revisions(original)
        await engine._cache.set(key, cached)
        rows = await engine.get_enriched_quotes(syms, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    off = t.engine_call(body)
    on = call(body)
    before = off["row_objects"][0]["overall_score"]
    after = on["row_objects"][0]["overall_score"]
    assert before == after, calls


@pytest.mark.parametrize("held,published", [
    ({"a"}, frozenset({"a"})), (frozenset({"a"}), {"a"}), (b"abc", bytearray(b"abc")),
    ({"a"}, {"a"}), ({"a"}, {"b"}), (b"abc", b"abc"), (b"abc", b"def"),
    (set([1, 9]), set([9, 1])),
])
def test_published_types(receipts_on, held, published):
    """The row match must distinguish values that project differently in the response."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def write():
        row = dict(t.SOURCE, symbol=sym)
        de._compute_scores_canonical_first(row)
        # Review of b569f781 (ZQ-26, complete-state guard; fixture change submitted to ChatGPT): the value is
        # set as one of the engine's own transformations, so the guard advances across it and the published-row
        # match alone decides the case, as this test intends.
        before = pr.transform_begin(row)
        row["scoring_errors"] = held
        pr.note_enrichment(row, before)
        await engine._cache.set(de._make_cache_key(sym, PAGE, engine._provider_profile_key()), row)

    asyncio.run(write())

    async def root():
        live = (await engine.get_enriched_quotes([sym], PAGE))[0]
        assert type(live["scoring_errors"]) is type(held) and live["scoring_errors"] == held
        return {"page": PAGE, "status": "success", "row_objects": [dict(live, scoring_errors=published)]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    actual = out["row_objects"][0]["scoring_errors"]
    assert actual == route._json_safe(published)
    assert rc["coverage"]["scorer_verifiable"] == (actual == route._json_safe(held))


@pytest.mark.parametrize("change", ["none", "changed", "restored"])
def test_batch_after_restore(receipts_on, change):
    """An intervening read can observe a different snapshot from the final batch copy."""
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    cached = asyncio.run(engine.get_enriched_quote_dict(syms[0], PAGE))
    cap = cached["market_cap"]

    async def root():
        job = asyncio.create_task(engine.get_enriched_quotes(syms, PAGE))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not job.done()
        hits = [e for e in pr.current().events if e["kind"] == "cache_hit"]
        assert len(hits) == 1
        if change != "none":
            cached["market_cap"] = 1234567890.
        other = await engine.get_enriched_quote_dict(syms[0], PAGE)
        assert other is cached
        assert not job.done()
        if change == "restored":
            cached["market_cap"] = cap
        return {"page": PAGE, "status": "success", "row_objects": await job}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2
    assert out["row_objects"][0]["market_cap"] == (1234567890. if change == "changed" else cap)
    row = rc["rows"][0]
    # ZQ-26 (round 26): a cached buffer whose observed inputs were replaced in place keeps no stamp while it
    # differs, so the intervening read of the "restored" case served a row without evidence. That mutation is
    # outside the engine's own paths: the row is refused safely (every serve must name the same evidence).
    assert rc["coverage"]["scorer_verifiable"] == (change == "none")
    if change == "none":
        assert row["evidence_seq"] == hits[0]["seq"]
    else:
        assert hits[1]["stamp"] is None
        if change == "restored":
            assert "ambiguous_serves" in row["conflicts"]


@pytest.mark.parametrize("cancel", [False, True])
def test_call_cleanup(receipts_on, cancel):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    saved = []

    async def root():
        job = asyncio.create_task(engine.get_enriched_quotes(syms, PAGE))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert not job.done()
        hits = [e for e in pr.current().events if e["kind"] == "cache_hit"]
        assert len(hits) == 1
        if cancel:
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
        else:
            await job
        saved.append(len(getattr(pr.current(), "_call_serves", {})))
        rows = await engine.get_enriched_quotes(syms, PAGE)
        saved.append(len(getattr(pr.current(), "_call_serves", {})))
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"]
    assert saved == [0, 0]
