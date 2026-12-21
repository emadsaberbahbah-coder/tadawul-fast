"""Offline publication and lineage checks for PR 1320 at 82222ff9."""
import asyncio
import sys
from collections import OrderedDict, UserList
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_9ba8cdbd import supply_engines


@pytest.mark.parametrize("shape", ["live", "plain", "overlay"])
@pytest.mark.parametrize("kind", [dict, OrderedDict])
def test_sheet_rejected_supply(receipts_on, shape, kind):
    """The winning sheet must not attribute a rejected row to a stamped cache hit."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    old = t.make_engine(t.Counting())
    old._provider_profile_key = lambda: "old"
    key = de._make_cache_key(sym, PAGE, "old")
    good = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    bad = kind(good, market_cap=1234567890., last_updated_utc="2026-01-01T00:00:00Z")
    t._write(old._cache, key, bad, False)
    assert pr.lookup_stamp(key, old._cache._gen[key]) is None
    prior = []
    fetch = engine.get_enriched_quotes
    engine._bind_rows_reader = lambda: None

    async def external(*args, **kwargs):
        return []

    class Rows(list):
        def __iter__(self):
            return iter([dict(prior[0])])

    async def quotes(symbols, page=""):
        rows = await fetch(symbols, page)
        if shape == "live":
            return rows
        return [dict(prior[0])] if shape == "plain" else Rows(rows)

    engine._get_rows_from_external_reader = external
    engine.get_enriched_quotes = quotes

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            prior.append(await old.get_enriched_quote_dict(sym, PAGE))
            return None, {"proxy_call_outcome": "empty"}
        return await engine.get_sheet_rows(PAGE, limit=1, body=body), {"proxy_call_outcome": "ok"}

    receipts_on.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2 and hits[0]["stamp"] is None and hits[1]["stamp"]
    assert out["row_objects"][0]["market_cap"] == (10000000000. if shape == "live" else 1234567890.)
    assert rc["coverage"]["scorer_verifiable"] == (shape == "live")


@pytest.mark.parametrize("path,kind", [
    (p, k) for p in ("sheet", "merge", "instrument", "nested")
    for k in ("live", "plain", "view", "tuple")
    if p in ("sheet", "merge") or k != "tuple"
])
@pytest.mark.parametrize("warm", [False, True])
def test_production_view(receipts_on, kind, warm, path):
    """Attribute what production iterated, including duplicates discarded during pairing."""
    engine, _, old, body = supply_engines(receipts_on)
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    if warm:
        asyncio.run(fetch(syms, PAGE))

    async def empty(*args, **kwargs):
        return []

    async def prior(*args, **kwargs):
        return [{"symbol": syms[0]}]

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def quotes(*args, **kwargs):
        live = await fetch(syms, PAGE)
        assert len(live) == 1 and pr.scored_fields(live[0]) == pr.scored_fields(old)
        if kind == "live":
            return {"data": live} if path == "nested" else live
        if path == "sheet":
            rows = [old]
        elif path == "merge":
            rows = [old, live[0]]
        else:
            rows = [live[0], old]

        class View(tuple if kind == "tuple" else list):
            def __iter__(self):
                return iter(rows)

        result = rows if kind == "plain" else View(live)
        return {"data": result} if path == "nested" else result

    if path in ("instrument", "nested"):
        root_only(receipts_on, root)
        engine.get_analysis_rows_batch = quotes
    else:
        engine._bind_rows_reader = lambda: None
        engine._get_rows_from_external_reader = prior if path == "merge" else empty
        engine.list_symbols_for_page = empty
        engine.get_enriched_quotes = quotes
        root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    assert row["data_provider"] == ("older_provider" if path == "sheet" and kind != "live" else "eodhd")
    expected_cap = 1234567890. if path == "sheet" and kind != "live" else 10000000000.
    assert row["market_cap"] == expected_cap
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("kind", ["live", "plain", "ordered"])
@pytest.mark.parametrize("path", ["advanced", "direct"])
def test_keep_traced_live_after_unrelated(receipts_on, kind, path):
    """Keep directly served rows traceable across the advanced route conversion."""
    import routes.advanced_analysis as adv

    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    old = t.make_engine(t.Counting())
    old._provider_profile_key = lambda: "old"
    key = de._make_cache_key("OTHER.US", PAGE, "old")
    value = asyncio.run(old.get_enriched_quote_dict("OTHER.US", PAGE))
    if kind == "ordered":
        value = OrderedDict(value)
    t._write(old._cache, key, value, False)

    async def core(*args, **kwargs):
        if kind != "live":
            entity = await old.get_enriched_quote_dict("OTHER.US", PAGE)
            assert entity is value
        return await engine.get_enriched_quotes(syms, PAGE)

    async def no_health(*args, **kwargs):
        return {}

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            if path == "advanced":
                return await real_proxy(**kwargs)
            return {"status": "success", "page": PAGE, "row_objects": await core()}, {"proxy_call_outcome": "ok"}
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(adv, "core_get_sheet_rows", core)
    mp.setattr(adv, "_provider_health_with_budget", no_health)
    mp.setattr(adv, "get_settings_cached", lambda: None)
    mp.setattr(adv, "_auth_passed", lambda **kwargs: True)
    mp.setattr(route, "_proxy_callable", root_proxy)
    out = call(body)
    assert out["count"] == 1
    assert out["row_objects"][0]["symbol"] == syms[0]
    assert out["row_objects"][0]["data_provider"] == "eodhd"
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("kind", [bytes, bytearray])
@pytest.mark.parametrize("method", ["plain", "length", "bytes"])
def test_binary_read_interference(receipts_on, kind, method):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    calls = []

    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    live = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))

    async def root():
        row = dict(live)
        calls.append(0)

        class CustomBinary(kind):
            def __bytes__(self):
                if method == "bytes":
                    calls[-1] += 1
                    row["overall_score"] = 61. + calls[-1]
                return bytes(memoryview(self))

            def __len__(self):
                if method == "length":
                    calls[-1] += 1
                    row["overall_score"] = 61. + calls[-1]
                return super().__len__()

        row["scoring_errors"] = CustomBinary(b"abc")
        await engine._cache.set(key, row)
        rows = await engine.get_enriched_quotes([sym], PAGE)
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    before = t.engine_call(body)
    after = call(body)
    assert before["row_objects"][0]["overall_score"] == after["row_objects"][0]["overall_score"]
    assert calls[0] == calls[1]


@pytest.mark.parametrize("kind", ["normal", "byte", "score", "ticker"])
def test_nested_cached_container(receipts_on, kind):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    calls = []

    class Binary(bytearray):
        __slots__ = ()

        def __bytes__(self):
            calls[-1] += 1
            self[0] += 1
            return bytes(memoryview(self))

    class Version(UserList):
        def __str__(self):
            calls[-1] += 1
            self.data[0] += 1
            return str(self.data[0])

    class Ticker(list):
        def __str__(self):
            calls[-1] += 1
            self[0] += 1
            return sym

    async def root():
        calls.append(0)
        cached = dict(original)
        if kind == "byte":
            cached["scoring_errors"] = Binary(b"abc")
        if kind == "score":
            cached["scoring_schema_version"] = Version([1])
        if kind == "ticker":
            cached["symbol"] = Ticker([1])
        await engine._cache.set(key, cached)
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    off = t.engine_call(body)
    on = call(body)
    key_name = {"byte": "scoring_errors", "score": "scoring_schema_version"}.get(kind, "symbol")
    before = off["row_objects"][0].get(key_name)
    after = on["row_objects"][0].get(key_name)
    assert before == after, calls


@pytest.mark.parametrize("outer", [list, tuple, set, frozenset])
@pytest.mark.parametrize("pair", ["same", "reordered", "changed"])
def test_nested_set(receipts_on, outer, pair):
    held = outer([frozenset([1, 9])])
    replacement = {"same": [1, 9], "reordered": [9, 1], "changed": [9, 2]}[pair]
    published = outer([frozenset(replacement)])
    check_published(receipts_on, held, published)


def test_binary_subclass_metadata(receipts_on):
    class Payload(bytearray):
        pass

    held = Payload(b"abc")
    held.tag = "old"
    published = Payload(b"abc")
    published.tag = "new"
    check_published(receipts_on, held, published)


def check_published(receipts_on, held, published):
    """The row match must distinguish values that project differently in the response."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def write():
        row = dict(t.SOURCE, symbol=sym)
        de._compute_scores_canonical_first(row)
        # Review of b569f781 (ZQ-26, complete-state guard; fixture change approved by ChatGPT): the value is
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
    # Review of f0efb2b5 (ZQ-26 P1-1; fixture change submitted to ChatGPT): a scalar subclass (text, int or float
    # other than NumPy's float64) is outside the verify set, since the route's own conversions of it can differ
    # from its built-in value: such a row is never matched, whatever its published projection.
    expected = actual == route._json_safe(held) and not _scalar_subclass_inside(held)
    assert rc["coverage"]["scorer_verifiable"] == expected


def _scalar_subclass_inside(value, depth=0):
    if depth > 32:
        return False
    tv = type(value)
    if tv not in (str, int, float, bool) and isinstance(value, (str, int, float)):
        np = sys.modules.get("numpy")
        return not (np is not None and tv is np.float64)
    if isinstance(value, dict):
        return any(_scalar_subclass_inside(k, depth + 1) or _scalar_subclass_inside(v, depth + 1)
                   for k, v in value.items())
    if isinstance(value, (list, tuple, set, frozenset)):
        return any(_scalar_subclass_inside(v, depth + 1) for v in value)
    return False


@pytest.mark.parametrize("failure", ["none", "copy", "identity"])
def test_call_cleanup_after_assembly_exception(receipts_on, failure):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    other = "ZQGL01.US"
    asyncio.run(engine.get_enriched_quotes([sym], PAGE))
    saved = []

    class BadCopy(dict):
        def __iter__(self):
            return super().__iter__()

        def keys(self):
            raise TypeError("assembly error")

    class BadName:
        def __str__(self):
            raise TypeError("assembly error")

    second = dict(symbol=other, requested_symbol=other)
    if failure == "copy":
        second = BadCopy(second)
    if failure == "identity":
        second["requested_symbol"] = BadName()
    key = de._make_cache_key(other, PAGE, engine._provider_profile_key())
    t._write(engine._cache, key, second, False)

    async def root():
        if failure == "none":
            await engine.get_enriched_quotes([sym, other], PAGE)
        else:
            with pytest.raises(TypeError, match="assembly error"):
                await engine.get_enriched_quotes([sym, other], PAGE)
        saved.append(len(getattr(pr.current(), "_call_serves", {})))
        rows = await engine.get_enriched_quotes([sym], PAGE)
        saved.append(len(getattr(pr.current(), "_call_serves", {})))
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"]
    assert saved == [0, 0]
