"""Offline publication, evidence and peak-allocation checks for PR 1320 at 628e5530."""
import asyncio
import sys
from datetime import date, datetime, timedelta, timezone, tzinfo
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_82222ff9 import check_published
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("path,base", [
    ("sheet", list), ("sheet", tuple), ("merge", list), ("merge", tuple), ("instrument", list)
])
@pytest.mark.parametrize("passive", [False, True])
def test_normal_subclass(receipts_on, path, base, passive):
    """A result with no overrides has exactly the contents of the built-in."""
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes

    class Results(base):
        pass

    async def provider(*args, **kwargs):
        live = await fetch(syms, PAGE)
        return Results(live) if passive else base(live)

    async def empty(*args, **kwargs):
        return []

    async def prior(*args, **kwargs):
        return [{"symbol": syms[0]}]

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    if path == "instrument":
        engine.get_analysis_rows_batch = provider
        root_only(receipts_on, root)
    else:
        engine._bind_rows_reader = lambda: None
        engine._get_rows_from_external_reader = prior if path == "merge" else empty
        engine.list_symbols_for_page = empty
        engine.get_enriched_quotes = provider
        root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10000000000.
    assert rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", ["live", "plain", "view"])
def test_duplicate_in_mapping_view(receipts_on, nested, kind):
    """Both public keys must count, including the one a dict view adds."""
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    sym = syms[0]

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def provider(*args, **kwargs):
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        current = {sym: live}
        combined = {sym: live, sym.lower(): dict(live, market_cap=1234567890.)}

        class Results(dict):
            def __iter__(self):
                return iter(combined)

            def __len__(self):
                return len(combined)

            def __getitem__(self, key):
                return combined[key]

            def get(self, key, default=None):
                return combined.get(key, default)

            def keys(self):
                return combined.keys()

            def items(self):
                return combined.items()

            def values(self):
                return combined.values()

        rows = {"live": current, "plain": combined, "view": Results(current)}[kind]
        return {"data": rows} if nested else rows

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10000000000.
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("base", [str, list])
@pytest.mark.parametrize("kind", ["plain", "static", "changing"])
def test_sheet_symbol_reads(receipts_on, base, kind):
    """Observation must not convert a symbol before the merge consumes it."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes
    calls = []

    class Symbol(base):
        def __str__(self):
            calls[-1] += 1
            return "OTHER.US" if kind == "changing" and calls[-1] > 1 else sym

    async def quotes(symbols, page=""):
        calls.append(0)
        live = (await fetch(symbols, page))[0]
        if kind != "plain":
            live["symbol"] = Symbol(sym)
        return [live]

    async def prior(*args, **kwargs):
        return [{"symbol": sym, "market_cap": 1234567890., "overall_score": 14.}]

    engine._bind_rows_reader = lambda: None
    engine._get_rows_from_external_reader = prior
    engine.get_enriched_quotes = quotes
    root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    before = t.engine_call(body)["row_objects"][0]
    after = call(body)["row_objects"][0]
    assert before["overall_score"] == after["overall_score"]
    assert before["market_cap"] == after["market_cap"]
    assert calls[0] == calls[1]


@pytest.mark.parametrize("kind", ["normal", "key", "date", "timestamp", "tzinfo"])
def test_error_metadata(receipts_on, kind):
    """Receipt-only conversions must not change the returned diagnostic."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    calls = []

    class EventKey:
        def __str__(self):
            calls[-1] += 1
            return "issue-%d" % calls[-1]

    class EventDate(date):
        def isoformat(self):
            calls[-1] += 1
            return date(2026, 1, calls[-1]).isoformat()

    class EventTimestamp(datetime):
        def isoformat(self):
            calls[-1] += 1
            return datetime(2026, 1, 1, 0, 0, calls[-1]).isoformat()

    class Offset(tzinfo):
        def utcoffset(self, dt):
            calls[-1] += 1
            return timedelta(hours=calls[-1])

    async def root():
        calls.append(0)
        cached = dict(original)
        if kind == "key":
            cached["scoring_errors"] = {EventKey(): "stale"}
        elif kind == "date":
            cached["scoring_errors"] = {"seen": EventDate(2026, 1, 1)}
        elif kind == "timestamp":
            cached["scoring_errors"] = {"seen": EventTimestamp(2026, 1, 1)}
        elif kind == "tzinfo":
            cached["scoring_errors"] = {"seen": datetime(2026, 1, 1, tzinfo=Offset())}
        else:
            cached["scoring_errors"] = {"seen": datetime(2026, 1, 1)}
        await engine._cache.set(key, cached)
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0].get("scoring_errors")
    on = call(body)["row_objects"][0].get("scoring_errors")
    assert off == on


@pytest.mark.parametrize("replacement", ["scalar", "flat", "nested", "different"])
def test_array_projection(receipts_on, replacement):
    """A one-element ndarray can have several different published shapes."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    np = pytest.importorskip("numpy")
    held = {"codes": np.array([1])}
    codes = {"scalar": 1, "flat": [1], "nested": [[1]], "different": [2]}
    published = {"codes": np.array(codes[replacement])}

    async def write():
        row = dict(t.SOURCE, symbol=sym)
        de._compute_scores_canonical_first(row)
        row["scoring_errors"] = held
        await engine._cache.set(de._make_cache_key(sym, PAGE, engine._provider_profile_key()), row)

    asyncio.run(write())

    async def root():
        live = (await engine.get_enriched_quotes([sym], PAGE))[0]
        assert live["scoring_errors"] is held
        return {"page": PAGE, "status": "success", "row_objects": [dict(live, scoring_errors=published)]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    actual = out["row_objects"][0]["scoring_errors"]
    assert actual == route._json_safe(published)
    if actual != route._json_safe(held):
        assert not rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("outer", [frozenset, list, set])
@pytest.mark.parametrize("mode", ["same", "timezone", "fold"])
def test_member_datetime(receipts_on, outer, mode):
    """Frozenset exposes repr even when ISO output would be identical."""
    dt = datetime(2026, 12, 20, 10, 30, tzinfo=timezone.utc)
    if mode == "timezone":
        dt2 = dt.replace(tzinfo=timezone(timedelta(), "UTC-local"))
    elif mode == "fold":
        dt2 = dt.replace(fold=1)
    else:
        dt2 = dt
    check_published(receipts_on, outer([dt]), outer([dt2]))


@pytest.mark.parametrize("depth", [1, 12])
@pytest.mark.parametrize("kind", ["hit", "fresh"])
def test_serve_nested_members(depth, kind):
    """Trace only the receipt operation after constructing the business row."""
    member = (10**85,) * 10000
    for _ in range(depth):
        member = (member,)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100., "scoring_errors": {member}}
    collector = pr.Collector(pr._now_ns())

    def read():
        if kind == "hit":
            collector.cache_event("cache_hit", row, "key", 1)
        else:
            collector.served_fresh(row, "key", 1)

    peak = peak_for(read)
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("mode", ["live", "after", "before", "rejected"])
@pytest.mark.parametrize("fault", ["none", "get", "set", "reset", "write"])
def test_advanced_capture(receipts_on, mode, fault):
    """Change a source before or after copying, or discard it and read a stamped peer."""
    import routes.advanced_analysis as adv

    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    sym = syms[0]
    live = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    marker = 1111111111.
    old = t.make_engine(t.Counting())
    old._provider_profile_key = lambda: "older"
    key = de._make_cache_key(sym, PAGE, "older")
    past = "2026-01-01T00:00:00Z"
    stale = dict(live, market_cap=marker, last_updated_utc=past)
    t._write(old._cache, key, stale, False)
    assert pr.lookup_stamp(key, old._cache._gen[key]) is None

    class ChangeAfter(list):
        def __iter__(self):
            yield self[0]
            self[0]["market_cap"] = marker

    async def failed():
        assert await old.get_enriched_quote_dict(sym, PAGE) is stale
        raise RuntimeError("discarded call")

    async def core(*args, **kwargs):
        if mode == "rejected":
            with pytest.raises(RuntimeError, match="discarded call"):
                await de._pr_attempt_call(failed())
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        assert row is live
        if mode == "after":
            return ChangeAfter([row])
        if mode == "before":
            row["market_cap"] = marker
        if mode == "rejected":
            stale["market_cap"] = row["market_cap"]
            return [stale]
        return [row]

    async def no_health(*args, **kwargs):
        return {}

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            return await real_proxy(**kwargs)
        return None, {"proxy_call_outcome": "empty"}

    class FailingList(list):
        def __setitem__(self, key, v):
            raise RuntimeError("recorder write failed")

    class FailedRecording:
        def get(self):
            if fault == "get":
                raise RuntimeError("recording read failed")
            if fault == "write":
                return FailingList()
            return self.holder

        def set(self, value):
            if fault == "set":
                raise RuntimeError("recording setup failed")
            self.holder = value
            return True

        def reset(self, token):
            self.holder = None
            if fault == "reset":
                raise RuntimeError("recording teardown failed")

    if fault != "none":
        mp.setattr(adv, "_RC_ADV_SOURCES", FailedRecording(), raising=False)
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
    assert out["row_objects"][0]["market_cap"] == (marker if mode == "before" else 10000000000.)
    if mode == "rejected":
        hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
        assert len(hits) == 2 and hits[0].get("discarded")
        assert hits[0]["stamp"] is None and hits[1]["stamp"]
        assert out["row_objects"][0]["last_updated_utc"] == past
    assert rc["coverage"]["scorer_verifiable"] == (mode in ("live", "after") and fault == "none")
