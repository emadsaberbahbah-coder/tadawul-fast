"""Offline publication, attribution and allocation checks for PR 1320 at 3ef3c4d4."""
import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", ["live", "plain", "class", "instance", "attribute"])
def test_public_map(receipts_on, nested, kind):
    """The keys production saw must count even when dict.items would miss one."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    seen = []

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def provider(*args, **kwargs):
        live = (await engine.get_enriched_quotes([sym], PAGE))[0]
        current = {sym: live}
        combined = {sym: live, sym.lower(): dict(live, market_cap=1234567890.)}

        def keys():
            seen.append(tuple(combined))
            return combined.keys()

        class Results(dict):
            pass

        class Public(dict):
            def __getattribute__(self, name):
                if name == "keys":
                    return keys
                if name in ("items", "values", "get"):
                    return getattr(combined, name)
                return super().__getattribute__(name)

        rows = Results(current)
        if kind == "plain":
            rows = combined
        elif kind == "class":
            Results.keys = staticmethod(keys)
        elif kind == "instance":
            rows.keys = keys
            rows.items = combined.items
            rows.values = combined.values
            rows.get = combined.get
        elif kind == "attribute":
            rows = Public(current)
        return {"data": rows} if nested else rows

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10000000000.
    if kind in ("instance", "class", "attribute"):
        assert seen == [(sym, sym.lower())]
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("kind", ["live", "plain", "direct", "primed", "inverted"])
def test_field_name_reuse(receipts_on, kind):
    """A previous request with a custom field name must not change later alias detection."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = "Symbol" if kind != "inverted" else "vendor-id"
    seen = []
    receipts_on.setattr(pr, "_SYMBOL_FIELD_NAMES", {})

    class Field(str):
        def lower(self):
            seen.append(self)
            return "vendor-id" if kind != "inverted" else "ticker"

    priming = kind in ("primed", "inverted")

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def provider(*args, **kwargs):
        live = (await engine.get_enriched_quotes([sym], PAGE))[0]
        if priming:
            return [live, {Field(key): "B.US"}]
        if kind == "live":
            return [live]
        name = Field(key) if kind == "direct" else key
        return [live, {name: sym, "market_cap": 1234567890.}]

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    if priming:
        first = call(body)
        assert first["count"] == 1
        priming = False
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10000000000.
    assert rc["coverage"]["scorer_verifiable"] == (kind in ("live", "inverted"))
    assert not seen


@pytest.mark.parametrize("placement", ["root", "nested", "marker", "normal", "timestamp"])
@pytest.mark.parametrize("size", [1, 600000])
def test_key_effect(receipts_on, placement, size):
    """Receipt-only key hashing or comparisons must never change a published score."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def root():
        row = dict(original)
        score0 = row["overall_score"]

        class Ref(str):
            __hash__ = str.__hash__

            def __eq__(self, other):
                row["overall_score"] += 1
                return super().__eq__(other)

        class Opaque:
            def __hash__(self):
                row["overall_score"] += 1
                return super().__hash__()

            def __str__(self):
                return "source_note"

        row['padding'] = 'x' * size
        if placement == 'timestamp':
            row.pop("last_updated_utc", None)
            row[Ref('last_updated_utc')] = "2026-05-03T00:00:00Z"
        elif placement == 'root':
            row[Opaque()] = 'fine'
        else:
            k = Opaque() if placement == 'nested' else Ref('$key:Ref:?' if placement == 'marker' else 'other')
            row['scoring_errors'] = {k: 1, 'padding': 'a' * size}
        row["overall_score"] = score0
        await engine._cache.set(key, row)
        served = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [served]}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0]["overall_score"]
    on = call(body)["row_objects"][0]["overall_score"]
    assert off == on


@pytest.mark.parametrize("kind", ["plain", "opaque", "text", "nested", "wide"])
def test_top_key(receipts_on, kind):
    """Check whether the receipt makes extra calls to a key's hash method."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def root():
        note = {"observations": 0}

        class Ref(str if kind == "text" else object):
            def __hash__(self):
                note["observations"] += 1
                return super().__hash__()

            def __str__(self):
                return "source_note"

        k = Ref("source_note") if kind == "text" else Ref()
        row = dict(original, scoring_errors=note)
        if kind == "nested":
            note[k] = 1
        elif kind == "plain":
            row["source_note"] = 1
        else:
            row[k] = "a" * (600000 if kind == "wide" else 1)
        await engine._cache.set(key, row)
        served = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [served]}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0].get("scoring_errors")
    on = call(body)["row_objects"][0].get("scoring_errors")
    assert off == on


@pytest.mark.parametrize("kind", ['ordinary', 'same_as_marker', 'repeated', 'int', 'marker_after', 'marker_before'])
def test_key_parity(kind):
    """A converted name equal to a non-exact key must still be emitted once."""
    class Ref(str):
        pass

    k = Ref("$key:Ref:?" if kind == 'same_as_marker' else 'other')
    data = {'field': 'x' * 600000}
    if kind == 'marker_before':
        data['$key:Ref:?'] = 'before'
    data[k if kind != 'int' else 5] = 'one'
    if kind == 'repeated':
        data[Ref('second')] = 'two'
    if kind == 'marker_after':
        data['$key:Ref:?'] = 'after'
    issues1, issues2 = [], []
    a = pr.canonical_bytes(pr.encode_value(data, issues1))
    b = b"".join(pr._encoded_iter(data, issues2))
    assert a == b
    assert sorted(issues1) == sorted(issues2)


@pytest.mark.parametrize("kind", ["same", "units", "count", "timestamp"])
def test_numpy_temporal_unit(receipts_on, kind):
    """The same count in different time units does not describe the same value."""
    np = pytest.importorskip("numpy")
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    old = np.timedelta64(1, "M")
    new = {"same": old, "units": np.timedelta64(1, "Y"), "count": np.timedelta64(2, "M")}.get(kind)
    if kind == "timestamp":
        old, new = np.datetime64(1, "ns"), np.datetime64(1, "ps")
    held = {"duration": old}
    published = {"duration": new}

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


@pytest.mark.parametrize("kind", ["plain", "name", "offset"])
@pytest.mark.parametrize("outer", [frozenset, set])
def test_timezone_repr(receipts_on, kind, outer):
    """A built-in timezone can still contain a custom offset or name."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    calls = []

    class Name(str):
        def __repr__(self):
            calls[-1] += 1
            return "'zone-%d'" % calls[-1]

    class Offset(timedelta):
        def __repr__(self):
            calls[-1] += 1
            return "offset-%d" % calls[-1]

    async def root():
        calls.append(0)
        cached = dict(original)
        name = Name("Zone") if kind == "name" else "Zone"
        offset = Offset(hours=2) if kind == "offset" else timedelta(hours=2)
        dt = datetime(2026, 1, 1, tzinfo=timezone(offset, name))
        cached["scoring_errors"] = {"seen": outer([dt])}
        await engine._cache.set(key, cached)
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0].get("scoring_errors")
    on = call(body)["row_objects"][0].get("scoring_errors")
    assert off == on
    assert calls[0] == calls[1]


@pytest.mark.parametrize("length", [32, 4500000])
@pytest.mark.parametrize("kind", ["hit", "fresh"])
def test_timezone_repr_peak(length, kind):
    """Trace receipt allocations only, after constructing the long name."""
    zone = timezone(timedelta(hours=2), "z" * length)
    dt = datetime(2026, 1, 1, tzinfo=zone)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100., "scoring_errors": frozenset([dt])}
    collector = pr.Collector(pr._now_ns())

    def read():
        if kind == "hit":
            collector.cache_event("cache_hit", row, "key", 1)
        else:
            collector.served_fresh(row, "key", 1)

    peak = peak_for(read)
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


def wire_copy_path(mp, path, core, real_proxy):
    import routes.advanced_analysis as adv

    async def no_health(*args, **kwargs):
        return {}

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            return await real_proxy(**kwargs)
        return None, {"proxy_call_outcome": "empty"}

    if path == "advanced":
        mp.setattr(adv, "core_get_sheet_rows", core)
        mp.setattr(adv, "_provider_health_with_budget", no_health)
        mp.setattr(adv, "get_settings_cached", lambda: None)
        mp.setattr(adv, "_auth_passed", lambda **kwargs: True)
        mp.setattr(route, "_proxy_callable", root_proxy)
    else:
        root_only(mp, core)


@pytest.mark.parametrize("path", ["advanced", "sheet"])
@pytest.mark.parametrize("untracked", [False, True])
@pytest.mark.parametrize("mode", ["same", "before", "after"])
def test_source_reuse(receipts_on, path, untracked, mode):
    """Only changes before the copy affect its attribution."""
    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = batch()
    sym = body["symbols"][0]
    live = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    marker = 1111111111.

    class ChangeAfter(list):
        def __iter__(self):
            self[0]["market_cap"] = 10000000000.
            yield self[0]
            self[0]["market_cap"] = marker

    async def core(*args, **kwargs):
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        assert row is live
        if untracked:
            row = dict(row)
        if mode == "before":
            row["market_cap"] = marker
        rows = ChangeAfter([row]) if mode == "after" else [row]
        return {"page": PAGE, "status": "success", "row_objects": rows}

    wire_copy_path(mp, path, core, real_proxy)
    out = call(body)
    assert out["count"] == 1
    assert out["row_objects"][0]["symbol"] == sym
    assert out["row_objects"][0]["data_provider"] == "eodhd"
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert out["row_objects"][0]["market_cap"] == (marker if mode == "before" else 10000000000.)
    assert rc["coverage"]["scorer_verifiable"] == (mode != "before")


@pytest.mark.parametrize("path", ["advanced", "sheet"])
@pytest.mark.parametrize("mode", ["same", "volatile", "normal"])
def test_source_truth(receipts_on, path, mode):
    """Reusing a source must not make the receipt test a symbol for truth."""
    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = batch()
    sym = body["symbols"][0]
    live = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    calls = []

    class Token(str):
        def __bool__(self):
            calls[-1]["count"] += 1
            return True

    class ChangeAfter(list):
        def __iter__(self):
            self[0]["symbol"] = sym if mode == "normal" else Token(sym)
            yield self[0]
            if mode != "same":
                self[0].pop("symbol", None)

    async def core(*args, **kwargs):
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        assert row is live
        calls.append({"count": 0})
        row = dict(row, scoring_errors=calls[-1])
        return {"page": PAGE, "status": "success", "row_objects": ChangeAfter([row])}

    wire_copy_path(mp, path, core, real_proxy)
    before = t.engine_call(body)["row_objects"][0]
    after = call(body)["row_objects"][0]
    assert before["scoring_errors"] == after["scoring_errors"]
    assert calls[0] == calls[1]


@pytest.mark.parametrize("kind", ["plain", "same", "other", "dict", "list", "tuple", "dictdup", "nonsymbol"])
@pytest.mark.parametrize("path", ["merge", "instrument"])
def test_extra_quote(receipts_on, path, kind):
    """A dict in the symbol field is unchecked, just as a list or tuple is."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes

    async def provider(*args, **kwargs):
        rows = await fetch([sym], PAGE)
        alias = {
            "same": sym, "other": "B.US", "dict": {"value": sym},
            "list": [sym], "tuple": (sym,), "dictdup": {"symbol": sym},
        }
        if kind == "nonsymbol":
            rows.append({"context": {"value": sym}})
        elif kind != "plain":
            rows.append({"symbol": alias[kind]})
        return rows

    async def prior(*args, **kwargs):
        return [{"symbol": sym}]

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    if path == "instrument":
        engine.get_analysis_rows_batch = provider
        root_only(receipts_on, root)
    else:
        engine._bind_rows_reader = lambda: None
        engine._get_rows_from_external_reader = prior
        engine.get_enriched_quotes = provider
        root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    rc = signed(out)
    assert out["count"] == 1
    assert rc["coverage"]["scorer_verifiable"] == (kind in ("plain", "other", "nonsymbol"))
