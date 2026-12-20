"""Offline publication and attribution checks for PR 1320 at 06614afe."""
import asyncio
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import TZPATH, ZoneInfo

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_82222ff9 import check_published


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("flag", [None, False, True, 0, 1, "yes", 1.0])
def test_settle_flag(receipts_on, warm, flag):
    """An active canonical scoring without a publication choice cannot verify."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def score():
        row = dict(t.SOURCE, symbol=sym)
        if flag is not None:
            row["_f7_settlement_active"] = flag
        de._compute_scores_canonical_first(row)
        row.pop("_f7_settlement_active", None)
        if warm:
            await engine._cache.set(key, row)
        else:
            pr.current().served_fresh(row)
        return row

    if warm:
        asyncio.run(score())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await score()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] is not None
    assert rc["coverage"]["scorer_verifiable"] == (not flag)


@pytest.mark.parametrize("field", ["plain", "symbol", "requested_symbol", "other"])
def test_quote_lookup(receipts_on, field):
    """Duplicate detection must not introduce another field-key comparison."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes
    calls = []

    async def provider(*args, **kwargs):
        row = (await fetch([sym], PAGE))[0]
        if field == "requested_symbol":
            row.pop("symbol", None)
        calls.append(0)

        class Key(str):
            __hash__ = str.__hash__

            def __eq__(self, other):
                calls[-1] += 1
                row["overall_score"] += 1
                return super().__eq__(other)

        if field != "plain":
            row[Key(field)] = row.pop(field, sym)
        return [row]

    async def prior(*args, **kwargs):
        return [{"symbol": sym}]

    engine._bind_rows_reader = lambda: None
    engine._get_rows_from_external_reader = prior
    engine.get_enriched_quotes = provider
    root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    off = t.engine_call(body)["row_objects"][0]
    on = call(body)["row_objects"][0]
    assert off["overall_score"] == on["overall_score"]
    assert calls[0] == calls[1]


@pytest.mark.parametrize("kind", ["plain", "custom"])
@pytest.mark.parametrize("insert", [False, True])
def test_sheet_map_key(receipts_on, kind, insert):
    """The recorder must not rehash the keys of the application mapping."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def root():
        row = (await engine.get_enriched_quotes([sym], PAGE))[0]
        if insert:
            row.pop("symbol", None)
        note = {"count": 0}
        row["scoring_errors"] = note

        class Key(str):
            def __hash__(self):
                note["count"] += 1
                return super().__hash__()

        key = Key(sym) if kind == "custom" else sym
        return {"page": PAGE, "status": "success", key: row}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0]
    on = call(body)["row_objects"][0]
    assert off["scoring_errors"] == on["scoring_errors"]


@pytest.mark.parametrize("placement", ["plain", "top", "nested"])
def test_key_type_check(receipts_on, placement):
    """Even class equality is application code when rejecting an unsupported key."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def root():
        note = {"count": 0}

        class KeyType(type):
            __hash__ = type.__hash__

            def __eq__(cls, other):
                note["count"] += 1
                return cls is other

        class Key(str, metaclass=KeyType):
            pass

        row = dict(original, scoring_errors=note)
        target = note if placement == "nested" else row
        field = "extra" if placement == "plain" else Key("extra")
        target[field] = 1
        await engine._cache.set(key, row)
        served = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [served]}

    root_only(receipts_on, root)
    off = t.engine_call(body)["row_objects"][0]["scoring_errors"]
    on = call(body)["row_objects"][0]["scoring_errors"]
    assert off == on


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("kind", ["live", "instance", "hidden"])
def test_shadowed_namespace(receipts_on, nested, kind):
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
        combined = {sym: live, sym.lower(): dict(live, market_cap=1_234_567_890.0)}

        def keys():
            seen.append(tuple(combined))
            return combined.keys()

        class Results(dict):
            pass

        class Hidden(dict):
            @property
            def __dict__(self):
                raise AssertionError("no introspection through this property")

        rows = Hidden(current) if kind == "hidden" else Results(current)
        if kind != "live":
            rows.keys = keys
            rows.items = combined.items
            rows.values = combined.values
            rows.get = combined.get
        return {"data": rows} if nested else rows

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == 10_000_000_000.0
    if kind != "live":
        assert seen == [(sym, sym.lower())]
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("insert", [False, True])
@pytest.mark.parametrize("mode", ["same", "before", "after", "blank", "removed"])
def test_map_buffer(receipts_on, insert, mode):
    """The source's state at dict(source), including symbol presence, controls attribution."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    engine._provider_profile_key = lambda: "stamped"
    amount = 43_000_000_000.0
    old = 1_234_567_890.0

    async def write():
        row = dict(t.SOURCE, requested_symbol=sym, market_cap=amount)
        if insert:
            row.pop("symbol", None)
        else:
            row["symbol"] = sym
        de._compute_scores_canonical_first(row)
        await engine._cache.set(de._make_cache_key(sym, PAGE, "stamped"), row)

    asyncio.run(write())

    class Rows(dict):
        def items(self):
            row = self[sym]
            row["market_cap"] = old if mode == "before" else amount
            if mode in ("blank", "removed"):
                row["symbol"] = ""
            yield sym, row
            if mode == "after":
                row["market_cap"] = old
            if mode == "removed":
                row.pop("symbol")

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "not_a_symbol": 1, "data": Rows({sym: row})}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    assert row["symbol"] == sym and row["market_cap"] == (old if mode == "before" else amount)
    assert rc["coverage"]["scorer_verifiable"] == (mode in ("same", "after"))


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("fail", [False, True])
def test_insert_recorder(receipts_on, opted, fail):
    """Receipt-only marker recording must neither run unrequested nor interrupt production."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    events = []
    original = getattr(route, "_RC_SYMBOL_INSERTED", None)

    def mark(source):
        events.append(True)
        if fail:
            raise RuntimeError("synthetic recording failure")
        return original(source)

    async def write():
        row = dict(t.SOURCE, requested_symbol=sym, market_cap=43_000_000_000.0)
        row.pop("symbol", None)
        de._compute_scores_canonical_first(row)
        await engine._cache.set(de._make_cache_key(sym, PAGE, engine._provider_profile_key()), row)

    asyncio.run(write())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        assert "symbol" not in row
        return {"page": PAGE, "status": "success", sym: row}

    root_only(receipts_on, root)
    expected = t.engine_call(body)["row_objects"][0]
    receipts_on.setattr(route, "_RC_SYMBOL_INSERTED", mark, raising=False)
    out = call(body) if opted else t.engine_call(body)
    assert out["count"] == 1
    row = out["row_objects"][0]
    assert row["symbol"] == sym and row["overall_score"] == expected["overall_score"]
    if not opted:
        assert not events
    else:
        assert signed(out)["coverage"]["scorer_verifiable"] == (not (fail and events))


@pytest.mark.parametrize("outer", [frozenset, set])
@pytest.mark.parametrize("mode", ["same", "keyed", "unkeyed"])
def test_file_timezone(receipts_on, outer, mode):
    """Two unkeyed file-backed zones can share a UTC offset but publish different text."""

    def read_zone(name):
        for base in TZPATH:
            path = Path(base) / name
            if path.is_file():
                with path.open("rb") as stream:
                    return ZoneInfo.from_file(stream, key=None if mode == "unkeyed" else name)
        pytest.skip("requires local zoneinfo files")

    dt = datetime(2026, 1, 1, 12, tzinfo=read_zone("UTC"))
    dt2 = dt if mode == "same" else dt.replace(tzinfo=read_zone("Europe/London"))
    assert dt.isoformat() == dt2.isoformat()
    held, published = outer([dt]), outer([dt2])
    check_published(receipts_on, held, published)
