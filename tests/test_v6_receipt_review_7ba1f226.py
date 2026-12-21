"""Offline producer receipt and published-row regression checks for PR 1320 at 7ba1f226."""
import asyncio
import json
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_82222ff9 import check_published
from test_v6_receipt_review_9ba8cdbd import supply_engines
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("first", ["absent", "same", "different"])
@pytest.mark.parametrize("mode", ["plain", "active", "unreadable", "active_unreadable"])
def test_rescore_stamp(receipts_on, warm, first, mode):
    """A refused capture or stamp on a later scoring must evict any earlier stamp on that buffer."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def score():
        row = dict(t.SOURCE, symbol=sym)
        if first != "absent":
            de._compute_scores_canonical_first(row)
            row = row if first == "same" else {}
            row.clear()
            row.update(t.SOURCE, symbol=sym)
        if mode.startswith("active"):
            row["_f7_settlement_active"] = 1
        if mode.endswith("unreadable"):
            row["$note"] = "unrepresentable"
        de._compute_scores_canonical_first(row)
        row.pop("_f7_settlement_active", None)
        row.pop("$note", None)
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
    assert rc["coverage"]["scorer_verifiable"] == (mode == "plain")


@pytest.mark.parametrize("action", ["same", "carry", "distinct", "released", "replace", "rescore"])
@pytest.mark.parametrize("settled", [False, True])
def test_fresh_ownership(receipts_on, action, settled):
    """Only a scored row or its actual carried copy can supply a fresh event."""
    prepare(receipts_on)
    receipts_on.setattr(de, "_PR_STAMP_ON", False)
    body = batch()
    sym = body["symbols"][0]

    async def root():
        row = dict(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
        de._compute_scores_canonical_first(row)
        if settled:
            de._f7_settle_pass(row, sym, PAGE)
        snapshot = dict(row)
        if action == "carry":
            pr.current().carry(row, snapshot)
            row = snapshot
        elif action == "distinct":
            row = dict(snapshot, market_cap=1_234_567_890.0)
        elif action == "released":
            # CPython may immediately reuse the address of the unreferenced dict.
            # Either way, this new row has no scoring event.
            del row
            row = {}
            row.update(snapshot, market_cap=1_234_567_890.0)
        elif action == "replace":
            # Production copies an unscored source into a previously scored buffer.
            snapshot["market_cap"] = 1_234_567_890.0
            row.clear()
            row.update(snapshot)
            pr.current().carry(snapshot, row)
        elif action == "rescore":
            row.clear()
            row.update(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
            de._compute_scores_canonical_first(row)
        pr.current().served_fresh(row)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    expected = action in ("same", "carry", "rescore")
    assert row["market_cap"] == (10_000_000_000.0 if expected else 1_234_567_890.0)
    assert rc["coverage"]["scorer_verifiable"] == expected


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["pipeline", "iterate"])
@pytest.mark.parametrize("order", ["good", "bad", "good-bad", "bad-good", "good-good"])
def test_required_choice_mix(receipts_on, warm, mode, order):
    """Serves with the same score input but different publication obligations must not collapse."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def score(label):
        row = dict(t.SOURCE, symbol=sym)

        class Flag:
            def __bool__(self):
                row.pop("_f7_settlement_active")
                return True

        if label == "bad" and mode == "iterate":
            row["_f7_settlement_active"] = Flag()
        token = de._pr_pipeline_begin() if label == "bad" and mode == "pipeline" else None
        try:
            de._compute_scores_canonical_first(row)
        finally:
            if token is not None:
                de._pr_pipeline_end(token)
        if warm:
            await engine._cache.set(de._make_cache_key(sym, PAGE, label), row)
        else:
            pr.current().served_fresh(row)
        return row

    labels = order.split("-")
    if warm:
        for label in dict.fromkeys(labels):
            asyncio.run(score(label))

    async def root():
        rows = []
        for label in labels:
            engine._provider_profile_key = lambda label=label: label
            row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await score(label)
            rows.append(row)
        kept = rows[labels.index("good")] if "good" in labels else rows[0]
        return {"page": PAGE, "status": "success", "row_objects": [kept]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] is not None
    assert rc["coverage"]["scorer_verifiable"] == ("bad" not in labels)


@pytest.mark.parametrize("field", ["current_price", "overall_score"])
@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["plain", "changed", "rounded"])
def test_exact_business_numbers(receipts_on, field, warm, kind):
    """The literal number in JSON must agree exactly even when the scalar rounds comparisons."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    original = []

    class Rounded(float):
        def __eq__(self, other):
            return round(self, 1) == round(other, 1) if isinstance(other, (int, float)) else NotImplemented

    async def score():
        row = dict(t.SOURCE, symbol=sym, current_price=101.0)
        de._compute_scores_canonical_first(row)
        original.append(row[field])
        if kind != "plain":
            row[field] = (Rounded if kind == "rounded" else float)(row[field] + 0.001)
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
    actual = json.loads(json.dumps(out["row_objects"][0][field]))
    assert actual == original[0] + (0 if kind == "plain" else 0.001)
    assert rc["coverage"]["scorer_verifiable"] == (kind == "plain")


@pytest.mark.parametrize("kind", ["live", "plain", "view", "hidden"])
@pytest.mark.parametrize("path", ["instrument", "nested", "sheet", "merge", "list"])
def test_metaclass_namespace(receipts_on, kind, path):
    """An override of a container view cannot disappear behind its metaclass's namespace."""
    engine, _, old, body = supply_engines(receipts_on)
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes

    class Namespace(type):
        @property
        def __dict__(cls):
            return super().__dict__

    meta = Namespace if kind == "hidden" else type

    async def provider(*args, **kwargs):
        live = await fetch([sym], PAGE)
        assert pr.scored_fields(live[0]) == pr.scored_fields(old)
        if path in ("instrument", "nested"):
            ordinary = {sym: live[0]}
            combined = {sym: live[0], sym.lower(): old}

            class View(dict, metaclass=meta):
                def keys(self):
                    return combined.keys()

                def items(self):
                    return combined.items()

                def get(self, key, default=None):
                    return combined.get(key, default)

            rows = ordinary if kind == "live" else combined if kind == "plain" else View(ordinary)
            return {"data": rows} if path == "nested" else rows
        combined = [old] if path == "sheet" else [old, live[0]] if path == "merge" else [live[0], old]

        class Sequence(list, metaclass=meta):
            def __iter__(self):
                return iter(combined)

        return live if kind == "live" else combined if kind == "plain" else Sequence(live)

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def prior(*args, **kwargs):
        return [{"symbol": sym}] if path == "merge" else []

    if path in ("sheet", "merge"):
        engine._bind_rows_reader = lambda: None
        engine._get_rows_from_external_reader = prior
        engine.list_symbols_for_page = prior
        engine.get_enriched_quotes = provider
        root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    else:
        root_only(receipts_on, root)
        engine.get_analysis_rows_batch = provider
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    stale = path == "sheet" and kind != "live"
    assert row["market_cap"] == (1_234_567_890.0 if stale else 10_000_000_000.0)
    assert row["data_provider"] == ("older_provider" if stale else "eodhd")
    assert rc["coverage"]["scorer_verifiable"] == (kind == "live")


@pytest.mark.parametrize("kind", ["plain", "meta", "class", "instance", "name", "other"])
def test_lookup_changes(receipts_on, kind):
    """A mapping's keys and attributes must not acquire receipt-only reads."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def get(*args, **kwargs):
        row = (await engine.get_enriched_quotes([sym], PAGE))[0]
        note = {"count": 0}
        row["scoring_errors"] = note

        class Observer(type):
            def __getattribute__(cls, key):
                if (key == "__name__" and kind == "name") or (key == "__dict__" and kind == "meta"):
                    note["count"] += 1
                    row["overall_score"] += 1
                return super().__getattribute__(key)

        class Key(str, metaclass=Observer):
            __hash__ = str.__hash__

            def __eq__(self, key):
                note["count"] += 1
                row["overall_score"] += 1
                return super().__eq__(key)

        class Results(dict, metaclass=Observer if kind == "meta" else type):
            pass

        if kind == "name":
            return {"page": PAGE, "status": "success", Key(sym): row}
        if kind == "class":
            Results = type("Results", (dict,), {Key("items"): dict.items})
        result = Results({sym: row})
        if kind in ("instance", "other"):
            result.__dict__[Key("items" if kind == "instance" else "z")] = result.items
        return result

    if kind == "name":
        root_only(receipts_on, get)
    else:
        root_only(receipts_on, root)
        engine.get_analysis_rows_batch = get
    before = t.engine_call(body)["row_objects"][0]
    after = call(body)["row_objects"][0]
    assert before["overall_score"] == after["overall_score"]
    assert before["scoring_errors"] == after["scoring_errors"]


@pytest.mark.parametrize("placement", ["plain", "top", "nested", "symbol"])
def test_type_name_access(receipts_on, placement):
    """A marker for an unreadable field must not call the metaclass to read its name."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    original = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def root():
        note = {"count": 0}

        class KeyType(type):
            def __getattribute__(cls, name):
                if name == "__name__":
                    note["count"] += 1
                return super().__getattribute__(name)

        class Key(str, metaclass=KeyType):
            pass

        row = dict(original, scoring_errors=note)
        if placement == "symbol":
            row["requested_symbol"] = Key(sym)
        else:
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


@pytest.mark.parametrize("kind", ["plain", "str", "int", "float"])
@pytest.mark.parametrize("outer", [frozenset, set])
def test_member_unit(receipts_on, outer, kind):
    """A text projection can include member state beyond the underlying scalar and its type."""
    base = {"str": str, "int": int, "float": float, "plain": int}[kind]

    class Amount(base):
        def __repr__(self):
            return f"{base.__repr__(self)} {self.unit}"

    def make(unit):
        if kind == "plain":
            return 21
        amount = Amount(21)
        amount.unit = unit
        return amount

    a, b = outer([make("USD")]), outer([make("SAR")])
    check_published(receipts_on, a, b)


@pytest.mark.parametrize("length", [32, 4_500_000])
@pytest.mark.parametrize("kind", ["text", "subclass", "numpy"])
def test_large_text_peak(length, kind):
    """Creating the source text precedes the memory measurement."""
    class Label(str):
        pass

    text = "x" * length
    if kind == "subclass":
        text = Label(text)
    if kind == "numpy":
        text = pytest.importorskip("numpy").str_(text)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100., "scoring_errors": text}
    collector = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: collector.cache_event("cache_hit", row, "key", 1))
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("length", [32, 5 * 1024 * 1024])
@pytest.mark.parametrize("placement", ["field", "alias", "symbol"])
def test_quote_duplicate_peak(length, placement):
    """A long input field or symbol must not require a full transformed copy for duplicate checks."""
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100.}
    if placement == "field":
        row["vendor_" + "x" * length] = True
    elif placement == "alias":
        row["requested_symbol"] = "x" * length
    else:
        row["symbol"] = "x" * length
    peak = peak_for(lambda: de._pr_quote_duplicates([row]))
    assert peak <= 8 * 1024 * 1024, peak
