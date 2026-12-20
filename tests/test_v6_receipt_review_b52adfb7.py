"""Offline producer receipt and published-row regression checks for PR 1320 at b52adfb7."""
import asyncio
import sys
from collections import OrderedDict
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, headers, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("worker", ["none", "same", "child", "separate"])
@pytest.mark.parametrize("proof", ["readable", "unreadable", "requires_choice"])
def test_rescore_in_child(receipts_on, warm, worker, proof):
    """A prior scoring cannot survive a rescore of the same buffer by a child task."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    first = 10_000_000_000.0
    second = 1_234_567_890.0

    captures = []
    capture = pr.capture_for_stamp

    def observe_input(buf):
        captured = capture(buf)
        captures.append(captured[0] if captured else None)
        return captured

    if warm:
        receipts_on.setattr(pr, "capture_for_stamp", observe_input)

    async def score():
        row = dict(t.SOURCE, symbol=sym, market_cap=first)
        de._compute_scores_canonical_first(row)
        original = pr.scored_fields(row)

        async def rescore(buf):
            buf.clear()
            buf.update(t.SOURCE, symbol=sym, market_cap=second)
            if proof == "unreadable":
                buf["$note"] = "unsupported"
            if proof == "requires_choice":
                buf["_f7_settlement_active"] = True
            de._compute_scores_canonical_first(buf)
            buf.pop("$note", None)
            buf.pop("_f7_settlement_active", None)
            assert original == pr.scored_fields(buf)

        if worker == "same":
            await rescore(row)
        elif worker != "none":
            await asyncio.create_task(rescore(row if worker == "child" else {}))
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
    same = worker in ("same", "child")
    assert out["row_objects"][0]["market_cap"] == (second if same else first)
    verified = rc["coverage"]["scorer_verifiable"]
    if warm:
        assert len(captures) == (1 if worker == "none" else 2)
        if same:
            assert captures[0] != captures[1]
        if verified:
            hit = next(e for e in rc["events"] if e["kind"] == "cache_hit")
            assert hit["stamp"]["input_sha256"] == captures[1 if same else 0]
    if same and proof != "readable":
        assert not verified
    elif worker == "separate" and proof == "unreadable" and not warm:
        # Either a conservative refusal or a link to the unaffected row is safe.
        if verified:
            served = next(e for e in rc["events"] if e["kind"] == "fresh")
            first_score = next(e for e in rc["events"] if e["kind"] == "score")
            assert served["evidence_seq"] == first_score["seq"]
    elif not (warm and worker == "child"):
        assert verified


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("destination", ["new", "reused"])
@pytest.mark.parametrize("origin", ["live", "unscored", "unrecordable"])
def test_copy_stamp(receipts_on, warm, destination, origin):
    """A copy inherits evidence exclusively from the source, even when reusing a destination."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def score():
        previous = dict(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
        de._compute_scores_canonical_first(previous)
        if origin == "unscored":
            src = dict(previous, data_provider="older_provider")
        else:
            src = dict(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
            if origin == "unrecordable":
                src["$note"] = "unrepresentable"
            de._compute_scores_canonical_first(src)
            src.pop("$note", None)
        dst = previous if destination == "reused" else {}
        dst.clear()
        dst.update(src)
        pr.carry_stamp(src, dst)
        if warm:
            await engine._cache.set(key, dst)
        else:
            pr.current().carry(src, dst)
            pr.current().served_fresh(dst)
        return dst

    if warm:
        asyncio.run(score())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await score()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["overall_score"] is not None
    assert rc["coverage"]["scorer_verifiable"] == (origin == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("refill", [False, True])
@pytest.mark.parametrize("choice", [False, True])
def test_holdback_reuse(receipts_on, warm, refill, choice):
    """A held-back row cannot regain its old evidence if downstream backfill restores scores."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def score():
        row = dict(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
        de._compute_scores_canonical_first(row)
        if choice:
            de._f7_settle_pass(row, sym, PAGE)
        prior = pr.scored_fields(row)
        row["warnings"] = de._F7_SETTLE_FAILURE_TAG + "error"
        row["market_cap"] = 1_234_567_890.0
        de._compute_scores_canonical_first(row)
        assert row["overall_score"] is None
        if refill:
            row.update(prior)
        assert de._f7_settle_failed(row)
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
    assert not rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("target_ok", [False, True])
@pytest.mark.parametrize("intervening", [None, False, True])
def test_same_symbol_settle(receipts_on, warm, target_ok, intervening):
    """The first pass for settled values belongs to the row entering settlement."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "enforce")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    def pass1(ok, cap):
        row = dict(t.SOURCE, symbol=sym, market_cap=cap)
        with pytest.MonkeyPatch.context() as override:
            if not ok:
                override.setenv("TFB_SCORING_SETTLE", "off")
            de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def score():
        row = pass1(target_ok, 10_000_000_000.0)
        if intervening is not None:
            pass1(intervening, 1_234_567_890.0)
        row = de._f7_settle_pass(row, sym, PAGE)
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
    assert rc["coverage"]["scorer_verifiable"] == target_ok


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("intervening", ["none", "different", "same"])
def test_contributing_pass1(receipts_on, mode, intervening):
    """The first contributor must be the input that was scored on the row we settle."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", mode)
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    sym = batch()["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    inputs, contributions = [], []
    capture = pr.capture_for_stamp
    digest = pr.contributing_digest

    def record_input(buf):
        captured = capture(buf)
        inputs.append(captured[0] if captured else None)
        return captured

    def record_passes(recs):
        contributions.append(recs)
        return digest(recs)

    receipts_on.setattr(pr, "capture_for_stamp", record_input)
    receipts_on.setattr(pr, "contributing_digest", record_passes)

    def pass1(symbol, cap):
        obj = dict(t.SOURCE, symbol=symbol, market_cap=cap)
        de._compute_scores_canonical_first(obj)
        de._apply_phase_dd_enhancements(obj)
        return obj

    async def score(other):
        row = pass1(sym, 10_000_000_000.0)
        if other != "none":
            pass1(sym if other == "same" else "SECOND.US", 1_234_567_890.0)
        row = de._f7_settle_pass(row, sym, PAGE)
        await engine._cache.set(key, row)
        st = pr.lookup_stamp(key, engine._cache._gen[key])
        assert st and st["contributing_sha256"]
        assert st["contributing_sha256"] == digest(contributions[-1])
        assert inputs[0] and contributions[-1][0][2] == inputs[0]

    asyncio.run(score(intervening))


@pytest.mark.parametrize("shape", ["live", "plain", "envelope"])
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
    bad = kind(good, market_cap=1_234_567_890.0, last_updated_utc="2026-01-01T00:00:00Z")
    t._write(old._cache, key, bad, False)
    assert pr.lookup_stamp(key, old._cache._gen[key]) is None
    prior = []
    fetch = engine.get_enriched_quotes
    engine._bind_rows_reader = lambda: None

    async def external(*args, **kwargs):
        return []

    class Rows(dict):
        def __iter__(self):
            return iter([dict(prior[0])])

    async def quotes(symbols, page=""):
        rows = await fetch(symbols, page)
        if shape == "live":
            return rows
        return [dict(prior[0])] if shape == "plain" else Rows(rows=rows)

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
    assert out["row_objects"][0]["market_cap"] == (10_000_000_000.0 if shape == "live" else 1_234_567_890.0)
    assert rc["coverage"]["scorer_verifiable"] == (shape == "live")


@pytest.mark.parametrize("kind", ["plain", "class_access", "property"])
@pytest.mark.parametrize("path", ["map", "list", "row", "merge", "tuple", "metadata"])
def test_container_class_queries(receipts_on, kind, path):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def get(*args, **kwargs):
        live = (await fetch([sym], PAGE))[0]
        note = {"count": 0}
        live["scoring_errors"] = note

        def track():
            note["count"] += 1
            live["overall_score"] += 1

        base = {"list": list, "merge": list, "tuple": tuple}.get(path, dict)

        class ViaGet(base):
            def __getattribute__(self, name):
                if name == "__class__":
                    track()
                return super().__getattribute__(name)

        class ViaProperty(base):
            @property
            def __class__(self):
                track()
                return type(self)

        T = base if kind == "plain" else ViaGet if kind == "class_access" else ViaProperty
        if path == "row":
            return {sym: T(live)}
        if path == "map":
            return T({sym: live})
        if path == "metadata":
            live["meta_x"] = T()
            return [live]
        return T([live])

    async def prior(*args, **kwargs):
        return [{"symbol": sym}]

    if path in ("merge", "tuple"):
        engine._bind_rows_reader = lambda: None
        engine._get_rows_from_external_reader = prior
        engine.get_enriched_quotes = get
        root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    else:
        root_only(receipts_on, root)
        engine.get_analysis_rows_batch = get
    before = t.engine_call(body)["row_objects"][0]
    after = call(body)["row_objects"][0]
    assert before["overall_score"] == after["overall_score"]
    assert before["scoring_errors"] == after["scoring_errors"]


@pytest.mark.parametrize("wrapped", [False, True])
def test_type_module_lookup(receipts_on, wrapped):
    """Fetching __module__ via type's descriptor can compare namespace keys."""
    pytest.importorskip("numpy")
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes

    async def root():
        return {"page": PAGE, "status": "error", "row_objects": []}

    async def get(*args, **kwargs):
        live = (await fetch([sym], PAGE))[0]
        note = {"count": 0}

        class Key(str):
            __hash__ = str.__hash__

            def __eq__(self, key):
                note["count"] += 1
                return str.__eq__(self, key)

        name = Key("__module__") if wrapped else "__module__"
        value_type = type("Value", (object,), {name: "x"})
        note["count"] = 0
        live["scoring_errors"] = note
        live["meta_x"] = value_type()
        return [live]

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = get
    before = t.engine_call(body)["row_objects"][0]
    after = call(body)["row_objects"][0]
    assert before["scoring_errors"] == after["scoring_errors"]


@pytest.mark.parametrize("http", [False, True])
@pytest.mark.parametrize("kind", ["plain", "enum", "infinite", "finite", "dataclass"])
def test_receipt_scalar_reads(receipts_on, kind, http):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def root():
        row = dict(t.SOURCE, symbol=sym, current_price=101.0, market_cap=500.0)
        de._compute_scores_canonical_first(row)
        key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
        await engine._cache.set(key, row)

        class Price(float, Enum):
            VALUE = row["overall_score"]

            @property
            def value(self):
                row["market_cap"] += 1.0
                return self._value_

        class Limit(float):
            def __gt__(self, other):
                row["market_cap"] += 1.0
                return float.__gt__(self, other)

        @dataclass
        class Tracked:
            number: int

            def __getattribute__(self, key):
                if key == "number":
                    row["market_cap"] += 1.0
                return object.__getattribute__(self, key)

        row["market_cap"] = 500.0
        if kind == "enum":
            row["overall_score"] = Price.VALUE
        if kind == "infinite":
            row["scoring_errors"] = Limit("inf")
        if kind == "finite":
            row["scoring_errors"] = Limit(0)
        if kind == "dataclass":
            row["overall_score"] = Tracked(101)
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)

    def run(opted):
        if http:
            from fastapi import FastAPI
            from fastapi.testclient import TestClient

            app = FastAPI()
            app.include_router(route.router)
            with TestClient(app) as client:
                response = client.post("/v1/analysis/sheet-rows", json=body, headers=headers(body) if opted else {})
            assert response.status_code == 200
            return response.json()
        return call(body) if opted else t.engine_call(body)

    off = run(False)
    on = run(True)
    left, right = (out["row_objects"][0]["market_cap"] for out in (off, on))
    signed(on)
    assert left == right


@pytest.mark.parametrize("field", ["scoring_errors", "scoring_schema_version", "scoring_recommendation_source"])
@pytest.mark.parametrize("kind", ["text", "subclass", "numpy"])
def test_scored_text_peak(field, kind):
    """The scored fields are also part of the receipt's cache observer."""

    class Label(str):
        pass

    text = "س" * 4_500_000
    if kind == "subclass":
        text = Label(text)
    if kind == "numpy":
        text = pytest.importorskip("numpy").str_(text)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100., field: text}
    collector = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: collector.cache_event("cache_hit", row, "key", 1))
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak
