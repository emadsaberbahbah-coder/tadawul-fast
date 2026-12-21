"""Offline producer receipt and published-row regression checks for PR 1320 at cdfe4ee9."""
import asyncio
import contextvars
import gc
import json
import sys
import tracemalloc
import weakref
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
@pytest.mark.parametrize("mode", ["direct", "unseen", "child", "untracked_copy", "new_copy", "reused_copy"])
@pytest.mark.parametrize("ok,decoy", [(False, None), (False, True), (True, False), (True, True)])
def test_entry_ownership(receipts_on, warm, mode, ok, decoy):
    """The first pass of a different row cannot stand in for the row being settled."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "enforce")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    def pass1(buf, good, cap):
        buf.clear()
        buf.update(t.SOURCE, symbol=sym, market_cap=cap)
        with pytest.MonkeyPatch.context() as override:
            if not good:
                override.setenv("TFB_SCORING_SETTLE", "off")
            de._compute_scores_canonical_first(buf)
        de._apply_phase_dd_enhancements(buf)
        return buf

    async def first(buf):
        return pass1(buf, ok, 10_000_000_000.0)

    prior = asyncio.run(first({})) if mode == "unseen" else None

    async def score():
        if mode == "child":
            buf = pass1({}, decoy, 1_234_567_890.0) if decoy is not None else {}
            row = await asyncio.create_task(first(buf))
        else:
            row = prior if mode == "unseen" else await first({})
            other = pass1({}, decoy, 1_234_567_890.0) if decoy is not None else {}
            if mode in ("untracked_copy", "new_copy", "reused_copy"):
                dst = {} if mode == "new_copy" else other
                dst.clear()
                dst.update(row)
                if mode != "untracked_copy":
                    pr.carry_stamp(row, dst)
                    if not warm:
                        pr.current().carry(row, dst)
                row = dst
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
    published = out["row_objects"][0]
    assert published["market_cap"] == 10_000_000_000.0
    assert published["overall_score"] is not None
    verified = rc["coverage"]["scorer_verifiable"]
    if not ok or mode == "unseen":
        assert not verified
    elif mode in ("direct", "new_copy", "reused_copy"):
        assert verified


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("scenario", ["none", "different", "same"])
@pytest.mark.parametrize("other_mode", ["observe", "enforce"])
def test_settle_off_after_other_run(receipts_on, warm, scenario, other_mode):
    """A mode-off decision must not import an earlier run belonging to another object."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "off")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    def first(name, cap):
        row = dict(t.SOURCE, symbol=name, market_cap=cap)
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def score():
        row = first(sym, 10_000_000_000.0)
        if scenario != "none":
            with pytest.MonkeyPatch.context() as override:
                override.setenv("TFB_SCORING_SETTLE", other_mode)
                name = sym if scenario == "same" else "SECOND.US"
                other = first(name, 1_234_567_890.0)
                de._f7_settle_pass(other, name, PAGE)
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
    assert rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("stamp", [False, True])
@pytest.mark.parametrize("long", [False, True])
def test_release_pass1_rows(receipts_on, stamp, long):
    """The task must not retain every scored input after its stamp has been consumed."""
    prepare(receipts_on)
    receipts_on.setattr(de, "_PR_STAMP_ON", stamp)
    receipts_on.setenv("TFB_SCORING_SETTLE", "off")

    def publish(i):
        sym = f"ZQGL{i:02}.US"
        buf = dict(t.SOURCE, symbol=sym, extra="a" * (800_000 if long else 5))
        de._compute_scores_canonical_first(buf)
        row = de._f7_settle_pass(buf, sym, PAGE)
        gen = pr.cache_written(sym, row)
        assert bool(pr.lookup_stamp(sym, gen)) == stamp

    async def run():
        publish(0)
        gc.collect()
        tracemalloc.start()
        try:
            before = tracemalloc.get_traced_memory()[0]
            for i in range(1, 25):
                publish(i)
            gc.collect()
            return tracemalloc.get_traced_memory()[0] - before
        finally:
            tracemalloc.stop()

    retained = asyncio.run(run())
    assert retained < 16 * 1024 * 1024


@pytest.mark.parametrize("mode", ["none", "copy", "rescore", "unreadable", "holdback", "carry"])
@pytest.mark.parametrize("worker", ["parent", "child"])
def test_cache_rescore(receipts_on, mode, worker):
    """Rescoring the dict already owned by a cache generation invalidates its old proof."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    first = 10_000_000_000.0
    second = 1_234_567_890.0
    changed = mode not in ("none", "copy")

    async def score():
        row = dict(t.SOURCE, symbol=sym, market_cap=first)
        de._compute_scores_canonical_first(row)
        original = pr.scored_fields(row)
        await engine._cache.set(key, row)
        prior = pr.lookup_stamp(key, engine._cache._gen[key])
        assert prior
        hit = await engine.get_enriched_quote_dict(sym, PAGE)
        assert hit is row

        async def rescore(buf):
            if mode == "none":
                return
            buf.clear()
            buf.update(t.SOURCE, symbol=sym, market_cap=second)
            if mode == "unreadable":
                buf["$note"] = "unsupported"
            if mode == "holdback":
                buf["warnings"] = de._F7_SETTLE_FAILURE_TAG + "error"
            if mode == "carry":
                src = dict(buf, **original)
                buf.update(src)
                pr.carry_stamp(src, buf)
            else:
                de._compute_scores_canonical_first(buf)
            if mode == "holdback":
                assert buf["overall_score"] is None
                buf.update(original)
            buf.pop("$note", None)
            assert original == pr.scored_fields(buf)

        operation = rescore(dict(hit) if mode == "copy" else hit)
        if worker == "parent":
            await operation
        else:
            await asyncio.create_task(operation)
        return prior["input_sha256"]

    prior_input = asyncio.run(score())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == (second if changed else first)
    if rc["coverage"]["scorer_verifiable"]:
        hit = next(e for e in rc["events"] if e["kind"] == "cache_hit")
        assert (hit["stamp"]["input_sha256"] != prior_input) == changed
    elif not changed:
        pytest.fail("Unchanged entry must retain its stamp")


@pytest.mark.parametrize("mode", ["none", "copy", "rescore", "unreadable", "holdback", "carry"])
@pytest.mark.parametrize("worker", ["parent", "child", "separate"])
def test_fresh_rescore(receipts_on, mode, worker):
    """A new score from a different context cannot inherit a previous fresh scoring."""
    prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    first = 10_000_000_000.0
    second = 1_234_567_890.0
    changed = mode not in ("none", "copy")

    async def score():
        row = dict(t.SOURCE, symbol=sym, market_cap=first)
        de._compute_scores_canonical_first(row)
        original = pr.scored_fields(row)
        hit = row

        async def rescore(buf):
            if mode == "none":
                return
            buf.clear()
            buf.update(t.SOURCE, symbol=sym, market_cap=second)
            if mode == "unreadable":
                buf["$note"] = "unsupported"
            if mode == "holdback":
                buf["warnings"] = de._F7_SETTLE_FAILURE_TAG + "error"
            if mode == "carry":
                src = dict(buf, **original)
                buf.update(src)
                pr.carry_stamp(src, buf)
                if pr.current() is not None:
                    pr.current().carry(src, buf)
            else:
                de._compute_scores_canonical_first(buf)
            if mode == "holdback":
                assert buf["overall_score"] is None
                buf.update(original)
            buf.pop("$note", None)
            assert original == pr.scored_fields(buf)

        operation = rescore(dict(hit) if mode == "copy" else hit)
        if worker == "parent":
            await operation
        elif worker == "child":
            await asyncio.create_task(operation)
        else:
            await asyncio.create_task(operation, context=contextvars.Context())
        pr.current().served_fresh(row)
        return row

    async def root():
        row = await score()
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == (second if changed else first)
    if rc["coverage"]["scorer_verifiable"]:
        first_score = next(e for e in rc["events"] if e["kind"] == "score")
        evidence = next(e for e in rc["events"] if e["kind"] == "fresh")
        assert (first_score["seq"] != evidence["evidence_seq"]) == changed
    elif not changed:
        pytest.fail("Unchanged entry must retain its scoring")


@pytest.mark.parametrize("sequence", [False, True])
@pytest.mark.parametrize("kind", ["single", "repeat", "changed"])
def test_quote_sequence_duplicate(receipts_on, sequence, kind):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    fetch = engine.get_enriched_quotes

    async def prior(*args, **kwargs):
        return [{"symbol": sym}]

    async def quotes(*args, **kwargs):
        live = (await fetch([sym], PAGE))[0]
        old = dict(live, market_cap=1_234_567_890.0) if kind == "changed" else live
        rows = [live] if kind == "single" else [old, live]

        class Rows:
            def __getitem__(self, i):
                return rows[i]

        return Rows() if sequence else rows

    engine._bind_rows_reader = lambda: None
    engine._get_rows_from_external_reader = prior
    engine.get_enriched_quotes = quotes
    root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    rc = signed(out)
    if kind != "single":
        assert not rc["coverage"]["scorer_verifiable"]
    elif not sequence:
        assert rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("kind", ["plain", "hash"])
@pytest.mark.parametrize("path", ["metadata", "merge", "sheet", "item"])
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

        class Watch(type):
            def __hash__(cls):
                track()
                return type.__hash__(cls)

        class Meta(list, metaclass=Watch):
            pass

        T = list if kind == "plain" else Meta
        if path == "item":
            return [T(), live]
        live["meta_x"] = T()
        return [live]

    async def prior(*args, **kwargs):
        return [] if path == "sheet" else [{"symbol": sym}]

    if path in ("merge", "sheet", "item"):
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


@pytest.mark.parametrize("http", [False, True])
@pytest.mark.parametrize("kind", ["plain", "decision", "flow", "differs", "enum", "off"])
def test_flow_inputs(receipts_on, kind, http):
    prepare(receipts_on)
    receipts_on.setattr(de, "_PR_STAMP_ON", False)
    receipts_on.setenv("TFB_FLOW_SCORE", "0" if kind == "off" else "1")
    body = batch()
    sym = body["symbols"][0]

    replays = []

    async def root():
        row = dict(t.SOURCE, symbol=sym, current_price=101.0, market_cap=500.0)

        class Label(str):
            def __str__(self):
                row["market_cap"] += 1.0
                return str.__str__(self)

        class Changed(str):
            def __str__(self):
                return "ACCUMULATION"

        class Flow(str, Enum):
            ACCUMULATION = "ACCUMULATION"

        row["_decision_symbol"] = Label("true") if kind == "decision" else True
        row["flow"] = "ACCUMULATION"
        if kind in ("flow", "off"):
            row["flow"] = Label("ACCUMULATION")
        elif kind == "differs":
            row["flow"] = Changed("DISTRIBUTION")
        if kind == "enum":
            row["flow"] = Flow.ACCUMULATION
        de._compute_scores_canonical_first(row)
        c = pr.current()
        if c is not None:
            event = next(e for e in c.events if e["kind"] == "score")
            if kind in ("differs", "enum"):
                raw = c.record("inputs", event["input_sha256"]) if event.get("input_sha256") else None
                if raw is not None:
                    replay = t.scoring.compute_scores(json.loads(raw))
                    replays.append(pr.replay_digest(pr.encode_value(dict(replay))) == event["output_replay_sha256"])
            c.served_fresh(row)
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
    rc = signed(on)
    if kind in ("differs", "enum"):
        assert replays == [True] or not rc["coverage"]["scorer_verifiable"]
    assert left == right


@pytest.mark.parametrize("placement", ["scoring_errors", "scoring_schema_version"])
@pytest.mark.parametrize("kind", ["plain", "subclass", "string_enum", "enum", "enum_nested",
                                  "enum_binary", "long_qualname", "long_module"])
def test_large_enums(placement, kind):

    class Status(Enum):
        VALUE = "س" * 2_000_000

    class Label(str):
        pass

    class StatusText(str, Enum):
        VALUE = "س" * 2_000_000

    class Nested(Enum):
        VALUE = {"text": Status.VALUE.value}

    class Binary(Enum):
        VALUE = b"x" * 7_000_000

    text = Status.VALUE.value
    if kind == "subclass":
        text = Label(text)
    if kind == "string_enum":
        text = StatusText.VALUE
    if kind == "enum":
        text = Status.VALUE
    if kind == "enum_nested":
        text = Nested.VALUE
    if kind == "enum_binary":
        text = Binary.VALUE
    if kind in ("long_qualname", "long_module"):
        if kind == "long_qualname":
            Label.__qualname__ = "س" * 5_000_000
        else:
            Label.__module__ = "س" * 5_000_000
        text = frozenset([Label("ok")])
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "current_price": 100., placement: text}
    c = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: c.cache_event("cache_hit", row, "key", 1))
    c.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("field", ["volatility_90d", "rsi_14", "max_drawdown_1y"])
@pytest.mark.parametrize("kind", ["plain", "enum", "number"])
def test_scalar_replay(receipts_on, field, kind):
    prepare(receipts_on)
    receipts_on.setenv("TFB_FLOW_SCORE", "0")
    body = batch()
    sym = body["symbols"][0]
    compared = []

    class Ratio(str, Enum):
        HIGH = "0.99"

    class Number(float):
        def __float__(self):
            return 0.1

    async def root():
        row = dict(t.SOURCE, symbol=sym)
        row[field] = {"plain": "0.99", "enum": Ratio.HIGH, "number": Number(0.99)}[kind]
        de._compute_scores_canonical_first(row)
        c = pr.current()
        event = next(e for e in c.events if e["kind"] == "score")
        data = c.record("inputs", event["input_sha256"]) if event.get("input_sha256") else None
        if data is not None:
            replay = t.scoring.compute_scores(json.loads(data))
            compared.append(pr.replay_digest(pr.encode_value(dict(replay))) == event["output_replay_sha256"])
        c.served_fresh(row)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    rc = signed(call(body))
    verified = rc["coverage"]["scorer_verifiable"]
    if kind == "plain":
        assert verified
    assert not verified or compared == [True]


@pytest.mark.parametrize("provenance", [False, True])
@pytest.mark.parametrize("backref", [False, True])
def test_completed_task_released(receipts_on, provenance, backref):
    engine = prepare(receipts_on)
    receipts_on.setattr(de, "_PR_STAMP_ON", provenance)
    sym = batch()["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    refs = []

    async def score():
        row = dict(t.SOURCE, symbol=sym, market_cap=10_000_000_000.0)
        if backref:
            row["source_task"] = asyncio.current_task()
        refs.append(weakref.ref(asyncio.current_task()))
        de._compute_scores_canonical_first(row)
        await engine._cache.set(key, row)
        await engine._cache.clear()

    asyncio.run(score())
    gc.collect()
    assert refs[0]() is None
