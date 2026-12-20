"""Offline regression cases for producer receipt PR 1320 at 2958fbd0."""
import asyncio
import contextvars
import json
import sys
from datetime import datetime
from enum import Enum
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("change", ["control", "provider", "cap", "both"])
def test_phase_dd(receipts_on, mode, change):
    """Legitimate enrichments after scoring must preserve the actual scoring input."""
    prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", mode)
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    if change in ("provider", "both"):
        receipts_on.setitem(t.SOURCE, "recommendation", "BUY")
    if change in ("cap", "both"):
        receipts_on.setitem(t.SOURCE, "market_cap", 0)
    body = batch()
    verified = []
    for i in (1, 2):
        out = call(body, i)
        rc = signed(out)
        row = out["row_objects"][0]
        assert row["overall_score"] is not None
        if change in ("cap", "both"):
            assert row["market_cap"] == row["current_price"] * t.SOURCE["float_shares"]
        if change in ("provider", "both"):
            assert row["provider_rating"] == "BUY"
        verified.append(rc["coverage"]["scorer_verifiable"])
    assert verified == [True, True]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["own", "copy", "none", "decoy", "near", "replace", "carry", "roe", "roe_copy"])
def test_settle_owner(receipts_on, warm, kind):
    """The input to another scoring cannot prove the pass-1 output consumed by a settlement."""
    engine = prepare(receipts_on)
    receipts_on.setenv("TFB_SCORING_SETTLE", "enforce")
    receipts_on.setenv("TFB_SCORING_SETTLE_PAGES", "*")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    cap = 10_000_000_000.0

    def first(row):
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def elsewhere():
        with pytest.MonkeyPatch.context() as override:
            override.setenv("TFB_SCORING_SETTLE", "off")
            return first(dict(t.SOURCE, symbol=sym, market_cap=cap))

    prior = asyncio.run(elsewhere())

    async def score():
        row = prior
        if kind in ("decoy", "near"):
            decoy = first(dict(row) if kind == "decoy" else dict(row, extra=1))
            assert decoy["overall_score"] != row["overall_score"]
        elif kind != "none":
            different_roe = kind.startswith("roe")
            row = first(dict(t.SOURCE, symbol=sym, market_cap=cap if different_roe else cap / 2,
                             roe=0.05 if different_roe else 0.18))
            if different_roe:
                assert row["overall_score"] != prior["overall_score"]
                assert row["market_cap"] == prior["market_cap"] and row["roe"] != prior["roe"]
            if kind not in ("own", "copy"):
                row.clear()
                row.update(prior)
            if kind in ("copy", "carry", "roe_copy"):
                new = row.copy()
                pr.carry_stamp(row, new)
                if not warm:
                    pr.current().carry(row, new)
                row = new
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
    assert rc["coverage"]["scorer_verifiable"] == (kind in ("own", "copy"))


@pytest.mark.parametrize("when", ["none", "pending", "stored", "carried", "fresh"])
def test_replaced_source(receipts_on, when):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    first, second = 10_000_000_000.0, 1_234_567_890.0
    expected = []

    def score(cap):
        row = dict(t.SOURCE, symbol=sym, market_cap=cap)
        expected.append(pr.capture_for_stamp(row)[0])
        de._compute_scores_canonical_first(row)
        return row

    async def init():
        row = score(first)
        if when == "stored":
            await engine._cache.set(key, row)
            hit = await engine.get_enriched_quote_dict(sym, PAGE)
            assert hit is row
        if when != "none":
            other = score(second)
            assert expected[0] != expected[1]
            assert pr.scored_fields(row) == pr.scored_fields(other)
            row.clear()
            row.update(other)
        if when == "carried":
            new = dict(row)
            pr.carry_stamp(row, new)
            row = new
        if when == "fresh":
            pr.current().served_fresh(row)
            return row
        if when != "stored":
            await engine._cache.set(key, row)

    if when != "fresh":
        asyncio.run(init())

    async def root():
        row = await init() if when == "fresh" else await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out["row_objects"][0]["market_cap"] == (first if when == "none" else second)
    if rc["coverage"]["scorer_verifiable"]:
        event = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
        inp = event["stamp"]["input_sha256"] if when != "fresh" else next(
            e["input_sha256"] for e in rc["events"] if e["seq"] == event["evidence_seq"])
        assert inp == expected[-1]
    else:
        assert when != "none"


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("how", ["none", "copy", "same", "separate"])
def test_after_serve(receipts_on, warm, how):
    """A buffer rescored before publication no longer carries its old serve, even at identical prices and scores."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    inputs = []

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 19, 15, 0, tzinfo=tz)

    receipts_on.setattr(t.scoring, "datetime", Clock)

    def score(buf, previous):
        buf.clear()
        buf.update(t.SOURCE, symbol=sym, overall_score=previous)
        inputs.append(pr.capture_for_stamp(buf)[0])
        de._compute_scores_canonical_first(buf)
        return buf

    async def prime():
        await engine._cache.set(key, score({}, 10.))

    if warm:
        asyncio.run(prime())

    async def root():
        if warm:
            row = await engine.get_enriched_quote_dict(sym, PAGE)
        else:
            row = score({}, 10.)
            pr.current().served_fresh(row)
        before = dict(row)
        if how != "none":
            async def other():
                buf = score(dict(row) if how == "copy" else row, 11.)
                if warm:
                    de._fc_tuple_finalize(buf)
                    de._apply_analyst_trend_block(buf)
                    de._engine_bc_boundary_policy(buf, "cache")
                return buf

            if how == "same":
                await other()
            else:
                await asyncio.create_task(other(), context=contextvars.Context())
            assert inputs[0] != inputs[1]
            assert pr.row_content_digest(before) == pr.row_content_digest(row), {
                k: (before.get(k), v) for k, v in row.items() if before.get(k) != v}
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    rc = signed(call(body))
    if rc["coverage"]["scorer_verifiable"]:
        event = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
        inp = event["stamp"]["input_sha256"] if warm else next(
            e["input_sha256"] for e in rc["events"] if e["seq"] == event["evidence_seq"])
        assert inp == inputs[0 if how in ("none", "copy") else -1]
    else:
        assert how not in ("none", "copy")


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

        class Meta(dict, metaclass=Watch):
            pass

        T = dict if kind == "plain" else Meta
        if path == "item":
            return [T(symbol="X.US"), live]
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


@pytest.mark.parametrize("sequence", ["list", "__getitem__", "__iter__"])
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

        class Name(str):
            pass

        if sequence == "list":
            return rows
        read = (lambda self: iter(rows)) if sequence == "__iter__" else (lambda self, i: rows[i])
        return type("Rows", (), {Name(sequence): read})()

    engine._bind_rows_reader = lambda: None
    engine._get_rows_from_external_reader = prior
    engine.get_enriched_quotes = quotes
    root_only(receipts_on, lambda: engine.get_sheet_rows(PAGE, limit=1, body=body))
    out = call(body)
    rc = signed(out)
    if kind != "single":
        assert not rc["coverage"]["scorer_verifiable"]
    elif sequence == "list":
        assert rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("field", ["volatility_90d", "rsi_14", "max_drawdown_1y", "flow", "_decision_symbol",
                                   "last_error_class"])
@pytest.mark.parametrize("changed", [False, True])
def test_replay(receipts_on, field, changed):
    """A verified input record must reproduce the recorded clock-free scorer output."""
    prepare(receipts_on)
    receipts_on.setenv("TFB_FLOW_SCORE", "1")
    body = batch()
    sym = body["symbols"][0]
    compared = []
    scores = []
    if field == "last_error_class":
        val = {"z": "hi", "a": 1} if changed else "TimeoutError"
    else:
        text = {"flow": "ACCUMULATION", "_decision_symbol": "true"}.get(field, "0.99")
        val = pytest.importorskip("numpy").str_(text + "\0") if changed else text

    async def root():
        row = dict(t.SOURCE, symbol=sym, _decision_symbol=True, flow="ACCUMULATION")
        row[field] = val
        de._compute_scores_canonical_first(row)
        c = pr.current()
        event = next(e for e in c.events if e["kind"] == "score")
        data = c.record("inputs", event["input_sha256"]) if event.get("input_sha256") else None
        if data is not None:
            inp = json.loads(data)
            if isinstance(inp.get(field), dict) and "$numpy" in inp[field]:
                name, value = inp[field]["$numpy"]
                inp[field] = getattr(pytest.importorskip("numpy"), name)(value)
            replay = t.scoring.compute_scores(inp)
            scores.append((row["overall_score"], replay["overall_score"], row["scoring_errors"],
                           replay["scoring_errors"]))
            compared.append(pr.replay_digest(pr.encode_value(dict(replay))) == event["output_replay_sha256"])
        c.served_fresh(row)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    rc = signed(call(body))
    verified = rc["coverage"]["scorer_verifiable"]
    if not changed:
        assert verified
    assert not verified or compared == [True], scores


@pytest.mark.parametrize("kind", ["short", "large", "binary"])
@pytest.mark.parametrize("site", ["trajectory", "written"])
def test_source_size(kind, site):
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "current_price": 100.0,
           "name": {"short": "OK", "large": "س" * 2_000_000, "binary": b"x" * 7_000_000}[kind]}
    c = pr.Collector(pr._now_ns())

    async def go():
        fn = (lambda: c.written(1, row)) if site == "written" else (lambda: pr.trajectory_scored(row, None))
        return peak_for(fn)

    peak = asyncio.run(go())
    c.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("large", [False, True])
def test_projected_enum(large):
    class Status(Enum):
        VALUE = [{"x": "y"}] * (60_000 if large else 2)

    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "scoring_schema_version": Status.VALUE}
    c = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: c.cache_event("cache_hit", row, "key", 1))
    c.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("n", [2, 24])
def test_copy_chain(receipts_on, n):
    """The per-symbol pass-1 table keeps its bound across transfers."""
    prepare(receipts_on)
    sym = batch()["symbols"][0]

    async def run():
        rows = [dict(t.SOURCE, symbol=sym)]
        de._compute_scores_canonical_first(rows[0])
        for _ in range(n):
            rows.append(dict(rows[-1]))
            pr.carry_stamp(rows[-2], rows[-1])
        record = pr._TRAJ[asyncio.current_task()][sym]
        assert len(record.get("p1") or {}) <= getattr(pr, "MAX_PASS1_PER_SYMBOL", 8)

    asyncio.run(run())
