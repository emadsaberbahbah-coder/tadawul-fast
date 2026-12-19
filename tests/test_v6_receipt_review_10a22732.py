"""Offline checks for PR 1320 at 10a22732. Place beside the earlier review files."""
import asyncio
import base64
import gc
import random
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, headers, pr, prepare, receipts_on,
    root_only, route, signed, t,
)


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("failures", [0, 1, 2])
def test_attempt_boundary_preserves_signature_retries(receipts_on, opted, failures):
    import core.reviewed_instrument_classes as ric

    mp = receipts_on
    real = ric.reviewed_quote_rows
    syms = t.engine_symbols(PAGE, 2)
    body = dict(page=PAGE, symbols=syms, limit=2)

    def run(strict):
        with pytest.MonkeyPatch.context() as sub:
            engine = prepare(sub)
            sub.setattr(de, "_PR_STAMP_ON", opted)
            if not opted:
                sub.delenv(pr.FLAG_ENV, raising=False)
            if strict:
                # The original public signature rejects unsupported keywords before await.
                current = engine.get_enriched_quotes

                async def original_binding(symbols, page=""):
                    return await current(symbols, page)

                engine.get_enriched_quotes = original_binding
            calls = []

            async def root():
                return {"status": "error", "page": PAGE, "row_objects": []}

            def review(page, rows):
                calls.append(len(rows))
                if len(calls) <= failures:
                    raise RuntimeError("synthetic post-fetch failure")
                return real(page, rows)

            sub.setattr(ric, "reviewed_quote_rows", review)
            root_only(sub, root)
            out = call(body) if opted else t.engine_call(body)
            return (out["status"], out["meta"].get("engine_method_used"), calls,
                    [(r["symbol"], r["overall_score"], r["recommendation"]) for r in out["row_objects"]])

    control = run(True)
    assert control[0] == "success" and len(control[3]) == 2
    assert all(row[1] is not None for row in control[3])
    assert run(False) == control


@pytest.mark.parametrize("alias", ["none", "ticker", "requested_symbol"])
def test_conflicting_alias_cannot_lend_prefetch(receipts_on, alias):
    mp = receipts_on
    engine = prepare(mp)
    syms = t.engine_symbols(PAGE, 2)
    fetch = engine.get_enriched_quotes
    old = asyncio.run(fetch(syms, PAGE))[1]

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def single(symbol, **kwargs):
        if symbol == syms[0]:
            a = (await fetch(syms, PAGE))[0]
            if alias != "none":
                a[alias] = syms[1]
            return a
        return dict(old, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z")

    root_only(mp, root)
    for name in ("get_analysis_rows_batch", "get_analysis_quotes_batch", "get_enriched_quotes_batch",
                 "get_quotes_batch", "quotes_batch", "get_enriched_quotes", "get_quotes"):
        setattr(engine, name, None)
    engine.get_enriched_quote_dict = single
    out = call(dict(page=PAGE, symbols=syms, limit=2))
    assert "per-symbol" in out["meta"]["engine_method_used"]
    assert {r["symbol"] for r in out["row_objects"]} == set(syms)
    assert any(r["data_provider"] == "older_provider" for r in out["row_objects"])
    assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("case", ["old", "fresh", "both"])
def test_discarded_duplicate_in_instrument_batch(receipts_on, case):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(a, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=11.5)

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def first(*args, **kwargs):
        if case == "old":
            return [old]
        current = await engine.get_enriched_quotes(syms, PAGE)
        return [old] + current if case == "both" else current

    root_only(mp, root)
    engine.get_analysis_rows_batch = first
    out = call(body)
    assert out["meta"]["engine_method_used"] == "get_analysis_rows_batch"
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if case == "fresh" else "older_provider")
    assert signed(out)["coverage"]["scorer_verifiable"] == (case == "fresh")


@pytest.mark.parametrize("order", ["a", "b", "ab", "ba"])
def test_duplicate_enforce_does_not_borrow_first_valid_pass(receipts_on, order):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    engines = {"a": prepare(mp), "b": t.make_engine(t.Counting())}

    class Clock(t.scoring.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 19, 12, 0, tzinfo=tz)

    mp.setattr(t.scoring, "datetime", Clock)
    mp.setattr(de, "_now_utc_iso", lambda: "2026-12-19T12:00:00+00:00")
    mp.setattr(de, "_now_riyadh_iso", lambda: "2026-12-19T15:00:00+03:00")
    body = batch()
    real = de._compute_scores_canonical_first
    state = [""]

    def score(row):
        if state[0] == "b" and not row.get("_f7_settlement_active"):
            with pytest.MonkeyPatch.context() as temp:
                temp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "5")
                return real(row)
        return real(row)

    mp.setattr(de, "_compute_scores_canonical_first", score)

    async def root():
        rows = []
        for profile in order:
            state[0] = profile
            row = (await engines[profile].get_enriched_quotes(body["symbols"], PAGE))[0]
            day = 17 if profile == "a" else 18
            rows.append(dict(row, last_updated_utc=f"2026-12-{day}T11:00:00Z"))
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(dict(body, limit=2))
    rc = signed(out)
    day = 18 if "b" in order else 17
    assert out["row_objects"][0]["last_updated_utc"] == f"2026-12-{day}T11:00:00Z"
    assert rc["coverage"]["scorer_verifiable"] == (order == "a")


@pytest.mark.parametrize("limit,change", [
    ("2", "none"), ("2", "published"), ("4", "none"), ("4", "published"), ("4", "shadow"),
])
def test_observe_pass1_depends_on_publication_run(receipts_on, limit, change):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "observe")
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", limit)
    prepare(mp)
    real = de._f7_settle_result

    def settle(row, v2=True):
        if change == ("shadow" if v2 else "published"):
            with pytest.MonkeyPatch.context() as sub:
                sub.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "5")
                return real(row, v2=v2)
        return real(row, v2=v2)

    mp.setattr(de, "_f7_settle_result", settle)
    cold, warm = call(batch()), call(batch(), 2)
    assert business(cold) == business(warm)
    withheld = limit == "2" and change != "published"
    assert (business(cold)[0] is None) == withheld
    for out in (cold, warm):
        assert signed(out)["coverage"]["scorer_verifiable"] == (not withheld and change != "published")


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("missing,changed", [
    (0, 0), (0, 1), (1, 1), (2, 2), (-1, 1), (1, 0), (2, 0), (-1, 0),
])
def test_stamp_requires_the_entire_settled_run(receipts_on, opted, missing, changed):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    prepare(mp)
    score = de._compute_scores_canonical_first
    record = pr.trajectory_scored
    scores, records = [], []

    def selected_mode(*args, **kwargs):
        scores.append(1)
        if len(scores) == changed:
            with pytest.MonkeyPatch.context() as sub:
                sub.setenv("TFB_SCORING_SETTLE", "off")
                return score(*args, **kwargs)
        return score(*args, **kwargs)

    def keep(*args, **kwargs):
        records.append(1)
        if missing == -1 or len(records) == missing:
            return None
        return record(*args, **kwargs)

    mp.setattr(de, "_compute_scores_canonical_first", selected_mode)
    mp.setattr(pr, "trajectory_scored", keep)
    first = call(batch()) if opted else t.engine_call(batch())
    second = call(batch(), 2)
    assert len(scores) == len(records) >= 3
    assert business(first) == business(second)
    if opted and changed and pr.META_RECEIPT in first["meta"]:
        assert signed(first)["coverage"]["scorer_verifiable"] is False
    rc = signed(second)
    assert any(e.get("kind") == "cache_hit" for e in rc["events"])
    assert rc["coverage"]["scorer_verifiable"] == (missing == 0 and changed == 0)


def broken(*args, **kwargs):
    raise RuntimeError("synthetic observation failure")


@pytest.mark.parametrize("fail", [False, True])
def test_emergency_after_score_builds_nothing(receipts_on, fail):
    mp = receipts_on
    prepare(mp)
    sessions, built = t._capture_sessions(mp)
    core = route._analysis_sheet_rows_impl_core

    async def error(**kw):
        await core(**kw)
        raise RuntimeError("synthetic post-scoring fallback")

    mp.setattr(route, "_analysis_sheet_rows_impl_core", error)
    if fail:
        mp.setattr(pr, "mark_emergency_fallback", broken)
    out = call(batch())
    meta = out["meta"]
    assert meta["dispatch"] == "analysis_sheet_rows_emergency_fallback"
    assert pr.META_RECEIPT not in meta, (meta[pr.META_STATUS], meta[pr.META_RECEIPT]["evidence"]["inputs"])
    assert meta[pr.META_STATUS] == pr.STATUS_EMERGENCY_FALLBACK
    assert not built and sessions[0].collector.closed and not sessions[0].collector.events


@pytest.mark.parametrize("site", ["control", "abandon", "deactivate", "activate_after"])
def test_collector_restored(receipts_on, site):
    mp = receipts_on
    prepare(mp)
    sessions, built = t._capture_sessions(mp)
    if site == "activate_after":
        orig = pr.activate

        def activate(s):
            orig(s)
            raise RuntimeError("synthetic post-activation failure")

        mp.setattr(pr, "activate", activate)
    elif site != "control":
        mp.setattr(pr, site, broken)

    async def disconnect(*a):
        return True

    mp.setattr(route, "_receipt_client_gone", disconnect)

    async def run():
        await t.route_call(batch(), headers(batch()))
        return pr.current()

    cur = asyncio.run(run())
    c = sessions[0].collector
    assert cur is None and c.closed and not built and not c.events and not c.inputs, (
        cur is None, c.closed, built, len(c.events), len(c.inputs))


@pytest.mark.parametrize("which", ["control", "after", "before"])
def test_deactivation_fault_unverifiable(receipts_on, which):
    mp = receipts_on
    prepare(mp)
    orig = pr.deactivate

    def deactivate(token):
        if which != "before":
            orig(token)
        if which != "control":
            raise RuntimeError("synthetic reset failure")

    mp.setattr(pr, "deactivate", deactivate)

    async def run():
        out = await t.route_call(batch(), headers(batch()))
        return out, pr.current()

    out, cur = asyncio.run(run())
    assert cur is None
    if pr.META_RECEIPT in out["meta"]:
        assert signed(out)["coverage"]["scorer_verifiable"] == (which == "control")


def note_engine(mp, notes):
    engine = prepare(mp)
    yahoo = engine._apply_yahoo_enrichment_pass

    async def enrich(*args, **kwargs):
        row = await yahoo(*args, **kwargs)
        return dict(row, provider_note=notes[row["symbol"]])

    engine._apply_yahoo_enrichment_pass = enrich


@pytest.mark.parametrize("order", ["normal", "big_first", "big_last"])
def test_record_limit_after_oversize(receipts_on, order):
    a, b = t.engine_symbols(PAGE, 2)
    note = base64.b64encode(random.Random(42).randbytes(450000)).decode()
    note_engine(receipts_on, {a: note, b: "x" * (100 if order == "normal" else 1100000)})
    syms = [b, a] if order == "big_first" else [a, b]
    cold = call(dict(page=PAGE, symbols=syms, limit=2))
    assert cold["count"] == 2
    assert cold["meta"][pr.META_STATUS] == "oversize"
    rc = signed(call(batch(b), 2))
    assert any(e.get("kind") == "cache_hit" for e in rc["events"])
    assert rc["coverage"]["scorer_verifiable"] == (order == "normal")


@pytest.mark.parametrize("width", [500, 45000])
def test_nested_capture(receipts_on, width):
    note = [{"close": i} for i in range(width)]
    note_engine(receipts_on, {batch()["symbols"][0]: note})
    old = pr.Collector.capture
    peaks = []

    def measure(self, row):
        gc.collect()
        tracemalloc.start()
        try:
            start = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            captured = old(self, row)
            peaks.append(tracemalloc.get_traced_memory()[1] - start)
            return captured
        finally:
            tracemalloc.stop()

    receipts_on.setattr(pr.Collector, "capture", measure)
    out = call(batch())
    assert out["count"] == 1
    assert max(peaks) <= 8 * 1024 * 1024
