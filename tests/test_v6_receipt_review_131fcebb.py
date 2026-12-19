"""Offline PR 1320 checks at 131fcebb. Place beside the six earlier review files."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path
from types import MappingProxyType

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on, reference,
    root_only, route, signed, t,
)
from test_v6_receipt_review_10a22732 import note_engine


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("fault", [False, True])
def test_symbol_forms_isolation(receipts_on, opted, fault):
    mp = receipts_on
    prepare(mp)
    if not opted:
        mp.delenv(pr.FLAG_ENV, raising=False)
        mp.setattr(de, "_PR_STAMP_ON", False)
    body = batch()

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    root_only(mp, root)
    calls = []
    orig = route._receipt_symbol_forms

    def measure(*args, **kwargs):
        calls.append(1)
        if fault:
            raise RuntimeError("synthetic receipt failure")
        return orig(*args, **kwargs)

    mp.setattr(route, "_receipt_symbol_forms", measure)
    out = call(body) if opted else t.engine_call(body)
    assert len(out["row_objects"]) == 1
    assert out["status"] == "success" and out["row_objects"][0]["overall_score"] is not None
    if not opted:
        assert not calls
    elif fault and calls and pr.META_RECEIPT in out["meta"]:
        assert not signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("case", ["fresh", "lower", "upper", "map", "nestedmap", "readonly"])
def test_duplicate_instrument(receipts_on, case):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(a, data_provider="older_provider", last_updated_utc="2026-01-01T00:00:00Z", pe_ttm=11.5)

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def first(*args, **kwargs):
        current = await engine.get_enriched_quotes(syms, PAGE)
        if case == "fresh":
            return current
        if case == "upper":
            for key in ("symbol", "ticker", "requested_symbol"):
                old.pop(key, None)
            old["Symbol"] = syms[0]
        if case in ("map", "nestedmap"):
            values = {syms[0]: old, syms[0].lower(): current[0]}
            return values if case == "map" else {"data": values}
        if case == "readonly":
            current = [MappingProxyType(current[0])]
        return [old] + current

    root_only(mp, root)
    engine.get_analysis_rows_batch = first
    out = call(body)
    assert out["meta"]["engine_method_used"] == "get_analysis_rows_batch"
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if case == "fresh" else "older_provider")
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (case == "fresh"), rc["rows"]


@pytest.mark.parametrize("case", ["fresh", "duplicate"])
def test_duplicate_merge(receipts_on, case):
    mp = receipts_on
    mp.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    engine, page, syms = t._merge_path_engine("fresh", "none")
    fetch = engine.get_enriched_quotes
    fresh = asyncio.run(fetch(syms, page))
    old = [dict(x, data_provider="older_provider", pe_ttm=15., last_updated_utc="2026-01-01T00:00:00Z")
           for x in fresh]

    async def quotes(symbols, page=""):
        live = await fetch(symbols, page)
        return live if case == "fresh" else live + old

    engine.get_enriched_quotes = quotes
    t.wire_engine_route(mp, engine)
    root_only(mp, lambda: engine.get_sheet_rows(page, limit=3, body={}))
    out = call(dict(page=page, symbols=syms, limit=3))
    rc = signed(out)
    assert len(out["row_objects"]) == 3
    expected = "eodhd" if case == "fresh" else "older_provider"
    assert all(x["data_provider"] == expected for x in out["row_objects"])
    assert rc["coverage"]["scorer_verifiable"] == (case == "fresh"), rc["rows"]


@pytest.mark.parametrize("order", ["fresh", "stale", "stale-first", "stale-last"])
def test_duplicate_proxy(receipts_on, order):
    mp = receipts_on
    engine = prepare(mp)
    body = dict(batch(), limit=2)
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    other = dict(a, data_provider="other_provider", last_updated_utc="2026-12-18T00:00:00Z", pe_ttm=11.5)

    async def root():
        if order == "stale":
            rows = [other]
        else:
            rows = await engine.get_enriched_quotes(syms, PAGE)
            rows = [dict(x, last_updated_utc="2026-12-17T00:00:00Z") for x in rows]
            if order == "stale-first":
                rows = [other] + rows
            if order == "stale-last":
                rows += [other]
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(body)
    assert out["count"] == 1
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if order == "fresh" else "other_provider")
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (order == "fresh"), rc["rows"]


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("change", ["none", "mode", "limit", "scope"])
def test_settings_consumed_before_settlement_scoring(receipts_on, opted, change):
    mp = receipts_on
    limit = "2" if change == "limit" else "4"
    mode = "enforce" if change == "scope" else "observe"
    pages = "Market_Leaders" if change == "scope" else "*"
    mp.setenv("TFB_SCORING_SETTLE", mode)
    mp.setenv("TFB_SCORING_SETTLE_PAGES", pages)
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", limit)
    control = reference(mp, mode)
    prepare(mp)
    publish, score = de._f7_settle_pass, de._compute_scores_canonical_first
    entered = []

    def start(*args, **kwargs):
        if change == "scope":
            mp.setenv("TFB_SCORING_SETTLE_PAGES", "*")
        if change == "mode":
            mp.setenv("TFB_SCORING_SETTLE", "enforce")
        if change == "limit":
            mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "5")
        return publish(*args, **kwargs)

    def restore(row):
        # The mode and maximum have been consumed before the first iterate.
        if row.get("_f7_settlement_active") and not entered:
            entered.append(True)
            mp.setenv("TFB_SCORING_SETTLE", mode)
            mp.setenv("TFB_SCORING_SETTLE_PAGES", pages)
            mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", limit)
        return score(row)

    mp.setattr(de, "_f7_settle_pass", start)
    mp.setattr(de, "_compute_scores_canonical_first", restore)
    cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    assert entered and business(cold) == business(warm)
    assert (business(cold) == control) == (change == "none")
    if change == "limit":
        assert control[0] is None and business(cold)[0] is not None
    for out in ((cold, warm) if opted else (warm,)):
        assert signed(out)["coverage"]["scorer_verifiable"] == (change == "none")


@pytest.mark.parametrize("target", ["fresh", "stamp"])
@pytest.mark.parametrize("changed,missing", [(0, 0), (0, 2), (0, 3), (2, 2), (3, 3), (4, 0)])
def test_observe_requires_every_published_pass(receipts_on, target, changed, missing):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "observe")
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "4")
    prepare(mp)
    obj, name = (pr, "trajectory_scored") if target == "stamp" else (pr.Collector, "scoring")
    score, record = de._compute_scores_canonical_first, getattr(obj, name)
    scores, records = [], []

    def switch(row):
        scores.append(1)
        if len(scores) == changed:
            with pytest.MonkeyPatch.context() as sub:
                sub.setenv("TFB_SCORING_SETTLE", "off")
                return score(row)
        return score(row)

    def keep(*args, **kwargs):
        records.append(1)
        if len(records) == missing:
            return None
        return record(*args, **kwargs)

    mp.setattr(de, "_compute_scores_canonical_first", switch)
    mp.setattr(obj, name, keep)
    cold, warm = call(batch()), call(batch(), 2)
    assert len(scores) == len(records) >= 4
    assert business(cold) == business(warm)
    # #2 and #3 decide publication. #4 starts the diagnostic shadow run.
    affected = cold if target == "fresh" else warm
    assert signed(affected)["coverage"]["scorer_verifiable"] == (missing == 0)
    if changed in (2, 3):
        assert all(not signed(out)["coverage"]["scorer_verifiable"] for out in (cold, warm))


@pytest.mark.parametrize("order", ["a", "b", "ab", "ba"])
@pytest.mark.parametrize("warm", [False, True])
def test_converging_settlements_keep_distinct_input_histories(receipts_on, order, warm):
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
    old = engines["b"]._fetch_patch

    async def other(*args, **kwargs):
        return dict(await old(*args, **kwargs), intrinsic_value=3.13)

    engines["b"]._fetch_patch = other

    async def root():
        rows = []
        for profile in order:
            row = (await engines[profile].get_enriched_quotes(body["symbols"], PAGE))[0]
            day = 17 if profile == "a" else 18
            rows.append(dict(row, last_updated_utc=f"2026-12-{day}T11:00:00Z"))
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(dict(body, limit=2))
    rc = signed(out)
    day = 18 if "b" in order else 17
    assert out["row_objects"][0]["last_updated_utc"] == f"2026-12-{day}T11:00:00Z"

    if len(order) > 1:
        first = [e for e in rc["events"] if e["kind"] == "score" and not e["settlement_active"]]
        assert len(first) == 2
        assert first[0]["summary"]["overall_score"] != first[1]["summary"]["overall_score"]
        scores = {e["seq"]: e for e in rc["events"] if e["kind"] == "score"}
        last = [scores[e["evidence_seq"]] for e in rc["events"] if e["kind"] == "fresh"]
        assert len(last) == 2
        assert last[0]["input_sha256"] == last[1]["input_sha256"]
        assert last[0]["output_replay_sha256"] == last[1]["output_replay_sha256"]
    if warm:
        rc = signed(call(dict(body, limit=2), 2))
        assert sum(e["kind"] == "cache_hit" for e in rc["events"]) == len(order)
    assert rc["coverage"]["scorer_verifiable"] == (len(order) == 1)


@pytest.mark.parametrize("emergency", [True, False])
@pytest.mark.parametrize("fault", ["none", "hook", "clear"])
def test_withdraw_removes_attempt_state(receipts_on, emergency, fault):
    mp = receipts_on
    body = batch()
    note_engine(mp, {body["symbols"][0]: "x" * 1100000})
    sessions, built = t._capture_sessions(mp)
    core = route._analysis_sheet_rows_impl_core
    reached = []

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def after(**kwargs):
        out = await core(**kwargs)
        reached.append(out["meta"]["dispatch"])
        if emergency:
            raise RuntimeError("synthetic post-score error")
        return out

    async def gone(*args):
        return not emergency

    def broken(*args, **kwargs):
        raise RuntimeError("synthetic cleanup error")

    root_only(mp, root)
    mp.setattr(route, "_analysis_sheet_rows_impl_core", after)
    mp.setattr(route, "_receipt_client_gone", gone)
    if fault == "hook":
        mp.setattr(pr, "mark_emergency_fallback" if emergency else "abandon", broken)
    elif fault == "clear":
        mp.setattr(pr.Collector, "clear", broken)
    out = call(body)
    assert reached == ["instrument_mode"] and not built and pr.META_RECEIPT not in out["meta"]
    if emergency:
        assert out["meta"][pr.META_STATUS] == pr.STATUS_EMERGENCY_FALLBACK
    c = sessions[0].collector
    assert c.closed and not c.events and not c.inputs and not c.outputs
    assert not (c.attempt_symbols or c.discarded_symbols or c.discarded or c.failed_records), (
        c.attempt_symbols, c.discarded_symbols, c.discarded, c.failed_records)


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("shape", ["small", "sparse", "binary"])
def test_capture_peak_for_sparse_and_encoded_inputs(receipts_on, opted, shape):
    mp = receipts_on
    if shape == "binary":
        note = b"x" * 3600000
    else:
        note = [{} for _ in range(140000 if shape == "sparse" else 100)]
    note_engine(mp, {batch()["symbols"][0]: note})
    obj, name = (pr.Collector, "capture") if opted else (pr, "capture_for_stamp")
    capture = getattr(obj, name)
    peaks = []

    def measure(*args, **kwargs):
        gc.collect()
        tracemalloc.start()
        try:
            start = tracemalloc.get_traced_memory()[0]
            tracemalloc.reset_peak()
            result = capture(*args, **kwargs)
            peaks.append(tracemalloc.get_traced_memory()[1] - start)
            return result
        finally:
            tracemalloc.stop()

    mp.setattr(obj, name, measure)
    out = call(batch()) if opted else t.engine_call(batch())
    assert out["count"] == 1 and business(out)[0] is not None
    assert max(peaks) <= 8 * 1024 * 1024, peaks
