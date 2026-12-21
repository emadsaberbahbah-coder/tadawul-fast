"""Offline PR 1320 checks at ec1912db. Place beside the seven earlier review files."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on, reference,
    root_only, route, signed, t,
)
from test_v6_receipt_review_10a22732 import note_engine


@pytest.mark.parametrize("case", ["fresh", "old", "direct", "nested", "alias", "cross"])
def test_duplicate_map_value(receipts_on, case):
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
            return {syms[0]: old}
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        if case == "fresh":
            return {syms[0]: live}
        if case == "alias":
            live = dict(live, symbol="OTHER.US", requested_symbol=syms[0])
        key = syms[0].split(".")[0] if case != "cross" else "OTHER.US"
        rows = {syms[0]: old, key: live}
        return {"data": rows} if case == "nested" else rows

    root_only(mp, root)
    engine.get_analysis_rows_batch = first
    out = call(body)
    assert out["meta"]["engine_method_used"] == "get_analysis_rows_batch"
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if case == "fresh" else "older_provider")
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (case == "fresh"), rc["rows"]


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("site", ["none", "dup", "instrument"])
def test_isolate_observers(receipts_on, opted, site):
    mp = receipts_on
    mode = "enforce"
    mp.setenv("TFB_SCORING_SETTLE", mode)
    control = reference(mp, mode)
    prepare(mp)
    if not opted:
        mp.delenv(pr.FLAG_ENV, raising=False)
        mp.setattr(de, "_PR_STAMP_ON", False)

    def fail(*args, **kwargs):
        raise RuntimeError("synthetic observer failure")

    if site == "instrument":
        async def root():
            return {"status": "error", "page": PAGE, "row_objects": []}

        root_only(mp, root)
    injected = site != "none" and hasattr(route, "_receipt_mark_duplicates")
    if injected:
        mp.setattr(route, "_receipt_mark_duplicates", fail)
    out = call(batch()) if opted else t.engine_call(batch())
    assert out["count"] == 1 and business(out) == control
    if opted and injected and pr.META_RECEIPT in out["meta"]:
        assert not signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("which", ["fresh", "old", "ticker", "requested_symbol", "Symbol"])
def test_conflicting_proxy_alias(receipts_on, which):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    other = dict(a, data_provider="other_provider", last_updated_utc="2026-12-18T00:00:00Z", pe_ttm=11.5)

    async def root():
        if which == "old":
            rows = [other]
        else:
            rows = await engine.get_enriched_quotes(syms, PAGE)
            if which != "fresh":
                rows = [dict(other, **{which: "OTHER.US"})]
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(mp, root)
    out = call(body)
    assert out["count"] == 1
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if which == "fresh" else "other_provider")
    rc = signed(out)
    assert rc["coverage"]["scorer_verifiable"] == (which == "fresh"), rc["rows"]


@pytest.mark.parametrize("kind", ["fresh", "old", "unsliced", "sliced"])
def test_root_slice_precedes_duplicate_check(receipts_on, kind):
    import routes.advanced_analysis as adv

    mp = receipts_on
    real_proxy = route._proxy_callable
    engine = prepare(mp)
    body = dict(batch(), top_n=2, limit=2 if kind == "unsliced" else 1)
    syms = body["symbols"]
    a = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old = dict(a, data_provider="older_provider", last_updated_utc="2026-12-18T00:00:00Z", pe_ttm=11.5)
    limits = []

    async def core(*args, **kwargs):
        limits.append(kwargs["limit"])
        if kind == "old":
            return [old]
        row = (await engine.get_enriched_quotes(syms, PAGE))[0]
        row = dict(row, last_updated_utc="2026-12-17T00:00:00Z")
        return [row] if kind == "fresh" else [old, row]

    async def no_health(*args, **kwargs):
        return {}

    async def root_proxy(**kwargs):
        if kwargs["module_names"][0] == "routes.advanced_analysis":
            return await real_proxy(**kwargs)
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(adv, "core_get_sheet_rows", core)
    mp.setattr(adv, "_provider_health_with_budget", no_health)
    mp.setattr(adv, "get_settings_cached", lambda: None)
    mp.setattr(adv, "_auth_passed", lambda **kwargs: True)
    mp.setattr(route, "_proxy_callable", root_proxy)
    out = call(body)
    assert limits == [2] and out["count"] == 1
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if kind == "fresh" else "older_provider")
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert rc["coverage"]["scorer_verifiable"] == (kind == "fresh"), rc["rows"]


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("fault", ["control", "reset", "record", "read"])
def test_consumed_limit_is_noninterfering(receipts_on, opted, fault):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    expected = reference(mp, "enforce")
    prepare(mp)
    if not opted:
        mp.delenv(pr.FLAG_ENV, raising=False)
        mp.setattr(de, "_PR_STAMP_ON", False)
    cv = getattr(de, "_F7_CONSUMED_MAX_PASSES", None)
    seen = []

    class Observe:
        def set(self, value):
            name = "reset" if value is None else "record"
            seen.append(name)
            if fault == name:
                raise RuntimeError("synthetic observation failure")
            return cv.set(value)

        def get(self, *args):
            seen.append("read")
            if fault == "read":
                raise RuntimeError("synthetic observation failure")
            return cv.get(*args)

    if cv is not None:
        mp.setattr(de, "_F7_CONSUMED_MAX_PASSES", Observe())
    out = call(batch()) if opted else t.engine_call(batch())
    assert out["status"] == "success" and business(out) == expected
    if not opted:
        assert not seen
    elif fault in seen and pr.META_RECEIPT in out["meta"]:
        assert not signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("which", ["control", "collector", "stamp"])
def test_missing_unresolved_choice(receipts_on, which):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    mp.setenv("TFB_SETTLE_UNRESOLVED", "enforce")
    mp.setenv("TFB_SCORING_SETTLE_MAX_PASSES", "2")
    expected = reference(mp, "enforce")
    prepare(mp)
    if which == "stamp":
        mp.setattr(pr, "stamp_choice", lambda *a, **kw: None)
    if which == "collector":
        mp.setattr(pr.Collector, "settle_choice", lambda *a, **kw: None)
    cold, warm = call(batch()), call(batch(), 2)
    assert business(cold) == business(warm) == expected
    if which == "control":
        assert any(e.get("choice") == "unresolved_publish" for e in signed(cold)["events"])
    for out in (cold, warm):
        if pr.META_RECEIPT in out["meta"]:
            assert signed(out)["coverage"]["scorer_verifiable"] is False


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("change", [False, True])
def test_consumed_mode_before_score(receipts_on, opted, change):
    mp = receipts_on
    mp.setenv("TFB_SCORING_SETTLE", "enforce")
    control = reference(mp, "enforce")
    prepare(mp)
    entered = []
    score, label = de._compute_scores_canonical_first, de._label_truth_percent_tags

    def start(row):
        if not row.get("_f7_settlement_active") and change:
            mp.setenv("TFB_SCORING_SETTLE", "off")
        return score(row)

    def restore(row):
        if not row.get("_f7_settlement_active") and not entered:
            entered.append(True)
            mp.setenv("TFB_SCORING_SETTLE", "enforce")
        return label(row)

    mp.setattr(de, "_compute_scores_canonical_first", start)
    mp.setattr(de, "_label_truth_percent_tags", restore)
    cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    outs = ((cold, warm) if opted else (warm,))
    assert entered and business(cold) == business(warm)
    assert (business(cold) == control) == (not change)
    for out in outs:
        assert signed(out)["coverage"]["scorer_verifiable"] == (not change)


@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("kind", [bytes, bytearray, list])
@pytest.mark.parametrize("offset,size", [(-1, 250001), (0, 100), (0, 250001), (1, 250001)])
def test_binary_depth_matches_reference_encoder(receipts_on, opted, kind, offset, size):
    # Review of fd2d0d94 (ZQ-26, P1-7; fixture change approved by ChatGPT): outside a scorer capture the tagged byte
    # encoding and its depth rule are unchanged (the reference encoder); inside a capture a byte string is outside
    # the verify set, so the row is refused at any depth. A list of exact floats is the positive control.
    mp = receipts_on
    note = [1.5] * min(size, 1000) if kind is list else kind(b"x" * size)
    # provider_note is the first level below the scorer input.
    for _ in range(pr.MAX_ENCODE_DEPTH + offset - 1):
        note = {"next": note}
    issues = []
    pr.encode_value({"provider_note": note}, issues)
    assert bool(issues) == (offset >= 0)
    captured = []
    with pr._capturing():
        pr.encode_value({"provider_note": note}, captured)
    assert bool(captured) == (offset >= 0 or kind is not list)
    note_engine(mp, {batch()["symbols"][0]: note})
    cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    assert business(cold) == business(warm) and business(cold)[0] is not None
    for out in ((cold, warm) if opted else (warm,)):
        assert signed(out)["coverage"]["scorer_verifiable"] == (not captured)


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("case", ["small", "set", "wide"])
def test_peak_for_sets_and_wide_mappings(receipts_on, opted, case):
    mp = receipts_on
    if case == "wide":
        note = {str(i): 1 for i in range(180000)}
    else:
        note = set(range(160000 if case == "set" else 100))
        assert len(pr.canonical_bytes(pr.encode_value(note))) < pr.MAX_RECORD_RAW_BYTES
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
