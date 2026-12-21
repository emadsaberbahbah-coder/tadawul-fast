"""Offline regression checks for PR 1320 at 84cc2edf. Place beside the ten earlier review files."""
import asyncio
import sys
from collections import UserDict
from pathlib import Path
from types import MappingProxyType

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on,
    reference, root_only, route, signed, t,
)
from test_v6_receipt_review_9ba8cdbd import supply_engines


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("kind", ["live", "old", "once", "changed", "mode", "mapping"])
def test_instrument_consumes_one_model_value(receipts_on, warm, opted, kind):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used, calls = [], []

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    class Quote:
        def model_dump(self, mode=None):
            calls.append(mode)
            if kind == "once" and len(calls) > 1:
                raise RuntimeError("already consumed")
            if kind == "old" or (kind == "mode" and mode == "python") or (kind == "changed" and len(calls) > 1):
                return dict(old)
            return dict(used[0])

    class DualView(UserDict):
        def model_dump(self, mode=None):
            calls.append(mode)
            return dict(old)

    async def provider(*args, **kwargs):
        used.extend(await engine.get_enriched_quotes(syms, PAGE))
        return {syms[0]: DualView(used[0]) if kind == "mapping" else Quote()}

    root_only(mp, root)
    engine.get_analysis_rows_batch = provider
    out = call(body) if opted else t.engine_call(body)
    assert out["meta"]["engine_method_used"] == "get_analysis_rows_batch"
    assert len(used) == 1 and pr.scored_fields(used[0]) == pr.scored_fields(old)
    assert used[0]["market_cap"] != old["market_cap"]
    live = kind in ("live", "once", "changed")
    expected = used[0] if live else old
    row = out["row_objects"][0]
    for k in ("overall_score", "recommendation", "data_provider", "market_cap"):
        assert row.get(k) == expected[k], (k, calls, row.get(k), expected[k])
    if opted:
        rc = signed(out)
        assert rc["selection"]["dispatch"] == "instrument_mode"
        assert rc["coverage"]["scorer_verifiable"] == live
    assert calls == ["python"]


@pytest.mark.parametrize("which", ["live", "older_only", "older", "identical"])
@pytest.mark.parametrize("when", ["rejected_root", "failed", "empty"])
def test_unstamped_equal_generation_cannot_borrow_checked_read(receipts_on, which, when):
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    used, prior = [], []
    previous = t.make_engine(t.Counting())
    previous._provider_profile_key = lambda: "earlier"
    mp.setattr(pr, "_mono", lambda: 1000.0)
    original = asyncio.run(engine.get_enriched_quotes(syms, PAGE))[0]
    old_time = original["last_updated_utc"] if which == "identical" else "2026-01-01T00:00:00Z"
    retained = dict(original, last_updated_utc=old_time)
    a = de._make_cache_key(syms[0], PAGE, "earlier")
    b = de._make_cache_key(syms[0], PAGE, engine._provider_profile_key())
    t._write(previous._cache, a, retained, False)
    assert a != b
    assert pr.lookup_stamp(a, previous._cache._gen[a]) is None
    assert pr.lookup_stamp(b, engine._cache._gen[b]) is not None

    async def root():
        if when == "rejected_root":
            prior.extend(await previous.get_enriched_quotes(syms, PAGE))
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def first(*a, **kw):
        prior.extend(await previous.get_enriched_quotes(syms, PAGE))
        if when == "failed":
            raise RuntimeError("discard this method")
        return []

    async def winner(*a, **kw):
        if which != "older_only":
            used.extend(await engine.get_enriched_quotes(syms, PAGE))
        return [used[0] if which == "live" else prior[0]]

    root_only(mp, root)
    if when == "rejected_root":
        engine.get_analysis_rows_batch = winner
    else:
        engine.get_analysis_rows_batch = first
        engine.get_analysis_quotes_batch = winner
    out = call(body)
    rc = signed(out)
    assert len(prior) == 1 and prior[0]["last_updated_utc"] == old_time
    if used:
        assert used[0] is not prior[0]
        assert dict(used[0], last_updated_utc=old_time) == prior[0]
    assert (out["row_objects"][0]["last_updated_utc"] == old_time) == (which != "live")
    assert rc["coverage"]["scorer_verifiable"] == (which == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["live", "unused_live", "skipped", "before", "after", "duplicate", "before_dup"])
def test_unrelated_read_before_discarded_refresh(receipts_on, warm, kind):
    mp = receipts_on
    engine, _, old, body = supply_engines(mp)
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    if warm:
        asyncio.run(fetch(syms, PAGE))
    engine._bind_rows_reader = lambda: None

    async def stale(*a, **kw):
        return [old]

    engine._get_rows_from_external_reader = stale

    async def quotes(symbols, page=""):
        live = await fetch(symbols, page)
        if kind in ("live", "unused_live"):
            return live
        if kind in ("duplicate", "before_dup"):
            return live + [dict(live[0])]
        return [MappingProxyType(x) for x in live]

    engine.get_enriched_quotes = quotes

    async def root():
        if kind in ("before", "unused_live", "before_dup"):
            await fetch(syms, PAGE)
        out = await engine.get_sheet_rows(PAGE, limit=1, body=body)
        if kind == "after":
            await fetch(syms, PAGE)
        return out

    root_only(mp, root)
    out = call(body)
    rc = signed(out)
    live = kind in ("live", "unused_live")
    assert out["row_objects"][0]["data_provider"] == ("eodhd" if live or kind in ("duplicate", "before_dup") else "older_provider")
    assert rc["coverage"]["scorer_verifiable"] == live


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("change", ["control", "copy", "inplace", "overall_penalty_factor", "beta_5y"])
def test_bound_row_values_are_immutable_and_typed(receipts_on, warm, change):
    engine, _, _, body = supply_engines(receipts_on)
    if warm:
        asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))

    async def root():
        row = dict((await engine.get_enriched_quotes(body["symbols"], PAGE))[0])
        assert row["scoring_errors"] == []
        if change == "copy":
            row["scoring_errors"] = ["new error"]
        elif change == "inplace":
            row["scoring_errors"].append("new error")
        elif change != "control":
            assert type(row[change]) is float and row[change] == 1.0
            row[change] = True
        return {"status": "success", "page": PAGE, "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    row = out["row_objects"][0]
    rc = signed(out)
    if change in ("copy", "inplace"):
        assert row["scoring_errors"] == ["new error"]
    elif change != "control":
        assert row[change] is True
    assert rc["coverage"]["scorer_verifiable"] == (change == "control")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("change", ["control", "copy", "inplace"])
def test_nested_value_at_serve_controls_publication(receipts_on, warm, change):
    engine = prepare(receipts_on)
    body = batch()
    fetch = engine._apply_yahoo_enrichment_pass
    original = []

    async def provider(*args, **kwargs):
        return dict(await fetch(*args, **kwargs), metrics={"pe_forward": 17.5})

    engine._apply_yahoo_enrichment_pass = provider
    if warm:
        asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))

    async def root():
        rows = await engine.get_enriched_quotes(body["symbols"], PAGE)
        row = rows[0]
        original.append(row["metrics"]["pe_forward"])
        if change == "copy":
            row["metrics"] = dict(row["metrics"])
        if change != "control":
            row["metrics"]["pe_forward"] = 128.5
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert original == [17.5]
    expected = 17.5 if change == "control" else 128.5
    assert out["row_objects"][0]["pe_forward"] == expected
    assert expected in out["rows_matrix"][0]
    assert rc["coverage"]["scorer_verifiable"] == (change == "control")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["same", "ordinary", "key64", "key65", "pad127", "pad128", "suffix"])
def test_symbol_limits_do_not_hide_a_second_identity(receipts_on, warm, kind):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    field = "code"
    value = sym if kind == "same" else "OTHER.US"
    if kind.startswith("key"):
        field = "co" + "-" * (int(kind[3:]) - 4) + "de"
    elif kind.startswith("pad"):
        value = " " * int(kind[3:]) + value
    elif kind == "suffix":
        value = sym.ljust(128) + "OTHER.US"
    nested = {field: value}
    alias = route._extract_from_nested_raw({"metrics": nested}, route._key_variants("symbol"))
    assert alias == value and (alias.strip() == sym) == (kind == "same")
    fetch = engine._apply_yahoo_enrichment_pass

    async def provider(*args, **kwargs):
        return dict(await fetch(*args, **kwargs), metrics=dict(nested))

    engine._apply_yahoo_enrichment_pass = provider
    if warm:
        asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))
    seen = []

    async def root():
        rows = await engine.get_enriched_quotes(body["symbols"], PAGE)
        seen.append(rows[0]["metrics"][field])
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert seen == [value] and out["row_objects"][0]["symbol"] == sym
    assert rc["coverage"]["scorer_verifiable"] == (kind == "same")


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("when", ["low", "high", "inside"])
def test_actual_weight_at_use(receipts_on, opted, when):
    mp = receipts_on
    key = "TFB_CANDLE_STRUCTURE_MOMENTUM_WEIGHT"
    mp.setenv("TFB_CANDLE_STRUCTURE_MOMENTUM", "1")
    mp.setenv(key, "0.9" if when == "high" else "0.1")
    page = "Market_Leaders"
    body = dict(symbols=t.engine_symbols(page, 1), page=page, limit=1)
    engine = prepare(mp)
    source = engine._apply_yahoo_enrichment_pass

    async def provider(*a, **kw):
        return dict(await source(*a, **kw), candle_structure="STRONG_BEARISH")

    engine._apply_yahoo_enrichment_pass = provider
    reader = t.scoring._candle_structure_momentum_weight.__code__
    caller = t.scoring._apply_structural_momentum.__code__
    consumed = []

    def observer(frame, event, arg):
        if frame.f_code is reader and frame.f_back.f_code is caller:
            if event == "call" and when == "inside":
                mp.setenv(key, "0.9")
            if event == "return":
                consumed.append(arg)
                if when == "inside":
                    mp.setenv(key, "0.1")

    # Simulate one setting changing only during the actual read. Do not replace any scorer code.
    previous = sys.getprofile()
    sys.setprofile(observer)
    try:
        cold = call(body) if opted else t.engine_call(body)
    finally:
        sys.setprofile(previous)
    warm = call(body, 2)
    assert business(cold) == business(warm)
    assert consumed == [0.1 if when == "low" else 0.9]
    receipts = [signed(cold), signed(warm)] if opted else [signed(warm)]
    flags = [rc["coverage"]["scorer_verifiable"] for rc in receipts]
    if opted and flags[0]:
        rc = receipts[0]
        ev = next(e for e in rc["events"] if e.get("path") == "canonical")
        row = pr.decode_evidence(rc["evidence"])["inputs"][ev["input_sha256"]]
        replay = t.scoring.compute_scores(row)
        same = pr.replay_digest(pr.encode_value(replay)) == ev["output_replay_sha256"]
        assert same, (business(cold), replay["overall_score"])
    assert flags == [when != "inside"] * len(flags)


@pytest.mark.parametrize("opted", [True, False])
@pytest.mark.parametrize("fault", ["control", "raise", "empty", "unreadable"])
def test_observer_configuration_error(receipts_on, opted, fault):
    mp = receipts_on
    expected = reference(mp)
    prepare(mp)
    key = "configuration_unreadable" if fault == "unreadable" else "configuration_digest"
    original = getattr(pr, key)
    calls = []

    def fail(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1 and fault != "control":
            if fault == "empty":
                return None
            raise RuntimeError("observation failure")
        return original(*args, **kwargs)

    with pytest.MonkeyPatch.context() as sub:
        sub.setattr(pr, key, fail)
        cold = call(batch()) if opted else t.engine_call(batch())
    warm = call(batch(), 2)
    assert calls and business(cold) == expected == business(warm)
    outs = [cold, warm] if opted else [warm]
    flags = [signed(out)["coverage"]["scorer_verifiable"] for out in outs]
    assert flags == [fault == "control"] * len(flags)
