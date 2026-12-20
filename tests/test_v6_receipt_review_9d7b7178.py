"""Offline regression checks for PR 1320 at 9d7b7178. Place beside the eleven earlier review files."""
import asyncio
import gc
import subprocess
import sys
import tracemalloc
from pathlib import Path
from types import MappingProxyType

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, business, call, clean_env, de, pr, prepare, receipts_on,
    root_only, route, signed, t,
)
from test_v6_receipt_review_9ba8cdbd import supply_engines


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("opted", [False, True])
@pytest.mark.parametrize("kind", ["normal", "once", "advance"])
def test_instrument_uses_one_map_read(receipts_on, warm, opted, kind):
    engine, _, old, body = supply_engines(receipts_on)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used, reads = [], []

    class Results(dict):
        def get(self, key, default=None):
            if key == syms[0]:
                reads.append(key)
                if len(reads) > 1:
                    if kind == "once":
                        raise RuntimeError("only one read")
                    if kind == "advance":
                        return old
            return super().get(key, default)

    async def root():
        return {"status": "error", "page": PAGE, "row_objects": []}

    async def provider(*args, **kwargs):
        used.extend(await engine.get_enriched_quotes(syms, PAGE))
        return Results({syms[0]: used[0]})

    root_only(receipts_on, root)
    engine.get_analysis_rows_batch = provider
    out = call(body) if opted else t.engine_call(body)
    assert out["count"] == 1 and len(used) == 1
    row = out["row_objects"][0]
    assert row["data_provider"] == "eodhd"
    assert row["overall_score"] == used[0]["overall_score"]
    if opted:
        assert signed(out)["coverage"]["scorer_verifiable"] is True
    assert reads == syms


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("shape", ["camel", "page", "nested", "recommendations"])
@pytest.mark.parametrize("kind", ["live", "old", "extra"])
def test_receipt_binds_the_extracted_branch(receipts_on, warm, shape, kind):
    engine, _, old, body = supply_engines(receipts_on)
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    used = []

    async def root():
        used.extend(await engine.get_enriched_quotes(syms, PAGE))
        selected = used if kind == "live" else [old]
        payload = {"page": PAGE, "status": "success"}
        if shape == "camel":
            payload["rowObjects"] = selected
        elif shape == "page":
            payload[PAGE] = {"row_objects": selected}
        elif shape == "nested":
            payload["data"] = {"rows": selected}
        else:
            payload["recommendations"] = selected
        payload["results"] = used if kind == "extra" else []
        return payload

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert rc["selection"]["best_source"] == "root_proxy"
    assert out["count"] == 1 and len(used) == 1
    assert pr.scored_fields(old) == pr.scored_fields(used[0])
    assert old["market_cap"] != used[0]["market_cap"]
    live = kind == "live"
    row = out["row_objects"][0]
    assert row["data_provider"] == ("eodhd" if live else "older_provider")
    assert row["market_cap"] == (used[0] if live else old)["market_cap"]
    assert rc["coverage"]["scorer_verifiable"] == live


@pytest.mark.parametrize("which", ["live", "older_only", "older", "identical"])
@pytest.mark.parametrize("when", ["rejected_root", "failed", "empty"])
def test_copied_row_keeps_its_origin(receipts_on, which, when):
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
        return [used[0] if which == "live" else dict(prior[0])]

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


@pytest.mark.parametrize("which", ["live", "older", "identical"])
@pytest.mark.parametrize("n", [7, 8])
def test_truncated_lineage_cannot_improve_evidence(receipts_on, which, n):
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
        return {"status": "error", "page": PAGE, "row_objects": []}

    fetch = previous._get_enriched_quotes_body

    async def failed(*a, **kw):
        prior.extend(await fetch(*a, **kw))
        raise RuntimeError("discard this call")

    previous._get_enriched_quotes_body = failed

    async def winner(*a, **kw):
        for _ in range(n):
            used.extend(await engine.get_enriched_quotes(syms, PAGE))
        try:
            await previous.get_enriched_quotes(syms, PAGE)
        except RuntimeError:
            pass
        return [used[0] if which == "live" else dict(prior[0])]

    root_only(mp, root)
    engine.get_analysis_rows_batch = winner
    out = call(body)
    rc = signed(out)
    assert len(prior) == 1 and prior[0]["last_updated_utc"] == old_time
    if used:
        assert used[0] is not prior[0]
        assert dict(used[0], last_updated_utc=old_time) == prior[0]
    assert (out["row_objects"][0]["last_updated_utc"] == old_time) == (which != "live")
    assert rc["coverage"]["scorer_verifiable"] == (which == "live")


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["live", "raise", "empty", "skipped", "duplicate", "identical"])
def test_failed_second_projection_cannot_inherit_the_first(receipts_on, warm, mode):
    engine, _, old, body = supply_engines(receipts_on)
    syms = body["symbols"]
    fetch = engine.get_enriched_quotes
    if warm:
        asyncio.run(fetch(syms, PAGE))
    engine._bind_rows_reader = lambda: None
    stored, reads = [old], []
    past = "2026-01-01T00:00:00Z"

    async def snapshot(*args, **kwargs):
        return [dict(stored[-1])]

    async def refresh(symbols, page=""):
        if len(stored) == 1 or mode == "live":
            return await fetch(symbols, page)
        if mode == "raise":
            raise RuntimeError("no refresh")
        if mode in ("empty", "identical"):
            return []
        live = await fetch(symbols, page)
        if mode == "duplicate":
            return live + [dict(live[0])]
        return [MappingProxyType(x) for x in live]

    engine._get_rows_from_external_reader = snapshot
    engine.get_enriched_quotes = refresh

    async def root():
        first = await engine.get_sheet_rows(PAGE, limit=1, body=body)
        reads.append(first["rows"][0])
        stored.append(dict(reads[0]))
        if mode != "identical":
            stored[-1]["last_updated_utc"] = past
        second = await engine.get_sheet_rows(PAGE, limit=1, body=body)
        reads.append(second["rows"][0])
        return second

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert len(reads) == 2 and reads[0] is not reads[1]
    assert pr.scored_fields(reads[0]) == pr.scored_fields(reads[1])
    if mode in ("raise", "empty", "skipped"):
        assert out["row_objects"][0]["last_updated_utc"] == past
    if mode == "identical":
        assert reads[0] == reads[1]
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live")


@pytest.mark.parametrize("kind", ["control", "changed", "boolean", "string", "score"])
def test_typed_score_must_still_match_cache_stamp(receipts_on, kind):
    engine = prepare(receipts_on)
    body = batch()
    field = "overall_score" if kind == "score" else "overall_penalty_factor"
    row = asyncio.run(engine.get_enriched_quote_dict(body["symbols"][0], PAGE))
    original = row[field]
    assert type(original) is float
    if kind != "score":
        assert original == 1.0
    if kind != "control":
        row[field] = {"changed": 0.5, "boolean": True}.get(kind, str(original))
    out = call(body)
    rc = signed(out)
    actual = out["row_objects"][0][field]
    assert any(e["kind"] == "cache_hit" for e in rc["events"])
    unchanged = type(actual) is type(original) and actual == original
    assert rc["coverage"]["scorer_verifiable"] == unchanged, (original, actual)


@pytest.mark.parametrize("policy", ["allow", "decline"])
def test_registration_acknowledged_in_fresh_process(policy):
    # A runtime can decline an audit hook without sys.addaudithook raising.
    # Test in a child so the interpreter-wide hook never reaches another test.
    driver = r"""
import os
import sys
sys.path.insert(0, "tests")
from test_v6_receipt_review_84cc2edf import test_actual_weight_at_use, t, pr
import pytest

def policy(event, args):
    if event == "sys.addaudithook":
        raise RuntimeError("runtime does not accept additional audit hooks")

if sys.argv[1] == "decline":
    sys.addaudithook(policy)

failures = []
for opted in (True, False):
    with pytest.MonkeyPatch.context() as mp:
        for key in list(os.environ):
            if key.startswith(t.golden.ENV_PREFIXES):
                mp.delenv(key, raising=False)
        pr._reset_caches()
        mp.setenv(pr.FLAG_ENV, "on")
        mp.setenv(pr.KEY_ENV, t.KEY.decode())
        mp.setenv(pr.KEY_ID_ENV, t.KEY_ID)
        try:
            test_actual_weight_at_use(mp, opted, "inside")
        except AssertionError as e:
            failures.append((opted, str(e)))
assert not failures, failures
"""
    res = subprocess.run([sys.executable, "-c", driver, policy], cwd=Path(t.__file__).resolve().parent.parent,
                         text=True, capture_output=True, timeout=45)
    assert res.returncode == 0, res.stderr[-600:]


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("kind", ["normal", "long", "nontext", "alias", "padded"])
def test_new_identity_boundaries(receipts_on, warm, kind):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    field = "code" if kind != "alias" else "c" + " " * 2048 + "ode"
    value = {"normal": sym, "long": sym.ljust(1025), "nontext": ["OTHER.US"],
             "alias": "OTHER.US", "padded": " " * 1016 + "OTHER.US"}[kind]
    source = engine._apply_yahoo_enrichment_pass

    async def provider(*args, **kwargs):
        return dict(await source(*args, **kwargs), metrics={field: value})

    engine._apply_yahoo_enrichment_pass = provider
    if warm:
        asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))

    async def root():
        rows = await engine.get_enriched_quotes(body["symbols"], PAGE)
        return {"status": "success", "page": PAGE, "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    assert out["row_objects"][0]["symbol"] == sym
    assert signed(out)["coverage"]["scorer_verifiable"] == (kind == "normal")


@pytest.mark.parametrize("hit", [False, True])
@pytest.mark.parametrize("size", [100, 180000])
def test_peak_at_serve_of_wide_row(receipts_on, hit, size):
    # The business row already exists when the receipt starts holding it.
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "current_price": 100.0}
    row.update({str(i): 1 for i in range(size)})
    collector = pr.Collector(pr._now_ns())
    gc.collect()
    tracemalloc.start()
    try:
        initial = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        if hit:
            collector.cache_event("cache_hit", row, "key", 1)
        else:
            collector.served_fresh(row, "key", 1)
        peak = tracemalloc.get_traced_memory()[1] - initial
    finally:
        tracemalloc.stop()
        collector.clear()
    assert peak <= 8 * 1024 * 1024, peak
