"""Offline checks of published rows and attribution for PR 1320 at ff380bbd."""
import asyncio
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("mode", ["live", "plain", "advancing", "static"])
@pytest.mark.parametrize("direct", [False, True])
def test_symbol_map_snapshot(receipts_on, mode, direct):
    """A symbol supplied by a map key must not change which snapshot was compared."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    old = 1234567890.
    engine._provider_profile_key = lambda: "stamped"
    reads = []

    async def write():
        row = dict(t.SOURCE, requested_symbol=sym, market_cap=43000000000.)
        if direct:
            row["symbol"] = sym
        else:
            row.pop("symbol", None)
        de._compute_scores_canonical_first(row)
        await engine._cache.set(de._make_cache_key(sym, PAGE, "stamped"), row)

    asyncio.run(write())

    async def root():
        live = await engine.get_enriched_quote_dict(sym, PAGE)
        assert bool(live.get("symbol")) == direct

        class Advancing(dict):
            def __getitem__(self, key):
                if key == "market_cap":
                    reads.append(key)
                    if mode == "static" or len(reads) <= 3:
                        return live[key]
                return super().__getitem__(key)

        data = Advancing(live, market_cap=old)
        row = live if mode == "live" else dict(data) if mode == "plain" else data
        return {"page": PAGE, "status": "success", sym: row}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    assert row["symbol"] == sym and row["market_cap"] == (43000000000. if mode == "live" else old)
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), (len(reads), rc["rows"][0]["classification"])


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["live", "plain", "overlay"])
def test_nested_projection(receipts_on, warm, mode):
    engine = prepare(receipts_on)
    body = batch()
    fetch = engine._apply_yahoo_enrichment_pass

    async def provider(*args, **kwargs):
        return dict(await fetch(*args, **kwargs), metrics={"pe_forward": 17.5})

    engine._apply_yahoo_enrichment_pass = provider
    if warm:
        asyncio.run(engine.get_enriched_quotes(body["symbols"], PAGE))

    async def root():
        rows = await engine.get_enriched_quotes(body["symbols"], PAGE)
        live = rows[0]["metrics"]
        assert live["pe_forward"] == 17.5

        class Overlay(dict):
            def items(self):
                return live.items()

        if mode != "live":
            cls = dict if mode == "plain" else Overlay
            rows[0]["metrics"] = cls(pe_forward=128.5)
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    expected = 17.5 if mode == "live" else 128.5
    assert out["row_objects"][0]["pe_forward"] == expected
    assert expected in out["rows_matrix"][0]
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("advancing", [False, True])
def test_nested_list_publication(receipts_on, advancing):
    engine = prepare(receipts_on)
    body = batch()

    class Revisions(list):
        n = 0

        def __iter__(self):
            self.n += 1
            return iter([self.n]) if advancing else super().__iter__()

    async def root():
        live = (await engine.get_enriched_quotes(body["symbols"], PAGE))[0]
        row = dict(live, scoring_errors=Revisions(["original"]))
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    before = t.engine_call(body)["row_objects"][0]["scoring_errors"]
    after = call(body)["row_objects"][0]["scoring_errors"]
    assert before == after


@pytest.mark.parametrize("n,winner", [(8, 0), (9, 0), (9, 1), (10, 1), (10, 2)])
@pytest.mark.parametrize("discard", [False, True])
def test_batch_serve_lifetime(receipts_on, n, winner, discard):
    import core.reviewed_instrument_classes as ric

    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    review = ric.reviewed_quote_rows
    seen = []

    def checked(page, rows):
        seen.append(rows[0])
        if discard and len(seen) == n:
            raise RuntimeError("failed sibling")
        return review(page, rows)

    if discard:
        receipts_on.setattr(ric, "reviewed_quote_rows", checked)

    async def root():
        jobs = [engine.get_enriched_quotes(syms, PAGE) for _ in range(n)]
        results = await asyncio.gather(*jobs, return_exceptions=True)
        assert isinstance(results[-1], Exception) == discard
        return {"page": PAGE, "status": "success", "row_objects": results[winner]}

    root_only(receipts_on, root)
    rc = signed(call(body))
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == n and len({e["generation"] for e in hits}) == 1
    assert bool(hits[-1].get("discarded")) == discard
    row = rc["rows"][0]
    assert rc["coverage"]["scorer_verifiable"], row["conflicts"]
    assert row["evidence_seq"] == hits[winner]["seq"]


@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("sibling", ["none", "accepted", "discarded"])
def test_batch_snapshot_matches_own_serve(receipts_on, changed, sibling):
    import core.reviewed_instrument_classes as ric

    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    cached = asyncio.run(engine.get_enriched_quote_dict(syms[0], PAGE))
    cap = cached["market_cap"]
    review = ric.reviewed_quote_rows
    seen = []

    def checked(page, rows):
        seen.append(rows[0])
        if sibling == "discarded" and len(seen) == 2:
            raise RuntimeError("failed sibling")
        return review(page, rows)

    receipts_on.setattr(ric, "reviewed_quote_rows", checked)

    async def root():
        jobs = [asyncio.create_task(engine.get_enriched_quotes(syms, PAGE))]
        await asyncio.sleep(0)
        if sibling != "none":
            jobs.append(asyncio.create_task(engine.get_enriched_quotes(syms, PAGE)))
        await asyncio.sleep(0)
        hits = [e for e in pr.current().events if e["kind"] == "cache_hit"]
        assert len(hits) == 1 and not seen
        if changed:
            cached["market_cap"] = 1234567890.
        results = await asyncio.gather(*jobs, return_exceptions=True)
        assert isinstance(results[-1], Exception) == (sibling == "discarded")
        return {"page": PAGE, "status": "success", "row_objects": results[0]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == (1 if sibling == "none" else 2)
    assert bool(hits[-1].get("discarded")) == (sibling == "discarded")
    assert out["row_objects"][0]["market_cap"] == (1234567890. if changed else cap)
    assert rc["coverage"]["scorer_verifiable"] == (not changed)


@pytest.mark.parametrize("fail", [False, True])
def test_record_creation_failure(receipts_on, fail):
    prepare(receipts_on)
    body = batch()
    before = t.engine_call(body)
    triggered = []
    if fail:
        def broken():
            triggered.append(True)
            raise RuntimeError("recording unavailable")

        receipts_on.setattr(route, "_rc_new_recording", broken, raising=False)
    out = call(body)
    assert out["meta"]["dispatch"] == before["meta"]["dispatch"]
    assert out["row_objects"] == before["row_objects"]
    if pr.META_RECEIPT in out["meta"]:
        assert signed(out)["coverage"]["scorer_verifiable"] == (not triggered)


@pytest.mark.parametrize("size", [65536, 5 * 1024 * 1024])
@pytest.mark.parametrize("position", ["key", "value"])
def test_peak_for_long_field(position, size):
    text = "x" * size
    key, value = (text, 1) if position == "key" else ("field", text)
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100., key: value}
    collector = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: collector.served_fresh(row, "key", 1))
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("kind", ["live", "plain", "reordered"])
@pytest.mark.parametrize("shape", ["aliases", "nested"])
def test_row_projection_order(receipts_on, kind, shape):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    live_cap = 43000000000.
    old_cap = 1234567890.

    async def write():
        row = dict(t.SOURCE, symbol=syms[0])
        row.pop("market_cap", None)
        if shape == "aliases":
            row.update({"Market_Cap": old_cap, "Market_CAP": live_cap})
        else:
            row.update({"provider_a": {"market_cap": live_cap}, "provider_b": {"market_cap": old_cap}})
        de._compute_scores_canonical_first(row)
        key = de._make_cache_key(syms[0], PAGE, engine._provider_profile_key())
        await engine._cache.set(key, row)

    asyncio.run(write())

    async def root():
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        row = live if kind == "live" else dict(live) if kind == "plain" else dict(reversed(live.items()))
        assert row == live
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    assert row["market_cap"] == (old_cap if kind == "reordered" else live_cap)
    assert rc["coverage"]["scorer_verifiable"] == (kind != "reordered"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("variant", ["live", "prior", "copy", "reordered"])
def test_reordered_rejected_row(receipts_on, variant):
    """An untracked copy made from a rejected read must not borrow the winning read."""
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]
    old = t.make_engine(t.Counting())
    old._provider_profile_key = lambda: "old"
    key = de._make_cache_key(sym, PAGE, "old")
    good = asyncio.run(engine.get_enriched_quote_dict(sym, PAGE))
    past = "2026-01-01T00:00:00Z"
    bad = dict(reversed(good.items()), last_updated_utc=past)
    t._write(old._cache, key, bad, False)
    assert pr.lookup_stamp(key, old._cache._gen[key]) is None
    prior = []

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            prior.append(await old.get_enriched_quote_dict(sym, PAGE))
            return None, {"proxy_call_outcome": "empty"}
        live = await engine.get_enriched_quote_dict(sym, PAGE)
        row = {"live": live, "copy": dict(prior[0]), "prior": prior[0],
               "reordered": dict(reversed(prior[0].items()))}[variant]
        return {"page": PAGE, "status": "success", "row_objects": [row]}, {"proxy_call_outcome": "ok"}

    receipts_on.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2 and hits[0]["stamp"] is None and hits[1]["stamp"]
    assert (out["row_objects"][0]["last_updated_utc"] == past) == (variant != "live")
    assert rc["coverage"]["scorer_verifiable"] == (variant == "live"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("count", [131071, 131072])
def test_nested_key_budget_parity(count):
    child = dict.fromkeys(map(str, range(count)), 0)
    row = dict(child, nested=child)
    whole, streamed = [], []
    first = pr.canonical_bytes(pr.encode_value(row, whole))
    second = b"".join(pr._encoded_iter(row, streamed))
    assert sorted(whole) == sorted(streamed), (len(first), len(second), whole, streamed)
    assert len(first) == len(second)
    assert first == second
