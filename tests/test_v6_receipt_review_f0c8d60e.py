"""Offline publication and receipt checks for PR 1320 at f0c8d60e."""
import asyncio
import sys
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, route, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["live", "plain", "advancing"])
@pytest.mark.parametrize("path", ["proxy", "instrument"])
def test_source_switch_between_comparison_and_lineage(receipts_on, warm, mode, path):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    reads = []

    async def select():
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]

        class Advancing(dict):
            def __getitem__(self, key):
                if key == "market_cap":
                    reads.append(key)
                    if len(reads) > 2:
                        return live[key]
                return super().__getitem__(key)

        data = Advancing(live, market_cap=1234567890.)
        row = live if mode == "live" else dict(data) if mode == "plain" else data
        return row

    async def root():
        if path == "instrument":
            return {"status": "error", "page": PAGE, "row_objects": []}
        return {"page": PAGE, "status": "success", "row_objects": [await select()]}

    async def provider(*args, **kwargs):
        return {syms[0]: await select()}

    engine.get_analysis_rows_batch = provider

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    if mode != "live":
        assert row["market_cap"] == 1234567890.
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), (len(reads), rc["rows"][0]["classification"])


@pytest.mark.parametrize('mode', ['control', 'advancing'])
def test_iterator_preserves_count(receipts_on, mode):
    engine = prepare(receipts_on)
    syms = ["ZQGL00.US", "ZQGL01.US"]
    body = dict(batch(), symbols=syms, limit=2)

    class Rows(list):
        def __iter__(self):
            self.passes = getattr(self, "passes", 0) + 1
            if mode == 'advancing' and self.passes % 2:
                return iter([self[-1]])
            return super().__iter__()

    async def root():
        rows = await engine.get_enriched_quotes(syms, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": Rows(rows)}

    root_only(receipts_on, root)
    off = t.engine_call(body)
    on = call(body)
    assert [r['symbol'] for r in off['row_objects']] == syms
    assert [r['symbol'] for r in on['row_objects']] == syms


@pytest.mark.parametrize("warm", [True, False])
@pytest.mark.parametrize("winner", [0, 1])
@pytest.mark.parametrize("discard", [True, False])
def test_concurrent_batch_copies(receipts_on, warm, winner, discard):
    """Both real batches take their sequence mark before either one serves its row."""
    import core.reviewed_instrument_classes as ric
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    review = ric.reviewed_quote_rows
    seen = []

    def checked(page, rows):
        seen.append(rows[0])
        if discard and len(seen) == 2 - winner:
            raise RuntimeError("failed review")
        return review(page, rows)

    mp.setattr(ric, "reviewed_quote_rows", checked)

    async def root():
        results = await asyncio.gather(engine.get_enriched_quotes(syms, PAGE),
                                       engine.get_enriched_quotes(syms, PAGE), return_exceptions=True)
        assert isinstance(results[1 - winner], Exception) == discard
        return {"page": PAGE, "status": "success", "row_objects": results[winner]}

    root_only(mp, root)
    out = call(body)
    rc = signed(out)
    assert len(seen) == 2 and seen[0] == seen[1] and seen[0] is not seen[1]
    serves = [e for e in rc["events"] if e["kind"] in ("fresh", "cache_hit", "join")]
    assert len(serves) == 2 and serves[0]["generation"] == serves[1]["generation"]
    assert not serves[winner].get("discarded")
    assert bool(serves[1 - winner].get("discarded")) == discard
    row = rc["rows"][0]
    assert rc["coverage"]["scorer_verifiable"]
    assert row["evidence_seq"] == serves[winner].get("evidence_seq", serves[winner]["seq"])


@pytest.mark.parametrize("mode", ["earlier", "second", "concurrent"])
@pytest.mark.parametrize("selected", [0, 1])
def test_discarded_batch_reuse(receipts_on, mode, selected):
    """One adapter retains an earlier read. The other batch makes the only new read."""
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    stale = t.make_engine(t.Counting())
    warm = asyncio.run(engine.get_enriched_quote_dict(syms[0], PAGE))
    previous, reads = [], []
    older_engine = t.make_engine(t.Counting())
    older_engine._provider_profile_key = lambda: "old"
    key = de._make_cache_key(syms[0], PAGE, "old")
    t._write(older_engine._cache, key, warm, False)
    assert pr.lookup_stamp(key, older_engine._cache._gen[key]) is None

    async def return_stale(sym, page):
        return previous[0]

    stale._get_enriched_quote_impl = return_stale

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            previous.append(await older_engine.get_enriched_quote_dict(syms[0], PAGE))
            return None, {"proxy_call_outcome": "empty"}
        if mode == "concurrent":
            older, live = await asyncio.gather(stale.get_enriched_quotes(syms, PAGE),
                                                engine.get_enriched_quotes(syms, PAGE))
        elif mode == "earlier":
            older = await stale.get_enriched_quotes(syms, PAGE)
            live = await engine.get_enriched_quotes(syms, PAGE)
        else:
            live = await engine.get_enriched_quotes(syms, PAGE)
            older = await stale.get_enriched_quotes(syms, PAGE)
        reads.extend([older[0], live[0]])
        return {"page": PAGE, "status": "success", "row_objects": [reads[selected]]}, {"proxy_call_outcome": "ok"}

    mp.setattr(route, "_proxy_callable", proxy)
    out = call(body)
    rc = signed(out)
    assert len(reads) == 2 and reads[0] == reads[1] and reads[0] is not reads[1]
    assert warm is previous[0]
    hits = [e for e in rc["events"] if e["kind"] == "cache_hit"]
    assert len(hits) == 2 and hits[0]["stamp"] is None and hits[1]["stamp"]
    assert hits[0]["generation"] != hits[1]["generation"]
    assert rc["coverage"]["scorer_verifiable"] == bool(selected)


@pytest.mark.parametrize("n", [64, 65, 66, 129, 130])
def test_repeatable_winning_reads(receipts_on, n):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    asyncio.run(engine.get_enriched_quotes(syms, PAGE))

    async def root():
        for _ in range(n):
            rows = await engine.get_enriched_quotes(syms, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": rows}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    serves = [e for e in rc["events"] if e["kind"] in ("fresh", "cache_hit")]
    row = rc["rows"][0]
    assert len(serves) == n and len({s["generation"] for s in serves}) == 1
    assert rc["coverage"]["scorer_verifiable"] and row["evidence_seq"] == serves[-1]["seq"]


# Review of fd2d0d94 (ZQ-26, P1-7; fixture change approved by ChatGPT): a Decimal scorer input is outside the verify set,
# so the stored row is an exact float and a converted publication (equal by value, another type) never verifies;
# the exact float is the positive control, and a Decimal original is refused whatever is published.
@pytest.mark.parametrize("original,replacement", [
    (10000000000., Decimal("10000000000")), (10000000000., {"$decimal": "10000000000"}),
    (10000000000., 1234567890.), (10000000000., 10000000000.),
    (Decimal("10000000000"), Decimal("10000000000")),
])
@pytest.mark.parametrize("projection", ["plain", "overlay"])
def test_conversion_keeps_types(receipts_on, original, replacement, projection):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    engine._provider_profile_key = lambda: "stamped"

    async def write():
        row = dict(t.SOURCE, symbol=syms[0], market_cap=original)
        de._compute_scores_canonical_first(row)
        await engine._cache.set(de._make_cache_key(syms[0], PAGE, "stamped"), row)

    asyncio.run(write())

    async def root():
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]
        assert type(live["market_cap"]) is type(original)

        class Overlay(dict):
            def __getitem__(self, key):
                return live[key]

        cls = dict if projection == "plain" else Overlay
        converted = cls(live, market_cap=replacement)
        return {"page": PAGE, "status": "success", "row_objects": [converted]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    assert out['row_objects'][0].get('market_cap') == replacement
    assert rc['coverage']['scorer_verifiable'] == (type(original) is float and type(replacement) is float
                                                   and original == replacement)


@pytest.mark.parametrize("method", ["set", "reset", "get"])
def test_recording_context_failure(receipts_on, method):
    """Inject an error only during the opted-in extraction."""
    prepare(receipts_on)
    body = batch()
    before = t.engine_call(body)
    actual = route._RC_EXTRACT_SOURCES

    class Context:
        def get(self):
            holder = actual.get()
            if method == "get" and holder is not None:
                raise RuntimeError("source recording unavailable")
            return holder

        def set(self, value):
            if method == "set":
                raise RuntimeError("source recording unavailable")
            return actual.set(value)

        def reset(self, token):
            actual.reset(token)
            if method == "reset":
                raise RuntimeError("source recording unavailable")

    receipts_on.setattr(route, "_RC_EXTRACT_SOURCES", Context())
    out = call(body)
    assert out["meta"].get("dispatch") == before["meta"].get("dispatch")
    assert out["row_objects"] == before["row_objects"]
    if pr.META_RECEIPT in out["meta"]:
        assert not signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("case", ["text", "mixed", "nested"])
def test_mapping_peak(case):
    if case == "nested":
        keys = ["%06d" % i for i in range(220000)]
        data = None
        for _ in range(5):
            layer = dict.fromkeys(keys, 1)
            if data is not None:
                layer[keys[0]] = data
            data = layer
    else:
        data = {1 if case == "mixed" else "1": 1, "\x00" * 800000: 2}
    row = {"symbol": "ZQGL00.US", "current_price": 100, "overall_score": 61, "data": data}
    collector = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: collector.served_fresh(row, "key", 1))
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak
