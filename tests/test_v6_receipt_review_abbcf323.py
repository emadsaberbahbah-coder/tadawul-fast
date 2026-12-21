"""Offline publication and receipt checks for PR 1320 at abbcf323."""
import asyncio
import gc
import sys
import tracemalloc
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, pr, prepare, receipts_on, root_only, route, signed, t,
)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("path", ["advanced_proxy", "instrument"])
@pytest.mark.parametrize("mode", ["single", "winner", "rejected"])
def test_same_generation_real_batch_copy(receipts_on, warm, path, mode):
    """The winning batch made its own copy, even when the earlier one read the same cache."""
    mp = receipts_on
    engine = prepare(mp)
    body = batch()
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))
    prior, current = [], []

    async def read_winner(*args, **kwargs):
        current.extend(await engine.get_enriched_quotes(syms, PAGE))
        return prior if mode == "rejected" else current

    async def proxy(**kw):
        if kw["module_names"][0] == "routes.advanced_analysis":
            if mode != "single":
                prior.extend(await engine.get_enriched_quotes(syms, PAGE))
            return None, {"proxy_call_outcome": "empty"}
        if path == "advanced_proxy":
            return {"page": PAGE, "status": "success", "row_objects": await read_winner()}, {"proxy_call_outcome": "ok"}
        return None, {"proxy_call_outcome": "empty"}

    mp.setattr(route, "_proxy_callable", proxy)
    engine.get_analysis_rows_batch = read_winner
    out = call(body)
    rc = signed(out)
    assert out["count"] == 1
    if prior:
        assert prior[0] == current[0] and prior[0] is not current[0]
    serves = [e for e in rc["events"] if e["kind"] in ("fresh", "cache_hit")]
    assert serves[-1]["candidate"] == path
    if prior:
        assert serves[0]["candidate"] == "root_proxy"
        assert serves[0]["generation"] == serves[-1]["generation"]
        assert serves[-1]["stamp"] is not None
    row = rc["rows"][0]
    assert rc["coverage"]["scorer_verifiable"] == (mode != "rejected"), (row["classification"], row["conflicts"])
    if mode == "winner":
        assert row["evidence_seq"] == serves[-1]["seq"]


@pytest.mark.parametrize("reuse", [False, True])
def test_row_iterator_keeps_the_same_output_with_receipts_on(receipts_on, reuse):
    engine = prepare(receipts_on)
    syms = ["ZQGL00.US", "ZQGL01.US"]
    body = dict(batch(), symbols=syms, limit=2)

    class Rows(list):
        def __iter__(self):
            buffer = {}
            for source in super().__iter__():
                buffer.clear()
                buffer.update(source)
                yield buffer

    async def root():
        rows = await engine.get_enriched_quotes(syms, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": Rows(rows) if reuse else rows}

    root_only(receipts_on, root)

    def delivered(out):
        return [(r["symbol"], r["current_price"], r["overall_score"]) for r in out["row_objects"]]

    off = delivered(t.engine_call(body))
    on = delivered(call(body))
    assert [r[0] for r in off] == syms
    assert on == off


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("mode", ["live", "plain", "overlay"])
def test_proxy_compares_converted_content(receipts_on, warm, mode):
    engine = prepare(receipts_on)
    body = batch()
    syms = body["symbols"]
    if warm:
        asyncio.run(engine.get_enriched_quotes(syms, PAGE))

    async def root():
        live = (await engine.get_enriched_quotes(syms, PAGE))[0]

        class Overlay(dict):
            def __getitem__(self, key):
                return live[key]

        data = Overlay(live, market_cap=1234567890., data_provider="older_provider")
        row = live if mode == "live" else dict(data) if mode == "plain" else data
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    rc = signed(out)
    row = out["row_objects"][0]
    assert row["data_provider"] == ("eodhd" if mode == "live" else "older_provider")
    if mode != "live":
        assert row["market_cap"] == 1234567890.
    assert rc["coverage"]["scorer_verifiable"] == (mode == "live"), rc["rows"][0]["classification"]


@pytest.mark.parametrize("fail", [False, True])
def test_source_recording_is_isolated(receipts_on, fail):
    mp = receipts_on
    prepare(mp)
    body = batch()
    before = t.engine_call(body)
    if fail:
        def unavailable(*args, **kwargs):
            raise RuntimeError("source recording unavailable")

        mp.setattr(route, "_rc_note_sources", unavailable)
    out = call(body)
    assert out["meta"].get("dispatch") == before["meta"].get("dispatch")
    assert out["row_objects"] == before["row_objects"]
    if fail and pr.META_RECEIPT in out["meta"]:
        assert signed(out)["coverage"]["scorer_verifiable"] is False


def peak_for(fn):
    gc.collect()
    tracemalloc.start()
    try:
        start = tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        fn()
        return tracemalloc.get_traced_memory()[1] - start
    finally:
        tracemalloc.stop()


@pytest.mark.parametrize("n", [25, 750])
def test_memory_for_repeated_same_generation_batch_copies(n):
    row = {"symbol": "ZQGL00.US", "overall_score": 61., "current_price": 100.}
    copies = [dict(row) for _ in range(n)]
    collector = pr.Collector(pr._now_ns())

    def read():
        for copy in copies:
            collector.cache_event("cache_hit", row, "key", 1)
            collector.carry_held(row, copy)

    peak = peak_for(read)
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("size", [100, 20000])
@pytest.mark.parametrize("mode", ["serve", "capture", "stamp"])
def test_memory_for_incomplete_nested_values(size, mode):
    value = [{} for _ in range(size)]
    for _ in range(14):
        value = {"historical_fundamentals_readings_metrics": value}
    row = {"symbol": "ZQGL00.US", "overall_score": 60, "current_price": 100, "data": value}
    collector = pr.Collector(pr._now_ns())

    def read():
        if mode == "serve":
            collector.served_fresh(row, "key", 1)
        elif mode == "capture":
            collector.capture(row)
        else:
            pr.capture_for_stamp(row)

    peak = peak_for(read)
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak


@pytest.mark.parametrize("containers", [False, True])
def test_size_limit_precedes_the_fit_scan(containers):
    value = [] if containers else 1
    row = {"symbol": "ZQGL00.US", "overall_score": 61.0, "current_price": 100.0}
    row.update({str(i): value for i in range(1_000_000)})
    collector = pr.Collector(pr._now_ns())
    peak = peak_for(lambda: collector.served_fresh(row, "key", 1))
    collector.clear()
    assert peak <= 8 * 1024 * 1024, peak
