"""PR 1320, 3eeaccb7. ZQ-26 metadata projection and task lifetime."""
import asyncio
import gc
import sys
import tracemalloc
from enum import Enum
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import headers
from test_v6_receipt_review_e39159f6 import call, clean_env, peak_for, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("field", [pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("kind", ["plain", "count", "display", "wire"])
def test_projected_names(receipts_on, compact, enabled, field, kind):
    diagnostic = {"observations": 0}

    class Label(str):
        def __hash__(self):
            diagnostic["observations"] += 1
            return str.__hash__(self)

    class Display(str, Enum):
        label = field

    class Wire(Enum):
        label = field

        def __str__(self):
            return self.value

    key = {"display": Display.label, "wire": Wire.label}.get(kind, field)
    source = Label("source") if kind == "count" else "source"
    meta = {source: "root", "diagnostic": diagnostic, key: "upstream"}
    if kind == "wire":
        meta.update({str(i): i for i in range(50000)})
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        outputs = []
        for index in (0, 1, 2):
            diagnostic["observations"] = 0
            outputs.append(wire_request(client, body, compact, index)["meta"])
    legacy = outputs[0]
    assert legacy[str(key)] == "upstream"
    for delivered in outputs[1:]:
        assert delivered["source"] == "root"
        assert delivered["diagnostic"] == legacy["diagnostic"]
        if kind == "display":
            assert delivered[str(key)] == "upstream"
        assert delivered.get(field) != "upstream"


@pytest.mark.parametrize("entries", [87000, 175000, 350000])
def test_pre_projection_cost(receipts_on, entries):
    """Trace only a separate raw-key filtering pass, if the route still has one."""
    peaks = [0]
    original = getattr(pr, "without_reserved", None)

    def measure(meta):
        out = []
        peaks.append(peak_for(lambda: out.append(original(meta))))
        return out[0]

    if original is not None:
        receipts_on.setattr(pr, "without_reserved", measure)
    receipts_on.setenv(pr.FLAG_ENV, "off")
    meta = {str(i): i for i in range(entries)}
    meta[pr.META_RECEIPT] = "upstream"
    delivered = call(proxy(receipts_on, "off", meta))["meta"]
    assert delivered[str(entries - 1)] == entries - 1
    assert pr.META_RECEIPT not in delivered
    assert max(peaks) <= 8 * 1024 * 1024, peaks


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("requested", [False, True])
def test_deferred_insights(receipts_on, compact, requested):
    """Let the real Insights timeout return its fallback while the builder waits."""
    from routes import advanced_analysis as a

    mp = receipts_on
    original = t.route._proxy_callable
    body = proxy(mp, "off", {})
    body["page"] = a._INSIGHTS_PAGE
    if compact:
        body["response_shape"] = t.route.RESPONSE_SHAPE_COMPACT
    mp.setenv(pr.FLAG_ENV, "off")

    async def scenario():
        tasks = []
        release = asyncio.Event()

        async def pending(**kwargs):
            tasks.append(asyncio.current_task())
            await release.wait()
            return getattr(pr, "projecting", lambda: False)()

        async def bind():
            return None

        async def health(*args, **kwargs):
            return {}

        row = dict(t.SOURCE, symbol=body["symbols"][0])
        data = {"status": "success", "row_objects": [row], "meta": {"ordinary": [1] * 1100000}}

        async def best(**kwargs):
            return data, "synthetic"

        async def route_proxy(**kw):
            if kw["module_names"][0] == "routes.advanced_analysis":
                return await original(**kw)
            return None, {"proxy_call_outcome": "none"}

        mp.setattr(t.route, "_proxy_callable", route_proxy)
        mp.setattr(a, "_build_insights_rows", pending)
        mp.setattr(a, "_provider_health_with_budget", health)
        mp.setattr(a, "_special_builder_timeout_s", lambda: 0.5)
        mp.setattr(a, "_provider_engine_for_builder", bind)
        mp.setattr(a, "_call_core_sheet_rows_best_effort", best)
        mp.setattr(a, "_auth_passed", lambda **kw: True)
        mp.setattr(a, "get_settings_cached", lambda: None)
        ask = headers(body) if requested else None
        gc.collect()
        tracemalloc.start()
        try:
            out = await t.route_call(body, ask)
            assert len(out["meta"]["ordinary"]) == 1100000 and len(tasks) == 1
            del out
            await asyncio.sleep(0)
            gc.collect()
            retained = tracemalloc.get_traced_memory()[0]
            release.set()
            inherited = await tasks.pop()
            await asyncio.sleep(0)
            gc.collect()
            released = tracemalloc.get_traced_memory()[0]
            assert retained - released <= 8 * 1024 * 1024
            assert not inherited
        finally:
            release.set()
            tracemalloc.stop()

    asyncio.run(scenario())


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("size", [87380, 87381, 87382])
def test_first_or_second_insertion(receipts_on, compact, size):
    """Both growth cases fit 4 MiB. The third already has room."""
    from test_v6_receipt_review_e39159f6 import signed

    body = proxy(receipts_on, "off", {})
    if compact:
        body["response_shape"] = t.route.RESPONSE_SHAPE_COMPACT
    base = len(t.engine_call(body)["meta"])
    body = proxy(receipts_on, "off", {str(i): i for i in range(size - base)})
    if compact:
        body["response_shape"] = t.route.RESPONSE_SHAPE_COMPACT
    outputs = [call(body, i) for i in (1, 2)]
    for out in outputs:
        meta = out["meta"]
        assert len(meta) - (pr.META_RECEIPT in meta) - (pr.META_STATUS in meta) == size
        assert meta.get(pr.META_STATUS) == pr.STATUS_OK
    recs = [signed(out) for out in outputs]
    assert all(r["coverage"]["scorer_verifiable"] for r in recs)
    assert [r["rows"][0]["classification"] for r in recs] == ["scored_here", "cached_stamped"]
