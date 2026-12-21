"""PR 1320, b574e6be. ZQ-26 projection, capacity and M1."""
import sys
import tracemalloc
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_e39159f6_regressions import Published, _route_envelope
from test_v6_receipt_review_e39159f6 import call, clean_env, pr, proxy, receipts_on, signed, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("field", [pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("kind", ["plain", "hash", "compare"])
def test_closed_labels(receipts_on, compact, enabled, field, kind):
    closed = False

    class Label(str):
        def __hash__(self):
            if kind == "hash" and closed and str.__eq__(self, field):
                raise RuntimeError("label closed")
            return hash(field) if kind == "compare" else str.__hash__(self)

        def __eq__(self, other):
            if kind == "compare" and closed and isinstance(other, Label):
                raise RuntimeError("comparison closed")
            return str.__eq__(self, other)

    class Last:
        def model_dump(self, mode):
            nonlocal closed
            closed = True
            return 7

    key = str if kind == "plain" else Label
    meta = {Published(key("ordinary")): "kept", Published(key(field)): "prior", "last": Last()}
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    rows = "rows" if compact else "row_objects"
    with TestClient(app) as client:
        for i in (0, 1, 2):
            closed = False
            out = wire_request(client, body, compact, i)
            assert len(out[rows]) == 1 and out[rows][0]["overall_score"] is not None
            assert out["meta"]["ordinary"] == "kept" and out["meta"]["last"] == 7
            assert (out["meta"].get(field) == "prior") == (i == 0)


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("reserved", [0, 1, 2])
def test_room_after_filtering(receipts_on, compact, reserved):
    meta = {str(i): i for i in range(90000)}
    for name in (pr.META_RECEIPT, pr.META_STATUS)[:reserved]:
        meta[name] = "prior"
    body = proxy(receipts_on, "off", meta)
    if compact:
        body["response_shape"] = "market-objects.v1"
    outputs = [call(body, i) for i in (1, 2)]
    for out in outputs:
        assert out["meta"]["89999"] == 89999
        assert out["meta"].get(pr.META_STATUS) == pr.STATUS_OK
    recs = [signed(out) for out in outputs]
    assert [r["rows"][0]["classification"] for r in recs] == ["scored_here", "cached_stamped"]


@pytest.mark.parametrize("n", [1000, 100000])
def test_filter_peak(n):
    class Label(str):
        __hash__ = object.__hash__
        __eq__ = object.__eq__
        __ne__ = object.__ne__

        def __str__(self):
            return self

    class Last:
        def model_dump(self, mode):
            tracemalloc.start()
            return 7

    meta = {Label(pr.META_STATUS): "prior" for _ in range(n)}
    assert len(meta) == n
    meta["last"] = Last()
    token = pr.begin_projection()
    try:
        out = _route_envelope(meta)["meta"]
        assert tracemalloc.is_tracing()
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
        pr.end_projection(token)
    assert out["last"] == 7
    assert not any(str.__eq__(k, pr.META_STATUS) is True for k in out)
    assert peak <= 8 * 1024 * 1024, peak
