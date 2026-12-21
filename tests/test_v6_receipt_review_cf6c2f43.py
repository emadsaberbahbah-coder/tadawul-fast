"""PR 1320, cf6c2f43. ZQ-26 projection parity, failure isolation and owner lifetime."""
import asyncio
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import headers
from test_v6_receipt_review_3eeaccb7 import test_deferred_insights as _insights
from test_v6_receipt_review_e39159f6 import clean_env, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("field", ["ordinary", pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("kind", ["value", "key", "later"])
def test_projection_parity(receipts_on, compact, enabled, field, kind):
    """A later business field observes the same projection sequence on all paths."""
    observations = {"count": 0}

    class Diagnostic:
        def model_dump(self, mode):
            observations["count"] += 1
            return dict(observations)

    class Label(str):
        def __str__(self):
            return self

        def __hash__(self):
            observations["count"] += 1
            return str.__hash__(self)

    shared = Diagnostic()
    if kind == "key":
        meta = {Label(field): "previous", "diagnostic": observations}
    elif kind == "later":
        meta = {"diagnostic": shared, field: shared}
    else:
        meta = {field: shared, "diagnostic": shared}
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        values = []
        for i in (0, 1, 2):
            observations["count"] = 0
            out = wire_request(client, body, compact, i)
            values.append(out["meta"]["diagnostic"]["count"])
    assert values[0] == values[1] == values[2]


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("failure", ["none", "once", "always"])
def test_projection_failure(receipts_on, compact, enabled, failure):
    """I7. A receipt helper failure must not replace priced rows or escape."""
    body = proxy(receipts_on, "off", {"ordinary": "kept", pr.META_STATUS: "upstream"})
    if compact:
        body["response_shape"] = t.route.RESPONSE_SHAPE_COMPACT
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    original = getattr(pr, "reserved_name", None)
    failed = []

    def check(name):
        if failure == "always" or (failure == "once" and not failed):
            failed.append(True)
            raise RuntimeError("synthetic projection failure")
        return original(name)

    if original is not None:
        receipts_on.setattr(pr, "reserved_name", check)
    app = FastAPI()
    app.include_router(t.route.router)
    path = "/v1/analysis/sheet-rows?include_matrix=true"
    rows = "rows" if compact else "row_objects"
    with TestClient(app, raise_server_exceptions=False) as client:
        legacy = client.post(path, json=body).json()
        response = client.post(path, json=body, headers=headers(body))
    assert response.status_code == 200
    out = response.json()
    assert len(out[rows]) == len(legacy[rows]) == 1
    assert out[rows][0]["overall_score"] == legacy[rows][0]["overall_score"]
    assert out["meta"]["ordinary"] == "kept"
    assert out["meta"].get(pr.META_STATUS) != "upstream"
    if failed and pr.META_RECEIPT in out["meta"]:
        assert not out["meta"][pr.META_RECEIPT]["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("mode", ["legacy", "disabled", "enabled"])
def test_deferred_owner_result(receipts_on, compact, mode):
    """Repeat the Insights timeout with the route itself in a separate task."""
    original = t.route_call

    async def separate(*args, **kwargs):
        if mode == "enabled":
            receipts_on.setenv(pr.FLAG_ENV, "on")
        return await asyncio.create_task(original(*args, **kwargs))

    receipts_on.setattr(t, "route_call", separate)
    _insights(receipts_on, compact, mode != "legacy")
