"""PR 1320, ee0da683. ZQ-26 selection, response metadata and M1."""
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import headers
from test_v6_receipt_review_e39159f6 import (
    CASE, PAGE, clean_env, new_session, peak_for, pr, proxy, receipts_on, signed, t,
)

assert clean_env and receipts_on


def request(client, body, compact, index):
    if compact:
        body["response_shape"] = "market-objects.v1"
    response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                           headers=headers(body, index) if index else {})
    assert response.status_code == 200
    return response.json()


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("depth", [16, 17])
@pytest.mark.parametrize("fallback", [False, True])
def test_dispatch_is_selection_metadata(receipts_on, compact, mode, depth, fallback):
    """Keep the scored input identical. Only selection metadata varies."""
    dispatch = "schema_only" if fallback else "external_proxy"
    for _ in range(depth):
        dispatch = {"group": dispatch}
    body = proxy(receipts_on, mode, {"dispatch": dispatch})
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        recs = [signed(request(client, body, compact, i)) for i in (1, 2)]
    for rec in recs:
        assert rec["selection"]["dispatch"] == dispatch
        assert rec["limits"]["events_dropped"] == rec["limits"]["records_dropped"] == 0
        assert not rec["limits"]["unreplayable"]
    expected = ["fallback_row"] * 2 if fallback else ["scored_here", "cached_stamped"]
    assert [r["rows"][0]["classification"] for r in recs] == expected
    assert [r["coverage"]["scorer_verifiable"] for r in recs] == [not fallback] * 2


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("mode", ["legacy", "disabled", "enabled"])
@pytest.mark.parametrize("kind", ["ordinary", "eq", "eq_reserved", "hash"])
def test_reserved_fields_on_wire(receipts_on, compact, mode, kind):
    """Keep unrelated fields. Never present an upstream receipt as the producer's."""

    class Label(str):
        def __str__(self):
            return self

    class Comparison(Label):
        __hash__ = str.__hash__

        def __eq__(self, other):
            return str.__eq__(self, other)

    class Hash(Label):
        def __hash__(self):
            return str.__hash__(self) ^ 1

    diag = Comparison("diagnostic") if kind == "eq" else "diagnostic"
    rc = {"eq_reserved": Comparison, "hash": Hash}.get(kind, str)
    previous = {"previous": True}
    meta = {diag: "kept", "ordinary": 7, rc(pr.META_RECEIPT): previous, pr.META_STATUS: "ok"}
    body = proxy(receipts_on, "off", meta)
    if mode == "disabled":
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        out = request(client, body, compact, 0 if mode == "legacy" else 1)
    delivered = out["meta"]
    assert delivered.get("ordinary") == 7 and delivered.get("diagnostic") == "kept"
    assert delivered["best_source"] == "root_proxy" and delivered["dispatch"] == "external_proxy"
    if mode == "legacy":
        assert delivered[pr.META_RECEIPT] == previous and delivered[pr.META_STATUS] == "ok"
        return
    assert delivered.get(pr.META_RECEIPT) != previous
    if mode == "disabled" or pr.META_RECEIPT not in delivered:
        assert pr.META_RECEIPT not in delivered
        assert delivered.get(pr.META_STATUS) != pr.STATUS_OK
    else:
        assert signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("size", [349524, 349525, 349526])
@pytest.mark.parametrize("ready", [False, True])
def test_status_at_dict_growth_boundary(receipts_on, size, ready):
    """Measure only finish. The response already exists when tracing starts."""
    result = t.golden.run_case(CASE, PAGE, receipts_on)
    meta = result["meta"]
    for i in range(size - len(meta)):
        meta[str(i)] = i
    assert len(meta) == size
    session = new_session(t.golden_body(CASE, PAGE))
    if not ready:
        session.ready = False
        session.status = pr.STATUS_DISABLED
    out = []
    peak = peak_for(lambda: out.append(pr.finish(result, session)))
    assert out[0]["meta"]["100"] == 100
    assert peak <= 8 * 1024 * 1024, peak
