"""PR 1320, d1622a2c. ZQ-26 structured names and opted-in response metadata."""
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_32e49dda import headers
from test_v6_receipt_review_e39159f6 import call, clean_env, pr, proxy, receipts_on, signed, t

assert clean_env and receipts_on


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("case", ["depth4", "depth5", "252", "253", "fallback"])
def test_provider_profile(receipts_on, mode, case):
    profile = {"name": "eodhd"}
    if case.startswith("depth"):
        detail = 7
        for _ in range(int(case[-1]) - 1):
            detail = {"value": detail}
        profile["details"] = detail
    elif case == "fallback":
        profile["name"] = "fallback_error"
    else:
        profile["stats"] = list(range(int(case)))
    receipts_on.setitem(t.SOURCE, "data_provider", profile)
    body = proxy(receipts_on, mode, {})
    outputs = [call(body, i) for i in (1, 2)]
    recs = [signed(out) for out in outputs]
    for out in outputs:
        row = out["row_objects"][0]
        assert row["data_provider"] == profile
        assert row["current_price"] > 0 and row["overall_score"] is not None and not row["scoring_errors"]
    expected = case != "fallback"
    assert [r["coverage"]["scorer_verifiable"] for r in recs] == [expected] * 2
    classes = ["scored_here", "cached_stamped"] if expected else ["fallback_row"] * 2
    assert [r["rows"][0]["classification"] for r in recs] == classes


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("size", [4000, 4096])
def test_ordinary_metadata(receipts_on, compact, size):
    """Short ordinary diagnostics leave a small receipt and one unambiguous source."""
    meta = {str(i): i for i in range(size)}
    body = proxy(receipts_on, "off", meta)
    if compact:
        body["response_shape"] = "market-objects.v1"
    outputs = [call(body, i) for i in (1, 2)]
    for out in outputs:
        assert out["meta"][str(size - 1)] == size - 1
        assert out["meta"].get(pr.META_STATUS) == pr.STATUS_OK
    recs = [signed(out) for out in outputs]
    assert all(r["coverage"]["scorer_verifiable"] for r in recs)
    assert [r["rows"][0]["classification"] for r in recs] == ["scored_here", "cached_stamped"]


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("mode", ["legacy", "disabled", "enabled"])
@pytest.mark.parametrize("kind", ["ordinary", "wide", "subclass"])
def test_reserved_fields_on_wire(receipts_on, compact, mode, kind):
    """Opt-in must never echo an upstream receipt or success status as its own."""

    class Label(str):
        def __str__(self):
            return self

    key = Label("diagnostic") if kind == "subclass" else "diagnostic"
    previous = {"previous": True}
    meta = {key: "kept", pr.META_RECEIPT: previous, pr.META_STATUS: "ok"}
    if kind == "wide":
        meta.update({str(i): i for i in range(4096)})
    body = proxy(receipts_on, "off", meta)
    if compact:
        body["response_shape"] = "market-objects.v1"
    if mode == "disabled":
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                               headers=headers(body) if mode != "legacy" else {})
    assert response.status_code == 200
    out = response.json()
    delivered = out["meta"]
    assert delivered["diagnostic"] == "kept"
    assert out["rows" if compact else "row_objects"][0]["overall_score"] is not None
    if mode == "legacy":
        assert delivered[pr.META_RECEIPT] == previous and delivered[pr.META_STATUS] == "ok"
        return
    assert delivered.get(pr.META_RECEIPT) != previous
    if mode == "disabled" or pr.META_RECEIPT not in delivered:
        assert pr.META_RECEIPT not in delivered
        assert delivered.get(pr.META_STATUS) != pr.STATUS_OK
        if kind == "ordinary":
            assert mode == "disabled" and delivered[pr.META_STATUS] == pr.STATUS_DISABLED
    else:
        assert signed(out)["coverage"]["scorer_verifiable"]
