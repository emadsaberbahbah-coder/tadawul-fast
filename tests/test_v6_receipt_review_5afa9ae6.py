"""PR 1320, 5afa9ae6. ZQ-26 metadata projection and verification."""
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_e39159f6 import call, clean_env, pr, proxy, receipts_on, signed, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("mode", ["legacy", "disabled", "enabled"])
@pytest.mark.parametrize("field", [pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("kind", ["ordinary", "hash", "comparison", "closed"])
def test_metadata_after_projection(receipts_on, compact, mode, field, kind):
    """Observe the completed business diagnostic, as in e39159f6's score control."""
    observed = []

    class Name(str):
        def __str__(self):
            return self

        def __hash__(self):
            if kind == "comparison":
                return str.__hash__(field)
            if observed and kind == "closed":
                raise RuntimeError("snapshot closed")
            for diagnostic in observed:
                diagnostic["observations"] += 1
            return str.__hash__(self)

        def __eq__(self, other):
            if kind == "comparison":
                for diagnostic in observed:
                    diagnostic["observations"] += 1
            return str.__eq__(self, other)

    envelope = t.route._payload_envelope

    def observe(**kwargs):
        result = envelope(**kwargs)
        observed.append(result["meta"]["diagnostic"])
        return result

    receipts_on.setattr(t.route, "_payload_envelope", observe)
    meta = {"diagnostic": {"observations": 0}}
    if kind in ("ordinary", "comparison"):
        meta[Name("ordinary")] = "kept"
        meta[field] = "previous"
    else:
        meta[Name(field)] = "previous"
    body = proxy(receipts_on, "off", meta)
    if mode == "disabled":
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        out = wire_request(client, body, compact, 0 if mode == "legacy" else 1)
    delivered = out["meta"]
    assert delivered["diagnostic"]["observations"] == 0
    if kind in ("ordinary", "comparison"):
        assert delivered["ordinary"] == "kept"
    assert (delivered.get(field) == "previous") == (mode == "legacy")


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("entries", [87000, 90000, 175000])
def test_ordinary_metadata_with_room(receipts_on, compact, entries):
    """The fresh response dictionary has space for both fields without resizing."""
    body = proxy(receipts_on, "off", {str(i): i for i in range(entries)})
    if compact:
        body["response_shape"] = "market-objects.v1"
    outputs = [call(body, i) for i in (1, 2)]
    for out in outputs:
        assert out["meta"][str(entries - 1)] == entries - 1
        assert out["meta"].get(pr.META_STATUS) == pr.STATUS_OK
    recs = [signed(out) for out in outputs]
    assert all(r["coverage"]["scorer_verifiable"] for r in recs)
    assert [r["rows"][0]["classification"] for r in recs] == ["scored_here", "cached_stamped"]
