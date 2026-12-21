"""PR 1320, 9d46cd77. v4 with no upstream reserved name."""
import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_b574e6be_regressions import Published, _meta_pairs, headers
from test_v6_receipt_review_e39159f6 import clean_env, pr, proxy, receipts_on, t

assert clean_env and receipts_on


@pytest.mark.parametrize("method", ["GET", "POST"])
@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("kind", ["plain", "text", "duplicate", "large", "fold", "restore"])
def test_no_reserved(receipts_on, method, compact, enabled, kind):
    class Text(str):
        pass

    class Unique(str):
        __hash__ = str.__hash__

        def __eq__(self, other):
            return self is other

    def folded_hash(self):
        return hash(self.lower())

    class Fold(str):
        __hash__ = folded_hash

        def __eq__(self, other):
            return self.lower() == other.lower()

    class Last:
        def model_dump(self, mode):
            if kind == "restore":
                Fold.__hash__ = str.__hash__
            return "done"

    field = pr.META_STATUS.upper()
    if kind == "duplicate":
        meta = {Published(Unique("dup")): 1, Published(Unique("dup")): 2}
    elif kind == "large":
        receipts_on.setattr(pr, "MAX_META_GROWTH_BYTES", 16384)
        meta = {Published(Text("k" * 20000)): 7}
    elif kind in ("fold", "restore"):
        meta = {Published(Fold(field)): "business", "last": Last()}
    else:
        meta = {"ordinary" if kind == "plain" else Published(Text("ordinary")): 7}

    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    params = {"include_matrix": "true"}
    if compact:
        params["response_shape"] = "market-objects.v1"
    if method == "GET":
        body = dict(body, symbols=body["symbols"][0])
        params.update(body)
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        for i in (0, 1, 2):
            Fold.__hash__ = folded_hash
            reply = client.request(method, "/v1/analysis/sheet-rows", params=params,
                                   headers=headers(body, i) if i else {},
                                   **({"json": body} if method == "POST" else {}))
            assert reply.status_code == 200
            out = reply.json()
            status = reply.headers.get_list(pr.RECEIPT_STATUS_HEADER)
            pairs = _meta_pairs(reply.content)
            if kind in ("fold", "restore"):
                assert (field, "business") in pairs and ("last", "done") in pairs
            if kind == "duplicate":
                assert [v for k, v in pairs if k == "dup"] == [1, 2]
            if kind == "large":
                assert out["meta"]["k" * 20000] == 7
            if not i or kind in ("duplicate", "large"):
                assert status == (["declined:meta"] if i else [])
                assert pr.META_RECEIPT not in out["meta"] and pr.META_STATUS not in out["meta"]
            elif enabled:
                assert status == ["issued"]
                receipt = out["meta"][pr.META_RECEIPT]
                assert pr.verify(receipt, t.KEYS, response=out).ok
                assert receipt["coverage"]["scorer_verifiable"]
            else:
                assert status == ["disabled"] and out["meta"][pr.META_STATUS] == "disabled"
                assert pr.META_RECEIPT not in out["meta"]
