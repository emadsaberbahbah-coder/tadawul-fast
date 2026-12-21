"""PR 1320, 7e766228. ZQ-26 HTTP parity and streaming memory."""
import sys
from enum import Enum
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_b574e6be_regressions import Published, _counting_label
from test_v6_receipt_review_e39159f6 import call, clean_env, peak_for, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request
from test_v6_receipt_review_32e49dda import headers as opt_in

# v4 (edit authorized by ChatGPT's ZQ-26 ruling of 21 Dec 2026): metadata that cannot be withheld safely (an Enum
# member as a key, kept keys sharing their text) declines: legacy delivery, exactly one declined:meta status header
# and no producer field. Only the expectations of those cases changed; the writer's own memory test is measured
# through the route instead.
DECLINED = ("key", "stream_key", "value", "int", "float", "str")


def _reply(client, body, compact, index):
    if compact:
        body["response_shape"] = "market-objects.v1"
    response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                           headers=opt_in(body, index) if index else {})
    assert response.status_code == 200
    return response.headers.get_list(pr.RECEIPT_STATUS_HEADER), response.json()

assert clean_env and receipts_on


class Code(str, Enum):
    def __new__(cls, code):
        obj = str.__new__(cls, code.lower())
        obj._value_ = code
        return obj

    OPEN = "OPEN"


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("field", [pr.META_RECEIPT, pr.META_STATUS])
@pytest.mark.parametrize("kind", ["plain", "fold", "key", "stream_key", "value", "int", "float", "str"])
def test_delivered_meta(receipts_on, compact, enabled, field, kind):
    closed = False

    class Fold(str):
        def __hash__(self):
            return hash(self.lower())

        def __eq__(self, other):
            return isinstance(other, str) and self.lower() == other.lower()

    class Number({"int": int, "float": float}.get(kind, str)):
        @property
        def __class__(self):
            if closed:
                raise RuntimeError("value already projected")
            return type(self)

    class Last:
        def model_dump(self, mode):
            nonlocal closed
            closed = True
            return "ok"

    meta = {field: "prior"}
    if kind in ("plain", "fold"):
        text = "RESPONSE_SHAPE"
        meta[Published(Fold(text) if kind == "fold" else text)] = "business"
    if kind in ("key", "stream_key"):
        meta[Published(Code.OPEN)] = "kept"
    if kind not in ("plain", "fold", "key"):
        label = _counting_label([], [False])
        meta.update({Published(label("dup")): 1, Published(label("dup")): 2})
        meta["state"] = Code.OPEN if kind == "value" else Number(7)
    meta["last"] = Last()
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    keys = ("RESPONSE_SHAPE", "response_shape", "OPEN", "open", "state", "last")
    values = []
    with TestClient(app) as client:
        for i in (0, 1, 2):
            closed = False
            status, reply = _reply(client, body, compact, i)
            out = reply["meta"]
            if kind in DECLINED:
                other = pr.META_STATUS if field == pr.META_RECEIPT else pr.META_RECEIPT
                assert out.get(field) == "prior" and other not in out
                assert status == ([pr.STATUS_DECLINED_META] if i else [])
            else:
                assert (out.get(field) == "prior") == (i == 0)
            values.append(tuple(out.get(k) for k in keys))
    assert values[0] == values[1] == values[2]


@pytest.mark.parametrize("kind", ["small", "value", "key", "subkey", "nested", "escaped", "unicode"])
def test_single_text_peak(receipts_on, kind):
    label = _counting_label([], [False])
    meta = {Published(label("dup")): 1, Published(label("dup")): 2, pr.META_STATUS: "prior"}
    text = "x" * (1000 if kind == "small" else 3000000)
    if kind == "escaped":
        text = "\x01" * 600000
    if kind == "unicode":
        text = "\U0001f4c8" * 1048576
    if kind in ("key", "subkey"):
        meta[Published(label(text)) if kind == "subkey" else text] = 7
    elif kind == "nested":
        meta["business"] = {text: 7}
    else:
        meta["business"] = text
    body = proxy(receipts_on, "off", meta)
    call(body, 1)
    baseline = peak_for(lambda: t.engine_call(body, {}))
    opted = peak_for(lambda: call(body, 2))
    assert opted - baseline <= 8 * 1024 * 1024, (baseline, opted)
