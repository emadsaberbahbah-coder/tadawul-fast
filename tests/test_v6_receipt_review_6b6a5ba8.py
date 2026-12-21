"""PR 1320, 6b6a5ba8. ZQ-26 typed delivery and projection memory."""
import sys
from datetime import date
from enum import Enum
from pathlib import Path
from typing import Annotated

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import PlainSerializer, TypeAdapter

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_b574e6be_regressions import Published, _counting_label
from test_v6_receipt_review_7e766228 import Code
from test_v6_receipt_review_e39159f6 import call, clean_env, peak_for, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request
from test_v6_receipt_review_32e49dda import headers as opt_in

assert clean_env and receipts_on

# v4 (edit authorized by ChatGPT's ZQ-26 ruling of 21 Dec 2026): every case here holds an Enum member as a key or
# kept keys sharing their text, so the opted-in request declines: legacy delivery, exactly one declined:meta status
# header and no producer field. Key expectations are legacy parity; the quote, state, price, depth and memory
# controls are unchanged; the writer's memory test is measured through the route instead.


def _reply(client, body, compact, index):
    if compact:
        body["response_shape"] = "market-objects.v1"
    response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                           headers=opt_in(body, index) if index else {})
    assert response.status_code == 200
    return response.headers.get_list(pr.RECEIPT_STATUS_HEADER), response.json()


class Label(str, Enum):
    def __new__(cls, caption, value):
        obj = str.__new__(cls, caption)
        obj._value_ = value
        return obj

    DAY = pr.META_RECEIPT, date(2026, 12, 21)
    NESTED = "caption", Code.OPEN
    BINARY = "other", b"market"


class Public(str, Enum):
    NAME = pr.META_RECEIPT
    PRIOR = "diagnostic"

    @property
    def value(self):
        return "market" if self is Public.NAME else pr.META_RECEIPT


class Price(float):
    __pydantic_serializer__ = TypeAdapter(
        Annotated[float, PlainSerializer(lambda v: round(v, 2), return_type=float)]
    ).serializer


class Long(str, Enum):
    OPEN = "x" * (pr.MAX_SCALAR_TEXT + 1)


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("kind", [
    "simple", "day", "nested", "binary", "name", "prior",
    "normal", "public", "price", "quote", "deep", "long",
])
def test_wire(receipts_on, compact, enabled, kind):
    keys = {"simple": Code.OPEN, "day": Label.DAY, "nested": Label.NESTED,
            "binary": Label.BINARY, "name": Public.NAME, "prior": Public.PRIOR}
    if kind in keys:
        meta = {Published(keys[kind]): "business"}
    else:
        label = _counting_label([], [False])
        state = {"public": Public.NAME, "price": Price(2.71905), "long": Long.OPEN}.get(kind, Code.OPEN)
        if kind in ("deep", "long"):
            for _ in range(70):
                state = [state]
        meta = {Published(label("dup")): 1, Published(label("dup")): 2,
                pr.META_STATUS: "prior", "state": state}
    if kind == "quote":
        receipts_on.setitem(t.SOURCE, "open_price", Price(99.51905))
    body = proxy(receipts_on, "off", meta)
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        pairs = [_reply(client, body, compact, i) for i in (0, 1, 2)]
    assert [p[0] for p in pairs] == [[], [pr.STATUS_DECLINED_META], [pr.STATUS_DECLINED_META]]
    replies = [p[1] for p in pairs]
    for name in (pr.META_RECEIPT, pr.META_STATUS):      # no producer field: exactly what the legacy reply carries
        assert [r["meta"].get(name) for r in replies[1:]] == [replies[0]["meta"].get(name)] * 2
    if kind == "quote":
        prices = [r["rows" if compact else "row_objects"][0]["open_price"] for r in replies]
        assert prices[0] == 99.52
        assert prices[1:] == [prices[0], prices[0]]
    outputs = [r["meta"] for r in replies]
    if kind in keys:
        names = [[k for k, v in m.items() if v == "business"] for m in outputs]
        assert names[0]
        assert names[1:] == [names[0], names[0]]
    else:
        assert outputs[0]["state"] == outputs[1]["state"] == outputs[2]["state"]


@pytest.mark.parametrize("compact", [False, True])
def test_combined_peak(receipts_on, compact):
    class Text(str):
        pass

    key = Text("x" * (4 * 1024**2 - 8192))
    body = proxy(receipts_on, "off", {Published(key): "data", pr.META_STATUS: "old"})
    if compact:
        body["response_shape"] = "market-objects.v1"
    call(body, 1)
    baseline = peak_for(lambda: t.engine_call(body, {}))
    opted = peak_for(lambda: call(body, 2))
    assert opted - baseline <= 8 * 1024**2, (baseline, opted)


@pytest.mark.parametrize("binary", [False, True])
def test_writer_peak(receipts_on, binary):
    class Blob(str, Enum):
        def __new__(cls, data):
            obj = str.__new__(cls, "caption")
            obj._value_ = data
            return obj

        DATA = (b"x" if binary else "x") * 4000000

    label = _counting_label([], [False])
    meta = {label("dup"): 1, label("dup"): 2, pr.META_STATUS: "prior", "state": Blob.DATA}
    assert not pr.withhold_reserved(meta)[2]
    body = proxy(receipts_on, "off", {Published(label("dup")): 1, Published(label("dup")): 2,
                                      pr.META_STATUS: "prior", "state": Blob.DATA})
    call(body, 1)
    baseline = peak_for(lambda: t.engine_call(body, {}))
    opted = peak_for(lambda: call(body, 2))
    assert opted - baseline <= 8 * 1024**2, (baseline, opted)


@pytest.mark.parametrize("digits", [8, 3000])
def test_generated_names_peak(digits):
    base = 10**digits

    class Key(str, Enum):
        def __new__(cls, index):
            obj = str.__new__(cls, str(index))
            obj._value_ = base + index
            return obj

        locals().update({"ITEM" + str(i): i for i in range(3000)})

    meta = dict.fromkeys(Key, 1)
    assert len(meta) == 3000
    meta[pr.META_STATUS] = "prior"
    assert peak_for(lambda: pr.withhold_reserved(meta)) <= 8 * 1024**2
