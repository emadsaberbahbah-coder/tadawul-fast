"""PR 1320, ee3302d7. ZQ-26 typed key, hook and memory regressions."""
import asyncio
import sys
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
from test_v6_receipt_review_e39159f6 import call, clean_env, peak_for, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import request as wire_request

assert clean_env and receipts_on


def duplicates():
    label = _counting_label([], [False])
    return {Published(label("dup")): 1, Published(label("dup")): 2}


def member(data):
    class Label(str, Enum):
        def __new__(cls, caption):
            obj = str.__new__(cls, caption)
            obj._value_ = data
            return obj

        KEY = "caption"

    return Label.KEY


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("kind", ["plain", "float", "tuple", "unicode", "reserved", "changing", "once"])
def test_key(receipts_on, compact, stream, kind):
    reads = []

    class Name(str, Enum):
        KEY = "caption"

        @property
        def value(self):
            reads.append(1)
            if kind == "once" and len(reads) > 1:
                raise ValueError("already read")
            return "market" if len(reads) == 1 else "other"

    data = {"plain": "market", "float": 1e-7, "tuple": ("item", 3),
            "unicode": ("\u00e9", 3), "reserved": (pr.META_RECEIPT,)}
    key = member(data[kind]) if kind in data else Name.KEY
    meta = {Published(key): "business", pr.META_STATUS: "prior"}
    if stream:
        meta.update(duplicates())
    body = proxy(receipts_on, "off", meta)
    app = FastAPI()
    app.include_router(t.route.router)
    names = []
    with TestClient(app) as client:
        for i in (0, 1, 2):
            reads.clear()
            out = wire_request(client, body, compact, i)["meta"]
            names.append([k for k, v in out.items() if v == "business"])
    assert names[0]
    expected = [k for k in names[0] if k not in (pr.META_STATUS, pr.META_RECEIPT)]
    assert names[1:] == [expected, expected]


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("enabled", [False, True])
@pytest.mark.parametrize("kind", ["static", "dynamic", "alias", "loop"])
def test_published_name(receipts_on, compact, enabled, kind):
    def emit(value, info):
        if kind == "loop":
            asyncio.get_running_loop()
        if kind == "alias" and not info.by_alias:
            return str(value)
        return value.upper()

    serializer = TypeAdapter(Annotated[str, PlainSerializer(emit, return_type=str)]).serializer

    class Static(str):
        __pydantic_serializer__ = serializer

    class Dynamic(str):
        def __getattr__(self, name):
            if name == "__pydantic_serializer__":
                return serializer
            raise AttributeError(name)

    name = Dynamic("open") if kind == "dynamic" else Static("open")
    receipts_on.setitem(t.SOURCE, "name", name)
    body = proxy(receipts_on, "off", {**duplicates(), pr.META_STATUS: "prior"})
    if not enabled:
        receipts_on.setenv(pr.FLAG_ENV, "off")
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        replies = [wire_request(client, body, compact, i) for i in (0, 1, 2)]
    names = [r["rows" if compact else "row_objects"][0]["name"] for r in replies]
    assert names == ["OPEN"] * 3


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("unit", ["\x01", b"\x01"])
def test_key_peak(receipts_on, compact, unit):
    key = member(unit * 1500000)
    body = proxy(receipts_on, "off", {Published(key): "business"})
    if compact:
        body["response_shape"] = "market-objects.v1"
    call(body, 1)
    baseline = peak_for(lambda: t.engine_call(body, {}))
    opted = peak_for(lambda: call(body, 2))
    assert opted - baseline <= 8 * 1024**2, (baseline, opted)


@pytest.mark.parametrize("kind", ["text", "bytes", "key", "bytearray", "hook", "chain"])
def test_stream_peak(kind):
    text = "x" * 4000000

    class Hook(str):
        __pydantic_serializer__ = TypeAdapter(
            Annotated[str, PlainSerializer(lambda v: text, return_type=str)]
        ).serializer

    value = text
    if kind == "chain":
        for _ in range(9):
            value = member(value)
    elif kind == "hook":
        value = Hook("caption")
    elif kind == "bytearray":
        value = member(bytearray(text, "ascii"))
    elif kind == "bytes":
        value = member(text.encode())
    label = _counting_label([], [False])
    meta = {label("dup"): 1, label("dup"): 2, pr.META_STATUS: "prior"}
    if kind == "key":
        meta[member(text.encode())] = 7
    else:
        meta["state"] = value

    def consume():
        assert sum(map(len, pr.withheld_chunks({"meta": meta}, meta))) > len(text)

    assert peak_for(consume) <= 8 * 1024**2
