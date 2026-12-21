"""PR 1320, b574e6be: the route's own regressions for withholding upstream receipt fields (ZQ-26).

The meta is withheld in one bounded pass with no lookup on an application key: exact-text keys lose at most two
entries in place (capacity still known); a text-subclass key leads to an ordered copy with exact keys when it fits
and no two kept keys share text; otherwise the reserved entries are withheld when the response is written."""
import json
import sys
import tracemalloc
from enum import Enum, IntEnum
from typing import Any, Dict
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import TypeAdapter

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_e39159f6_regressions import Published, _route_envelope
from test_v6_receipt_review_e39159f6 import clean_env, pr, proxy, receipts_on, t
from test_v6_receipt_review_ee0da683 import headers

assert clean_env and receipts_on

FIELDS = [pr.META_RECEIPT, pr.META_STATUS]


def _pairs(raw):
    return json.loads(raw, object_pairs_hook=lambda items: items)


def _meta_pairs(raw):
    return [v for k, v in _pairs(raw) if k == "meta"][0]


def _counting_label(calls, closed):
    class Label(str):
        def __hash__(self):
            if closed[0]:
                calls.append("hash")
            return object.__hash__(self)

        def __eq__(self, other):
            if closed[0]:
                calls.append("eq")
            return self is other

        def __ne__(self, other):
            if closed[0]:
                calls.append("ne")
            return self is not other

    return Label


# -- the writer ---------------------------------------------------------------------------------------------------

def _typed_body(value):
    """The body FastAPI writes for an endpoint typed Dict[str, Any]: the value validated, then pydantic's dump_json."""
    adapter = TypeAdapter(Dict[str, Any])
    return adapter.dump_json(adapter.validate_python(value))


def _endpoint_body(value):
    app = FastAPI()

    @app.get("/x")
    def endpoint() -> Dict[str, Any]:
        return value

    with TestClient(app) as client:
        return client.get("/x").content


@pytest.mark.parametrize("value", [
    {"a": 1, "b": [1, 2.5, None, True, False, "\u00e9\u6f22\u2028\x01"], "c": {"d": {"e": []}, "f": {}}},
    {"rows": [{"x": float(i) / 7, "y": str(i) * 3} for i in range(3000)]},
    {"k": "\"quoted\"\n\\", "n": -0.0, "big": 10 ** 30, "t": (1, 2), "f": 1e16, "g": 1e-7},
])
def test_writer_matches_framework_bytes(value):
    """Without a withheld meta in it, the writer's bytes are the typed endpoint's body exactly."""
    out = b"".join(pr.withheld_chunks(value, {}))
    assert out == _typed_body(value) == _endpoint_body(value)


def test_writer_writes_non_finite_as_the_typed_endpoint():
    value = {"x": float("nan"), "y": [float("inf")]}
    assert b"".join(pr.withheld_chunks(value, {})) == _typed_body(value) == b'{"x":null,"y":[null]}'


def test_writer_writes_non_text_keys_as_the_typed_endpoint():
    value = {"m": {1: "a", 2.5: "b", True: "c", None: "d"}}
    assert b"".join(pr.withheld_chunks(value, {})) == _typed_body(value)


def test_writer_writes_enums_and_subclasses_as_the_typed_endpoint():
    class Code(str, Enum):
        def __new__(cls, code):
            obj = str.__new__(cls, code.lower())
            obj._value_ = code
            return obj

        OPEN = "OPEN"

    class Level(IntEnum):
        HIGH = 3

    class Text(str):
        pass

    class Whole(int):
        pass

    class Real(float):
        pass

    value = {"m": {Code.OPEN: Code.OPEN, Text("t"): Text("v"), "l": Level.HIGH, "w": Whole(7), "r": Real(2.5),
                   "nested": [Code.OPEN, {Code.OPEN: Level.HIGH}]}}
    assert b"".join(pr.withheld_chunks(value, {})) == _typed_body(value) == _endpoint_body(value)


def test_writer_reads_types_without_class_properties():
    closed = [False]

    def guarded(base):
        class Number(base):
            @property
            def __class__(self):
                if closed[0]:
                    raise RuntimeError("value already projected")
                return type(self)

        return Number

    value = {"m": {"i": guarded(int)(7), "f": guarded(float)(1.5), "s": guarded(str)("x")}}
    expected = _typed_body(value)
    closed[0] = True
    assert b"".join(pr.withheld_chunks(value, {})) == expected


@pytest.mark.parametrize("kind", ["value", "key", "subkey", "escaped", "unicode"])
def test_writer_text_is_written_in_slices(kind):
    label = _counting_label([], [False])
    text = "\x01" * 600000 if kind == "escaped" else "\U0001f4c8" * 500000 if kind == "unicode" else "x" * 2000000
    meta = {label("dup"): 1, label("dup"): 2}
    if kind == "key":
        meta[text] = 1
    elif kind == "subkey":
        meta[label(text)] = 1
    else:
        meta["v"] = text
    tracemalloc.start()
    try:
        size = 0
        biggest = 0
        for chunk in pr.withheld_chunks({"meta": meta}, meta):
            size += len(chunk)
            biggest = max(biggest, len(chunk))
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert size > len(text) and biggest < 3 * pr._WRITER_CHUNK
    assert peak < 1024 * 1024, peak


def test_writer_chunks_are_bounded():
    value = {"rows": ["x" * 1000 for _ in range(2000)]}
    chunks = list(pr.withheld_chunks(value, {}))
    assert len(chunks) > 10
    assert max(len(c) for c in chunks) < 2 * pr._WRITER_CHUNK
    assert b"".join(chunks) == _typed_body(value)


@pytest.mark.parametrize("field", FIELDS)
def test_writer_withholds_only_the_noted_meta(field):
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("dup"): 1, Label("dup"): 2, Label(field): "prior", "z": 3}
    twin = {field: "kept elsewhere"}
    closed[0] = True
    raw = b"".join(pr.withheld_chunks({"meta": meta, "twin": twin, "after": [meta]}, meta))
    assert calls == []
    out = _pairs(raw)
    assert out[0] == ("meta", [("dup", 1), ("dup", 2), ("z", 3)])
    assert out[1] == ("twin", [(field, "kept elsewhere")])
    assert out[2] == ("after", [[("dup", 1), ("dup", 2), ("z", 3)]])


# -- withhold_reserved --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("reserved", [0, 1, 2])
def test_exact_text_removed_in_place_and_counted(reserved):
    meta = {str(i): i for i in range(50)}
    for name in FIELDS[:reserved]:
        meta[name] = "prior"
    meta["tail"] = 1
    out, removed, clean = pr.withhold_reserved(meta)
    assert out is meta and clean and removed == reserved
    assert list(out)[-1] == "tail" and not any(name in out for name in FIELDS)


def test_mixed_keys_copied_in_order_with_exact_keys():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, "b": 2, Label(pr.META_STATUS): 3, Label("c"): 4, pr.META_RECEIPT: 5}
    closed[0] = True
    out, removed, clean = pr.withhold_reserved(meta)
    assert calls == [] and clean and removed == 0 and out is not meta
    assert list(out.items()) == [("a", 1), ("b", 2), ("c", 4)]
    assert all(type(k) is str for k in out)


def test_mixed_keys_sharing_text_are_not_merged():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, Label("a"): 2, Label(pr.META_STATUS): 3}
    closed[0] = True
    out, removed, clean = pr.withhold_reserved(meta)
    assert calls == [] and out is meta and not clean and removed == 0 and len(meta) == 3


def test_mixed_keys_over_the_allowance_are_left_for_the_writer():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("k%06d" % i + "x" * 200): i for i in range(20000)}
    meta[Label(pr.META_RECEIPT)] = "prior"
    closed[0] = True
    tracemalloc.start()
    try:
        out, removed, clean = pr.withhold_reserved(meta)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert calls == [] and out is meta and not clean and removed == 0
    assert peak < 64 * 1024, peak


class _Spelled(str, Enum):
    """An Enum member whose own characters and stored value differ (the framework writes the value)."""

    def __new__(cls, text, value):
        obj = str.__new__(cls, text)
        obj._value_ = value
        return obj

    RESERVED_TEXT = (pr.META_STATUS, "ordinary")
    RESERVED_VALUE = ("ordinary text", pr.META_RECEIPT)


def test_enum_keys_are_classified_and_copied_by_their_written_value():
    meta = {_Spelled.RESERVED_TEXT: 1, _Spelled.RESERVED_VALUE: 2, "z": 3}
    out, removed, clean = pr.withhold_reserved(meta)
    assert clean and removed == 0 and list(out.items()) == [("ordinary", 1), ("z", 3)]
    assert all(type(k) is str for k in out)


def test_unreadable_enum_key_is_left_for_the_writer():
    class Odd(str, Enum):
        A = "a"

    member = Odd.A
    object.__setattr__(member, "__dict__", {})        # its stored value can no longer be read safely
    meta = {member: 1, pr.META_STATUS: "prior"}
    out, removed, clean = pr.withhold_reserved(meta)
    assert out is meta and not clean and removed == 0


def test_receipt_field_not_inserted_beside_a_look_alike_key():
    meta = {_Spelled.RESERVED_TEXT: "business"}
    assert not pr._can_insert(meta, (pr.META_STATUS,), 0)
    assert pr._can_insert({"other": 1}, (pr.META_STATUS,), 0)


def test_without_reserved_entries_nothing_changes():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, "b": 2}
    closed[0] = True
    assert pr.withhold_reserved(meta) == (meta, 0, True) and calls == []


# -- the route ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("field", FIELDS)
def test_route_notes_the_unremovable_meta_for_the_writer(field):
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)

    class Last:
        def model_dump(self, mode):
            closed[0] = True
            return 7

    meta = {Published(Label("dup")): 1, Published(Label("dup")): 2, Published(Label(field)): "prior",
            "last": Last()}
    token = pr.begin_projection()
    try:
        env = _route_envelope(meta)
        withheld = pr.withheld_meta()
        assert withheld is env["meta"]
        raw = b"".join(pr.withheld_chunks(env, withheld))
    finally:
        pr.end_projection(token)
    assert calls == []
    assert pr.withheld_meta() is None
    pairs = _meta_pairs(raw)
    assert [p for p in pairs if p[0] in ("dup", "last", field)] == [("dup", 1), ("dup", 2), ("last", 7)]


def test_withheld_is_scoped_to_the_owning_task():
    token = pr.begin_projection()
    try:
        meta = {"a": 1}
        pr.note_withheld(meta)
        assert pr.withheld_meta() is meta
        pr.note_withheld(["not a dict"])
        assert pr.withheld_meta() is meta
    finally:
        pr.end_projection(token)
    assert pr.withheld_meta() is None
    pr.note_withheld({"b": 2})
    assert pr.withheld_meta() is None


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("field", FIELDS)
def test_http_unremovable_meta_written_without_reserved_entries(receipts_on, compact, field):
    """Two kept keys share text: the legacy body is written as the framework writes it, duplicates included,
    with the upstream reserved entry left out; no key method runs again and no receipt field is attached."""
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)

    class Last:
        def model_dump(self, mode):
            closed[0] = True
            return 7

    meta = {Published(Label("dup")): 1, Published(Label("dup")): 2, Published(Label(field)): "prior",
            "last": Last()}
    body = proxy(receipts_on, "off", meta)
    if compact:
        body["response_shape"] = "market-objects.v1"
    app = FastAPI()
    app.include_router(t.route.router)
    rows = "rows" if compact else "row_objects"
    with TestClient(app) as client:
        outs = []
        for i in (0, 1, 2):
            closed[0] = False
            del calls[:]
            response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                                   headers=headers(body, i) if i else {})
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("application/json")
            if i:
                assert calls == []
            outs.append(response.content)
    legacy = _meta_pairs(outs[0])
    assert ("dup", 1) in legacy and ("dup", 2) in legacy and (field, "prior") in legacy
    for raw in outs[1:]:
        pairs = _meta_pairs(raw)
        assert [p for p in pairs if p[0] in ("dup", "last")] == [("dup", 1), ("dup", 2), ("last", 7)]
        assert not any(p[0] in FIELDS for p in pairs)
        data = json.loads(raw)
        assert len(data[rows]) == 1 and data[rows][0]["overall_score"] is not None


# -- review of 6b6a5ba8: the typed serializer's own semantics ----------------------------------------------------

def _rounding():
    from typing import Annotated

    from pydantic import PlainSerializer

    return TypeAdapter(Annotated[float, PlainSerializer(lambda v: round(v, 2), return_type=float)]).serializer


def test_writer_uses_value_hooks_like_the_typed_endpoint():
    class Price(float):
        __pydantic_serializer__ = _rounding()

    class Plain(float):
        pass

    own = Plain(1.23456)
    own.__pydantic_serializer__ = _rounding()          # an instance attribute is read by the serializer too
    value = {"m": {"p": Price(99.51905), "own": own, "plain": Plain(1.23456)}}
    out = b"".join(pr.withheld_chunks(value, {}))
    assert out == _typed_body(value)
    assert b'"p":99.52' in out and b'"own":1.23' in out and b'"plain":1.23456' in out


def test_writer_writes_text_keys_by_their_characters_like_the_typed_endpoint():
    class Hooked(str):
        __pydantic_serializer__ = _rounding()

    value = {"m": {Hooked("abc"): 1}}
    assert b"".join(pr.withheld_chunks(value, {})) == _typed_body(value) == b'{"m":{"abc":1}}'


@pytest.mark.parametrize("depth", [1, 70])
def test_writer_expands_enums_at_any_container_depth(depth):
    class Code(str, Enum):
        def __new__(cls, code):
            obj = str.__new__(cls, code.lower())
            obj._value_ = code
            return obj

        OPEN = "OPEN"
        LONG = "Y" * (pr.MAX_SCALAR_TEXT + 1)

    state = [Code.OPEN, Code.LONG]
    for _ in range(depth):
        state = [state]
    value = {"m": {"state": state}}
    assert b"".join(pr.withheld_chunks(value, {})) == _typed_body(value)


def test_writer_writes_bytes_in_slices_and_refuses_invalid_utf8_like_the_framework():
    good = {"m": {"b": "é漢".encode() * 5000}}
    assert b"".join(pr.withheld_chunks(good, {})) == _typed_body(good)
    bad = {"m": {"b": b"\xff\xfe"}}
    with pytest.raises(Exception):
        _typed_body(bad)
    with pytest.raises(Exception):
        b"".join(pr.withheld_chunks(bad, {}))


def test_copies_share_one_allowance_per_request():
    class Text(str):
        pass

    def meta():
        return {Text("k" * (3 * 1024 * 1024)): 1, pr.META_STATUS: "prior"}

    assert pr.withhold_reserved(meta())[2]           # outside a scope: one allowance per call
    assert pr.withhold_reserved(meta())[2]
    token = pr.begin_projection()
    try:
        first = pr.withhold_reserved(meta())
        second = pr.withhold_reserved(meta())
    finally:
        pr.end_projection(token)
    assert first[2] and not second[2]                 # the second copy would pass the request's allowance


def test_classifying_keys_creates_no_instance_dicts():
    class Text(str):
        pass

    keys = [Text("k%d" % i) for i in range(2000)]
    meta = dict.fromkeys(keys, 1)
    meta[pr.META_STATUS] = "prior"
    pr.withhold_reserved(meta)
    b"".join(pr.withheld_chunks({"m": meta}, meta))
    import gc

    assert not any(type(r) is dict for k in keys[:50] for r in gc.get_referents(k))
