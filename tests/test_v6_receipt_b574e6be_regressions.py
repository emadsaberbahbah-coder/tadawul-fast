"""PR 1320, b574e6be: the route's own regressions for withholding upstream receipt fields (ZQ-26).

The meta is withheld in one bounded pass with no lookup on an application key: exact-text keys lose at most two
entries in place (capacity still known); a text-subclass key leads to an ordered copy with exact keys when it fits
and no two kept keys share text; otherwise the reserved entries are withheld when the response is written."""
import json
import sys
import tracemalloc
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.responses import JSONResponse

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

@pytest.mark.parametrize("value", [
    {"a": 1, "b": [1, 2.5, None, True, False, "é漢\u2028"], "c": {"d": {"e": []}, "f": {}}},
    {"rows": [{"x": float(i) / 7, "y": str(i) * 3} for i in range(3000)]},
    {"k": "\"quoted\"\n\\", "n": -0.0, "big": 10 ** 30, "t": (1, 2)},
])
def test_writer_matches_framework_bytes(value):
    """Without a withheld meta in it, the writer's bytes are the framework's JSON body exactly."""
    other = {}
    assert b"".join(pr.withheld_chunks(value, other)) == JSONResponse(value).body


def test_writer_refuses_non_finite_like_the_framework():
    with pytest.raises(ValueError):
        JSONResponse({"x": float("nan")}).body
    with pytest.raises(ValueError):
        b"".join(pr.withheld_chunks({"x": float("nan")}, {}))


def test_writer_writes_non_text_keys_like_json():
    value = {1: "a", 2.5: "b", True: "c", None: "d"}
    assert b"".join(pr.withheld_chunks({"m": value}, {})) == json.dumps(
        {"m": value}, ensure_ascii=False, separators=(",", ":")).encode()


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


def test_writer_chunks_are_bounded():
    value = {"rows": ["x" * 1000 for _ in range(2000)]}
    chunks = list(pr.withheld_chunks(value, {}))
    assert len(chunks) > 10
    assert max(len(c) for c in chunks) < 2 * pr._WRITER_CHUNK
    assert b"".join(chunks) == JSONResponse(value).body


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
