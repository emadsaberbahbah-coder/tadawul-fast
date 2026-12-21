"""PR 1320: the route's own regressions for withholding upstream receipt fields (ZQ-26, v4 ruling of 21 Dec 2026).

The meta is withheld in one bounded pass with no lookup on an application key: exact-text keys lose at most two
entries in place (capacity still known); text-subclass keys (not Enum members) lead to an ordered copy with exact
keys when it fits the request's allowance and no two kept keys share text. Anything else declines, finally: the
response is the legacy one, with no producer field, and its status header says declined:meta. Every authenticated
opted-in response carries exactly one X-TFB-Producer-Receipt-Status header (positive issuance)."""
import gc
import json
import sys
import tracemalloc
from enum import Enum
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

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


class _Counted(str, Enum):
    """An Enum member whose public value counts its reads (the framework reads it once, on delivery)."""

    KEY = "caption"

    @property
    def value(self):
        _READS.append(1)
        return "market"


_READS = []


def _post(client, body, compact, index):
    if compact:
        body["response_shape"] = "market-objects.v1"
    response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body,
                           headers=headers(body, index) if index else {})
    assert response.status_code == 200
    return response


# -- withhold_reserved --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("reserved", [0, 1, 2])
def test_exact_text_removed_in_place_and_counted(reserved):
    meta = {str(i): i for i in range(50)}
    for name in FIELDS[:reserved]:
        meta[name] = "prior"
    meta["tail"] = 1
    out, removed, ok = pr.withhold_reserved(meta)
    assert out is meta and ok and removed == reserved
    assert list(out)[-1] == "tail" and not any(name in out for name in FIELDS)


def test_text_subclass_keys_copied_in_order_with_exact_keys():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, "b": 2, Label(pr.META_STATUS): 3, Label("c"): 4, pr.META_RECEIPT: 5}
    closed[0] = True
    out, removed, ok = pr.withhold_reserved(meta)
    assert calls == [] and ok and removed == 0 and out is not meta
    assert list(out.items()) == [("a", 1), ("b", 2), ("c", 4)]
    assert all(type(k) is str for k in out)


def test_kept_keys_sharing_text_decline():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, Label("a"): 2, Label(pr.META_STATUS): 3}
    closed[0] = True
    out, removed, ok = pr.withhold_reserved(meta)
    assert calls == [] and out is meta and not ok and removed == 0 and len(meta) == 3


def test_copy_past_the_allowance_declines_without_allocating():
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("k%06d" % i + "x" * 200): i for i in range(20000)}
    meta[Label(pr.META_RECEIPT)] = "prior"
    closed[0] = True
    tracemalloc.start()
    try:
        out, removed, ok = pr.withhold_reserved(meta)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert calls == [] and out is meta and not ok and removed == 0
    assert peak < 64 * 1024, peak


def test_enum_key_declines_without_reading_its_value():
    del _READS[:]
    meta = {_Counted.KEY: 1, "b": 2}
    out, removed, ok = pr.withhold_reserved(meta)
    assert out is meta and not ok and removed == 0 and _READS == []


def test_without_reserved_entries_text_subclass_keys_are_still_copied():
    # adjusted as ChatGPT approved at 9d46cd77: every mixed-key meta is normalized (or declines)
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)
    meta = {Label("a"): 1, "b": 2}
    closed[0] = True
    out, removed, ok = pr.withhold_reserved(meta)
    assert ok and removed == 0 and calls == []
    assert list(out.items()) == [("a", 1), ("b", 2)]
    assert all(type(k) is str for k in out)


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
    assert not any(type(r) is dict for k in keys[:50] for r in gc.get_referents(k))


def test_prepare_meta_refuses_a_meta_with_an_enum_key():
    del _READS[:]
    assert pr._prepare_meta({"meta": {_Counted.KEY: 1}}) == ("unchanged", None)
    assert _READS == []


# -- the decline is final ----------------------------------------------------------------------------------------

def test_decline_is_final_and_scoped():
    token = pr.begin_projection()
    try:
        assert not pr.declined() and pr.receipt_outcome() is None
        pr.note_declined()
        assert pr.declined() and pr.receipt_outcome() == pr.STATUS_DECLINED_META
        result = {"meta": {"room": 1}}
        assert pr.with_status(result, "failed:example") is result
        assert result == {"meta": {"room": 1}}             # nothing attached after the decline
        pr._note_outcome(pr.STATUS_ISSUED)
        assert pr.receipt_outcome() == pr.STATUS_DECLINED_META
    finally:
        pr.end_projection(token)
    assert not pr.declined() and pr.receipt_outcome() is None


@pytest.mark.parametrize("text,expected", [
    ("issued", "issued"), ("declined:meta", "declined:meta"), ("failed:Value Error\r\nX: y", "failed:ValueErrorX:y"),
    ("", "failed:unknown"), (None, "failed:unknown"), ("\u00e9" * 5, "failed:unknown"), ("x" * 500, "x" * 120),
])
def test_header_value_is_one_safe_token(text, expected):
    assert pr.header_value(text) == expected


@pytest.mark.parametrize("field", FIELDS)
def test_route_declines_an_enum_key_without_reading_it(field):
    del _READS[:]
    token = pr.begin_projection()
    try:
        env = _route_envelope({Published(_Counted.KEY): "business", field: "prior"})
        assert pr.declined() and pr.receipt_outcome() == pr.STATUS_DECLINED_META
    finally:
        pr.end_projection(token)
    assert _READS == []
    assert env["meta"][field] == "prior"                  # legacy delivery: nothing withheld or added


# -- over HTTP: positive issuance -------------------------------------------------------------------------------

@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("field", FIELDS)
def test_http_declined_response_is_the_legacy_one(receipts_on, compact, field):
    """Kept keys share text: the opted-in replies are the legacy reply (duplicates and the upstream field included),
    each with exactly one declined:meta header, and no key method runs again."""
    calls, closed = [], [False]
    Label = _counting_label(calls, closed)

    class Last:
        def model_dump(self, mode):
            closed[0] = True
            return 7

    meta = {Published(Label("dup")): 1, Published(Label("dup")): 2, Published(Label(field)): "prior",
            "last": Last()}
    body = proxy(receipts_on, "off", meta)
    app = FastAPI()
    app.include_router(t.route.router)
    rows = "rows" if compact else "row_objects"
    with TestClient(app) as client:
        replies = []
        for i in (0, 1, 2):
            closed[0] = False
            del calls[:]
            response = _post(client, body, compact, i)
            if i:
                assert calls == []
            replies.append(response)
    assert replies[0].headers.get_list(pr.RECEIPT_STATUS_HEADER) == []
    legacy = [p for p in _meta_pairs(replies[0].content) if p[0] in ("dup", "last", field)]
    assert legacy == [("dup", 1), ("dup", 2), (field, "prior"), ("last", 7)]
    for response in replies[1:]:
        assert response.headers.get_list(pr.RECEIPT_STATUS_HEADER) == [pr.STATUS_DECLINED_META]
        pairs = _meta_pairs(response.content)
        assert [p for p in pairs if p[0] in ("dup", "last", field)] == legacy
        other = pr.META_STATUS if field == pr.META_RECEIPT else pr.META_RECEIPT
        assert not any(p[0] == other for p in pairs)
        data = response.json()
        assert len(data[rows]) == 1 and data[rows][0]["overall_score"] is not None


@pytest.mark.parametrize("compact", [False, True])
def test_http_issued_and_refusal_headers(receipts_on, compact):
    """An ordinary opted-in reply says issued and carries the receipt; with the flag off, the reason attached
    instead; the legacy reply carries no header."""
    body = proxy(receipts_on, "off", {"ordinary": "kept"})
    app = FastAPI()
    app.include_router(t.route.router)
    with TestClient(app) as client:
        legacy = _post(client, body, compact, 0)
        issued = _post(client, body, compact, 1)
        receipts_on.setenv(pr.FLAG_ENV, "off")
        refused = _post(client, body, compact, 2)
    assert legacy.headers.get_list(pr.RECEIPT_STATUS_HEADER) == []
    assert issued.headers.get_list(pr.RECEIPT_STATUS_HEADER) == [pr.STATUS_ISSUED]
    assert issued.json()["meta"].get(pr.META_STATUS) == pr.STATUS_OK and pr.META_RECEIPT in issued.json()["meta"]
    status = refused.headers.get_list(pr.RECEIPT_STATUS_HEADER)
    assert len(status) == 1 and status[0] not in (pr.STATUS_ISSUED, pr.STATUS_DECLINED_META)
    assert status[0] == refused.json()["meta"].get(pr.META_STATUS)
    assert pr.META_RECEIPT not in refused.json()["meta"]
