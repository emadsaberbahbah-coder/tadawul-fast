"""Regressions for ChatGPT's reviews of e39159f6, d1622a2c and ee0da683 (receipt metadata), under ZQ-26.

Written by Claude, alongside ChatGPT's own files for these reviews:
- an opted-in route projection leaves every key carrying a reserved receipt field name out of the envelope's
  meta (the key is never hashed or compared) and notes the meta it built; unrelated metadata is always kept;
- receipt metadata is attached in place; a projected meta with room takes it without growing, any other is held
  to the worst-case growth allowance (M1), and a key with its own comparison or hash is never compared or hashed;
- outside the projection, a meta still carrying a reserved name is rebuilt without it only with built-in
  operations, else left exactly as it is, with neither status nor receipt.
All symbols are invented (ZQ...).
"""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import clean_env, peak_for, pr

assert clean_env  # the fixture, imported for the tests below


def envelope(meta=None, absent=False):
    out = {"status": "success", "page": "ZQ_Page", "row_objects": [{"symbol": "ZQRB01.US", "overall_score": 70.0}]}
    if not absent:
        out["meta"] = meta
    return out


def test_status_replaces_upstream_receipt_fields_in_place():
    upstream = {"ordinary": "kept", pr.META_RECEIPT: {"previous": True}, pr.META_STATUS: "ok"}
    result = envelope(upstream)
    rows = result["row_objects"]
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out is result and out["meta"] == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    assert out["row_objects"] is rows
    assert upstream[pr.META_RECEIPT] == {"previous": True}      # rebuilt without it, the upstream dict untouched


@pytest.mark.parametrize("absent", [False, True])
def test_status_without_meta(absent):
    out = pr.with_status(envelope(None, absent), pr.STATUS_DISABLED)
    assert out["meta"] == {pr.META_STATUS: pr.STATUS_DISABLED}


def test_strip_matches_what_the_digest_covers():
    upstream = {"ordinary": "kept", pr.META_RECEIPT: {"previous": True}, "seven": 7}
    result = envelope(upstream)
    state, meta = pr._prepare_meta(result)
    assert state == "ready" and meta == {"ordinary": "kept", "seven": 7}
    before = pr.digest(result)
    meta.update({pr.META_RECEIPT: {"new": True}, pr.META_STATUS: pr.STATUS_OK})
    assert pr.digest(pr.strip_receipt(result)) == before


class Trap(Exception):
    pass


def trap_key(calls, text):
    class Key(str):
        def __hash__(self):
            calls.append("hash")
            return str.__hash__(self)

        def __eq__(self, other):
            calls.append("eq")
            raise Trap("eq")

    return Key(text)


def test_plain_text_subclass_keys_are_edited_in_place():
    class Name(str):
        pass

    meta = {Name("zq_diagnostic"): 1, pr.META_RECEIPT: {"previous": True}}
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert pr.META_RECEIPT not in out["meta"] and out["meta"][pr.META_STATUS] == pr.STATUS_DISABLED


@pytest.mark.parametrize("text", ["zq_diagnostic", "zq_other"])
def test_comparing_keys_leave_the_response_unchanged(text):
    calls = []
    meta = {trap_key(calls, text): "upstream", "ordinary": "kept"}
    calls.clear()
    result = envelope(meta)
    assert pr.with_status(result, pr.STATUS_DISABLED) is result
    assert result["meta"] is meta and len(meta) == 2
    assert calls == []


@pytest.mark.parametrize("text", [pr.META_STATUS, pr.META_RECEIPT])
def test_reserved_name_under_a_comparing_key_never_survives(text):
    calls = []
    meta = {trap_key(calls, text): "stale", "ordinary": "kept"}
    calls.clear()
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out["meta"] == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    assert calls == []                  # the reserved key is left out, never hashed or compared


def test_exact_reserved_field_beside_a_comparing_key_never_survives():
    calls = []
    key = trap_key(calls, "zq_other")
    meta = {pr.META_RECEIPT: {"previous": True}, "ordinary": "kept"}
    meta[key] = 1
    calls.clear()
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    # outside the route's projection, a meta that cannot be rebuilt with built-in operations is left exactly as
    # it is: no status, and the key with its own methods is never hashed or compared
    assert out is result and result["meta"] is meta and len(meta) == 3
    assert calls == []


def _route_envelope(meta):
    import time

    from routes import analysis_sheet_rows as route

    return route._payload_envelope(page="ZQ_Page", route_family="instrument", headers=["Symbol"], keys=["symbol"],
                                   row_objects=[], include_matrix=False, request_id="zq-req", started_at=time.time(),
                                   mode="", status_out="success", error_out=None, meta=meta)


class Published:
    """A key object whose published name (its str()) is chosen freely."""

    def __init__(self, text):
        self.text = text

    def __str__(self):
        return self.text


def test_projection_classifies_published_names():
    class Label(str):
        def __str__(self):
            return "zq_visible"

    # published reserved from an ordinary object, ordinary from reserved raw text, and an exact reserved name
    meta = {"ordinary": "kept", Published(pr.META_RECEIPT): "stale", Label(pr.META_RECEIPT): "shown",
            pr.META_STATUS: "ok", "last": 1}
    legacy = _route_envelope(dict(meta))["meta"]
    assert legacy[pr.META_RECEIPT] == "stale" and legacy[pr.META_STATUS] == "ok" and legacy["zq_visible"] == "shown"
    token = pr.begin_projection()
    try:
        assert pr.projecting()
        out = _route_envelope(dict(meta))["meta"]
        assert pr._fresh(out) == 2       # built for this response, two entries since removed (their slots stay used)
        clean = _route_envelope({"ordinary": "kept"})["meta"]
        assert pr._fresh(clean) == 0
    finally:
        pr.end_projection(token)
    assert pr.META_RECEIPT not in out and pr.META_STATUS not in out
    assert out["ordinary"] == "kept" and out["zq_visible"] == "shown" and out["last"] == 1
    assert not pr.projecting()


def test_projection_owned_by_its_task_and_closed():
    import asyncio

    token = pr.begin_projection()
    state = token[1]
    seen = []
    try:
        pr.note_fresh_meta({"a": 1})

        async def child():
            seen.append(pr.projecting())

        asyncio.run(child())
    finally:
        pr.end_projection(token)
    assert seen == [False]                       # another task never filters, even inside the scope
    assert state.open is False and state.meta is None and state.owner is None


@pytest.mark.parametrize("meta", ["text", ["a"]])
def test_unsupported_meta_unchanged(meta):
    result = envelope(meta)
    assert pr.with_status(result, pr.STATUS_DISABLED) is result and result["meta"] == meta


class Meta(dict):
    def items(self):
        raise Trap("items")

    def __iter__(self):
        raise Trap("iter")

    def __setitem__(self, key, value):
        raise Trap("setitem")

    def pop(self, *args):
        raise Trap("pop")


def test_meta_subclass_dict_edited_through_dict_itself():
    meta = Meta({"ordinary": "kept"})
    out = pr.with_status(envelope(meta), pr.STATUS_DISABLED)
    assert out["meta"] is meta
    assert dict(dict.items(meta)) == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    stale = Meta({"ordinary": "kept", pr.META_RECEIPT: {"previous": True}})
    out = pr.with_status(envelope(stale), pr.STATUS_DISABLED)
    assert type(out["meta"]) is dict and out["meta"] == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}


@pytest.mark.parametrize("entries,fresh,attached", [(87000, False, True), (90000, False, False),
                                                     (90000, True, True), (175000, True, True),
                                                     (87381, False, False), (87381, True, True),
                                                     (174761, True, True), (174762, True, False)])
def test_large_meta_in_place_within_the_growth_allowance(entries, fresh, attached):
    meta = {"k%d" % i: i for i in range(entries)}
    result = envelope(meta)
    out = []
    token = pr.begin_projection() if fresh else None
    try:
        if fresh:
            pr.note_fresh_meta(meta)
        peak = peak_for(lambda: out.append(pr.with_status(result, pr.STATUS_DISABLED)))
    finally:
        if token is not None:
            pr.end_projection(token)
    assert out[0]["meta"] is meta and len(meta) == entries + attached
    assert (meta.get(pr.META_STATUS) == pr.STATUS_DISABLED) is attached
    assert peak <= pr.MAX_META_GROWTH_BYTES + 64 * 1024, peak


@pytest.mark.parametrize("entries,removed", [(0, 0), (3, 0), (5, 0), (6, 0), (100, 0), (100, 2), (87381, 0),
                                             (87382, 0), (87382, 2), (174762, 0)])
def test_free_slots_reads_the_table(entries, removed):
    d = {"k%d" % i: i for i in range(entries)}
    for i in range(removed):
        del d["k%d" % i]
    free = pr._free_slots(d, removed)
    if free is None:
        return
    size = d.__sizeof__()
    for i in range(free):
        d["extra%d" % i] = i
    assert d.__sizeof__() == size                    # the room read was there
    d["one_more"] = 1
    assert d.__sizeof__() > size                     # and no more


def test_growth_bound_matches_cpython():
    import tracemalloc

    for used in (5, 87381, 174762):
        d = {"k%d" % i: i for i in range(used)}
        tracemalloc.start()
        try:
            d[pr.META_STATUS] = 1
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert peak <= pr._growth_bytes(used, True), (used, peak)
    assert pr._growth_bytes(87381, True) <= pr.MAX_META_GROWTH_BYTES < pr._growth_bytes(87382, True)


def test_dispatch_read_within_selection_limits():
    names = pr.FALLBACK_DISPATCHES
    items, depth = pr._dispatch_limits()
    for fallback, expected in (("external_proxy", False), ("schema_only", True)):
        value = fallback
        for _ in range(40):
            value = {"group": value}
        assert pr._names_fallback(value, names, False, False, max_items=items, max_depth=depth) is expected
    row = {"symbol": "ZQRB02.US", "data_provider": "eodhd", "overall_score": 71.0}
    assert pr._classify(row, pr._UNREADABLE_NAME, [], None, None)[0] == "fallback_row"


def test_strip_receipt_never_compares_application_keys():
    calls = []
    key = trap_key(calls, pr.META_STATUS)
    response = {"meta": {key: "x", pr.META_RECEIPT: {}, "ordinary": "kept"}}
    calls.clear()
    stripped = pr.strip_receipt(response)
    assert "eq" not in calls
    assert pr.META_RECEIPT not in stripped["meta"] and stripped["meta"]["ordinary"] == "kept"
