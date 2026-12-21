"""Regressions for ChatGPT's reviews of e39159f6, d1622a2c and ee0da683 (receipt metadata), under ZQ-26.

Written by Claude, alongside ChatGPT's own files for these reviews:
- receipt metadata is attached in place to the response's own meta (no copy), and every key carrying a reserved
  receipt field name, whatever its type, is removed first; unrelated metadata is always kept;
- the producer's fields are inserted only with built-in comparisons and within MAX_META_GROWTH_BYTES of dict
  growth (M1); otherwise the response carries neither status nor receipt;
- a key with its own comparison is never compared, and only a key that carries a reserved name is hashed.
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
    assert out is result and out["meta"] is upstream          # nothing copied
    assert out["meta"] == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    assert out["row_objects"] is rows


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
    assert out["meta"] is meta and meta == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    assert calls == ["hash"]            # located through its own hash; never compared


def test_exact_reserved_field_beside_a_comparing_key_never_survives():
    calls = []
    key = trap_key(calls, "zq_other")
    meta = {pr.META_RECEIPT: {"previous": True}, "ordinary": "kept"}
    meta[key] = 1
    calls.clear()
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    # the stale field is removed and unrelated metadata kept; the status cannot be inserted beside a key with its
    # own comparison and hash, so none is
    assert out["meta"] is meta and list(dict.__iter__(meta)) == ["ordinary", key]
    assert calls == []


def test_comparing_envelope_keys_leave_the_response_unchanged():
    calls = []
    result = envelope({"ordinary": "kept"})
    result[trap_key(calls, "zq_extra")] = {}
    calls.clear()
    assert pr.with_status(result, pr.STATUS_DISABLED) is result
    assert calls == []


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
    meta = Meta({"ordinary": "kept", pr.META_RECEIPT: {"previous": True}})
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out["meta"] is meta
    assert dict(dict.items(meta)) == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}


@pytest.mark.parametrize("entries,attached", [(87000, True), (90000, False)])
def test_large_meta_in_place_within_the_growth_allowance(entries, attached):
    meta = {"k%d" % i: i for i in range(entries)}
    meta[pr.META_RECEIPT] = {"previous": True}
    result = envelope(meta)
    out = []
    peak = peak_for(lambda: out.append(pr.with_status(result, pr.STATUS_DISABLED)))
    assert out[0]["meta"] is meta and pr.META_RECEIPT not in meta and len(meta) == entries + attached
    assert (meta.get(pr.META_STATUS) == pr.STATUS_DISABLED) is attached
    assert peak <= pr.MAX_META_GROWTH_BYTES + 64 * 1024, peak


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
