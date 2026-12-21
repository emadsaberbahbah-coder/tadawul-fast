"""Regressions for ChatGPT's reviews of e39159f6 and d1622a2c (receipt metadata), under the frozen ZQ-26 scope.

Written by Claude, alongside ChatGPT's own files for these reviews:
- receipt metadata is attached in place to the response's own meta: no copy and no size threshold (M1), and
  upstream receipt fields are removed before the output digest is taken and before the producer's own are
  attached, on the status-only paths too;
- no application == or hash runs: keys are plain (exact scalars, or str/int/float subclasses without their own
  comparison), else the response is left as it is, or its meta replaced when it carries a reserved field name.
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
    assert out["meta"] == {pr.META_STATUS: pr.STATUS_META_UNSAFE}
    assert calls == []


def test_exact_reserved_field_beside_a_comparing_key_never_survives():
    calls = []
    meta = {pr.META_RECEIPT: {"previous": True}}
    meta[trap_key(calls, "zq_other")] = 1
    calls.clear()
    result = envelope(meta)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out["meta"] == {pr.META_STATUS: pr.STATUS_META_UNSAFE}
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


def test_meta_subclass_dict_without_reserved_names_unchanged():
    class Meta(dict):
        def items(self):
            raise Trap("items")

        def __iter__(self):
            raise Trap("iter")

    meta = Meta(ordinary="kept")
    result = envelope(meta)
    assert pr.with_status(result, pr.STATUS_DISABLED) is result and result["meta"] is meta


def test_meta_subclass_dict_with_reserved_name_replaced():
    class Meta(dict):
        def __iter__(self):
            raise Trap("iter")

    result = envelope(Meta({pr.META_RECEIPT: {"previous": True}}))
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out["meta"] == {pr.META_STATUS: pr.STATUS_META_UNSAFE} and type(out["meta"]) is dict


def test_large_meta_attached_without_copy():
    meta = {"k%d" % i: i for i in range(100000)}
    meta[pr.META_RECEIPT] = {"previous": True}
    result = envelope(meta)
    out = []
    peak = peak_for(lambda: out.append(pr.with_status(result, pr.STATUS_DISABLED)))
    assert out[0]["meta"] is meta and meta[pr.META_STATUS] == pr.STATUS_DISABLED and pr.META_RECEIPT not in meta
    assert peak < 64 * 1024, peak


def test_strip_receipt_never_compares_application_keys():
    calls = []
    key = trap_key(calls, pr.META_STATUS)
    response = {"meta": {key: "x", pr.META_RECEIPT: {}, "ordinary": "kept"}}
    calls.clear()
    stripped = pr.strip_receipt(response)
    assert "eq" not in calls
    assert pr.META_RECEIPT not in stripped["meta"] and stripped["meta"]["ordinary"] == "kept"
