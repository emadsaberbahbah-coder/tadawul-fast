"""Regressions for ChatGPT's review of e39159f6 (HOLD, four P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude, alongside ChatGPT's own file for this review (tests/test_v6_receipt_review_e39159f6.py):
- receipt metadata is attached only to an exact dict envelope whose meta is absent, None or an exact dict, both
  bounded and keyed by built-in scalars; any other response is delivered unchanged (no status, no receipt);
- upstream receipt fields are removed before the output digest is taken and before the producer's own are
  attached, on the status-only paths too;
- no application hash or == runs, and no unbounded copy is made, while deciding or attaching.
All symbols are invented (ZQ...).
"""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import clean_env, pr

assert clean_env  # the fixture, imported for the tests below


def envelope(meta=None, absent=False):
    out = {"status": "success", "page": "ZQ_Page", "row_objects": [{"symbol": "ZQRB01.US", "overall_score": 70.0}]}
    if not absent:
        out["meta"] = meta
    return out


def test_status_replaces_upstream_receipt_fields():
    upstream = {"ordinary": "kept", pr.META_RECEIPT: {"previous": True}, pr.META_STATUS: "ok"}
    result = envelope(upstream)
    out = pr.with_status(result, pr.STATUS_DISABLED)
    assert out["meta"] == {"ordinary": "kept", pr.META_STATUS: pr.STATUS_DISABLED}
    assert result["meta"] is upstream and upstream[pr.META_RECEIPT] == {"previous": True}    # the input untouched
    assert out["row_objects"] is result["row_objects"]


@pytest.mark.parametrize("meta,absent", [(None, False), (None, True)])
def test_status_without_meta(meta, absent):
    out = pr.with_status(envelope(meta, absent), pr.STATUS_DISABLED)
    assert out["meta"] == {pr.META_STATUS: pr.STATUS_DISABLED}


def test_strip_matches_what_the_digest_covers():
    upstream = {"ordinary": "kept", pr.META_RECEIPT: {"previous": True}, 7: "seven"}
    stripped, meta = pr._meta_target(envelope(upstream))
    assert meta == {"ordinary": "kept", 7: "seven"}
    meta.update({pr.META_RECEIPT: {"new": True}, pr.META_STATUS: pr.STATUS_OK})
    assert pr.strip_receipt(stripped) == dict(stripped, meta={"ordinary": "kept", 7: "seven"})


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

    key = Key(text)
    return key


@pytest.mark.parametrize("text", ["zq_diagnostic", "producer_receipt_status", "producer_receipt"])
def test_application_meta_keys_leave_the_response_unchanged(text):
    calls = []
    meta = {trap_key(calls, text): "upstream", "ordinary": "kept"}
    calls.clear()
    result = envelope(meta)
    assert pr.with_status(result, pr.STATUS_DISABLED) is result
    assert pr._meta_target(result) is None
    assert calls == []


def test_application_envelope_keys_leave_the_response_unchanged():
    calls = []
    result = envelope({"ordinary": "kept"})
    result[trap_key(calls, "zq_extra")] = {}
    calls.clear()
    assert pr.with_status(result, pr.STATUS_DISABLED) is result
    assert calls == []


BOUND = getattr(pr, "MAX_META_ENTRIES", 4096)


@pytest.mark.parametrize("meta", [{"k%d" % i: i for i in range(BOUND + 1)}, "text", ["a"]])
def test_oversized_or_unsupported_meta_unchanged(meta):
    result = envelope(meta)
    assert pr.with_status(result, pr.STATUS_DISABLED) is result


def test_bounded_meta_attached():
    meta = {"k%d" % i: i for i in range(pr.MAX_META_ENTRIES)}
    out = pr.with_status(envelope(meta), pr.STATUS_DISABLED)
    assert out["meta"][pr.META_STATUS] == pr.STATUS_DISABLED and len(out["meta"]) == pr.MAX_META_ENTRIES + 1


def test_meta_subclass_dict_unchanged():
    class Meta(dict):
        def items(self):
            raise Trap("items")

        def __iter__(self):
            raise Trap("iter")

    result = envelope(Meta(ordinary="kept"))
    assert pr.with_status(result, pr.STATUS_DISABLED) is result


def test_strip_receipt_never_compares_application_keys():
    calls = []
    key = trap_key(calls, pr.META_STATUS)
    response = {"meta": {key: "x", pr.META_RECEIPT: {}, "ordinary": "kept"}}
    calls.clear()
    stripped = pr.strip_receipt(response)
    assert calls == [] or set(calls) <= {"hash"}
    assert pr.META_RECEIPT not in stripped["meta"] and stripped["meta"]["ordinary"] == "kept"
