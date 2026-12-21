"""Regressions for ChatGPT's review of caf50a65 (HOLD, seven P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude. ChatGPT's own regression file for this review could not be transferred unchanged through the
browser link (parts of it were withheld by a filter), so it is not in the repository; these tests cover the
findings independently, and ChatGPT runs its own file against this head.
- a settlement diagnostic is projected only from the start of scoring_errors, never from text after a separator
  that a provider could have written, and only when the response serializer can always carry it;
- receipt finalization dispatches on actual types: an application __class__ is never read;
- NumPy scalars are recognized by type identity, never by a declared module name;
- integer keys, integer subclasses, text-subclass keys and the size-decision memo stay within M1.
All symbols are invented (ZQ...).
"""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    CASE, PAGE, batch, call, clean_env, new_session, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for

assert receipts_on and clean_env  # the fixtures, imported for the tests below
M1 = 8 * 1024 * 1024


def test_projection_only_at_the_start_and_only_when_serializable():
    assert pr._parse_settlement('scoring_settlement:{"a":1}') == {"parsed": {"a": 1}}
    assert pr._parse_settlement('zq; scoring_settlement:{"a":1}') is None
    assert pr._parse_settlement('scoring_settlement:{"a":"\\ud800"}') == {"parse_error": True}
    assert pr._parse_settlement('scoring_settlement:{"a":' + "[" * 20 + "]" * 20 + "}") == {"parse_error": True}
    assert pr._response_safe({"a": [1, 2.5, None, True, "\U0001F4C8"]})


@pytest.mark.parametrize("warm", [False, True])
def test_provider_text_with_marker_keeps_receipts(receipts_on, warm):
    engine = prepare(receipts_on)
    text = 'zq; scoring_settlement:{"detail":"' + "\U0001F4C8" * 12000 + '"}'

    async def enriched(row, *args):
        return dict(row, last_error_class=text)

    engine._apply_yahoo_enrichment_pass = enriched
    body = {"page": PAGE, "symbols": ["ZQCF00.US", "ZQCF01.US"], "limit": 2}
    if warm:
        call(body, 1)
    out = call(body, 2 if warm else 1)
    assert len(out["row_objects"]) == 2
    for row in out["row_objects"]:
        assert row["scoring_errors"].startswith("provider_error:" + text)
    assert out["meta"][pr.META_STATUS] == pr.STATUS_OK
    assert signed(out)["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("field", ["top_factors", "scoring_errors", "warnings"])
def test_finish_never_reads_an_application_class(receipts_on, field):
    seen = []

    class Reading(int):
        @property
        def __class__(self):
            seen.append(field)
            return type(self)

    original = t.golden.page_rows

    def rows(page, keys):
        data = original(page, keys)
        data[0][field] = Reading(31)
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    seen.clear()
    pr.finish(legacy, new_session(t.golden_body(CASE, PAGE)))
    assert seen == []


def test_canonical_bytes_matches_json_dumps():
    import json

    for value in (1, 1.5, "a\u0641\U0001F4C8", None, [1, {"b": 2, "a": [None, "x"]}], {"z": 1, "a": {"c": 3.25}}):
        assert pr.canonical_bytes(value) == json.dumps(value, sort_keys=True, separators=(",", ":"),
                                                       ensure_ascii=True, allow_nan=False).encode("ascii")
    with pytest.raises(ValueError):
        pr.canonical_bytes(float("nan"))


def test_numpy_identity_not_module_name():
    np = pytest.importorskip("numpy")
    called = []

    class Declared(np.int64):
        def item(self):
            called.append(True)
            return 0

    Declared.__module__ = "numpy"
    issues = []
    assert pr.encode_value(Declared(31), issues) == {"$unrepresentable": pr._type_name(Declared)[:60]}
    assert issues and called == []
    assert pr.encode_value(np.int64(31), []) == {"$numpy": ["int64", 31]}


@pytest.mark.parametrize("mode", ["key", "subclass", "nested"])
def test_integer_inputs_stay_within_m1(receipts_on, mode):
    class Number(int):
        pass

    if mode == "nested":
        keys = {(1 << 1023) + i: 0 for i in range(3000)}
        note = None
        for _ in range(8):
            note = {"!": note, **keys}
    else:
        n = 1 << (9 * 1024 * 1024 * 8)
        note = {n: 0} if mode == "key" else Number(n)
    row = dict(t.SOURCE, symbol="ZQCF02.US", provider_note=note)
    s = new_session(t.golden_body(CASE, PAGE))
    peak = peak_for(lambda: s.collector.cache_event("cache_hit", row, "key-0", 1))
    assert peak <= M1, peak


class _Name(str):
    def __str__(self):
        return self


@pytest.mark.parametrize("mode", ["subkey", "longkey", "memo"])
def test_finish_keys_and_memo_stay_within_m1(receipts_on, mode):
    original = t.golden.page_rows
    text = "x" * 4900000
    if mode == "subkey":
        factors = {_Name("source"): text}
    elif mode == "longkey":
        factors = {_Name(text): 1}
    else:
        factors = [[] for _ in range(10000)]
        for i in range(0, len(factors), 1024):
            factors[i] = ["\u00fc" * 45000]

    def rows(page, keys):
        data = original(page, keys)
        data[0]["top_factors"] = factors
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    s = new_session(t.golden_body(CASE, PAGE))
    out = []
    peak = peak_for(lambda: out.append(pr.finish(legacy, s)))
    assert out[0]["row_objects"] == legacy["row_objects"]
    assert peak <= M1, peak


def test_large_integer_key_names_are_bounded():
    big = 1 << (1 << 20)
    name = pr._key_name(big)
    assert name.startswith("$key:int:bits") and len(name) < 80
    assert pr._key_name(5) == "$key:int:5"
