"""Regressions for ChatGPT's review of 1e8aa660 (HOLD, six P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude, beside ChatGPT's own file for this review (tests/test_v6_receipt_review_1e8aa660.py, added
unchanged). Unit-level checks of the guard and receipt rules this revision sets:
- mapping order is part of the guarded state, at the top level and nested;
- the settlement flag is read with the engine's truth semantics for supported exact types, and any other flag
  value leaves the row without a guard;
- the guard reads only exact tagged types: scalar subclasses are refused, NumPy and built-in scalars differ;
- a Decimal too large in memory is never converted to text (M1);
- a settlement diagnostic is decoded only from a bounded slice.
All symbols are invented (ZQ...).
"""
import sys
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import pr, t
from test_v6_receipt_review_abbcf323 import peak_for

import core.data_engine_v2  # noqa: E402,F401  (the guard needs the engine's settlement source fields)


def _row(**extra):
    return dict(t.SOURCE, symbol="ZQOR01.US", **extra)


def test_mapping_order_is_guarded():
    a = _row(Market_Cap=1e9, Market_CAP=4.3e10)
    b = _row(Market_CAP=4.3e10, Market_Cap=1e9)
    assert a == b and pr._source_digest(a) not in (None, pr._source_digest(b))
    nested_a = _row(providers={"provider_a": {"market_cap": 1.0}, "provider_b": {"market_cap": 2.0}})
    nested_b = _row(providers={"provider_b": {"market_cap": 2.0}, "provider_a": {"market_cap": 1.0}})
    assert nested_a == nested_b and pr._source_digest(nested_a) != pr._source_digest(nested_b)
    assert pr._source_digest(_row()) == pr._source_digest(dict(_row()))       # a copy keeps its order


def test_settlement_flag_uses_engine_truth():
    np = pytest.importorskip("numpy")
    inactive = pr._source_digest(_row())
    for value in ([], {}, (), np.int64(0), np.float64(0), 0, False, None, ""):
        assert pr._source_digest(_row(_f7_settlement_active=value)) == inactive, repr(value)
        assert pr._flag_truth(value) is False
    for value in ([0], {"a": 1}, (0,), np.int64(2), np.float64(.5), True, "x"):
        assert pr._source_digest(_row(_f7_settlement_active=value)) not in (None, inactive), repr(value)
    assert pr._source_digest(_row(_f7_settlement_active=object())) is None
    assert pr._settling(_row(_f7_settlement_active=object())) is True


def test_guard_reads_only_exact_tagged_types():
    np = pytest.importorskip("numpy")

    class Price(float):
        pass

    class Name(str):
        pass

    for value in (Price(55.), Name("zq"), np.float32(55.), np.int32(5)):
        assert pr._source_digest(_row(provider_note={"input": value})) is None, type(value)
    plain = pr._source_digest(_row(provider_note={"input": 55.}))
    assert pr._source_digest(_row(provider_note={"input": np.float64(55.)})) not in (None, plain)
    for value in (Decimal("1.5"), {1, 2}, frozenset({3})):
        assert pr._source_digest(_row(provider_note={"input": value})) is not None


def test_large_decimal_is_never_converted():
    big = Decimal("1" * 2_000_000)
    out = []
    peak = peak_for(lambda: out.append(pr._source_digest(_row(provider_note=big))))
    assert out[0] is None and peak <= 2 * 1024 * 1024, peak
    issues = []
    assert pr.encode_value({"note": big}, issues) == {"note": {"$unrepresentable": "decimal_size"}}
    assert issues
    assert pr.encode_value({"note": Decimal("1.5")}, []) == {"note": {"$decimal": "1.5"}}


def test_settlement_diagnostic_is_decoded_from_a_bounded_slice():
    ok = 'scoring_settlement:{"first_diff":[1,2]} tail'          # at the start: where only the engine writes
    assert pr._parse_settlement(ok) == {"parsed": {"first_diff": [1, 2]}}
    # after a separator (review of caf50a65): text a provider could have written is never projected
    assert pr._parse_settlement('x; scoring_settlement:{"first_diff":[1,2]}') is None
    # the marker inside other text (review of 77a7a7db) is not a diagnostic
    assert pr._parse_settlement('provider_error:scoring_settlement:{"first_diff":[1]}') is None
    assert pr._parse_settlement("scoring_settlement:12345") == {"parse_error": True}   # only a complete object
    room = [10]
    with pytest.raises(pr.ReceiptOversize):                     # the shared decoded-size budget across rows
        pr._parse_settlement('scoring_settlement:{"first_diff":[1,2]}', None, room)
    assert pr._parse_settlement("scoring_settlement:{bad") == {"parse_error": True}
    long_tail = 'scoring_settlement:{"first_diff":[' + "{}," * 20000 + "{}]}"
    with pytest.raises(pr.ReceiptOversize):
        pr._parse_settlement(long_tail)
    small_then_text = 'scoring_settlement:{"k":1}' + " x" * 20000       # a valid object, then other text
    assert pr._parse_settlement(small_then_text) == {"parsed": {"k": 1}}
