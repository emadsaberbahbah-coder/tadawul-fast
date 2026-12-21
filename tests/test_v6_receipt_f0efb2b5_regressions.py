"""Regressions for ChatGPT's review of f0efb2b5 (HOLD, six P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude. ChatGPT's own regression file for this review could not be transferred unchanged through the
browser link (one part of it was withheld by a filter), so it is not in the repository; its transferable cases
pass locally, these tests cover the findings independently, and ChatGPT runs its own file against this head.
- a scalar subclass is never a published value's equal (the route ranks by float(x), joins text by str(x));
- a settlement marker after a "; " separator may sit inside a provider's error text: past the bounds it is a
  parse error, never the loss of a valid receipt; at the start of scoring_errors (the engine's own) it is strict;
- integer subclasses and large integer keys are charged and named without decimal conversion (M1);
- a budgeted field past the canonical streaming limits is oversize, never a whole fallback text (M1);
- the scoring proof keeps its output bytes only when one evidence record can hold them (M1).
All symbols are invented (ZQ...).
"""
import asyncio
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    PAGE, batch, call, clean_env, de, pr, prepare, receipts_on, root_only, signed, t,
)

assert receipts_on and clean_env  # the fixtures, imported for the tests below


class _Score(float):
    def __float__(self):
        return 999.0


class _Text(str):
    def __str__(self):
        return "zq_other_text"


class _Number(int):
    pass


def test_scalar_subclass_is_never_matched():
    np = pytest.importorskip("numpy")
    base = dict(t.SOURCE, symbol="ZQSB01.US")
    assert not pr.row_content_digest(base).startswith("incomplete-")
    assert not pr.row_content_digest(dict(base, overall_score=np.float64(61.0))).startswith("incomplete-")
    for value in (_Score(61.0), _Text("zq"), _Number(5)):
        assert pr.row_content_digest(dict(base, overall_score=value)).startswith("incomplete-"), type(value)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("change", ["control", "score", "text"])
def test_projection_with_scalar_subclass(receipts_on, warm, change):
    engine = prepare(receipts_on)
    body = batch()
    sym = body["symbols"][0]

    async def get():
        return await engine.get_enriched_quote_dict(sym, PAGE)

    if warm:
        asyncio.run(get())

    async def root():
        row = dict(await get())
        if change == "score":
            row["overall_score"] = _Score(row["overall_score"])
        elif change == "text":
            row["warnings"] = _Text(row.get("warnings") or "")
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    assert out["row_objects"][0]["overall_score"] is not None
    assert signed(out)["coverage"]["scorer_verifiable"] == (change == "control")


def test_diagnostic_strict_at_start_lenient_after_separator():
    long_object = '{"first_diff":[' + "1," * 20000 + "1]}"
    with pytest.raises(pr.ReceiptOversize):
        pr._parse_settlement("scoring_settlement:" + long_object)
    # after a separator the marker may be a provider's text: never projected, never decoded, nothing charged
    # (tightened after the review of caf50a65)
    lenient = "provider_error:boom; scoring_settlement:" + long_object
    assert pr._parse_settlement(lenient) is None
    room = [10]
    assert pr._parse_settlement('provider_error:x; scoring_settlement:{"a":1}', None, room) is None
    assert room == [10]
    with pytest.raises(pr.ReceiptOversize):
        pr._parse_settlement('scoring_settlement:{"a":1}', None, [10])
    assert pr._parse_settlement('scoring_settlement:{"a":1}') == {"parsed": {"a": 1}}
    # a decoded value the response serializer could not carry is a parse error (lone surrogate, deep nesting)
    assert pr._parse_settlement('scoring_settlement:{"a":"\\ud800"}') == {"parse_error": True}
    assert pr._parse_settlement('scoring_settlement:{"a":' + "[" * 40 + "]" * 40 + "}") == {"parse_error": True}


@pytest.mark.parametrize("warm", [False, True])
def test_provider_text_with_long_marker_keeps_receipt(receipts_on, warm):
    engine = prepare(receipts_on)
    text = 'boom; scoring_settlement:{"reason":"' + "x" * 20000 + '"}'

    async def enriched(row, *args):
        return dict(row, last_error_class=text)

    engine._apply_yahoo_enrichment_pass = enriched
    if warm:
        call(batch(), 1)
    out = call(batch(), 2 if warm else 1)
    assert out["row_objects"][0]["scoring_errors"].startswith("provider_error:" + text)
    assert out["meta"][pr.META_STATUS] == pr.STATUS_OK
    assert signed(out)["coverage"]["scorer_verifiable"]


def test_integer_costs_and_names_without_conversion():
    big = 10 ** 3600
    assert not pr._fits([_Number(big)] * 1400)
    assert not pr._fits({big + i: 0 for i in range(1400)})
    name = pr._key_name(big)
    assert name.startswith("$key:int:bits") and len(name) < 100
    assert pr._key_name(big) != pr._key_name(big + 1)
    assert pr._key_name(12) == "$key:int:12"
    np = pytest.importorskip("numpy")

    class FakeNumpy(np.int64):
        def item(self):
            return 0

    FakeNumpy.__module__ = "numpy"
    assert not pr._numpy_scalar_type(FakeNumpy) and pr._numpy_scalar_type(np.int64)


def test_canonical_limit_in_a_budgeted_field_is_oversize():
    fields = {str(i): None for i in range(150000)}
    top = {"!": "x", **fields}
    top = {"!": top, **fields}
    with pytest.raises(pr.ReceiptOversize):
        pr._plain_json(top, [pr.MAX_RECEIPT_BYTES])
    assert len(pr._bounded_str(top)) <= pr.MAX_TEXT      # the fallback text is bounded whatever the value


def test_proof_keeps_output_bytes_only_within_one_record():
    big = pr.scoring_proof(dict(t.SOURCE), {"top_factors": "x" * (pr.MAX_RECORD_RAW_BYTES + 10)}, None)
    assert big["patch_error"] == "oversize" and big["pdata"] is None and big["output_sha256"]
    assert not pr.proof_complete(big)
    small = pr.scoring_proof(dict(t.SOURCE), {"top_factors": "x"}, None)
    assert "patch_error" not in small and small["pdata"]
