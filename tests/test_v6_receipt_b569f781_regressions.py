"""Regressions for ChatGPT's review of b569f781 (HOLD, five P1 findings), under the frozen ZQ-26 acceptance scope.

Written by Claude, beside ChatGPT's own file for this review (tests/test_v6_receipt_review_b569f781.py, added
unchanged). These cover the narrow transitions the complete-state guard allows, each with its refusal:
- a cache timestamp added after the stamp, where there was none, binds at the cache write; a timestamp that
  changed, or one added together with any other change, does not;
- the settled choice completes an active candidate whose only change since its scoring is the end of
  settlement; any other change keeps it unmatched;
- the settlement state enters the guard in its effective form (absent, False and 0 are the same state).
All symbols are invented (ZQ...).
"""
import asyncio
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import clean_env, de, pr, prepare, receipts_on, t

assert receipts_on and clean_env  # the fixtures, imported for the tests below


@pytest.mark.parametrize("case", ["added", "changed", "added_and_other"])
def test_cache_timestamp_transition(receipts_on, case):
    prepare(receipts_on)

    async def run():
        row = dict(t.SOURCE, symbol="ZQCK01.US")
        if case == "changed":
            row["last_updated_utc"] = "2026-12-20T11:39:14Z"
        de._compute_scores_canonical_first(row)
        row["last_updated_utc"] = "2026-12-20T11:41:14Z"
        if case == "added_and_other":
            row["data_provider"] = "zq-other"
        gen = pr.cache_written("zq-key-" + case, row)
        return pr.lookup_stamp("zq-key-" + case, gen, row)

    st = asyncio.run(run())
    assert (st is not None) == (case == "added")


@pytest.mark.parametrize("case", ["flag_only", "flag_and_other", "not_active"])
def test_settled_completion(receipts_on, case):
    prepare(receipts_on)

    async def run():
        row = dict(t.SOURCE, symbol="ZQSC01.US")
        if case != "not_active":
            row["_f7_settlement_active"] = True
        de._compute_scores_canonical_first(row)
        row.pop("_f7_settlement_active", None)
        if case == "flag_and_other":
            row["market_cap"] = 2e10
        pr.stamp_choice(row, "settled", 2)
        with pr._PENDING_LOCK:
            item = pr._PENDING[asyncio.current_task()].get(id(row))
        return item is not None and item[2] == pr._source_digest(row), item[1].get("settlement_active")

    matched, active = asyncio.run(run())
    assert matched == (case != "flag_and_other")
    assert bool(active) == (case != "not_active")      # the stamp keeps the state it was scored in


@pytest.mark.parametrize("value", [None, False, 0, 0.0, ""])
def test_inactive_settlement_forms_share_one_guard(value):
    import core.data_engine_v2  # noqa: F401  (the guard needs the engine's settlement source fields)

    row = dict(t.SOURCE, symbol="ZQSS01.US")
    inactive = pr._source_digest(row)
    assert pr._source_digest(dict(row, _f7_settlement_active=value)) == inactive
    for active in (True, 1, "yes", 1.0):
        assert pr._source_digest(dict(row, _f7_settlement_active=active)) not in (None, inactive)


def test_every_field_is_guarded():
    import core.data_engine_v2  # noqa: F401

    row = dict(t.SOURCE, symbol="ZQSS02.US")
    g0 = pr._source_digest(row)
    for name in ("shares_outstanding", "recommendation_source", "opportunity_source", "zq_any_field"):
        assert pr._source_digest(dict(row, **{name: "zq"})) not in (None, g0), name
