"""PR 1320, 984c5245. ZQ-26 fallback dispatch and published aliases."""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import (
    CASE, PAGE, batch, call, clean_env, new_session, pr, receipts_on, root_only, setup_mode, signed, t,
)

assert clean_env and receipts_on


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("dispatch", ["external_proxy", "analysis_wrapper_fail_soft", "schema_only"])
@pytest.mark.parametrize("sub", [False, True])
def test_proxy_dispatch(receipts_on, mode, dispatch, sub):
    """A fallback dispatch in the published envelope disqualifies both fresh and cached scores."""
    engine = setup_mode(receipts_on, mode)
    body = batch()
    sym = body["symbols"][0]

    class Name(str):
        pass

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE)
        meta = {"dispatch": Name(dispatch) if sub else dispatch}
        return {"page": PAGE, "status": "success", "row_objects": [row], "meta": meta}

    root_only(receipts_on, root)
    results = [call(body, i) for i in (1, 2)]
    assert all(out["meta"]["dispatch"] == dispatch for out in results)
    recs = [signed(out) for out in results]
    assert all(r["selection"]["dispatch"] == dispatch for r in recs)
    verified = [r["coverage"]["scorer_verifiable"] for r in recs]
    if dispatch in pr.FALLBACK_DISPATCHES:
        assert verified == [False, False]
    elif not sub:
        assert verified == [True, True]


@pytest.mark.parametrize("sub", [False, True])
def test_dispatch_selection(receipts_on, sub):
    """Selecting the admissible candidate must not consult application equality."""
    target = []

    class Dispatch(str):
        def __eq__(self, other):
            for row in target:
                row["overall_score"] = 0.0
            return str.__eq__(self, other)

    original = t.golden._payload

    def payload(*args):
        data = original(*args)
        value = Dispatch("external_proxy") if sub else "external_proxy"
        data.setdefault("meta", {})["dispatch"] = value
        return data

    receipts_on.setattr(t.golden, "_payload", payload)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    expected = legacy["row_objects"][0]["overall_score"]
    assert expected > 0 and legacy["meta"]["dispatch"] == "external_proxy"
    s = new_session(t.golden_body(CASE, PAGE))
    target.append(legacy["row_objects"][0])
    out = pr.finish(legacy, s)
    target.clear()
    assert out["row_objects"][0]["overall_score"] == expected


@pytest.mark.parametrize("sub", [False, True])
@pytest.mark.parametrize("width", [1, 2])
def test_alias_keys(receipts_on, sub, width):
    target = []

    class Name(str):
        def __str__(self):
            return Name(str.__str__(self))

        __hash__ = str.__hash__

        def __eq__(self, other):
            for row in target:
                row["overall_score"] = 0.0
            return str.__eq__(self, other)

    original = t.golden.page_rows

    def rows(page, keys):
        data = original(page, keys)
        key = Name if sub else str
        data[0]["top_factors"] = {key(str(i)): i for i in range(width)}
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    expected = legacy["row_objects"][0]["overall_score"]
    assert expected == 80
    s = new_session(t.golden_body(CASE, PAGE))
    target.append(legacy["row_objects"][0])
    out = pr.finish(legacy, s)
    target.clear()
    assert out["row_objects"][0]["overall_score"] == expected
