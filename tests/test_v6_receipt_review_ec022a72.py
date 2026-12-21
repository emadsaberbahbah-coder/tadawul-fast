"""PR 1320, ec022a72. ZQ-26 finalization, canonical ordering and M1."""
import sys
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_77a7a7db import (
    CASE, PAGE, clean_env, new_session, peak_for, pr, receipts_on, t,
)

assert clean_env and receipts_on
M1 = 8 * 1024 * 1024


@pytest.mark.parametrize("field", ["overall_score", "data_provider", "top_factors"])
@pytest.mark.parametrize("sub", [False, True])
def test_finish_scalar_hooks(receipts_on, field, sub):
    """Only receipt finalization can reach the completed row through the hook."""
    target = []

    def observe():
        for row in target:
            row["overall_score"] = 0.0

    class Score(int):
        @property
        def __class__(self):
            observe()
            return type(self)

    class Provider(str):
        def __str__(self):
            observe()
            return str.__str__(self)

    class Name(str):
        def __str__(self):
            return self

        def __lt__(self, other):
            observe()
            return str.__lt__(self, other)

    original = t.golden.page_rows

    def rows(page, keys):
        data = original(page, keys)
        if field == "overall_score":
            value = Score(80) if sub else 80
        elif field == "data_provider":
            value = Provider("ABC") if sub else "ABC"
        else:
            text = Name if sub else str
            value = {text("B"): 1, text("A"): 2}
        data[0][field] = value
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


@pytest.mark.parametrize("shape", ["text", "list", "score"])
@pytest.mark.parametrize("large", [False, True])
def test_classification_peak(receipts_on, shape, large):
    original = t.golden.page_rows
    field = "overall_score" if shape == "score" else "data_provider"
    text = " " + "B" * (9 * 1024 * 1024 if large else 12) + " "
    value = [text] if shape == "list" else text

    def rows(page, keys):
        data = original(page, keys)
        data[0][field] = value
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    assert legacy["row_objects"][0][field] == value
    s = new_session(t.golden_body(CASE, PAGE))
    out = []
    peak = peak_for(lambda: out.append(pr.finish(legacy, s)))
    assert out[0]["meta"][pr.META_STATUS] == (pr.STATUS_OVERSIZE if large else pr.STATUS_OK)
    assert peak <= M1, peak


@pytest.mark.parametrize("kind", ["int64", "bytes_", "void"])
@pytest.mark.parametrize("large", [False, True])
def test_numpy_peak(receipts_on, kind, large):
    np = pytest.importorskip("numpy")
    payload = b"x" * (9 * 1024 * 1024 if large else 32)
    value = np.int64(1) if kind == "int64" else getattr(np, kind)(payload)
    row = dict(t.SOURCE, symbol="ZQGL00.US", provider_note=value)
    s = new_session(t.golden_body(CASE, PAGE))
    peak = peak_for(lambda: s.collector.cache_event("cache_hit", row, "key-0", 1))
    assert peak <= M1, peak


@pytest.mark.parametrize("levels", [1, 15])
def test_converted_keys_peak(receipts_on, levels):
    keys = {(1 << 127) + i: 0 for i in range(4096)}
    keys.update({str(i): 0 for i in range(6000)})
    note = None
    for _ in range(levels):
        note = {"!": note, **keys}
    row = dict(t.SOURCE, symbol="ZQGL00.US", provider_note=note)
    s = new_session(t.golden_body(CASE, PAGE))
    peak = peak_for(lambda: s.collector.cache_event("cache_hit", row, "key-0", 1))
    assert peak <= M1, peak
