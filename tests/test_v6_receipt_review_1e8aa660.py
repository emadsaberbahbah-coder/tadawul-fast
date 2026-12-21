"""PR 1320 at 1e8aa660. Guard equivalence, projected values and memory under ZQ-26."""
import asyncio
import sys
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_fde42287 import (
    CASE, PAGE, batch, call, clean_env, de, new_session, pr, prepare, receipts_on, root_only, signed, t,
)
from test_v6_receipt_review_abbcf323 import peak_for
from test_v6_receipt_fd2d0d94_regressions import _served
from test_v6_receipt_review_b569f781 import setup_mode

assert receipts_on and clean_env


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
@pytest.mark.parametrize("case", ["list", "dict", "tuple", "int64", "float64"])
@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("change", [False, True])
def test_flag(receipts_on, mode, case, warm, change):
    """Each original flag makes the engine score an inactive first pass."""
    flags = {"list": [], "dict": {}, "tuple": ()}
    if case.endswith("64"):
        np = pytest.importorskip("numpy")
        flags[case] = getattr(np, case)(0)
    engine = setup_mode(receipts_on, mode)
    receipts_on.setenv("TFB_INTRINSIC_DISPLAY_CAP", "1")
    body = batch()
    sym = body["symbols"][0]
    a = dict(t.SOURCE, symbol=sym, forecast_price_12m=115., forecast_source="provider_target",
             forecast_confidence=.9, intrinsic_value=180., _f7_settlement_active=flags[case])
    b = dict(a, _f7_settlement_active=True)
    assert pr.capture_for_stamp(a)[0] != pr.capture_for_stamp(b)[0]

    async def elsewhere():
        de._compute_scores_canonical_first(b)

    asyncio.run(elsewhere())

    def build():
        de._compute_scores_canonical_first(a)
        if change:
            a.clear()
            a.update(b)
        de._apply_phase_dd_enhancements(a)
        assert a["intrinsic_value"] == (180. if change else 135.)
        return de._f7_settle_pass(a, sym, PAGE)

    _, rc = _served(receipts_on, engine, body, warm, build)
    assert rc["coverage"]["scorer_verifiable"] == (not change)


@pytest.mark.parametrize("case", ["nested", "deep", "aliases", "secondary"])
@pytest.mark.parametrize("swap", [False, True])
@pytest.mark.parametrize("warm", [False, True])
def test_order(receipts_on, case, swap, warm):
    """Equal post-DD dictionaries can project different values and come from different scores."""
    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    history = []

    def score(second):
        row = dict(t.SOURCE, symbol=sym, upside_pct=.3 if second else .2)
        if case == "secondary":
            pairs = [("Provider_Secondary", "old"), ("Provider_SECONDARY", "new")]
        else:
            row.pop("market_cap")
            row.pop("float_shares")
            if case == "aliases":
                pairs = [("Market_Cap", 1e9), ("Market_CAP", 4.3e10)]
            else:
                pairs = [("provider_a", {"market_cap": 4.3e10}), ("provider_b", {"market_cap": 1e9})]
        fields = dict(reversed(pairs) if second else pairs)
        row.update({"providers": fields} if case == "deep" else fields)
        history.append((pr.capture_for_stamp(row)[0], pr.replay_digest(pr.encode_value(de._scoring_compute_scores(row)))))
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def elsewhere():
        return score(True)

    other = asyncio.run(elsewhere())

    def build():
        row = score(False)
        assert row == other
        assert history[0][0] != history[1][0] and history[0][1] != history[1][1]
        if swap:
            row.clear()
            row.update(other)
        return row

    published, rc = _served(receipts_on, engine, body, warm, build)
    if case == "secondary":
        assert published["provider_secondary"] == ("old" if swap else "new")
    else:
        assert published["market_cap"] == (1e9 if swap else 4.3e10)
    if rc["coverage"]["scorer_verifiable"]:
        serve = next(e for e in rc["events"] if e["kind"] in ("cache_hit", "fresh"))
        proof = serve["stamp"] if warm else next(e for e in rc["events"] if e["seq"] == serve["evidence_seq"])
        assert (proof["input_sha256"], proof["output_replay_sha256"]) == history[0 if swap else 1]
    assert rc["coverage"]["scorer_verifiable"] == (not swap)


@pytest.mark.parametrize("warm", [False, True])
def test_numeric_substitution(receipts_on, warm):
    np = pytest.importorskip("numpy")

    class Shares(float):
        def __float__(self):
            return 200000000.

    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    a = dict(t.SOURCE, symbol=sym, market_cap=0., float_shares=None, shares_outstanding=np.float64(1e8))
    b = dict(a, shares_outstanding=Shares(1e8))
    assert pr.capture_for_stamp(a) is not None and pr.capture_for_stamp(b) is None

    async def elsewhere():
        de._compute_scores_canonical_first(b)

    asyncio.run(elsewhere())

    def build():
        de._compute_scores_canonical_first(a)
        a.clear()
        a.update(b)
        de._apply_phase_dd_enhancements(a)
        assert a["market_cap"] == 2e10
        return de._f7_settle_pass(a, sym, PAGE)

    published, rc = _served(receipts_on, engine, body, warm, build)
    assert published["market_cap"] == 2e10
    assert not rc["coverage"]["scorer_verifiable"]


@pytest.mark.parametrize("case", ["same", "different", "subclass"])
@pytest.mark.parametrize("when", ["fresh", "pending", "stored"])
def test_scalar_type(receipts_on, case, when):
    np = pytest.importorskip("numpy")

    class Price(float):
        pass

    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())
    a = dict(t.SOURCE, symbol=sym, provider_note={"input": np.float64(55.)})
    value = dict(same=np.float64(55.), different=np.float64(56.), subclass=Price(55.))[case]
    b = dict(a, provider_note={"input": value})
    assert pr.capture_for_stamp(a)
    assert (pr.capture_for_stamp(b) is None) == (case == "subclass")

    async def score(row):
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    other = asyncio.run(score(b))

    async def make():
        row = await score(a)
        if when == "stored":
            await engine._cache.set(key, row)
        row.clear()
        row.update(other)
        if when == "fresh":
            pr.current().served_fresh(row)
        if when == "pending":
            await engine._cache.set(key, row)
        return row

    if when != "fresh":
        asyncio.run(make())

    async def root():
        row = await make() if when == "fresh" else await engine.get_enriched_quote_dict(sym, PAGE)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    assert signed(call(body))["coverage"]["scorer_verifiable"] == (case == "same")


@pytest.mark.parametrize("witnessed", [False, True])
def test_fixture_boundary(receipts_on, witnessed):
    prepare(receipts_on)

    async def run():
        row = dict(t.SOURCE, symbol="ZQCK01.US")
        de._compute_scores_canonical_first(row)
        if witnessed:
            before = pr.transform_begin(row)
        row["scoring_errors"] = "new diagnostic"
        if witnessed:
            pr.note_enrichment(row, before)
        gen = pr.cache_written("zq-fixture", row)
        return pr.lookup_stamp("zq-fixture", gen, row)

    assert (asyncio.run(run()) is not None) == witnessed


@pytest.mark.parametrize("digits", [4, 4900000])
def test_decimal(receipts_on, digits):
    prepare(receipts_on)
    body = batch()
    row = dict(t.SOURCE, symbol=body["symbols"][0], provider_note=Decimal("1" * digits))
    peaks = []

    async def root():
        peaks.append(peak_for(lambda: de._compute_scores_canonical_first(row)))
        pr.current().served_fresh(row)
        return {"page": PAGE, "status": "success", "row_objects": [row]}

    root_only(receipts_on, root)
    out = call(body)
    assert out["row_objects"][0]["overall_score"] is not None
    assert not signed(out)["coverage"]["scorer_verifiable"]
    assert peaks[0] <= 8 * 1024 * 1024, peaks[0]


@pytest.mark.parametrize("mode", ["diagnostic", "plain", "events"])
@pytest.mark.parametrize("big", [False, True])
def test_finish_peak(receipts_on, mode, big):
    original = t.golden.page_rows
    n = 155000 if big else 5
    text = 'scoring_settlement:{"first_diff":[' + "{}," * (n - 1) + "{}]}"

    def rows(page, keys):
        data = original(page, keys)
        if mode != "events":
            data[0]["scoring_errors"] = text if mode == "diagnostic" else "x" * len(text)
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    if mode != "events":
        assert len(legacy["row_objects"][0]["scoring_errors"]) == len(text)
    s = new_session(t.golden_body(CASE, PAGE))
    if mode == "events":
        for i in range(25):
            row = dict(t.SOURCE, symbol=f"ZQUE{i:02d}.US", scoring_schema_version="1" * (200000 if big else 5))
            s.collector.cache_event("cache_hit", row, f"key-{i}", i + 1)
    results = []
    peak = peak_for(lambda: results.append(pr.finish(legacy, s)))
    assert results[0]["row_objects"] == legacy["row_objects"]
    expected = pr.STATUS_OVERSIZE if big and mode != "plain" else pr.STATUS_OK
    assert results[0]["meta"][pr.META_STATUS] == expected
    assert peak <= 8 * 1024 * 1024, peak
