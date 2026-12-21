"""PR 1320, 77a7a7db. Timestamp exceptions, diagnostic boundaries and M1 under ZQ-26."""
import asyncio
import sys
from decimal import Decimal
from pathlib import Path

import pytest

if str(Path(__file__).parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).parent))

from test_v6_receipt_review_1e8aa660 import (
    CASE, PAGE, _served, batch, call, clean_env, de, new_session, peak_for, pr, receipts_on,
    root_only, setup_mode, signed, t,
)

assert clean_env and receipts_on
M1 = 8 * 1024 * 1024


@pytest.mark.parametrize("kind", ["none", "clock", "nested", "deep"])
def test_added_clock(receipts_on, kind):
    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    history = []

    def score(second):
        row = dict(t.SOURCE, symbol=sym, upside_pct=.3 if second else .2)
        row.pop("market_cap")
        row.pop("float_shares")
        assert "last_updated_utc" not in row
        if second:
            fields = {"market_cap": 4.3e10}
            row["last_updated_utc"] = fields if kind == "nested" else {"provider": fields}
        history.append((pr.capture_for_stamp(row)[0], pr.replay_digest(pr.encode_value(de._scoring_compute_scores(row)))))
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        return row

    async def elsewhere():
        return score(True)

    other = asyncio.run(elsewhere())

    def build():
        row = score(False)
        assert history[0][0] != history[1][0] and history[0][1] != history[1][1]
        assert row == {k: v for k, v in other.items() if k != "last_updated_utc"}
        if kind == "clock":
            row["last_updated_utc"] = "2026-12-20T11:39:14Z"
        elif kind != "none":
            row.clear()
            row.update(other)
        return row

    published, rc = _served(receipts_on, engine, body, True, build)
    changed = kind in ("nested", "deep")
    assert published["market_cap"] == (4.3e10 if changed else None)
    if rc["coverage"]["scorer_verifiable"]:
        st = next(e["stamp"] for e in rc["events"] if e["kind"] == "cache_hit")
        assert (st["input_sha256"], st["output_replay_sha256"]) == history[0 if changed else 1]
    assert rc["coverage"]["scorer_verifiable"] == (not changed)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("field", ["last_updated_utc", "last_updated_riyadh", "provider"])
@pytest.mark.parametrize("change", ["control", "mapping", "clock"])
def test_after_serve(receipts_on, warm, field, change):
    """A field that can supply a projected market cap cannot be exempt as a timestamp."""
    engine = setup_mode(receipts_on, "off")
    body = batch()
    sym = body["symbols"][0]
    key = de._make_cache_key(sym, PAGE, engine._provider_profile_key())

    async def produce():
        row = dict(t.SOURCE, symbol=sym)
        row.pop("market_cap")
        row.pop("float_shares")
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        if warm:
            await engine._cache.set(key, row)
        else:
            pr.current().served_fresh(row)
        return row

    if warm:
        asyncio.run(produce())

    async def root():
        row = await engine.get_enriched_quote_dict(sym, PAGE) if warm else await produce()
        copy = dict(row)
        if change == "mapping":
            copy[field] = {"market_cap": 43e9}
        elif change == "clock":
            copy[field] = "2026-12-20T11:39:14Z"
        return {"page": PAGE, "status": "success", "row_objects": [copy]}

    root_only(receipts_on, root)
    out = call(body)
    assert out["row_objects"][0]["market_cap"] == (43e9 if change == "mapping" else None)
    expected = change == "control" or (change == "clock" and field != "provider")
    assert signed(out)["coverage"]["scorer_verifiable"] == expected


@pytest.mark.parametrize("prefix", ["scoring_settlement:", "ordinary:"])
@pytest.mark.parametrize("width", [4, 16500])
@pytest.mark.parametrize("warm", [False, True])
def test_provider_error(receipts_on, prefix, width, warm):
    """A marker inside provider_error text must not cost a valid row its receipt."""
    engine = setup_mode(receipts_on, "off")
    text = prefix + '{"reason":"' + "x" * width + '"}'

    async def enriched(row, *args):
        return dict(row, last_error_class=text)

    engine._apply_yahoo_enrichment_pass = enriched
    if warm:
        call(batch(), 1)
    out = call(batch(), 2 if warm else 1)
    assert out["row_objects"][0]["scoring_errors"].startswith("provider_error:" + text)
    assert out["meta"][pr.META_STATUS] == pr.STATUS_OK
    assert signed(out)["coverage"]["scorer_verifiable"]


def _diagnostic(depth):
    elem = "[" * depth + "]" * depth
    return 'scoring_settlement:{"first_diff":[' + ",".join([elem] * 716) + "]}"


@pytest.mark.parametrize("n", [1, 14])
@pytest.mark.parametrize("warm", [False, True])
def test_provider_batch_peak(receipts_on, n, warm):
    engine = setup_mode(receipts_on, "off")
    text = _diagnostic(10)
    assert len(text) < 16384

    async def enriched(row, *args):
        return dict(row, last_error_class=text)

    engine._apply_yahoo_enrichment_pass = enriched
    body = {"page": PAGE, "symbols": [f"ZQGL{i:02d}.US" for i in range(n)], "limit": n}
    if warm:
        call(body, 1)
    finish = pr.finish
    peaks = []

    def measure(out, session):
        result = []
        peaks.append(peak_for(lambda: result.append(finish(out, session))))
        return result[0]

    receipts_on.setattr(pr, "finish", measure)
    out = call(body, 2 if warm else 1)
    assert len(out["row_objects"]) == n
    assert signed(out)["coverage"]["scorer_verifiable"]
    assert max(peaks) <= M1, peaks


@pytest.mark.parametrize("mode", ["diagnostic", "numbers", "deep", "shallow"])
@pytest.mark.parametrize("large", [False, True])
def test_finish_peak(receipts_on, mode, large):
    original = t.golden.page_rows
    field = "scoring_errors" if mode == "diagnostic" else "top_factors"
    if mode == "diagnostic":
        value = _diagnostic(10 if large else 1)
        assert len(value) < 16384
    elif mode == "numbers":
        value = [10 ** (3600 if large else 10)] * 1400
    else:
        value = "x" * (4900000 if large else 100)
        for _ in range(17 if mode == "deep" else 2):
            value = [value]

    def rows(page, keys):
        data = original(page, keys)
        for row in data[:16 if mode == "diagnostic" else 1]:
            row[field] = value
        return data

    receipts_on.setattr(t.golden, "page_rows", rows)
    legacy = t.golden.run_case(CASE, PAGE, receipts_on)
    assert legacy["row_objects"][0][field] == value
    s = new_session(t.golden_body(CASE, PAGE))
    results = []
    peak = peak_for(lambda: results.append(pr.finish(legacy, s)))
    assert results[0]["row_objects"] == legacy["row_objects"]
    if not large:
        assert results[0]["meta"][pr.META_STATUS] == pr.STATUS_OK
    assert peak <= M1, peak


@pytest.mark.parametrize("mode", ["int", "decimal", "symbol"])
@pytest.mark.parametrize("large", [False, True])
def test_cache_peak(receipts_on, mode, large):
    row = dict(t.SOURCE, symbol="ZQGL00.US")
    if mode == "int":
        row["provider_note"] = [10 ** (3600 if large else 10)] * 1400
    elif mode == "decimal":
        dec = Decimal("2" * (8000 if large else 10))
        assert sys.getsizeof(dec) <= 4096
        row["provider_note"] = [dec] * 1200
    else:
        row["symbol"] = " " + "z" * (4600000 if large else 200) + " "
    s = new_session(t.golden_body(CASE, PAGE))
    peak = peak_for(lambda: s.collector.cache_event("cache_hit", row, "key-0", 1))
    assert peak <= M1, peak
