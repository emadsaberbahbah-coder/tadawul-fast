"""Score v6 producer observability, PR1: the backend receipt (core/producer_receipt.py 1.0.0), default off.

Runs the registered identity tests I1-I10 of docs/evidence/TFB_v6_Producer_Observability_Identity_Tests_v1_2026-12-19.md
against PR1, with their fixtures (25-symbol production batches, the recovery path, mixed workers, a near-deadline
batch), plus the module's own unit tests. The golden harness and its 45 digests are imported unchanged from
tests/test_v6_receipt_identity_golden.py. The engine-backed tests run the real core/data_engine_v2.py factory and the
real core/scoring.py behind a counting fake provider layer. Offline: no network, no credentials; the signing key is a
synthetic test value.

I7's store outage belongs to PR2 (the transport and private tables); PR1 writes nothing anywhere.
"""
from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import logging
import os
import gc
import math
import statistics
import sys
import time
import tracemalloc
from pathlib import Path
from types import SimpleNamespace
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

import pytest
from fastapi import Request

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import test_v6_receipt_identity_golden as golden  # noqa: E402  (the registered harness, unchanged)

import core.data_engine_v2 as de  # noqa: E402
import core.scoring as scoring  # noqa: E402
from core import producer_receipt as pr  # noqa: E402
from routes import analysis_sheet_rows as route  # noqa: E402

# The three slowest registered tests (I5's four-page sync, I9's 300-request memory run, the near-deadline batch,
# about 70 s together) run in the data engine job, which sets this; the whole-suite job collects and skips them.
HEAVY = os.getenv("TFB_RECEIPT_HEAVY_TESTS", "").strip() == "1"
heavy = pytest.mark.skipif(not HEAVY, reason="heavy registered test: runs in the data engine job "
                                             "(TFB_RECEIPT_HEAVY_TESTS=1)")

KEY = b"synthetic-producer-receipt-test-key-0123456789"     # a test value; production keys are the owner's
KEY_ID = "test-key-1"
KEYS = {KEY_ID: KEY}
ASK = pr.ASK_HEADER
CTX = pr.CONTEXT_HEADER
CLOCK_FIELDS = ("scoring_updated_utc", "scoring_updated_riyadh")


# =============================================================================================================
# Fixtures and helpers
# =============================================================================================================
@pytest.fixture
def clean_env(monkeypatch):
    for name in list(os.environ):
        if name.startswith(golden.ENV_PREFIXES):
            monkeypatch.delenv(name, raising=False)
    pr._reset_caches()
    monkeypatch.setattr(de, "_PR_STAMP_ON", False)
    yield monkeypatch
    pr._reset_caches()


@pytest.fixture
def receipts_on(clean_env):
    clean_env.setenv(pr.FLAG_ENV, "on")
    clean_env.setenv(pr.KEY_ENV, KEY.decode())
    clean_env.setenv(pr.KEY_ID_ENV, KEY_ID)
    yield clean_env


def make_request(headers: Optional[Dict[str, str]] = None, method: str = "POST", query: bytes = b"") -> Request:
    raw = [(k.lower().encode("latin-1"), v.encode("latin-1")) for k, v in (headers or {}).items()]
    return Request({"type": "http", "method": method, "path": "/v1/analysis/sheet-rows", "headers": raw,
                    "query_string": query, "app": SimpleNamespace(state=SimpleNamespace())})


def golden_body(case: str, page: str) -> Dict[str, Any]:
    """The body golden.run_case sends for a case (rebuilt the same way)."""
    _h, keys, _s, _src = route._resolve_contract(page)
    rows = golden.page_rows(page, list(keys))
    body: Dict[str, Any] = {"page": page, "symbols": [r["symbol"] for r in rows], "limit": golden.BATCH}
    if case == "G8_compact":
        body["response_shape"] = route.RESPONSE_SHAPE_COMPACT
    if case == "G9_schema_only":
        body["schema_only"] = True
    return body


def context(body: Dict[str, Any], **over: Any) -> Dict[str, Any]:
    ctx = {"v": "1", "run_id": "20261219-1", "run_attempt": 1, "workflow_head": "a" * 40, "writer_leg": "market",
           "recovery_cycle": 0, "page": body["page"], "request_sha256": pr.request_digest(body),
           "batch_ordinal": 0, "transport_attempt": 1, "client_nonce": "nonce-0123456789abcdef",
           "client_time_utc": "2026-12-19T04:00:00Z"}
    ctx.update(over)
    return ctx


def opt_in(ctx: Optional[Dict[str, Any]] = None, ask: str = "v1", raw_context: Optional[str] = None) -> Dict[str, str]:
    headers = {ASK: ask}
    if raw_context is not None:
        headers[CTX] = raw_context
    elif ctx is not None:
        headers[CTX] = pr.encode_context(ctx)
    return headers


def run_golden(case: str, page: str, monkeypatch: Any, headers: Optional[Dict[str, str]] = None,
               query: bytes = b"", extra_body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """golden.run_case with request headers (the harness builds its request through golden._request)."""
    monkeypatch.setattr(golden, "_request", lambda method="POST": make_request(headers, query=query))
    return golden.run_case(case, page, monkeypatch, extra_body)


def gkey(case: str, page: str) -> str:
    return "%s|%s" % (case, page)


def drop_clock(row: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in row.items() if k not in CLOCK_FIELDS and k != "_meta_scoring_provenance"}


# --- a counting fake provider layer behind the real engine factory ------------------------------------------
SOURCE = {
    "name": "Synthetic equity", "asset_class": "Equity", "currency": "USD", "exchange": "NASDAQ", "country": "USA",
    "sector": "Technology", "current_price": 100.0, "previous_close": 99.0, "open_price": 99.5, "day_high": 101.0,
    "day_low": 99.0, "week_52_high": 120.0, "week_52_low": 80.0, "pe_ttm": 10.0, "eps_ttm": 10.0,
    "market_cap": 1e10, "volume": 1e6, "avg_volume_10d": 1e6, "avg_volume_30d": 1e6, "float_shares": 1e8,
    "rsi_14": 55.0, "volatility_30d": .2, "volatility_90d": .2, "max_drawdown_1y": -.1, "beta_5y": 1.0,
    "var_95_1d": -.02, "sharpe_1y": 1.0, "data_provider": "eodhd", "data_quality": "GOOD",
    "target_mean_price": 115.0, "revenue_growth_yoy": 0.08, "gross_margin": 0.4, "operating_margin": 0.2,
    "profit_margin": 0.15, "roe": 0.18, "debt_to_equity": 0.5, "dividend_yield": 0.02,
}


class Counting:
    def __init__(self) -> None:
        self.counts: Dict[str, int] = {}

    def hit(self, name: str) -> None:
        self.counts[name] = self.counts.get(name, 0) + 1


def make_engine(counter: Counting, *, delay: float = 0.0, priced: bool = True, snapshot: Optional[Dict[str, Any]] = None):
    engine = de.DataEngineV5(settings=SimpleNamespace(), providers=["eodhd"])
    engine._providers_for_instrument = lambda *a: ["eodhd"]

    async def fetch(provider, sym, page):
        counter.hit("fetch:%s:%s" % (provider, sym))
        if delay:
            await asyncio.sleep(delay)
        idx = sum(ord(c) for c in sym) % 40
        row = copy.deepcopy(SOURCE)
        row["symbol"] = sym
        row["current_price"] = (100.0 + idx) if priced else None
        row["pe_ttm"] = 8.0 + idx / 4.0
        row["eps_ttm"] = row["current_price"] / row["pe_ttm"] if priced else None
        return row

    async def yahoo(row, *a):
        counter.hit("yahoo")
        return dict(row)

    async def fallback(row, *a):
        counter.hit("eodhd_fundamentals")
        return dict(row)

    async def history(*a, **k):
        counter.hit("history")
        return {}

    async def sym_snapshot(page, sym):
        counter.hit("snapshot_symbol")
        if snapshot is None:
            return None
        row = copy.deepcopy(snapshot)
        row["symbol"] = sym
        return row

    async def best_snapshot(sym):
        counter.hit("snapshot_best")
        return None

    async def news(*a, **k):
        counter.hit("news")
        return None

    engine._fetch_patch = fetch
    engine._apply_yahoo_enrichment_pass = yahoo
    engine._apply_eodhd_fundamentals_fallback = fallback
    engine._get_history_patch_best_effort = history
    engine._get_symbol_snapshot_row = sym_snapshot
    engine._get_best_snapshot_row = best_snapshot
    engine._apply_news_veto = news
    cache_get, cache_set, cache_get_entry = engine._cache.get, engine._cache.set, engine._cache.get_entry

    async def counted_get(key):
        value = await cache_get(key)
        counter.hit("cache_hit" if value else "cache_miss")
        return value

    async def counted_get_entry(key):
        # an opted-in request reads the entry's generation with it: the same lookup, counted the same way
        value, generation = await cache_get_entry(key)
        counter.hit("cache_hit" if value else "cache_miss")
        return value, generation

    async def counted_set(key, value):
        counter.hit("cache_set")
        return await cache_set(key, value)

    engine._cache.get = counted_get
    engine._cache.get_entry = counted_get_entry
    engine._cache.set = counted_set
    sf_do = engine._single_flight.do

    async def counted_do(key, factory):
        joined = key in engine._single_flight._inflight
        counter.hit("singleflight_join" if joined else "singleflight_lead")
        return await sf_do(key, factory)

    engine._single_flight.do = counted_do
    return engine


def wire_engine_route(monkeypatch, engine) -> None:
    """The route with the real engine as its root candidate (production's external_proxy dispatch)."""
    async def proxy(**kwargs):
        name = kwargs.get("module_names", ("",))[0]
        if name != "routes.advanced_analysis":
            return None, {"proxy_call_outcome": "empty"}
        body = kwargs.get("body") or {}
        rows = await engine.get_enriched_quotes(list(body.get("symbols") or []), kwargs.get("page") or "")
        return {"status": "success", "page": kwargs.get("page"), "row_objects": rows}, {"proxy_call_outcome": "ok"}

    async def adapter(**kwargs):
        return None, "synthetic-adapter", [], "empty"

    async def bind(request):
        return engine, "synthetic-engine"

    monkeypatch.setattr(route, "_proxy_callable", proxy)
    monkeypatch.setattr(route, "_call_core_sheet_rows_best_effort", adapter)
    monkeypatch.setattr(route, "_get_engine", bind)
    monkeypatch.setattr(route, "get_settings_cached", lambda: None)
    monkeypatch.setattr(route, "_auth_passed", lambda **kwargs: True)


def engine_symbols(page: str, n: int = 25) -> List[str]:
    return ["ZQ%s%02d.US" % (page[:2].upper(), i) for i in range(n)]


async def route_call(body: Dict[str, Any], headers: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    return await route._analysis_sheet_rows_impl(make_request(headers), dict(body), "", True, None, None, None,
                                                 None, "req-engine")


def engine_call(body, headers=None):
    return asyncio.run(route_call(body, headers))


def publication(result: Dict[str, Any]) -> Any:
    """What a writer publishes, without wall-clock stamps: keys and the rows minus clock fields."""
    keys = result.get("keys") or []
    rows = []
    for r in result.get("row_objects") or []:
        rows.append({k: r.get(k) for k in keys if k not in ("last_updated_utc", "last_updated_riyadh")})
    return keys, rows


def receipt_of(result: Dict[str, Any]) -> Dict[str, Any]:
    meta = result.get("meta") or {}
    assert meta.get(pr.META_STATUS) == pr.STATUS_OK, meta.get(pr.META_STATUS)
    return meta[pr.META_RECEIPT]


# =============================================================================================================
# I1 - a legacy caller (no header) is byte-identical with PR1 installed, flag off and on
# =============================================================================================================
@pytest.mark.parametrize("page", golden.PAGES)
@pytest.mark.parametrize("case", golden.CASES)
def test_i1_legacy_caller_with_the_flag_on_is_byte_identical(receipts_on, case, page):
    result = golden.run_case(case, page, receipts_on)
    assert golden.digest(result) == golden.GOLDEN[gkey(case, page)]
    meta = result.get("meta") or {}
    assert pr.META_RECEIPT not in meta and pr.META_STATUS not in meta


def test_i1_flag_off_is_the_registered_golden_test(clean_env):
    # the registered test itself runs with the flag off (tests/test_v6_receipt_identity_golden.py); one spot check
    result = golden.run_case("G1_root", "Market_Leaders", clean_env)
    assert golden.digest(result) == golden.GOLDEN[gkey("G1_root", "Market_Leaders")]


def test_t1_legacy_path_reads_one_header_and_calls_the_old_body(monkeypatch):
    calls: List[str] = []
    monkeypatch.setattr(pr, "open_session", lambda **kw: calls.append("open") or pr.Session(status="x"))
    assert route._receipt_ask(make_request()) == ""
    assert route._receipt_ask(make_request({"X-TFB-Producer-Receipt": " v1 "})) == "v1"
    assert route._receipt_ask(SimpleNamespace()) == ""                     # no headers attribute: legacy path
    assert calls == []


# =============================================================================================================
# I2 - an opted-in caller: the golden payload after removing the two meta keys, and a receipt that verifies
# =============================================================================================================
@pytest.mark.parametrize("page", golden.PAGES)
@pytest.mark.parametrize("case", golden.CASES)
def test_i2_opt_in_caller_gets_the_golden_payload_and_a_verifying_receipt(receipts_on, case, page):
    ctx = context(golden_body(case, page))
    result = run_golden(case, page, receipts_on, opt_in(ctx))
    if case == "G7_emergency":
        # A1: the emergency fallback gets no receipt and no evidence, only its not-qualifying status
        assert result["meta"][pr.META_STATUS] == pr.STATUS_EMERGENCY_FALLBACK
        assert pr.META_RECEIPT not in result["meta"]
        assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey(case, page)]
        return
    receipt = receipt_of(result)
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey(case, page)]
    check = pr.verify(receipt, KEYS, response=result, expected=ctx, seen=set())
    assert check.ok, check.reasons
    # the signed content covers E1-E3, both digests, the batch times, the full context and the delivered output
    assert receipt["context"] == ctx
    assert receipt["request"]["sha256"] == ctx["request_sha256"] and receipt["request"]["page"] == page
    assert {"pid", "worker_token", "worker_boot_utc", "render_instance_id", "render_git_commit",
            "continuity"} <= set(receipt["e1"]) and receipt["e1"]["continuity"] is True
    assert receipt["e2"]["scorer"]["matches_baseline"] is True
    assert receipt["e2"]["scorer"]["sha256"] == pr.BASELINE_SCORER_SHA256
    assert len(receipt["e2"]["configuration"]["sha256"]) == 64 and len(receipt["e2"]["sources"]["sha256"]) == 64
    assert receipt["batch"]["started_utc"] <= receipt["batch"]["finished_utc"]
    out = receipt["output"]
    assert out["envelope_sha256"] == pr.digest(pr.strip_receipt(result))
    assert out["row_count"] == result.get("count") and len(receipt["rows"]) == out["row_count"]
    assert out["consistent"] is True
    assert receipt["coverage"]["scorer_verifiable"] is False                  # synthetic candidates: no scorer
    # exactly the two registered meta keys are added (A3, I2); the server's receipt time is signed inside
    two_out = {**result, "meta": {k: v for k, v in result["meta"].items()
                                  if k not in ("producer_receipt", "producer_receipt_status")}}
    assert golden.digest(two_out) == golden.GOLDEN[gkey(case, page)]
    assert isinstance(receipt["timing"]["receipt_build_us"], int) and receipt["timing"]["receipt_build_us"] >= 0
    if case in ("G6_failsoft", "G9_schema_only"):
        assert receipt["coverage"]["fallback_row"] + receipt["coverage"]["no_event"] == out["row_count"]
    # A11: the complete effective request is bound beside the raw body and query digests
    req = receipt["request"]
    assert req["effective_sha256"] == pr.digest(req["effective"]) and len(req["query_sha256"]) == 64


def test_i2_selection_and_classification_read_the_envelope(receipts_on):
    ctx = context(golden_body("G2_advanced", "Global_Markets"))
    receipt = receipt_of(run_golden("G2_advanced", "Global_Markets", receipts_on, opt_in(ctx)))
    assert receipt["selection"]["dispatch"] == "external_proxy"
    assert receipt["selection"]["best_source"] == "advanced_proxy"
    by = {r["symbol"]: r["classification"] for r in receipt["rows"]}
    assert by["ZQG09.US"] == "fallback_row"                                   # data_provider fallback_error
    # no engine ran: a published score with no evidence is unresolved (A5); nothing is covered
    assert set(by.values()) <= {"fallback_row", "unresolved", "unscored"} and "unresolved" in by.values()
    assert "rows_not_covered" in receipt["coverage"]["reasons"]


# --- an opt-in that cannot get a receipt: the status only, the payload unchanged -----------------------------
@pytest.mark.parametrize("setup, expected", [
    ("flag_off", pr.STATUS_DISABLED), ("no_key", pr.STATUS_NO_KEY), ("short_key", pr.STATUS_NO_KEY),
    ("no_key_id", pr.STATUS_NO_KEY), ("bad_key_id", pr.STATUS_NO_KEY), ("ask_v2", pr.STATUS_UNSUPPORTED),
    ("no_context", pr.STATUS_CONTEXT_INVALID), ("bad_base64", pr.STATUS_CONTEXT_INVALID),
    ("not_json", pr.STATUS_CONTEXT_INVALID), ("extra_field", pr.STATUS_CONTEXT_INVALID),
    ("missing_field", pr.STATUS_CONTEXT_INVALID), ("wrong_page", pr.STATUS_CONTEXT_INVALID),
    ("wrong_request", pr.STATUS_CONTEXT_INVALID), ("bool_attempt", pr.STATUS_CONTEXT_INVALID),
    ("zero_attempt", pr.STATUS_CONTEXT_INVALID), ("bad_head", pr.STATUS_CONTEXT_INVALID),
    ("short_nonce", pr.STATUS_CONTEXT_INVALID), ("bad_time", pr.STATUS_CONTEXT_INVALID),
    ("oversize", pr.STATUS_CONTEXT_INVALID), ("version_2", pr.STATUS_CONTEXT_INVALID),
])
def test_opt_in_without_a_usable_flag_key_or_context_gets_only_a_status(receipts_on, setup, expected):
    case, page = "G1_root", "Market_Leaders"
    body = golden_body(case, page)
    ctx = context(body)
    headers = opt_in(ctx)
    if setup == "flag_off":
        receipts_on.delenv(pr.FLAG_ENV)
    elif setup == "no_key":
        receipts_on.delenv(pr.KEY_ENV)
    elif setup == "short_key":
        receipts_on.setenv(pr.KEY_ENV, "x" * 31)
    elif setup == "no_key_id":
        receipts_on.delenv(pr.KEY_ID_ENV)
    elif setup == "bad_key_id":
        receipts_on.setenv(pr.KEY_ID_ENV, "bad id!")
    elif setup == "ask_v2":
        headers = opt_in(ctx, ask="v2")
    elif setup == "no_context":
        headers = {ASK: "v1"}
    elif setup == "bad_base64":
        headers = opt_in(raw_context="***not base64***")
    elif setup == "not_json":
        headers = opt_in(raw_context=base64.urlsafe_b64encode(b"{not json").decode())
    elif setup == "extra_field":
        headers = opt_in({**ctx, "extra": "x"})
    elif setup == "missing_field":
        headers = opt_in({k: v for k, v in ctx.items() if k != "writer_leg"})
    elif setup == "wrong_page":
        headers = opt_in({**ctx, "page": "Global_Markets"})
    elif setup == "wrong_request":
        headers = opt_in({**ctx, "request_sha256": "b" * 64})
    elif setup == "bool_attempt":
        headers = opt_in({**ctx, "run_attempt": True})
    elif setup == "zero_attempt":
        headers = opt_in({**ctx, "transport_attempt": 0})
    elif setup == "bad_head":
        headers = opt_in({**ctx, "workflow_head": "A" * 40})
    elif setup == "short_nonce":
        headers = opt_in({**ctx, "client_nonce": "short"})
    elif setup == "bad_time":
        headers = opt_in({**ctx, "client_time_utc": "yesterday"})
    elif setup == "oversize":
        headers = opt_in(raw_context=pr.encode_context({**ctx, "writer_leg": "w" * 190}) * 30)
    elif setup == "version_2":
        headers = opt_in({**ctx, "v": "2"})
    result = run_golden(case, page, receipts_on, headers)
    meta = result["meta"]
    assert meta[pr.META_STATUS] == expected
    assert pr.META_RECEIPT not in meta
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey(case, page)]


# =============================================================================================================
# I3 - scoring and settlement on the engine: collector unset/set, provenance off/on -> identical
# =============================================================================================================
def _scored_row(sym: str = "ZQI01.US", price: float = 120.0) -> Dict[str, Any]:
    row = copy.deepcopy(SOURCE)
    row.update({"symbol": sym, "current_price": price, "pe_ttm": 12.0, "eps_ttm": price / 12.0,
                "horizon_days": 30})
    return row


def _run_scoring(monkeypatch, row, *, collect: bool, stamp: bool):
    monkeypatch.setattr(de, "_PR_STAMP_ON", stamp)
    work = copy.deepcopy(row)
    collector = pr.Collector(pr._now_ns()) if collect else None
    token = pr._COLLECTOR.set(collector)
    try:
        de._compute_scores_canonical_first(work)
    finally:
        pr._COLLECTOR.reset(token)
    return work, collector


@pytest.mark.parametrize("settle_failed", [False, True])
def test_i3_scoring_is_identical_with_the_collector_and_the_stamp(clean_env, settle_failed):
    row = _scored_row()
    if settle_failed:
        de._v573_append_warning(row, "f7_settle_failed:non_converged:x")
    base, _ = _run_scoring(clean_env, row, collect=False, stamp=False)
    for collect in (False, True):
        for stamp in (False, True):
            out, collector = _run_scoring(clean_env, row, collect=collect, stamp=stamp)
            assert drop_clock(out) == drop_clock(base), (collect, stamp)
            # design 7.2 / 8.1: nothing is ever written into the row, stamp or not
            assert not any(str(k).startswith("_meta_scoring") for k in out)
            if collect:
                paths = [e["path"] for e in collector.events]
                assert paths == (["holdback"] if settle_failed else ["canonical"])
                if not settle_failed:
                    assert collector.events[0]["written"] == pr.scored_fields(out)


def test_i3_the_captured_input_replays_to_the_recorded_output(clean_env):
    out, collector = _run_scoring(clean_env, _scored_row(), collect=True, stamp=False)
    event = collector.events[0]
    record = json.loads(collector.record("inputs", event["input_sha256"]))
    replay = scoring.compute_scores(record)
    assert pr.replay_digest(pr.encode_value(dict(replay))) == event["output_replay_sha256"]
    assert event["summary"]["overall_score"] == out["overall_score"]
    w = event["weights"]
    assert w["preset"]["valuation_score"] == pytest.approx(0.30)
    # design 7.3: the contributing weights are renormalized and reproduce overall_score_raw within 0.01
    assert sum(c["weight"] for c in w["contributing"].values()) == pytest.approx(1.0)
    assert w["reproduces_raw"] is True and w["overall_score_raw"] == out["overall_score_raw"]


@pytest.mark.parametrize("mode", ["observe", "enforce"])
def test_i3_settlement_is_identical_with_the_collector_and_the_stamp(clean_env, mode):
    clean_env.setenv("TFB_SCORING_SETTLE", mode)
    results = []
    selected = []
    for collect in (False, True):
        for stamp in (False, True):
            clean_env.setattr(de, "_PR_STAMP_ON", stamp)
            row = _scored_row(price=118.0)
            collector = pr.Collector(pr._now_ns()) if collect else None
            token = pr._COLLECTOR.set(collector)
            try:
                de._compute_scores_canonical_first(row)
                de._apply_phase_dd_enhancements(row)
                settled = de._f7_settle_pass(row, "ZQI01.US", "Global_Markets")
            finally:
                pr._COLLECTOR.reset(token)
            results.append(drop_clock(settled))
            selected.append([p for p in de._mpc_warning_parts(settled) if p.startswith("f7_settle")])
            if collect:
                scores = [e for e in collector.events if e["kind"] == "score"]
                flags = [e["settlement_active"] for e in scores]
                assert flags[0] is False and all(flags[1:]) and len(flags) >= 2
                # S7: settlement's own publication choice is recorded once, where it returned the row
                choices = [e for e in collector.events if e["kind"] == "settle_choice"]
                assert len(choices) == 1 and choices[0]["choice"] in (pr.CHOICE_PASS1, pr.CHOICE_SETTLED)
                if mode == "observe":
                    assert choices[0]["choice"] == pr.CHOICE_PASS1
    assert all(r == results[0] for r in results)
    assert all(s == selected[0] for s in selected)


def test_i3_a_failing_capture_never_changes_scoring(clean_env, monkeypatch):
    base, _ = _run_scoring(clean_env, _scored_row(), collect=False, stamp=False)

    def boom(*a, **k):
        raise RuntimeError("synthetic encoder failure")

    monkeypatch.setattr(pr, "encode_value", boom)
    out, collector = _run_scoring(clean_env, _scored_row(), collect=True, stamp=True)
    assert drop_clock(out) == drop_clock(base)
    assert collector.errors and "_meta_scoring_provenance" not in out


# =============================================================================================================
# I4 - publication: typed cells, order, rank_overall, Top 10 and decisions identical off vs opted in
# =============================================================================================================
@pytest.mark.parametrize("page", golden.PAGES)
def test_i4_publication_is_identical_off_and_opted_in(receipts_on, page):
    off = golden.run_case("G1_root", page, receipts_on)
    ctx = context(golden_body("G1_root", page))
    on = pr.strip_receipt(run_golden("G1_root", page, receipts_on, opt_in(ctx)))
    for key in ("headers", "keys", "rows_matrix", "row_objects", "count", "status"):
        assert pr.canonical_bytes(on[key]) == pr.canonical_bytes(off[key]), key
    for row_on, row_off in zip(on["row_objects"], off["row_objects"]):
        for k in ("symbol", "rank_overall", "overall_score", "recommendation", "final_action", "top10_rank",
                  "selection_reason"):
            assert row_on.get(k) == row_off.get(k)


# =============================================================================================================
# I5 - provider activity identical on vs off over a full synthetic sync of the four pages (cold then warm)
# =============================================================================================================
MARKET_PAGES = ("Market_Leaders", "Global_Markets", "Commodities_FX", "Mutual_Funds")


def _sync(monkeypatch, opted_in: bool) -> Counting:
    counter = Counting()
    engine = make_engine(counter)
    wire_engine_route(monkeypatch, engine)
    for sweep in ("cold", "warm"):
        for ordinal, page in enumerate(MARKET_PAGES):
            body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
            headers = opt_in(context(body, batch_ordinal=ordinal, client_nonce="nonce-%s-%s-0123456789" % (
                sweep, ordinal))) if opted_in else None
            result = engine_call(body, headers)
            assert result["count"] == 25, (page, result.get("meta", {}).get("dispatch"))
            if opted_in:
                assert result["meta"][pr.META_STATUS] == pr.STATUS_OK
    return counter


@heavy
def test_i5_provider_activity_is_identical_on_and_off(receipts_on):
    off = _sync(receipts_on, opted_in=False)
    on = _sync(receipts_on, opted_in=True)
    assert on.counts == off.counts
    assert off.counts["cache_hit"] >= 100 and off.counts.get("singleflight_lead", 0) == 100


# =============================================================================================================
# I6 - cache and concurrency: cold, warm, snapshot-filled, simultaneous callers
# =============================================================================================================
def test_i6_cold_then_warm_classifies_rows_and_publishes_the_same(receipts_on):
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    engine = make_engine(Counting())
    wire_engine_route(receipts_on, engine)
    cold = engine_call(body, opt_in(context(body)))
    warm = engine_call(body, opt_in(context(body, transport_attempt=2, client_nonce="nonce-warm-0123456789")))
    rc_cold, rc_warm = receipt_of(cold), receipt_of(warm)
    assert rc_cold["coverage"]["scored_here"] == 25 and rc_cold["coverage"]["scorer_verifiable"] is True
    assert rc_warm["coverage"]["cached_unstamped"] == 25 and rc_warm["coverage"]["scorer_verifiable"] is False
    assert publication(pr.strip_receipt(cold)) == publication(pr.strip_receipt(warm))
    for rc, response in ((rc_cold, cold), (rc_warm, warm)):
        assert pr.verify(rc, KEYS, response=response).ok
    # the evidence replays: every canonical event's input reproduces its output through the pinned scorer
    evidence = pr.decode_evidence(rc_cold["evidence"])
    for event in rc_cold["events"]:
        if event.get("path") == "canonical":
            patch = scoring.compute_scores(evidence["inputs"][event["input_sha256"]])
            assert pr.replay_digest(pr.encode_value(dict(patch))) == event["output_replay_sha256"]


def test_i6_warm_rows_are_cached_stamped_with_the_provenance_flag(receipts_on):
    receipts_on.setattr(de, "_PR_STAMP_ON", True)
    page = "Market_Leaders"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    engine = make_engine(Counting())
    wire_engine_route(receipts_on, engine)
    first = engine_call(body)                                                 # a caller without a receipt
    second = engine_call(body, opt_in(context(body)))
    rc = receipt_of(second)
    assert rc["coverage"]["cached_stamped"] == 25 and rc["coverage"]["scorer_verifiable"] is True
    assert all("_meta_scoring_provenance" not in r for r in first["row_objects"] + second["row_objects"])
    assert publication(first) == publication(pr.strip_receipt(second))


@pytest.mark.parametrize("opted_first", [False, True])
def test_i6_simultaneous_callers_share_one_flight_and_never_claim_the_other_task(receipts_on, opted_first):
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    counter = Counting()
    engine = make_engine(counter)
    wire_engine_route(receipts_on, engine)
    headers = opt_in(context(body))

    async def both():
        calls = [route_call(body, headers), route_call(body)] if opted_first else [route_call(body), route_call(body, headers)]
        return await asyncio.gather(*calls)

    first, second = asyncio.run(both())
    opted, plain = (first, second) if opted_first else (second, first)
    rc = receipt_of(opted)
    assert publication(pr.strip_receipt(opted)) == publication(plain)
    assert counter.counts.get("singleflight_join", 0) == 25 and counter.counts.get("singleflight_lead", 0) == 25
    joined = {e["symbol"] for e in rc["events"] if e["kind"] == "join"}
    for row in rc["rows"]:
        if row["symbol"] in joined:
            assert row["classification"] in ("cached_stamped", "cached_unstamped")
        else:
            assert row["classification"] == "scored_here"
    assert (len(joined) == 0) if opted_first else (len(joined) == 25)


def test_i6_a_snapshot_filled_row_is_scored_in_this_request(receipts_on):
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page, 3), "limit": 3}
    snap = {**SOURCE, "current_price": 90.0, "data_provider": "eodhd", "last_updated_utc": "2026-12-18T20:00:00+00:00"}
    engine = make_engine(Counting(), priced=False, snapshot=snap)
    wire_engine_route(receipts_on, engine)
    off = engine_call(body)
    engine2 = make_engine(Counting(), priced=False, snapshot=snap)
    wire_engine_route(receipts_on, engine2)
    on = engine_call(body, opt_in(context(body)))
    rc = receipt_of(on)
    assert publication(off) == publication(pr.strip_receipt(on))
    assert {r["classification"] for r in rc["rows"]} == {"scored_here"}
    assert all(any(p.startswith("price_unverified_live:snapshot") for p in r["e3"].get("warning_parts", []))
               for r in rc["rows"])


# =============================================================================================================
# I7 - failure injection: the business payload is the golden one and the status names the failure
# =============================================================================================================
def test_i7_a_signing_exception_gives_a_failed_status(receipts_on, monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("synthetic signing failure")

    monkeypatch.setattr(pr.hmac, "new", boom)
    ctx = context(golden_body("G1_root", "Market_Leaders"))
    result = run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx))
    assert result["meta"][pr.META_STATUS] == "failed:RuntimeError"
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey("G1_root", "Market_Leaders")]


@pytest.mark.parametrize("case", ["G1_root", "G7_emergency", "G8_compact"])
def test_i7_a_missing_receipt_gives_a_failed_status(receipts_on, monkeypatch, case):
    def boom(*a, **k):
        raise ValueError("synthetic build failure")

    monkeypatch.setattr(pr, "build_receipt", boom)
    ctx = context(golden_body(case, "Global_Markets"))
    result = run_golden(case, "Global_Markets", receipts_on, opt_in(ctx))
    # the emergency fallback never reaches the build (A1)
    expected = pr.STATUS_EMERGENCY_FALLBACK if case == "G7_emergency" else "failed:ValueError"
    assert result["meta"][pr.META_STATUS] == expected
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey(case, "Global_Markets")]


def test_i7_an_oversize_receipt_is_not_sent(receipts_on, monkeypatch):
    monkeypatch.setattr(pr, "MAX_RECEIPT_BYTES", 1000)
    ctx = context(golden_body("G1_root", "Mutual_Funds"))
    result = run_golden("G1_root", "Mutual_Funds", receipts_on, opt_in(ctx))
    assert result["meta"][pr.META_STATUS] == pr.STATUS_OVERSIZE and pr.META_RECEIPT not in result["meta"]
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey("G1_root", "Mutual_Funds")]


@pytest.mark.parametrize("where", ["evidence", "e3"])
def test_i7_a_credential_in_the_receipt_refuses_it(receipts_on, monkeypatch, where):
    planted = "synthetic-provider-credential-78621"
    monkeypatch.setenv("EODHD_API_KEY", planted)
    result = golden.run_case("G1_root", "Global_Markets", receipts_on)
    if where == "e3":
        result = copy.deepcopy(result)
        for alias in ("row_objects", "items", "records", "data", "quotes"):
            result[alias][0]["top_factors"] = "echo " + planted
    session = _populated_session(passes=1)
    if where == "evidence":
        row = {**_scored_row(), "provider_note": "url?api_token=" + planted}
        session.collector.scoring(row, "canonical", scoring.compute_scores(row), session.collector.capture(row))
    out = pr.finish(result, session)
    assert out["meta"][pr.META_STATUS] == "failed:SecretInReceipt" and pr.META_RECEIPT not in out["meta"]
    assert planted not in json.dumps(out["meta"])


def test_i7_an_open_failure_never_raises(receipts_on, monkeypatch):
    def boom(*a, **k):
        raise OSError("synthetic")

    monkeypatch.setattr(pr, "worker_identity", boom)
    ctx = context(golden_body("G1_root", "Market_Leaders"))
    result = run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx))
    assert result["meta"][pr.META_STATUS] == "failed:OSError"
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey("G1_root", "Market_Leaders")]


def test_i7_http_errors_propagate_and_reset_the_collector(receipts_on, monkeypatch):
    from fastapi import HTTPException

    async def unauthorized(**kwargs):
        raise HTTPException(status_code=401, detail="Invalid token")

    monkeypatch.setattr(route, "_analysis_sheet_rows_impl_core", unauthorized)
    body = golden_body("G1_root", "Market_Leaders")
    with pytest.raises(HTTPException) as err:
        asyncio.run(route._analysis_sheet_rows_impl(make_request(opt_in(context(body))), dict(body), "", True,
                                                    None, None, None, None, "req-401"))
    assert err.value.status_code == 401
    assert pr.current() is None


# =============================================================================================================
# I8 - evidence integrity: the verifier rejects altered, duplicated, replayed, swapped and incomplete evidence
# =============================================================================================================
@pytest.fixture
def signed(receipts_on):
    ctx = context(golden_body("G1_root", "Global_Markets"))
    result = run_golden("G1_root", "Global_Markets", receipts_on, opt_in(ctx))
    return result, receipt_of(result), ctx


def test_i8_a_clean_receipt_verifies(signed):
    result, receipt, ctx = signed
    assert pr.verify(receipt, KEYS, response=result, expected=ctx, seen=set()).ok


def test_i8_an_altered_cell_is_rejected(signed):
    result, receipt, ctx = signed
    bad = copy.deepcopy(result)
    bad["row_objects"][0]["current_price"] = 1.0
    bad["rows_matrix"][0][bad["keys"].index("current_price")] = 1.0
    reasons = pr.verify(receipt, KEYS, response=bad, expected=ctx).reasons
    assert "output:rows_matrix_sha256" in reasons and "output:row_objects_sha256" in reasons


def test_i8_an_altered_matrix_with_unchanged_row_objects_is_rejected(signed):
    result, receipt, ctx = signed
    bad = copy.deepcopy(result)
    bad["rows_matrix"][2][bad["keys"].index("overall_score")] = 99.0         # the reviewer's case
    reasons = pr.verify(receipt, KEYS, response=bad, expected=ctx).reasons
    assert "output:rows_matrix_sha256" in reasons and "output:consistent" in reasons
    assert "output:envelope_sha256" in reasons


def test_i8_a_duplicated_receipt_and_a_replayed_nonce_are_rejected(signed, receipts_on):
    result, receipt, ctx = signed
    seen: set = set()
    assert pr.verify(receipt, KEYS, response=result, seen=seen).ok
    assert "replayed:receipt_id" in pr.verify(receipt, KEYS, response=result, seen=seen).reasons
    # a fresh receipt carrying the same client nonce
    again = run_golden("G1_root", "Global_Markets", receipts_on, opt_in(ctx))
    reasons = pr.verify(receipt_of(again), KEYS, response=again, seen=seen).reasons
    assert reasons == ["replayed:client_nonce"]


def test_i8_a_receipt_swapped_between_pages_or_batches_is_rejected(signed, receipts_on):
    result, receipt, ctx = signed
    other_ctx = context(golden_body("G1_root", "Market_Leaders"), batch_ordinal=3,
                        client_nonce="nonce-other-0123456789")
    other = run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(other_ctx))
    reasons = pr.verify(receipt, KEYS, response=other, expected=other_ctx).reasons
    assert "context:page" in reasons and "context:batch_ordinal" in reasons
    assert "context:request_sha256" in reasons and "output:envelope_sha256" in reasons


def test_i8_a_missing_row_is_rejected(signed):
    result, receipt, ctx = signed
    bad = copy.deepcopy(result)
    for key in ("rows", "rows_matrix", "matrix", "row_objects", "items", "records", "data", "quotes"):
        bad[key] = bad[key][:-1]
    reasons = pr.verify(receipt, KEYS, response=bad, expected=ctx).reasons
    assert "rows:count" in reasons and "output:row_count" in reasons


def test_i8_a_wrong_key_id_or_key_is_rejected(signed):
    result, receipt, ctx = signed
    assert "unknown_key_id" in pr.verify(receipt, {"other": KEY}, response=result).reasons
    assert "signature_invalid" in pr.verify(receipt, {KEY_ID: b"x" * 40}, response=result).reasons
    relabelled = {**receipt, "key_id": "other"}
    assert "signature_invalid" in pr.verify(relabelled, {"other": KEY}, response=result).reasons


def test_i8_a_wrong_request_digest_is_rejected(signed):
    result, receipt, ctx = signed
    assert "context:request_sha256" in pr.verify(receipt, KEYS, response=result,
                                                 expected={**ctx, "request_sha256": "c" * 64}).reasons
    forged = copy.deepcopy(receipt)
    forged["request"]["sha256"] = "c" * 64
    reasons = pr.verify(forged, KEYS, response=result).reasons
    assert "request_digest" in reasons and "signature_invalid" in reasons


def test_i8_altered_coverage_or_evidence_is_rejected(signed):
    result, receipt, ctx = signed
    flipped = copy.deepcopy(receipt)
    flipped["coverage"]["scorer_verifiable"] = True
    assert pr.verify(flipped, KEYS, response=result).reasons == ["signature_invalid"]
    tampered = copy.deepcopy(receipt)
    tampered["evidence"]["data"] = base64.b64encode(b"x" * 10).decode()
    reasons = pr.verify(tampered, KEYS, response=result).reasons
    assert "signature_invalid" in reasons and any(r.startswith("evidence:") for r in reasons)


# =============================================================================================================
# I9 - timing and memory budgets (amendment 1)
# =============================================================================================================
_SCORED_PAIRS: Dict[int, List[Any]] = {}


def _scored_pairs(passes: int) -> List[Any]:
    """(row, patch) pairs of a 25-row batch, pass 1 plus settlement passes, scored once by the real scorer."""
    if passes not in _SCORED_PAIRS:
        pairs = []
        for i in range(25):
            row = _scored_row(golden._symbol("Global_Markets", i), 100.0 + i)
            for p in range(passes):
                if p:
                    row = {**row, "_f7_settlement_active": True, "pass_marker": p}
                pairs.append((copy.deepcopy(row), scoring.compute_scores(row)))
        _SCORED_PAIRS[passes] = pairs
    return _SCORED_PAIRS[passes]


def _populated_session(page: str = "Global_Markets", passes: int = 5):
    """A ready session whose collector holds what a 25-row observe-mode batch reports (pass 1 + 4 settlement)."""
    body = golden_body("G1_root", page)
    session = pr.open_session(ask="v1", context_header=pr.encode_context(context(body)), raw_body=body,
                              page=page, compact=False, mode="", include_matrix_q=True, method="POST")
    assert session.ready
    for row, patch in _scored_pairs(passes):
        captured = session.collector.capture(row)
        session.collector.scoring(row, "canonical", patch, captured)
    return session


def test_i9_t1_the_off_path_adds_under_a_tenth_of_a_millisecond():
    request = make_request()
    samples = []
    for _ in range(2000):
        t = time.perf_counter()
        route._receipt_ask(request)
        samples.append(time.perf_counter() - t)
    assert statistics.mean(samples) < 0.0001 and sorted(samples)[int(len(samples) * 0.95)] < 0.0001


def test_i9_t2_build_canonicalize_and_sign_p95_under_60_ms(receipts_on):
    result = golden.run_case("G1_root", "Global_Markets", receipts_on)
    samples = []
    for _ in range(25):
        session = _populated_session()
        t = time.perf_counter()
        out = pr.finish(result, session)
        samples.append(time.perf_counter() - t)
        assert out["meta"][pr.META_STATUS] == pr.STATUS_OK
    assert sorted(samples)[math.ceil(0.95 * len(samples)) - 1] <= 0.060, samples       # nearest rank: the 24th of 25


def test_i9_m1_peak_and_m3_size(receipts_on):
    result = golden.run_case("G1_root", "Global_Markets", receipts_on)
    session = _populated_session()
    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        before = tracemalloc.get_traced_memory()[0]
        out = pr.finish(result, session)
        peak = tracemalloc.get_traced_memory()[1] - before
    finally:
        tracemalloc.stop()
    assert peak <= 8 * 1024 * 1024, peak
    size = len(pr.canonical_bytes(out["meta"][pr.META_RECEIPT]))
    assert size == session.receipt_bytes and size <= pr.MAX_RECEIPT_BYTES


class _FrozenTime:
    """The engine's clock frozen (registered CI protocol: no cache entry expires during a run); every other
    time function is the real one."""

    def __init__(self, at: float) -> None:
        self._at = at

    def time(self) -> float:
        return self._at

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


def _cache_state(engine) -> Tuple[Any, Any, str]:
    cache = engine._cache
    saved = (OrderedDict(cache._data), dict(cache._gen))
    return saved[0], saved[1], _cache_digest(engine)


def _cache_digest(engine) -> str:
    cache = engine._cache
    return pr.digest(sorted([k, ts, cache._gen.get(k)] for k, (ts, _v) in cache._data.items()))


def _restore(engine, data, gen) -> str:
    engine._cache._data = OrderedDict(data)
    engine._cache._gen = dict(gen)
    engine._single_flight._inflight.clear()
    return _cache_digest(engine)


def _served_bytes(result: Dict[str, Any]) -> bytes:
    """The response body bytes as FastAPI's default JSONResponse renders the route's result."""
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import JSONResponse
    return bytes(JSONResponse(content=jsonable_encoder(result)).body)


def _warm_engine(monkeypatch):
    monkeypatch.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    monkeypatch.setattr(de, "time", _FrozenTime(time.time()))
    frozen_mono = time.monotonic()
    monkeypatch.setattr(pr, "_mono", lambda: frozen_mono)          # the stamps' clock is frozen too
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    engine = make_engine(Counting())
    wire_engine_route(monkeypatch, engine)
    assert engine_call(body)["count"] == 25                                   # cold: scores, caches, stamps
    return engine, body


@heavy
def test_i9_t2_paired_complete_requests_on_matched_cache_states(receipts_on):
    """Amendment 1 of the budgets, T2 (CI): paired complete requests (handler call to body bytes), alternating
    order, the cache restored to one saved state before each request and its digest compared; 5 warm-up pairs,
    then 50; mean at most 150 ms and nearest-rank p95 at most 250 ms. No pair is dropped."""
    engine, body = _warm_engine(receipts_on)
    data, gen, digest0 = _cache_state(engine)
    headers = opt_in(context(body))

    def timed(opted: bool) -> Tuple[float, str, bytes]:
        state = _restore(engine, data, gen)
        # the same collector state for both requests of a pair: collected before, paused while timed
        gc.collect()
        gc.disable()
        try:
            t = time.perf_counter()
            result = engine_call(body, headers if opted else None)
            out = _served_bytes(result)
            elapsed = time.perf_counter() - t
        finally:
            gc.enable()
        if opted:                                                   # complete coverage throughout
            assert receipt_of(result)["coverage"]["cached_stamped"] == 25
        return elapsed, state, out

    added: List[float] = []
    unmatched = 0
    for i in range(55):
        first_opted = bool(i % 2)
        a = timed(first_opted)
        b = timed(not first_opted)
        opted, legacy = (a, b) if first_opted else (b, a)
        matched = opted[1] == legacy[1] == digest0
        if not matched:
            unmatched += 1
        value = (opted[0] - legacy[0]) if matched else opted[0]            # unmatched: the upper bound
        if i >= 5:
            added.append(value)
    assert unmatched == 0
    assert len(added) == 50
    p95 = sorted(added)[math.ceil(0.95 * len(added)) - 1]
    assert statistics.mean(added) <= 0.150 and p95 <= 0.250, (statistics.mean(added), p95)


@heavy
def test_i9_m1_retained_memory_on_every_one_of_300_complete_requests(receipts_on):
    """Amendment 1 of the budgets, M1: traced memory before and after every one of 300 consecutive complete
    opt-in requests (each at most 64 KiB retained) and across the run (strictly under 1 MiB), after the warm-up,
    on a cache shown unchanged across the run."""
    engine, body = _warm_engine(receipts_on)
    headers = opt_in(context(body))

    def one() -> None:
        result = engine_call(body, headers)
        assert receipt_of(result)["coverage"]["cached_stamped"] == 25    # complete coverage throughout
        _served_bytes(result)

    for _ in range(5):
        one()
    before_cache = _cache_digest(engine)
    tracemalloc.start()
    try:
        gc.collect()
        start = previous = tracemalloc.get_traced_memory()[0]
        retained: List[int] = []
        for _ in range(300):
            one()
            gc.collect()                       # after one request is the state before the next
            now = tracemalloc.get_traced_memory()[0]
            retained.append(now - previous)
            previous = now
        total = previous - start
    finally:
        tracemalloc.stop()
    assert _cache_digest(engine) == before_cache
    assert len(retained) == 300 and max(retained) <= 64 * 1024, max(retained)
    assert total < 1024 * 1024, total


def test_i9_m3_the_receipt_adds_at_most_512_kib_of_served_bytes(receipts_on):
    """M3: opted-in response bytes minus legacy response bytes for the same request, on the synthetic page at
    its largest (125 scoring events)."""
    legacy = golden.run_case("G1_root", "Global_Markets", receipts_on)
    legacy_bytes = len(_served_bytes(legacy))       # measured before finish, which attaches in place
    session = _populated_session()
    opted = pr.finish(legacy, session)
    assert opted["meta"][pr.META_STATUS] == pr.STATUS_OK
    added = len(_served_bytes(opted)) - legacy_bytes
    assert 0 < added <= 512 * 1024, added


def test_i9_m2_the_largest_stamp_stays_under_2_kib(clean_env, monkeypatch):
    monkeypatch.setattr(de, "_PR_STAMP_ON", True)
    row = _scored_row("Z" * 64, 150.0)

    async def run():
        work = copy.deepcopy(row)
        de._compute_scores_canonical_first(work)
        return work, dict(pr._PENDING.get(asyncio.current_task()) or {})

    work, pending = asyncio.run(run())
    st = pending[id(work)][1]
    assert len(pr.canonical_bytes(st)) <= pr.MAX_STAMP_BYTES
    assert st["scored"] == pr.scored_fields(work) and st["scorer_sha256"] == pr.BASELINE_SCORER_SHA256
    assert not any(str(k).startswith("_meta_scoring") for k in work)


# =============================================================================================================
# I10 - privacy: no receipt field, key, context value or input record in logs or error bodies
# =============================================================================================================
def test_i10_logs_and_error_bodies_carry_no_receipt_content(receipts_on, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    nonce = "nonce-private-0123456789"
    secrets_seen = [KEY.decode(), nonce, "20261219-private", "w" * 12]
    outputs = []
    for case in ("G1_root", "G7_emergency", "G8_compact"):
        ctx = context(golden_body(case, "Market_Leaders"), client_nonce=nonce, run_id="20261219-private",
                      writer_leg="w" * 12)
        outputs.append(run_golden(case, "Market_Leaders", receipts_on, opt_in(ctx)))
    # failure paths: a failing build, a bad context, an oversize receipt
    ctx = context(golden_body("G1_root", "Market_Leaders"), client_nonce=nonce, run_id="20261219-private",
                  writer_leg="w" * 12)
    monkeypatch.setattr(pr, "MAX_RECEIPT_BYTES", 1000)
    outputs.append(run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx)))
    monkeypatch.setattr(pr, "build_receipt", lambda *a, **k: (_ for _ in ()).throw(KeyError(nonce)))
    outputs.append(run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx)))
    outputs.append(run_golden("G1_root", "Market_Leaders", receipts_on, opt_in({**ctx, "page": "Global_Markets"})))
    text = caplog.text
    for value in secrets_seen:
        assert value not in text
    for out in outputs:
        meta = out.get("meta") or {}
        bodies = json.dumps([out.get("detail"), out.get("error"), meta.get("_engine_error"),
                             meta.get(pr.META_STATUS)])
        for value in secrets_seen:
            assert value not in bodies
        cells = json.dumps([out.get("rows_matrix"), out.get("row_objects"), out.get("rows")])
        assert "producer_receipt" not in cells and KEY.decode() not in json.dumps(out)


def test_i10_the_key_never_enters_a_receipt_or_the_configuration(receipts_on):
    ctx = context(golden_body("G1_root", "Market_Leaders"))
    receipt = receipt_of(run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx)))
    assert KEY.decode() not in json.dumps(receipt)
    assert pr.KEY_ENV not in receipt["e2"]["configuration"]["env"] and pr.KEY_ENV not in pr.CONFIG_ALLOWLIST


# =============================================================================================================
# Registered fixtures: recovery path, mixed workers, near deadline
# =============================================================================================================
def test_fixture_recovery_path_each_attempt_has_its_own_receipt(receipts_on):
    page = "Mutual_Funds"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    engine = make_engine(Counting())
    wire_engine_route(receipts_on, engine)
    first_ctx = context(body, transport_attempt=1, client_nonce="nonce-attempt-1-0123456789")
    retry_ctx = context(body, transport_attempt=2, client_nonce="nonce-attempt-2-0123456789")
    first = engine_call(body, opt_in(first_ctx))
    retry = engine_call(body, opt_in(retry_ctx))
    rc1, rc2 = receipt_of(first), receipt_of(retry)
    seen: set = set()
    assert pr.verify(rc1, KEYS, response=first, expected=first_ctx, seen=seen).ok
    assert pr.verify(rc2, KEYS, response=retry, expected=retry_ctx, seen=seen).ok
    assert rc1["context"]["transport_attempt"] == 1 and rc2["context"]["transport_attempt"] == 2
    assert rc1["receipt_id"] != rc2["receipt_id"]
    assert rc2["coverage"]["cached_unstamped"] == 25


def test_fixture_mixed_workers_each_receipt_names_its_own_worker(receipts_on, monkeypatch):
    receipts = []
    for pid, nonce in ((4101, "nonce-worker-a-0123456789"), (4102, "nonce-worker-b-0123456789")):
        monkeypatch.setattr(pr.os, "getpid", lambda pid=pid: pid)
        ctx = context(golden_body("G1_root", "Global_Markets"), client_nonce=nonce)
        receipts.append(receipt_of(run_golden("G1_root", "Global_Markets", receipts_on, opt_in(ctx))))
    a, b = receipts
    assert a["e1"]["pid"] == 4101 and b["e1"]["pid"] == 4102
    assert a["e1"]["worker_token"] != b["e1"]["worker_token"]
    assert a["e1"]["continuity"] is True and b["e1"]["continuity"] is True


def test_fixture_a_worker_change_inside_a_batch_breaks_continuity(receipts_on, monkeypatch):
    body = golden_body("G1_root", "Global_Markets")
    monkeypatch.setattr(pr.os, "getpid", lambda: 5001)
    session = pr.open_session(ask="v1", context_header=pr.encode_context(context(body)), raw_body=body,
                              page="Global_Markets", compact=False, mode="", include_matrix_q=True, method="POST")
    monkeypatch.setattr(pr.os, "getpid", lambda: 5002)
    result = golden.run_case("G1_root", "Global_Markets", receipts_on)
    receipt = pr.finish(result, session)["meta"][pr.META_RECEIPT]
    assert receipt["e1"]["continuity"] is False and "worker_continuity" in receipt["coverage"]["reasons"]


@heavy
@pytest.mark.parametrize("delay, expect_rows", [(0.03, 5), (1.5, None)])
def test_fixture_near_deadline_decisions_are_identical_on_and_off(receipts_on, monkeypatch, delay, expect_rows):
    """A batch whose provider time sits under, then over, the route's proxy timeout: same decision on and off.
    Five symbols: a cold 25-symbol batch alone takes about 0.9 s on a slow runner, so it could not sit
    reliably under the 1 s deadline; five at 0.03 s a call take about 0.25 s, and 1.5 s a call is over it."""
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page, 5), "limit": 5}
    monkeypatch.setenv("TFB_ANALYSIS_PROXY_TIMEOUT_SEC", "1.0")
    assert route._analysis_proxy_timeout_sec() == 1.0                     # the one-second deadline
    outcomes = []
    for headers in (None, opt_in(context(body))):
        engine = make_engine(Counting(), delay=delay)
        wire_engine_route(monkeypatch, engine)
        seen: List[str] = []

        async def proxy(engine=engine, seen=seen, **kwargs):
            name = kwargs.get("module_names", ("",))[0]
            if name != "routes.advanced_analysis":
                return None, {"proxy_call_outcome": "empty"}
            try:
                rows = await asyncio.wait_for(engine.get_enriched_quotes(list(body["symbols"]), page),
                                              timeout=route._analysis_proxy_timeout_sec())
            except asyncio.TimeoutError:
                seen.append("timeout")
                return None, {"proxy_call_outcome": "timeout"}
            seen.append("ok")
            return {"status": "success", "page": page, "row_objects": rows}, {"proxy_call_outcome": "ok"}

        monkeypatch.setattr(route, "_proxy_callable", proxy)
        result = pr.strip_receipt(engine_call(body, headers))
        outcomes.append((tuple(seen), result["meta"].get("dispatch"), result["status"], result["count"]))
    # the intended branch on both sides: the proxy succeeds under the deadline and times out over it
    if expect_rows is not None:
        assert outcomes[0][0] == ("ok",) and outcomes[0][1] == "external_proxy", outcomes
        assert outcomes[0][3] == expect_rows
    else:
        assert outcomes[0][0] == ("timeout",) and outcomes[0][1] != "external_proxy", outcomes
    assert outcomes[0] == outcomes[1]                  # and the same publication decision on and off


@heavy
@pytest.mark.parametrize("wait, expect", [(0.95, "ok"), (1.05, "timeout")])
def test_fixture_warm_batch_at_the_deadline_is_identical_on_and_off(receipts_on, monkeypatch, wait, expect):
    """A warmed 25-symbol batch whose proxy answers 0.95 s or 1.05 s after it is called, against the 1 s
    deadline: the same branch, dispatch, publication and scores on and off."""
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
    monkeypatch.setenv("TFB_ANALYSIS_PROXY_TIMEOUT_SEC", "1.0")
    assert route._analysis_proxy_timeout_sec() == 1.0
    outcomes = []
    for headers in (None, opt_in(context(body))):
        engine = make_engine(Counting())
        asyncio.run(engine.get_enriched_quotes(list(body["symbols"]), page))          # warm
        wire_engine_route(monkeypatch, engine)
        seen: List[str] = []

        async def proxy(engine=engine, seen=seen, **kwargs):
            name = kwargs.get("module_names", ("",))[0]
            if name != "routes.advanced_analysis":
                return None, {"proxy_call_outcome": "empty"}

            async def answer():
                await asyncio.sleep(wait)
                return await engine.get_enriched_quotes(list(body["symbols"]), page)
            try:
                rows = await asyncio.wait_for(answer(), timeout=route._analysis_proxy_timeout_sec())
            except asyncio.TimeoutError:
                seen.append("timeout")
                return None, {"proxy_call_outcome": "timeout"}
            seen.append("ok")
            return {"status": "success", "page": page, "row_objects": rows}, {"proxy_call_outcome": "ok"}

        monkeypatch.setattr(route, "_proxy_callable", proxy)
        result = pr.strip_receipt(engine_call(body, headers))
        outcomes.append((tuple(seen), result["meta"].get("dispatch"), result["status"], result["count"],
                         [(r.get("symbol"), r.get("overall_score"), r.get("recommendation"))
                          for r in result["row_objects"]]))
    assert outcomes[0][0] == (expect,), outcomes[0][:4]
    assert (outcomes[0][1] == "external_proxy") == (expect == "ok")
    assert outcomes[0] == outcomes[1]


# =============================================================================================================
# Unit tests of the module
# =============================================================================================================
def test_canonical_form_and_encoding():
    assert pr.canonical_bytes({"b": 1, "a": [1.5, "x"]}) == b'{"a":[1.5,"x"],"b":1}'
    with pytest.raises(ValueError):
        pr.canonical_bytes({"x": float("nan")})
    issues: List[str] = []
    enc = pr.encode_value({"n": float("nan"), "i": float("-inf"), "t": (1, 2), "s": {3, 1},
                           "d": __import__("decimal").Decimal("1.10"), 5: "k", "o": object()}, issues)
    assert enc["n"] == {"$float": "nan"} and enc["i"] == {"$float": "-inf"}
    assert enc["t"] == {"$tuple": [1, 2]} and enc["s"] == {"$set": [1, 3]} and enc["d"] == {"$decimal": "1.10"}
    assert enc["$key:int:5"] == "k" and enc["o"] == {"$unrepresentable": "object"}
    assert any(":key:int" in i for i in issues) and any(":object" in i for i in issues)


def test_context_round_trip_and_digest():
    body = {"page": "Market_Leaders", "symbols": ["A", "B"], "limit": 2}
    ctx = context(body)
    parsed = pr.parse_context(pr.encode_context(ctx), page="Market_Leaders", body_digest=pr.request_digest(body))
    assert parsed == ctx
    reordered = {"limit": 2, "symbols": ["A", "B"], "page": "Market_Leaders"}
    assert pr.request_digest(reordered) == pr.request_digest(body)
    assert pr.request_digest({**body, "symbols": ["B", "A"]}) != pr.request_digest(body)   # the order is bound


def test_the_allowlist_holds_no_secret_and_the_baseline_is_the_registered_scorer():
    assert pr.KEY_ENV not in pr.CONFIG_ALLOWLIST and len(set(pr.CONFIG_ALLOWLIST)) == len(pr.CONFIG_ALLOWLIST)
    ident = pr.scorer_identity()
    assert ident["version"] == "5.12.0" and ident["matches_baseline"] is True
    manifest = pr.configuration_manifest()
    assert manifest["effective"]["scoring.monthly_weights"]["matches_registered"] is True
    assert pr.digest({k: v for k, v in manifest.items() if k != "sha256"}) == manifest["sha256"]


def test_the_collector_is_closed_after_the_receipt(receipts_on):
    session = _populated_session(passes=1)
    result = golden.run_case("G1_root", "Global_Markets", receipts_on)
    pr.finish(result, session)
    n = len(session.collector.events)
    session.collector.scoring(_scored_row(), "canonical", {"overall_score": 1.0}, None)
    session.collector.cache_event("cache_hit", _scored_row())
    assert len(session.collector.events) == n


def test_counters_record_classes_only(receipts_on, monkeypatch):
    before = pr.counters()
    ctx = context(golden_body("G1_root", "Market_Leaders"))
    run_golden("G1_root", "Market_Leaders", receipts_on, opt_in(ctx))
    after = pr.counters()
    assert after.get("status:ok", 0) == before.get("status:ok", 0) + 1
    # counter names are a kind and a class, never content; the run's own new names are checked (other tests'
    # counters, such as refused stamps, may already be present in either order)
    new_names = set(after) - set(before)
    assert all(":" not in name or name.split(":", 1)[0] in ("status", "open_failed", "reset_failed",
                                                             "status_failed", "stamp_failed",
                                                             "stamp_capture_failed", "stamp_refused")
               for name in new_names)
    assert all(len(name) <= 80 and "\n" not in name for name in after)


# =============================================================================================================
# Registered after the approved registration (identity-test amendment A5: S6, S7; A11; ruling a; A1; A3)
# =============================================================================================================
SCORE_SET = {"overall_score": 64.25, "overall_score_raw": 70.1, "overall_penalty_factor": 0.9166,
             "scoring_schema_version": "s1", "scoring_recommendation_source": "canonical"}


def _s6_row(sym: str, price: float, provider: str) -> Dict[str, Any]:
    row = copy.deepcopy(SOURCE)
    row.update({"symbol": sym, "current_price": price, "data_provider": provider})
    row.update(SCORE_SET)
    return row


def _scorer_and_config() -> Tuple[Any, Any]:
    return pr.scorer_identity().get("sha256"), pr.configuration_manifest().get("sha256")


def _hit(collector: pr.Collector, cache: Any, key: str) -> Dict[str, Any]:
    async def read():
        return await cache.get_entry(key)

    value, generation = asyncio.run(read())
    collector.cache_event("cache_hit", value, key, generation)
    return value


def _classify_last(collector: pr.Collector, row: Dict[str, Any]) -> str:
    """The row classified with EVERY event of its symbol in that collector (one collector per request)."""
    scorer_sha, config_sha = _scorer_and_config()
    events = [e for e in collector.events if e.get("symbol") == pr._row_symbol(row)]
    return pr._classify(row, None, events, scorer_sha, config_sha)[0]


def _hit_alone(cache: Any, key: str) -> Tuple[pr.Collector, Dict[str, Any]]:
    """One retrieval as its own request: a fresh collector holding only that serve."""
    collector = pr.Collector(pr._now_ns())
    return collector, _hit(collector, cache, key)


@pytest.fixture
def provenance_on(clean_env):
    clean_env.setattr(de, "_PR_STAMP_ON", True)
    pr._reset_side_table()
    yield clean_env
    pr._reset_side_table()


def _write(cache: Any, key: str, row: Dict[str, Any], stamped: bool) -> None:
    """One cache write from its own task, as the engine's factory does: a stamp only when the row was scored
    with provenance on (stamped), bound by the cache to this write's generation."""
    async def task():
        if stamped:
            pr.stamp(row, dict(SCORE_SET), ("i" * 64, None))
        await cache.set(key, row)

    asyncio.run(task())


@pytest.mark.parametrize("order", ["a_then_b", "b_then_a", "a_while_b_live", "b_after_ttl", "b_after_cap",
                                   "b_rewritten"])
def test_s6_equal_scores_never_borrow_another_entrys_stamp(provenance_on, monkeypatch, order):
    """Q2 / S6: two entries with identical scored fields, different provider profiles and input prices; A is
    unstamped, B stamped. A is never cached_stamped; B only while its own stamp lives on its own entry."""
    cache = de.MultiLevelCache(ttl_seconds=30)
    a_row = _s6_row("ZQS6.US", 101.0, "eodhd")
    b_row = _s6_row("ZQS6.US", 87.5, "yahoo")
    key_a = de._make_cache_key("ZQS6.US", "Global_Markets", "profile-a")
    key_b = de._make_cache_key("ZQS6.US", "Global_Markets", "profile-b")
    assert key_a != key_b and pr.scored_fields(a_row) == pr.scored_fields(b_row)
    clock = [1000.0]
    monkeypatch.setattr(pr, "_mono", lambda: clock[0])         # frozen before both writes
    if order == "b_then_a":
        _write(cache, key_b, b_row, stamped=True)
        _write(cache, key_a, a_row, stamped=False)
    else:
        _write(cache, key_a, a_row, stamped=False)
        _write(cache, key_b, b_row, stamped=True)
    assert pr.lookup_stamp(key_b, cache._gen[key_b]) is not None    # B has a live stamp of its own
    if order in ("a_then_b", "b_then_a", "a_while_b_live"):
        ca, a_served = _hit_alone(cache, key_a)
        assert _classify_last(ca, a_served) == "cached_unstamped" and ca.events[0]["stamp"] is None
        cb, b_served = _hit_alone(cache, key_b)
        # B's live stamp belongs to B's generation only, and resolves B
        assert _classify_last(cb, b_served) == "cached_stamped"
        ca2, a_again = _hit_alone(cache, key_a)
        assert _classify_last(ca2, a_again) == "cached_unstamped"
        # A and B served in ONE request: two serves with different evidence never resolve
        both = pr.Collector(pr._now_ns())
        _hit(both, cache, key_a)
        served = _hit(both, cache, key_b)
        assert _classify_last(both, served) == "unresolved"
        return
    if order == "b_after_ttl":
        clock[0] = 10 ** 9                                   # past twice the cache window
    elif order == "b_after_cap":
        monkeypatch.setattr(pr, "MAX_SIDE_TABLE_ENTRIES", 3)
        for i in range(5):
            _write(cache, de._make_cache_key("ZQS6F%d.US" % i, "Global_Markets", "p"),
                   _s6_row("ZQS6F%d.US" % i, 50.0 + i, "eodhd"), stamped=True)
    elif order == "b_rewritten":
        _write(cache, key_b, _s6_row("ZQS6.US", 87.5, "yahoo"), stamped=False)   # a newer, unstamped entry
    collector, b_served = _hit_alone(cache, key_b)
    assert _classify_last(collector, b_served) == "cached_unstamped"
    assert collector.events[-1]["stamp"] is None


def test_s6_a_stamped_entry_resolves_to_its_own_generation(provenance_on, monkeypatch):
    monkeypatch.setattr(pr, "_mono", lambda: 1.0)
    cache = de.MultiLevelCache(ttl_seconds=30)
    b_row = _s6_row("ZQS6B.US", 87.5, "yahoo")
    key_b = de._make_cache_key("ZQS6B.US", "Global_Markets", "profile-b")
    _write(cache, key_b, b_row, stamped=True)
    collector, served = _hit_alone(cache, key_b)
    event = collector.events[-1]
    assert event["generation"] == cache._gen[key_b] and event["stamp"]["scored"] == pr.scored_fields(b_row)
    assert _classify_last(collector, served) == "cached_stamped"
    assert not any(str(k).startswith("_meta_scoring") for k in served)       # nothing in the row


def test_s6_a_stamp_whose_row_changed_before_caching_is_never_bound(provenance_on):
    cache = de.MultiLevelCache(ttl_seconds=30)
    row = _s6_row("ZQS6C.US", 90.0, "eodhd")
    key = de._make_cache_key("ZQS6C.US", "Global_Markets", "p")

    async def task():
        pr.stamp(row, dict(SCORE_SET), ("i" * 64, None))
        row["overall_score"] = None                                           # e.g. a holdback after scoring
        await cache.set(key, row)

    asyncio.run(task())
    assert pr.lookup_stamp(key, cache._gen[key]) is None
    assert pr.counters().get("stamp_stale_at_write", 0) >= 1


def _transition_scorer(monkeypatch, kind: str) -> None:
    """A synthetic scoring transition (ChatGPT's S7 reproduction): pass 1 publishes 71.75, every settlement
    pass 81.00; or a constant patch, so settlement changes nothing."""
    real = de._scoring_compute_scores
    first: Dict[str, Any] = {}

    def fake(row):
        if not first:
            first.update(dict(real(row)))
        patch = copy.deepcopy(first)
        if kind == "transition":
            v = 81.0 if row.get("_f7_settlement_active") else 71.75
            patch["overall_score"] = v
            patch["overall_score_raw"] = v
        return patch

    monkeypatch.setattr(de, "_scoring_compute_scores", fake)


@pytest.mark.parametrize("mode, scope, kind, expected_score, expected_choice", [
    ("observe", None, "transition", 71.75, pr.CHOICE_PASS1),
    ("enforce", "Market_Leaders", "transition", 71.75, pr.CHOICE_PASS1),     # out of scope: as observe
    ("enforce", None, "transition", 81.0, pr.CHOICE_SETTLED),
    ("observe", None, "constant", None, pr.CHOICE_PASS1),
    ("enforce", None, "constant", None, pr.CHOICE_PASS1),
])
def test_s7_the_recorded_publication_choice_selects_the_pass(clean_env, mode, scope, kind, expected_score,
                                                              expected_choice):
    clean_env.setenv("TFB_SCORING_SETTLE", mode)
    if scope:
        clean_env.setenv("TFB_SCORING_SETTLE_PAGES", scope)
    _transition_scorer(clean_env, kind)
    row = _scored_row(price=118.0)
    collector = pr.Collector(pr._now_ns())
    token = pr._COLLECTOR.set(collector)
    try:
        de._compute_scores_canonical_first(row)
        de._apply_phase_dd_enhancements(row)
        published = de._f7_settle_pass(row, "ZQI01.US", "Global_Markets")
        collector.served_fresh(published)                   # what the factory then serves (by lineage)
    finally:
        pr._COLLECTOR.reset(token)
    tags = [p for p in de._mpc_warning_parts(published) if p.startswith("f7_settle")]
    choices = [e for e in collector.events if e["kind"] == "settle_choice"]
    assert [c["choice"] for c in choices] == [expected_choice]
    scorer_sha, config_sha = _scorer_and_config()
    cls, conflicts, _seqs, evidence_seq = pr._classify(published, None, collector.events, scorer_sha, config_sha)
    # the selection is under test; the synthetic substitute scorer itself can never prove baseline execution (E2)
    assert cls == "scored_here" and "scorer_callable_not_baseline" in conflicts
    evidence = next(e for e in collector.events if e.get("seq") == evidence_seq)
    if expected_score is not None:
        assert published["overall_score"] == expected_score
    if kind == "transition" and mode == "observe":
        assert tags and "81" in tags[0]                     # the tag shows the shadow's final pass, not the published
    if kind == "constant":
        assert not tags
        # several scoring calls produced equal scores; the choice still selects pass 1
        equal = [e for e in collector.events if e.get("kind") == "score" and e.get("written") == evidence["written"]]
        assert len(equal) >= 2
    if expected_choice == pr.CHOICE_PASS1:
        assert evidence["settlement_active"] is False and evidence["settle_index"] == 0
    else:
        assert evidence["run_role"] == "published" and evidence["run_pass"] == choices[0]["run_pass"]


def test_s7_a_holdback_published_with_a_score_is_unresolved():
    collector = pr.Collector(pr._now_ns())
    row = _s6_row("ZQS7.US", 100.0, "eodhd")
    seq = collector.scoring(row, "canonical", dict(SCORE_SET), ("i" * 64, None))
    collector.written(seq, row)
    collector.settle_choice(row, pr.CHOICE_HOLDBACK)
    scorer_sha, config_sha = _scorer_and_config()
    assert pr._classify(row, None, collector.events, scorer_sha, config_sha)[0] == "unresolved"


def test_a5_two_serves_with_different_evidence_are_ambiguous():
    """The same symbol served twice in one request, from two differently scored objects with identical scores
    and price: values cannot tell which was published, so the row is unresolved."""
    collector = pr.Collector(pr._now_ns())
    row = _s6_row("ZQA5.US", 100.0, "eodhd")
    for inp in ("a" * 64, "b" * 64):
        obj = dict(row)
        seq = collector.scoring(obj, "canonical", dict(SCORE_SET), (inp, None))
        collector.written(seq, obj)
        collector.served_fresh(obj)
    scorer_sha, config_sha = _scorer_and_config()
    cls, conflicts, _s, ev = pr._classify(row, None, collector.events, scorer_sha, config_sha)
    assert cls == "unresolved" and "ambiguous_serves" in conflicts and ev is None


def test_a5_a_row_scored_but_never_served_is_unresolved():
    collector = pr.Collector(pr._now_ns())
    row = _s6_row("ZQA5B.US", 100.0, "eodhd")
    seq = collector.scoring(row, "canonical", dict(SCORE_SET), ("a" * 64, None))
    collector.written(seq, row)
    scorer_sha, config_sha = _scorer_and_config()
    assert pr._classify(row, None, collector.events, scorer_sha, config_sha)[:2] == ("unresolved", ["no_serve"])


# --- A11: the complete effective request ----------------------------------------------------------------------
def _expected_request(body: Dict[str, Any], query: bytes, shape: str = "legacy") -> Dict[str, Any]:
    """What the caller computes from what it sent: the same merge and digests (PR2's sync does this)."""
    request = make_request(query=query)
    merged = route._merge_body_with_query(route._without_response_shape(body), request)
    eff, refused = pr.effective_request(merged, mode="", include_matrix_q=True, response_shape=shape)
    assert refused is None
    return {"effective_sha256": pr.digest(eff), "query_sha256": pr.query_digest(query),
            "sha256": pr.request_digest(body)}


def test_a11_same_body_different_query_binds_different_requests(receipts_on):
    case, page = "G1_root", "Market_Leaders"
    body = golden_body(case, page)
    ctx = context(body)
    qa, qb = b"horizon_days=30&min_roi=0.05", b"horizon_days=90&min_roi=0.10"
    ra = run_golden(case, page, receipts_on, opt_in(ctx), query=qa)
    rb = run_golden(case, page, receipts_on, opt_in(ctx), query=qb)
    rca, rcb = receipt_of(ra), receipt_of(rb)
    ea, eb = _expected_request(body, qa), _expected_request(body, qb)
    assert ea["effective_sha256"] != eb["effective_sha256"]
    assert rca["request"]["effective"]["merged"]["horizon_days"] == "30"
    assert pr.verify(rca, KEYS, response=ra, expected=ctx, expected_request=ea).ok
    assert pr.verify(rcb, KEYS, response=rb, expected=ctx, expected_request=eb).ok
    wrong = pr.verify(rca, KEYS, response=ra, expected=ctx, expected_request=eb)
    assert not wrong.ok and "request:effective_sha256" in wrong.reasons


def test_a11_a_body_value_the_query_cannot_override(receipts_on):
    case, page = "G1_root", "Market_Leaders"
    body = {**golden_body(case, page), "horizon_days": 30}
    ctx = context(body)
    qa, qb = b"horizon_days=90", b"horizon_days=180"
    ra = run_golden(case, page, receipts_on, opt_in(ctx), query=qa, extra_body={"horizon_days": 30})
    rb = run_golden(case, page, receipts_on, opt_in(ctx), query=qb, extra_body={"horizon_days": 30})
    rca, rcb = receipt_of(ra), receipt_of(rb)
    ea, eb = _expected_request(body, qa), _expected_request(body, qb)
    assert ea["effective_sha256"] == eb["effective_sha256"] and ea["query_sha256"] != eb["query_sha256"]
    assert rca["request"]["effective_sha256"] == rcb["request"]["effective_sha256"]
    assert pr.verify(rca, KEYS, expected=ctx, expected_request=ea).ok
    wrong = pr.verify(rca, KEYS, expected=ctx, expected_request=eb)
    assert not wrong.ok and wrong.reasons == ["request:query_sha256"]


def test_a11_a_header_authenticated_request_with_an_unused_query_token(receipts_on, caplog):
    caplog.set_level(logging.DEBUG)
    case, page = "G1_root", "Market_Leaders"
    secret = "querytoken-0123456789-private"
    ctx = context(golden_body(case, page))
    result = run_golden(case, page, receipts_on, {**opt_in(ctx), "X-APP-TOKEN": "header-auth"},
                        query=("token=" + secret).encode())
    meta = result["meta"]
    assert meta[pr.META_STATUS] == pr.STATUS_CREDENTIAL_IN_QUERY and pr.META_RECEIPT not in meta
    assert golden.digest(pr.strip_receipt(result)) == golden.GOLDEN[gkey(case, page)]
    assert secret not in json.dumps(result, default=str)
    assert secret not in caplog.text and secret not in json.dumps(pr.counters())


@pytest.mark.parametrize("query, extra, expected", [
    (b"foo=1", None, pr.STATUS_QUERY_KEY),
    (b"limit=1&limit=2", None, pr.STATUS_QUERY_REPEATED),
    (b"X-API-Key=abcdefgh", None, pr.STATUS_CREDENTIAL_IN_QUERY),
    (b"", {"token": "body-secret-0123456789"}, pr.STATUS_CREDENTIAL_IN_BODY),
    (b"", {"unlisted_key": 1}, pr.STATUS_REQUEST_KEY),
    (b"", {"min_roi": float("nan")}, pr.STATUS_REQUEST_VALUE),
])
def test_a11_unsupported_forms_get_a_status_only(receipts_on, query, extra, expected):
    case, page = "G1_root", "Market_Leaders"
    body = {**golden_body(case, page), **(extra or {})}
    try:
        ctx = context(body)
    except ValueError:                                     # a NaN body has no digest: the caller cannot bind it
        ctx = context(golden_body(case, page), request_sha256="0" * 64)
    result = run_golden(case, page, receipts_on, opt_in(ctx), query=query, extra_body=extra)
    meta = result["meta"]
    assert meta[pr.META_STATUS] == expected and pr.META_RECEIPT not in meta
    assert "body-secret-0123456789" not in json.dumps(result, default=str)


def test_a11_repeated_symbol_keys_are_allowed():
    assert pr.check_query([("symbols", "ZQ1.US"), ("symbols", "ZQ2.US"), ("page", "Global_Markets")]) is None
    assert pr.check_query([("page", "a"), ("page", "b")]) == pr.STATUS_QUERY_REPEATED


# --- ruling (a): the legacy envelope is checked before the compact cut ----------------------------------------
def test_ruling_a_an_inconsistent_legacy_envelope_fails_the_compact_receipt(receipts_on, monkeypatch):
    real = route._compact_market_objects
    seen: Dict[str, Any] = {}

    def tamper_then_compact(envelope):
        seen["legacy"] = envelope
        return real(envelope)

    real_check = pr.check_before_compaction

    def check_tampered(session, result):
        bad = copy.deepcopy(result)
        if bad.get("row_objects"):
            bad["row_objects"][0] = {**bad["row_objects"][0], "overall_score": -1}
        real_check(session, bad)

    monkeypatch.setattr(route, "_compact_market_objects", tamper_then_compact)
    monkeypatch.setattr(pr, "check_before_compaction", check_tampered)
    ctx = context(golden_body("G8_compact", "Global_Markets"))
    result = run_golden("G8_compact", "Global_Markets", receipts_on, opt_in(ctx))
    rc = receipt_of(result)
    assert rc["output"]["pre_compaction"]["consistent"] is False
    assert rc["output"]["consistent"] is False and "pre_compaction" in rc["output"]["inconsistencies"]
    assert "output_inconsistent" in rc["coverage"]["reasons"]
    assert pr.verify(rc, KEYS, response=result).ok                  # the receipt honestly signs the failure


def test_ruling_a_a_consistent_compact_receipt_records_the_check(receipts_on):
    ctx = context(golden_body("G8_compact", "Global_Markets"))
    result = run_golden("G8_compact", "Global_Markets", receipts_on, opt_in(ctx))
    rc = receipt_of(result)
    assert rc["output"]["shape"] == "market-objects.v1"
    assert rc["output"]["pre_compaction"]["checked"] is True and rc["output"]["consistent"] is True
    assert pr.verify(rc, KEYS, response=result, expected=ctx).ok


# --- A3: I1 through the HTTP endpoint with the flag on -------------------------------------------------------
@pytest.mark.parametrize("page", golden.PAGES)
@pytest.mark.parametrize("case", golden.CASES)
def test_a3_http_bytes_are_unchanged_with_the_flag_on(receipts_on, case, page):
    body = golden.http_case(case, page, receipts_on)
    assert hashlib.sha256(body).hexdigest() == golden.GOLDEN_HTTP[gkey(case, page)]


def test_a3_http_bytes_are_unchanged_with_provenance_on(provenance_on):
    provenance_on.setenv(pr.FLAG_ENV, "on")
    for case in ("G1_root", "G8_compact"):
        body = golden.http_case(case, "Global_Markets", provenance_on)
        assert hashlib.sha256(body).hexdigest() == golden.GOLDEN_HTTP[gkey(case, "Global_Markets")]


# --- A5: metadata isolation on every output surface, provenance on --------------------------------------------
def _no_provenance(obj: Any) -> bool:
    text = json.dumps(obj, default=str)
    return "_meta_scoring" not in text and "scoring_provenance" not in text and '"generation"' not in text


def test_a5_no_provenance_field_on_any_surface(provenance_on):
    provenance_on.setenv(pr.FLAG_ENV, "on")
    provenance_on.setenv(pr.KEY_ENV, KEY.decode())
    provenance_on.setenv(pr.KEY_ID_ENV, KEY_ID)
    page = "Global_Markets"
    syms = engine_symbols(page, 5)
    engine = make_engine(Counting())
    wire_engine_route(provenance_on, engine)
    body = {"page": page, "symbols": syms, "limit": 5}
    legacy = engine_call(body)
    compact = engine_call({**body, "response_shape": route.RESPONSE_SHAPE_COMPACT})
    opted = engine_call(body, opt_in(context(body)))
    quotes = asyncio.run(engine.get_enriched_quotes(syms, page))
    one = asyncio.run(engine.get_enriched_quote(syms[0], page))
    one_dict = one.model_dump() if hasattr(one, "model_dump") else dict(getattr(one, "__dict__", {}))
    cache_values = [v for _ts, v in engine._cache._data.values()]
    snapshots = list(getattr(engine, "_page_snapshots", {}).values()) + \
        list(getattr(engine, "_symbol_snapshots", {}).values())
    for surface in (legacy, compact, pr.strip_receipt(opted), quotes, one_dict, cache_values, snapshots):
        assert _no_provenance(surface)
    assert receipt_of(opted)["coverage"]["rows"] == 5


# --- A5: S1-S5 on the engine's sheet-rows merge path (workbook rows, snapshot fill, live overwrite) ----------
OLD_SCORES = {"overall_score": 33.33, "overall_score_raw": 36.0, "overall_penalty_factor": 0.9258,
              "scoring_schema_version": "old", "scoring_recommendation_source": "canonical"}


def _merge_path_engine(quote_mode: str, snapshot: str):
    """The real get_sheet_rows external-rows path: workbook rows without scores, a same-page snapshot or a
    cross-page best snapshot carrying an old score, and a live quote that fails, has no score, or is fresh."""
    page = "Global_Markets"
    syms = engine_symbols(page, 3)
    engine = make_engine(Counting())
    engine._bind_rows_reader = lambda: object()

    async def ext_reader(reader, sheet, limit=2000, offset=0):
        return [{"symbol": s, "name": "Synthetic %s" % s} for s in syms]

    engine._get_rows_from_external_reader = ext_reader
    old = {**SOURCE, **OLD_SCORES, "current_price": 77.0}
    if snapshot == "same_page":
        for s in syms:
            engine._symbol_snapshots[(page, de.normalize_symbol(s))] = {**old, "symbol": s}
    elif snapshot == "cross_page":
        async def best(sym):
            return {**old, "symbol": sym}
        engine._get_best_snapshot_row = best
    real_quotes = engine.get_enriched_quotes
    if quote_mode == "failed":
        async def quotes(symbols, page=""):
            raise RuntimeError("synthetic refresh failure")
        engine.get_enriched_quotes = quotes
    elif quote_mode == "no_score":
        async def quotes(symbols, page=""):
            # a fresh price, but the fresh row carries no score (and no scoring ran for it)
            return [{"symbol": s, "current_price": 150.0, "data_provider": "eodhd"} for s in symbols]
        engine.get_enriched_quotes = quotes
    del real_quotes
    return engine, page, syms


def _stable(row: Dict[str, Any]) -> Dict[str, Any]:
    """A published row without its wall-clock fields (the fetch time and its warning part)."""
    out = {k: v for k, v in drop_clock(row).items() if k not in ("last_updated_utc", "last_updated_riyadh")}
    if isinstance(out.get("warnings"), str):
        out["warnings"] = "; ".join(p for p in out["warnings"].split("; ")
                                    if not p.startswith("acquisition_acquired_at:"))
    return out


def _merge_path_run(engine, page, collector):
    token = pr._COLLECTOR.set(collector)
    try:
        return asyncio.run(engine.get_sheet_rows(page, limit=3, body={}))
    finally:
        pr._COLLECTOR.reset(token)


@pytest.mark.parametrize("case, quote_mode, snapshot, expected", [
    ("S1", "failed", "same_page", "unresolved"),
    ("S2", "failed", "cross_page", "unresolved"),
    ("S3", "no_score", "same_page", "unresolved"),
    ("S4", "fresh", "same_page", "scored_here"),
])
def test_a5_s1_to_s4_the_published_score_resolves_on_the_merge_path(clean_env, case, quote_mode, snapshot,
                                                                     expected):
    engine_off, page, syms = _merge_path_engine(quote_mode, snapshot)
    off = _merge_path_run(engine_off, page, None)
    engine_on, _p, _s = _merge_path_engine(quote_mode, snapshot)
    collector = pr.Collector(pr._now_ns())
    on = _merge_path_run(engine_on, page, collector)
    rows_off = [_stable(r) for r in (off.get("row_objects") or off.get("rows") or [])]
    rows_on = [_stable(r) for r in (on.get("row_objects") or on.get("rows") or [])]
    assert rows_off == rows_on and len(rows_on) == 3                      # identical on and off
    scorer_sha, config_sha = _scorer_and_config()
    for row in (on.get("row_objects") or on.get("rows")):
        events = [e for e in collector.events if e.get("symbol") == pr._row_symbol(row)]
        cls = pr._classify(row, None, events, scorer_sha, config_sha)[0]
        if case in ("S1", "S2", "S3"):
            assert row.get("overall_score") == OLD_SCORES["overall_score"]     # the old score was published
            if case == "S3":
                assert row.get("current_price") == 150.0                         # beside a fresh price
        else:
            assert row.get("overall_score") != OLD_SCORES["overall_score"]
        assert cls == expected, (case, cls)


def test_a5_s5_a_stamp_after_the_rows_score_changed_never_resolves(provenance_on, monkeypatch):
    monkeypatch.setattr(pr, "_mono", lambda: 1.0)
    cache = de.MultiLevelCache(ttl_seconds=30)
    row = _s6_row("ZQS5.US", 90.0, "eodhd")
    key = de._make_cache_key("ZQS5.US", "Global_Markets", "p")
    _write(cache, key, row, stamped=True)
    row["overall_score"] = 12.5                         # the cached object's score changes in place after stamping
    collector, served = _hit_alone(cache, key)
    cls = _classify_last(collector, served)
    assert cls in ("unresolved", "cached_unstamped") and cls != "cached_stamped"


# --- A6: I5 with a fake HTTP transport beneath the real provider modules --------------------------------------
def _a6_symbol_index(sym: str) -> int:
    digits = "".join(c for c in sym if c.isdigit())
    return int(digits or "0")


class _A6Transport:
    """Scripted EODHD answers beneath the real provider: a transient 429 on the first attempt of every fifth
    symbol and a transient 503 on the first attempt of every seventh, so the provider's own retries run."""

    def __init__(self) -> None:
        self.attempts: Dict[str, int] = {}

    def __call__(self, request: Any) -> Any:
        import httpx
        path = request.url.path
        endpoint, _, sym = path.rpartition("/")
        endpoint = endpoint.rsplit("/", 1)[-1]
        key = "%s:%s" % (endpoint, sym)
        n = self.attempts.get(key, 0) + 1
        self.attempts[key] = n
        i = _a6_symbol_index(sym)
        if n == 1 and i % 5 == 0:
            return httpx.Response(429, json={"message": "rate limit"})
        if n == 1 and i % 7 == 0:
            return httpx.Response(503, text="unavailable")
        price = 100.0 + (i % 40)
        return httpx.Response(200, json={
            "code": sym, "timestamp": 1766145600, "gmtoffset": 0, "open": price - 0.5, "high": price + 1.0,
            "low": price - 1.0, "close": price, "volume": 1000000, "previousClose": price - 1.0, "change": 1.0,
            "change_p": round(100.0 / (price - 1.0), 4)})


def _a6_engine(monkeypatch, counter: Counting, transport: _A6Transport):
    """make_engine with the REAL EODHD provider module and httpx beneath a mock transport."""
    import httpx
    from core.providers import eodhd_provider as ep
    engine = make_engine(counter)
    engine._fetch_patch = de.DataEngineV5._fetch_patch.__get__(engine)          # the real provider call
    real_client = getattr(httpx.AsyncClient, "_a6_real", httpx.AsyncClient)   # never a factory of a prior run
    mock = httpx.MockTransport(transport)

    def client_factory(*args, **kwargs):
        kwargs.pop("http2", None)
        kwargs["transport"] = mock
        return real_client(*args, **kwargs)

    client_factory._a6_real = real_client

    clients: List[Any] = []
    real_init = ep.EODHDClient.__init__

    def counting_init(self, *a, **k):
        real_init(self, *a, **k)
        clients.append(self)

    monkeypatch.setattr(ep.httpx, "AsyncClient", client_factory)
    monkeypatch.setattr(ep.EODHDClient, "__init__", counting_init)
    monkeypatch.setattr(ep, "_HEALTH", None)
    monkeypatch.setattr(ep, "_INSTANCE", None)
    monkeypatch.setattr(ep, "_INSTANCE_LOOP", None)
    real_sleep = asyncio.sleep

    async def no_wait(delay=0, *a, **k):
        await real_sleep(0)

    monkeypatch.setattr(ep.asyncio, "sleep", no_wait)
    monkeypatch.setattr(ep.random, "uniform", lambda a, b: 0.0)
    return engine, clients, ep


def _a6_sync(monkeypatch, opted_in: bool) -> Dict[str, Any]:
    monkeypatch.setenv("EODHD_API_KEY", "synthetic-eodhd-key-for-a6-tests")
    monkeypatch.setenv("EODHD_RATE_LIMIT_RPS", "0")
    monkeypatch.setenv("EODHD_RETRY_BASE_DELAY", "0")
    monkeypatch.setenv("TFB_EODHD_DAILY_BUDGET", "1000000000")
    monkeypatch.setenv("TFB_EODHD_ENGINE_PATCH_BIND", "1")
    counter = Counting()
    transport = _A6Transport()
    engine, clients, ep = _a6_engine(monkeypatch, counter, transport)
    wire_engine_route(monkeypatch, engine)
    for sweep in ("cold", "warm"):
        for ordinal, page in enumerate(MARKET_PAGES):
            body = {"page": page, "symbols": engine_symbols(page), "limit": 25}
            headers = opt_in(context(body, batch_ordinal=ordinal, client_nonce="nonce-a6-%s-%s-0123456789" % (
                sweep, ordinal))) if opted_in else None
            result = engine_call(body, headers)
            assert result["count"] == 25
            if opted_in:
                assert result["meta"][pr.META_STATUS] == pr.STATUS_OK
    stats = asyncio.run(ep.get_provider_stats())
    breaker = {k: stats.get(k) for k in ("circuit_state", "consecutive_auth_errors", "consecutive_ip_blocks",
                                         "last_failure_class", "session_stats")}
    attempts = dict(transport.attempts)
    return {
        "http_attempts": attempts,
        "retries": sum(n - 1 for n in attempts.values()),
        "quota_units": sum(float(getattr(c, "_budget_used", 0.0)) for c in clients),
        "breaker": breaker,
        "engine": dict(counter.counts),
    }


@heavy
def test_i5_a6_retries_quota_breaker_and_cache_are_identical_on_and_off(receipts_on):
    """Identity-test amendment A6: beneath the real EODHD provider, scripted transient 429 and 503 answers;
    over a four-page sync, cold then warm: HTTP attempts per endpoint and symbol, retries, the provider's own
    quota accounting, circuit-breaker state, cache hits, misses and writes, and single-flight leads and joins
    are identical on and off."""
    off = _a6_sync(receipts_on, opted_in=False)
    on = _a6_sync(receipts_on, opted_in=True)
    assert off["retries"] > 0 and off["quota_units"] >= len(off["http_attempts"])
    assert any(k.startswith("real-time:") for k in off["http_attempts"])
    assert on == off


# --- A7 (PR1's part): a request that fails before its response builds no receipt; its collector is empty -----
def _capture_sessions(monkeypatch) -> Tuple[List[Any], List[int]]:
    sessions: List[Any] = []
    built: List[int] = []
    real_open, real_build = pr.open_session, pr.build_receipt

    def opening(**kw):
        s = real_open(**kw)
        sessions.append(s)
        return s

    def building(*a, **k):
        built.append(1)
        return real_build(*a, **k)

    monkeypatch.setattr(pr, "open_session", opening)
    monkeypatch.setattr(pr, "build_receipt", building)
    return sessions, built


def test_a7_a_cancelled_request_builds_no_receipt_and_leaves_an_empty_collector(receipts_on, monkeypatch):
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page, 5), "limit": 5}
    engine = make_engine(Counting(), delay=0.2)
    wire_engine_route(monkeypatch, engine)
    sessions, built = _capture_sessions(monkeypatch)

    async def run():
        task = asyncio.ensure_future(route_call(body, opt_in(context(body))))
        await asyncio.sleep(0.05)                                  # inside the providers' fetch
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        return pr.current()

    assert asyncio.run(run()) is None
    assert len(sessions) == 1 and sessions[0].ready is False and built == []
    collector = sessions[0].collector
    assert collector.closed and not collector.events and not collector.inputs and not collector.outputs


def test_a7_an_exception_builds_no_receipt_and_leaves_an_empty_collector(receipts_on, monkeypatch):
    page = "Global_Markets"
    body = {"page": page, "symbols": engine_symbols(page, 3), "limit": 3}
    engine = make_engine(Counting())
    wire_engine_route(monkeypatch, engine)
    sessions, built = _capture_sessions(monkeypatch)
    real_serve = route._analysis_sheet_rows_serve

    async def serve_then_fail(**kwargs):
        await real_serve(**kwargs)                                  # scoring events are recorded first
        raise KeyboardInterrupt("synthetic interruption")            # not an Exception: past the fallback

    monkeypatch.setattr(route, "_analysis_sheet_rows_serve", serve_then_fail)
    with pytest.raises(KeyboardInterrupt):
        engine_call(body, opt_in(context(body)))
    assert built == [] and sessions[0].ready is False
    assert not sessions[0].collector.events and not sessions[0].collector.inputs
    assert pr.current() is None


def test_a7_a_client_disconnect_before_the_body_builds_nothing(receipts_on, monkeypatch):
    """Through the ASGI endpoint: the client disconnects before sending its body. The request never reaches
    the handler, so no session is opened, no receipt is built and nothing is recorded."""
    from fastapi import FastAPI
    body, _rid = golden.prepare_case("G1_root", "Market_Leaders", monkeypatch)
    sessions, built = _capture_sessions(monkeypatch)
    app = FastAPI()
    app.include_router(route.router)
    headers = [(k.lower().encode(), v.encode()) for k, v in opt_in(context(body)).items()]
    headers.append((b"content-type", b"application/json"))
    sent: List[Dict[str, Any]] = []

    async def receive():
        return {"type": "http.disconnect"}

    async def send(message):
        sent.append(message)

    scope = {"type": "http", "method": "POST", "path": "/v1/analysis/sheet-rows", "raw_path": b"/v1/analysis/sheet-rows",
             "query_string": b"", "headers": headers, "http_version": "1.1", "scheme": "http",
             "server": ("test", 80), "client": ("test", 1), "root_path": ""}
    async def receive_body():
        return {"type": "http.request", "body": json.dumps(body).encode(), "more_body": False}

    asyncio.run(app(scope, receive_body, send))                    # the same request with its body is served
    assert len(sessions) == 1 and sessions[0].ready and built == [1]
    sessions.clear()
    built.clear()
    sent.clear()
    try:
        asyncio.run(app(scope, receive, send))
    except Exception:
        pass                                                          # the framework's own disconnect handling
    assert sessions == [] and built == []
    assert not any(pr.META_RECEIPT.encode() in m.get("body", b"") for m in sent if m.get("type") == "http.response.body")


# --------------------------------------------------------------------------
# M1: the streamed canonical form is the canonical form
# --------------------------------------------------------------------------
def test_streamed_canonical_form_is_byte_identical():
    """digest() and the evidence records stream the canonical form in parts (large strings in slices, large
    containers member by member); joined, the parts are canonical_bytes exactly, for any JSON value."""
    import random

    rng = random.Random(20261219)
    pieces = ["a", "Z9 ", '"', "\\", "\n", "\t", "/", "\u0641\u0645\u062b", "\u6771\u4eac", "\U0001F600", "\x01",
              "\u00e9", "\ud800"]

    def text(n):
        unit = "".join(rng.choice(pieces) for _ in range(8))
        return (unit * (n // len(unit) + 1))[:n]

    def value(depth):
        k = rng.random()
        if depth >= 3 or k < 0.35:
            return rng.choice([None, True, False, rng.randint(-10 ** 15, 10 ** 15), rng.random() * 1e6,
                               -0.0, 1e-300, text(rng.randint(0, 30))])
        if k < 0.5:
            return text(rng.choice([5, 33_000, 70_000, 140_001]))
        if k < 0.75:
            return [value(depth + 1) for _ in range(rng.randint(0, 6))]
        return {text(rng.randint(1, 6)): value(depth + 1) for _ in range(rng.randint(0, 6))}

    cases = [value(0) for _ in range(80)]
    cases.append({"rows": [{"k%d" % j: "\u0641" * 3000 for j in range(12)} for _ in range(30)],
                  "tuple": ("a", 1, 2.5), "empty": {}, "list": []})
    cases.append({"note": "x" * 3_100_000, "n": 1})
    for case in cases:
        assert b"".join(pr._canonical_iter(case)) == pr.canonical_bytes(case)
        assert pr.digest(case) == pr.sha256_hex(pr.canonical_bytes(case))
    key, data, size = pr._digest_and_bytes(cases[-1], pr.MAX_RECORD_RAW_BYTES)
    assert data is None and size == len(pr.canonical_bytes(cases[-1])) and key == pr.digest(cases[-1])
    # the scorer input is encoded while streamed: the same bytes as encode_value, the same unreplayable verdict
    from decimal import Decimal

    inputs = cases[:20] + [
        {"history": [{"close": i} for i in range(45_000)], "n": float("nan"), 5: "k", "s": {1, 2},
         "t": tuple(range(3_000)), "d": Decimal("1.5"), "when": __import__("datetime").date(2026, 1, 1)},
        {"deep": [[[{"a": (1, 2.5, float("inf"))}] * 3_000]]},
    ]
    for case in inputs:
        whole, streamed = [], []
        assert b"".join(pr._encoded_iter(case, streamed)) == pr.canonical_bytes(pr.encode_value(case, whole))
        assert sorted(streamed) == sorted(whole)
