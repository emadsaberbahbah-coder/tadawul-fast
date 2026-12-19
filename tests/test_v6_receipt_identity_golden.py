"""Score v6 producer observability - registered identity baseline (golden responses), recorded before PR1.

Registered with docs/evidence/TFB_v6_Producer_Observability_Identity_Tests_v1_2026-12-19.md (I1, I2, I4 compare
against these digests). The harness drives routes.analysis_sheet_rows._analysis_sheet_rows_impl through every
dispatch path - root, advanced and adapter candidates selected, a quality tie, engine instrument mode, fail-soft
rows, the emergency fallback, the compact shape and schema_only - on the four market pages and Top 10, with
25-symbol synthetic batches of the production shape (the full page contract, mixed asset classes, a settlement
tag, a fallback row, a duplicate symbol). Clocks and request ids are fixed; no network, no credentials.

The digests below were recorded from main at 82b0d404 (before PR1). PR1 must reproduce them unchanged with
receipts off and on (and, for an opted-in caller, after removing meta.producer_receipt and
meta.producer_receipt_status). A digest changes only by a dated amendment ChatGPT approves.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import os
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest
from fastapi import Request

from routes import analysis_sheet_rows as route

PAGES = ("Market_Leaders", "Global_Markets", "Commodities_FX", "Mutual_Funds", "Top_10_Investments")
CASES = ("G1_root", "G2_advanced", "G3_adapter", "G4_tie", "G5_instrument", "G6_failsoft", "G7_emergency",
         "G8_compact", "G9_schema_only")
BATCH = 25
STAMP = "2026-12-19T04:00:00+00:00"
CLASSES = ("Equity", "ETF", "Equity", "REIT", "Equity")
ENV_PREFIXES = ("TFB_", "SCORING_", "ENGINE_", "ANALYSIS_")

TEXT_KEYS = {
    "name", "asset_class", "exchange", "currency", "country", "sector", "industry", "risk_bucket",
    "confidence_bucket", "signal", "trend_1m", "trend_3m", "trend_12m", "st_signal", "recommendation",
    "recommendation_detailed", "recommendation_reason", "recommendation_priority_band", "recommendation_source",
    "invest_period_label", "top_factors", "top_risks", "position_size_hint", "candlestick_pattern",
    "candlestick_signal", "candlestick_patterns_recent", "provider_rating", "scoring_recommendation_source",
    "scoring_schema_version", "scoring_errors", "opportunity_source", "forecast_source", "conflict_type",
    "final_decision_basis", "investability_status", "final_action", "block_reason", "data_provider",
    "provider_secondary", "last_updated_utc", "last_updated_riyadh", "row_source", "warnings", "analyst_rating",
    "fundamental_view", "technical_view", "risk_view", "value_view", "selection_reason", "criteria_snapshot",
    "provider_engine_conflict",
}


def _symbol(page: str, i: int) -> str:
    if page == "Commodities_FX":
        return "ZQC%02d=F" % i
    return "ZQ%s%02d.US" % (page[:1], i)


def _text(key: str, page: str, i: int) -> Any:
    fixed = {
        "name": "Synthetic %s %d" % (page, i), "asset_class": CLASSES[i % len(CLASSES)], "exchange": "NASDAQ",
        "currency": "USD", "country": "US", "sector": ("Technology", "Energy", "Health Care")[i % 3],
        "industry": "Synthetic industry %d" % (i % 4), "recommendation": ("BUY", "HOLD", "ACCUMULATE")[i % 3],
        "recommendation_detailed": ("BUY", "HOLD", "ACCUMULATE")[i % 3],
        "recommendation_reason": "synthetic reason %d" % i, "recommendation_source": "scoring",
        "scoring_recommendation_source": "canonical", "scoring_schema_version": "5.12.0",
        "invest_period_label": "1M", "top_factors": "valuation; momentum", "top_risks": "volatility",
        "data_provider": "eodhd", "provider_secondary": "yahoo", "last_updated_utc": STAMP,
        "last_updated_riyadh": "2026-12-19T07:00:00+03:00", "row_source": "engine",
        "warnings": "acquisition_status:success", "scoring_errors": "", "investability_status": "INVESTABLE",
        "final_action": "INVEST", "forecast_source": "provider_target", "opportunity_source": "scoring",
    }
    return fixed.get(key, "%s-%d" % (key, i % 5))


def _number(key: str, i: int) -> float:
    return round(10.0 + ((i * 7 + len(key) * 3) % 90) + 0.25, 4)


def page_rows(page: str, keys: List[str]) -> List[Dict[str, Any]]:
    rows = []
    for i in range(BATCH):
        row: Dict[str, Any] = {}
        for key in keys:
            if key == "symbol":
                row[key] = _symbol(page, i)
            elif key in TEXT_KEYS:
                row[key] = _text(key, page, i)
            else:
                row[key] = _number(key, i)
        price = 100.0 + i
        row.update({"current_price": price, "pe_ttm": 20.0, "eps_ttm": price / 20.0, "overall_score": 80.0 - i,
                    "horizon_days": 30, "rank_overall": i + 1})
        rows.append(row)
    rows[5]["scoring_errors"] = ('scoring_settlement:{"converged":true,"passes_run":2,"reason":"stable"}')
    rows[9].update({"data_provider": "fallback_error", "warnings": "acquisition_status:failed",
                    "overall_score": None, "recommendation": "HOLD"})
    rows[24]["symbol"] = rows[3]["symbol"]                                     # a duplicate symbol in the batch
    return rows


def _payload(page: str, rows: List[Dict[str, Any]], keys: List[str], headers: List[str]) -> Dict[str, Any]:
    return {"status": "success", "page": page, "keys": list(keys), "headers": list(headers),
            "row_objects": copy.deepcopy(rows), "meta": {"synthetic": True}}


class _Clock:
    def __init__(self) -> None:
        self.t = 1_800_000_000.0

    def time(self) -> float:
        self.t += 0.125
        return self.t


class _FixedDatetime:
    @staticmethod
    def utcnow():
        import datetime as _dt
        return _dt.datetime(2026, 12, 19, 4, 0, 0)

    def __getattr__(self, name):                                         # pragma: no cover - passthrough
        import datetime as _dt
        return getattr(_dt.datetime, name)


def _request(method: str = "POST") -> Request:
    return Request({"type": "http", "method": method, "path": "/v1/analysis/sheet-rows", "headers": [],
                    "query_string": b"", "app": SimpleNamespace(state=SimpleNamespace())})


def run_case(case: str, page: str, monkeypatch: Any, extra_body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """One golden case, offline. Returns the route's result dict exactly as the handler returns it."""
    headers, keys, _spec, _src = route._resolve_contract(page)
    rows = page_rows(page, list(keys))
    sparse = [{k: r.get(k) for k in ("symbol", "name", "current_price")} for r in rows]
    full = _payload(page, rows, list(keys), list(headers))
    thin = _payload(page, sparse, list(keys), list(headers))
    root = adv = adapter = None
    raise_core = False
    engine_present = True
    if case in ("G1_root", "G8_compact"):
        root, adv, adapter = full, thin, thin
    elif case == "G2_advanced":
        adv, adapter = full, thin
    elif case == "G3_adapter":
        adapter, adv = full, thin
    elif case == "G4_tie":
        root, adv, adapter = full, copy.deepcopy(full), copy.deepcopy(full)
    elif case == "G6_failsoft":
        engine_present = False
    elif case == "G7_emergency":
        raise_core = True

    async def proxy(**kwargs):
        if raise_core:
            raise RuntimeError("synthetic core failure")
        name = kwargs.get("module_names", ("",))[0]
        payload = root if name == "routes.advanced_analysis" else adv
        return (copy.deepcopy(payload), {"proxy_call_outcome": "ok"}) if payload else (None, {"proxy_call_outcome": "empty"})

    async def adapter_call(**kwargs):
        if adapter:
            return copy.deepcopy(adapter), "synthetic-adapter", [], "ok"
        return None, "synthetic-adapter", [], "empty"

    class Engine:
        async def get_enriched_quotes(self, symbols, **kwargs):
            by = {r["symbol"]: r for r in rows}
            return [copy.deepcopy(by.get(s, {"symbol": s})) for s in symbols]

    async def engine_binding(request):
        return (Engine(), "synthetic-offline") if engine_present else (None, "none")

    clock = _Clock()
    # The route's CORE_ENGINE_SOURCE is a module global the real _get_engine rewrites (other tests in the whole
    # suite call it); the emergency fallback writes it into meta, so it is pinned to its import-time value.
    monkeypatch.setattr(route, "CORE_ENGINE_SOURCE", "unresolved")
    monkeypatch.setattr(route, "_proxy_callable", proxy)
    monkeypatch.setattr(route, "_call_core_sheet_rows_best_effort", adapter_call)
    monkeypatch.setattr(route, "_get_engine", engine_binding)
    monkeypatch.setattr(route, "get_settings_cached", lambda: None)
    monkeypatch.setattr(route, "_auth_passed", lambda **kwargs: True)
    monkeypatch.setattr(route, "time", SimpleNamespace(time=clock.time))
    monkeypatch.setattr(route, "datetime", _FixedDatetime())
    body: Dict[str, Any] = {"page": page, "symbols": [r["symbol"] for r in rows], "limit": BATCH}
    if case == "G8_compact":
        body["response_shape"] = route.RESPONSE_SHAPE_COMPACT
    if case == "G9_schema_only":
        body["schema_only"] = True
    body.update(extra_body or {})
    return asyncio.run(route._analysis_sheet_rows_impl(
        _request(), body, "", True, None, None, None, None, "req-v6-golden-%s-%s" % (case, page)))


def canonical(result: Any) -> bytes:
    return json.dumps(result, sort_keys=True, separators=(",", ":"), ensure_ascii=True, default=str).encode("utf-8")


def digest(result: Any) -> str:
    return hashlib.sha256(canonical(result)).hexdigest()


@pytest.fixture
def pinned_env(monkeypatch):
    for name in list(os.environ):
        if name.startswith(ENV_PREFIXES):
            monkeypatch.delenv(name, raising=False)
    yield monkeypatch


GOLDEN: Dict[str, str] = {
    "G1_root|Commodities_FX": "130821701e261354227913e21928461e0615bc4186254cb0d62cabadf80f4fed",
    "G1_root|Global_Markets": "428098b18743f8cda9ee9ca14c570a54a58eb7f54fd7a5f7e95e6f34bbdffe30",
    "G1_root|Market_Leaders": "55b221921d4131dc51489e3569bb63c02d50a60087540b3fcc5212cdef143e08",
    "G1_root|Mutual_Funds": "ca800b67a857a47f7630d2c905a7920a5ffecd2c6fce844ce56996edd7c99334",
    "G1_root|Top_10_Investments": "9e445e7502a01ffb7fe1ce4a0208d17d1981ca781f730d5f4e5d4f6965ae121e",
    "G2_advanced|Commodities_FX": "38e8609f46fdee2e9836c283bb4899f7e8cd1e9e2cbb54913c96ee8ca9a909a3",
    "G2_advanced|Global_Markets": "ca3ebfce3bc2dc832516566bdaa54282cf377bc7a0d1fc71a76f69abcbd80d29",
    "G2_advanced|Market_Leaders": "442de5275fccf72a8b8fac410d126cda63d738caa3a88057853ba05c0f15d1f5",
    "G2_advanced|Mutual_Funds": "f80a939949e13e2084a27df11df34dd8010a0cb50376f3a5d3b3e2081a861c27",
    "G2_advanced|Top_10_Investments": "b42da9daeacbac5b03565cebb52fd571e80629215b74931e3325b19eea14f181",
    "G3_adapter|Commodities_FX": "7c53d668e73645de6f2857ca35f9b75e1081ee1effb5783f3150c34f9f07e905",
    "G3_adapter|Global_Markets": "75cf4510c458f9ef66031a7482c496a03219419bd563bc6f4a7e383b0485995e",
    "G3_adapter|Market_Leaders": "7b5b422ca04fa2601638d25c18b48525dbc5c1a797daec4625fd8aa091b12a08",
    "G3_adapter|Mutual_Funds": "8cf25e97e1bf478a9a3e9591049f35df85fad9385ae12c2b82d2dd8ebeb03336",
    "G3_adapter|Top_10_Investments": "d2ac0d4002453b34ad798eabc2f0f5b4978b06f4c14393cba7059c7b87793715",
    "G4_tie|Commodities_FX": "95a061598ee0f13af6b7ea634ea842e4144909af7710b6cce894f2fd5cd7f455",
    "G4_tie|Global_Markets": "0fd0f7dff5753102ac10ad20afead28e6312d4d7fa9f4328080e42c5c2d429b0",
    "G4_tie|Market_Leaders": "9e1f83104c6f5d28cfe1b2fdcae500d5839a4768ae0a3a2dab9cb0db17b947cf",
    "G4_tie|Mutual_Funds": "56282b39099f13243580d68d7f69ca9ec30cefb6c33ad4db9ff4a0f79b53e1e8",
    "G4_tie|Top_10_Investments": "25c4bb069bed0de7553730302d84fd556028c85b126d6319501f891db2a12979",
    "G5_instrument|Commodities_FX": "6ea051c77f6bffe2dbaf998ffe9d3e872b2099a222c4a413be29c282cbdfacb8",
    "G5_instrument|Global_Markets": "4b119711d3f6ecd21b09ff8fa5d163585a53594a8c4c59890acf214d9ea48e70",
    "G5_instrument|Market_Leaders": "b1574e02985e717fc584d675ea5ee1f92a67359ab6b5b707c5892e12d03867a2",
    "G5_instrument|Mutual_Funds": "1b7c65b6d422d93c5dd3ca7c1198d46ade47f11c5c8d65e93521b7133b660eea",
    "G5_instrument|Top_10_Investments": "66fe8321329d9f002362957d1fd2a0239a0666b02ef68c9c442e5a9a8c258d9c",
    "G6_failsoft|Commodities_FX": "37059e94a3f641671271a5ababeda25982a53e317f6818e00dce8d06e952603e",
    "G6_failsoft|Global_Markets": "c6af61a9897e5f6e7eab6fc2d4fdb5a58716135abebcec2bd9efb68cbc2273d4",
    "G6_failsoft|Market_Leaders": "4abb1abfe65d667f29fa167e4ca28ea11582b28545e4b25eb6effb430fd07f7f",
    "G6_failsoft|Mutual_Funds": "e90b5eb3c3d245d7312a46c04322d1a524652cf6b9c41d64b8a28451a3594400",
    "G6_failsoft|Top_10_Investments": "756929dc39c2f83caef2b969bd8d885e5052b9cbb7457c529c1935e2ea745f05",
    "G7_emergency|Commodities_FX": "0e4671443c9d1de283fa973e87e641ecb9d151a14b64641a84cced0051033019",
    "G7_emergency|Global_Markets": "839ffadff98538057cf62de39c1e48b4d2301d8623254ce1b0bde0133703e91b",
    "G7_emergency|Market_Leaders": "522de67852920f65b76b3c78d9f6bfa7a93c72c799d4707c5f5b625369558441",
    "G7_emergency|Mutual_Funds": "0a46723de233fcfb059c5fc92086e869b9d61d0f13d3a0a9456b1db0a0c6aa19",
    "G7_emergency|Top_10_Investments": "57adf29a97a2abc2ea18a1a6c96182933af48e1702ace7969ded392e23beef7c",
    "G8_compact|Commodities_FX": "d0c3026fca4c08f6066fc8cd5e320c5a768b19fb61590d9567a366efdd5fb5d2",
    "G8_compact|Global_Markets": "795e7744b9e7180638d15e7750c2f3657c078184d6600359854b41f893554d53",
    "G8_compact|Market_Leaders": "d001b80e5d0718f7c5a2480fc970d535f11edd0dc80adcbe0d16470224d70e1c",
    "G8_compact|Mutual_Funds": "f1b3425a304289525844873bf4568719ab1f7ebf7848af3f7d1672cef60f7c2a",
    "G8_compact|Top_10_Investments": "a3d44d7c1dc1e56a96328aea836cb70556b5ce1b69413c9d78972bace80b9a82",
    "G9_schema_only|Commodities_FX": "20cb4f7aad160d266c64472ce595b354ad4497bdd7cfedaa8313b0ea0da014d9",
    "G9_schema_only|Global_Markets": "d9fcdd0ae24337bcf29db266dde179e2dcf0b83d9832834af98cb27c956f65c0",
    "G9_schema_only|Market_Leaders": "a9e7dda41336b4d34a6f0f8855012c1cd38d1d76267fba43705173e8bf215c93",
    "G9_schema_only|Mutual_Funds": "f717165d02817b315d4b671de42bd44c5950f7cfb72a83e4dab87fd11b552c53",
    "G9_schema_only|Top_10_Investments": "0a57d41979838bff6c4685ea257495aa332991e491afeeb669a79e3dbccd3ad3",
}


@pytest.mark.parametrize("page", PAGES)
@pytest.mark.parametrize("case", CASES)
def test_golden_response_is_unchanged(pinned_env, case, page):
    result = run_case(case, page, pinned_env)
    assert digest(result) == GOLDEN["%s|%s" % (case, page)], (case, page)


def test_the_golden_cases_cover_every_dispatch_path(pinned_env):
    seen = {}
    for case in CASES:
        result = run_case(case, "Global_Markets", pinned_env)
        meta = result.get("meta") or {}
        seen[case] = (meta.get("dispatch"), meta.get("best_source"), result.get("status"))
    assert seen["G1_root"][1] == "root_proxy"
    assert seen["G2_advanced"][1] == "advanced_proxy"
    assert seen["G3_adapter"][1] == "adapter"
    assert seen["G5_instrument"][0] == "instrument_mode"
    assert seen["G6_failsoft"][0] in ("analysis_wrapper_fail_soft_nonempty", "analysis_wrapper_fail_soft")
    assert seen["G7_emergency"][0] == "analysis_sheet_rows_emergency_fallback"
    assert seen["G9_schema_only"][0] == "schema_only"
    assert run_case("G8_compact", "Global_Markets", pinned_env).get("response_shape") == route.RESPONSE_SHAPE_COMPACT


def test_the_batches_have_the_production_shape(pinned_env):
    for page in PAGES:
        headers, keys, _spec, _src = route._resolve_contract(page)
        rows = page_rows(page, list(keys))
        assert len(rows) == BATCH and all(set(r) >= set(keys) for r in rows)
        assert len({r["symbol"] for r in rows}) == BATCH - 1                     # one duplicate
        assert any("scoring_settlement:" in str(r.get("scoring_errors")) for r in rows)
        assert any(r.get("data_provider") == "fallback_error" for r in rows)
        assert all(not str(r["symbol"]).startswith(("SPY", "QQQ")) for r in rows)


def test_the_harness_is_deterministic(pinned_env):
    assert digest(run_case("G1_root", "Market_Leaders", pinned_env)) == \
        digest(run_case("G1_root", "Market_Leaders", pinned_env))
