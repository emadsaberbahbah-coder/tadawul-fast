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

Amendment 1 (19 Dec 2026, R3) adds GOLDEN_HTTP: the same 45 cases served through the FastAPI endpoint, compared as
response body bytes, because sorted canonical JSON can hide a change of key order or number formatting.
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
    body, request_id = prepare_case(case, page, monkeypatch, extra_body)
    return asyncio.run(route._analysis_sheet_rows_impl(_request(), body, "", True, None, None, None, None, request_id))


def http_case(case: str, page: str, monkeypatch: Any, headers: Optional[Dict[str, str]] = None,
              extra_body: Optional[Dict[str, Any]] = None) -> bytes:
    """The same case served through the FastAPI endpoint (POST /v1/analysis/sheet-rows?include_matrix=true):
    the response body bytes exactly as FastAPI serializes them (key order and number formatting included)."""
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    body, request_id = prepare_case(case, page, monkeypatch, extra_body)
    app = FastAPI()
    app.include_router(route.router)
    sent = {"X-Request-ID": request_id}
    sent.update(headers or {})
    with TestClient(app) as client:
        response = client.post("/v1/analysis/sheet-rows?include_matrix=true", json=body, headers=sent)
    assert response.status_code == 200, (case, page, response.status_code)
    return response.content


def prepare_case(case: str, page: str, monkeypatch: Any,
                 extra_body: Optional[Dict[str, Any]] = None) -> Any:
    """Patch the route for one case (synthetic candidates and engine, fixed clocks); return (body, request id)."""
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
    return body, "req-v6-golden-%s-%s" % (case, page)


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


# Amendment 1 (R3, I1): the same 45 cases served through the FastAPI endpoint; SHA-256 of the response body
# bytes as served (key order and number formatting included). Recorded from production code identical to
# main 82b0d404 (this PR changes no production code), before PR1.
GOLDEN_HTTP: Dict[str, str] = {
    "G1_root|Commodities_FX": "94c5db5bf35734d131357b0b166aef8a88e846bf6cf16116bc3bb51e9ba3427e",
    "G1_root|Global_Markets": "77825a159156e893a718eb571371518477cbd80e0fcc16edf02004447760c800",
    "G1_root|Market_Leaders": "bc060d39eb4bf463e92a4f26543531508bab830c150bf30957828f6a2fc252f0",
    "G1_root|Mutual_Funds": "cf8b1512232df7563b12c090aaf54b86e12c474c2169dcb6e193123e16511ec1",
    "G1_root|Top_10_Investments": "b53e2e61e0465f77e0956315465be58c4e55d23ac9ef993fd63f22c2d446ee6d",
    "G2_advanced|Commodities_FX": "b905c2b9259048912763cd64ae1d82f8d6d453b253d0a216ea88babe34b63b9d",
    "G2_advanced|Global_Markets": "a812cf00a39705652bfecb67c98258728c85b555da01f7707953e94f64835e3a",
    "G2_advanced|Market_Leaders": "cd112605be4d24cdb00d845dc1b086a78ce68978a353ca24ae9a1dff545e31a0",
    "G2_advanced|Mutual_Funds": "1eddfb53913e272899a553ef13b4bce59c9bfda4413fc2e10c9c50d3c81ce56c",
    "G2_advanced|Top_10_Investments": "79bad0277567781265ec256ace7314d9c7ba9a51d9076dec11d22399fb5fc59b",
    "G3_adapter|Commodities_FX": "9e33cbbcf961c499f56edf20c26127bbf2a18d86eab9a817e59f1ddb392ba697",
    "G3_adapter|Global_Markets": "d011d07fd944739174b28f4e1bf9593918c6d1ea14565763f8dd96509697b22e",
    "G3_adapter|Market_Leaders": "684c84dd8abcdfb91fb6d93acced8c3507a91441ef1e09b5d867c3de5cf28e7e",
    "G3_adapter|Mutual_Funds": "bdb109be58b034e5fcd4e4c32508976594c3dbc64497e0bda0f06dd3aef02754",
    "G3_adapter|Top_10_Investments": "b4154951a952660343ab03637e9feac3f09ddb447b6f66e7ee5c4d68d9898a96",
    "G4_tie|Commodities_FX": "c2436647bebe37078afe1fbe18dc351db7d5e109f524bdbf56a108fa0c37e5c0",
    "G4_tie|Global_Markets": "a3c0a34d99b95fef4a76c9a893ea77475eda8faf778e78c0cbf64461c2fb1b51",
    "G4_tie|Market_Leaders": "c553d4f6c67be2e93a757753cb820738448182dee98a36a49dabbd3eefad001c",
    "G4_tie|Mutual_Funds": "89197444bc955f79d49a0b2b041912dbeefbe723f6daf754a43a417f325e8caa",
    "G4_tie|Top_10_Investments": "a532071ebf33898a25f0ac1c98cd84f512d8ed570bd707995a198497e4fd7968",
    "G5_instrument|Commodities_FX": "0f82f121e1d28bc3557c69a026a4a7f879b01f8fe8b4adfe9c9076e61b0d78b7",
    "G5_instrument|Global_Markets": "7ab66aad08d7b61e6b4b44631818af522c943783cf878583b1fcc128d218f66d",
    "G5_instrument|Market_Leaders": "a098e62e7ca6b66ad6c3f3869ec3daa93c187f435d6f1aa94f7b1919a016b374",
    "G5_instrument|Mutual_Funds": "df5dfd2cef71cbd99321875ef66bb4a32df69c80c701fd0492af8f16337234ab",
    "G5_instrument|Top_10_Investments": "f1aabb75762451bcd876a78e7d6fa15ab54b123cfb5184f4f3e152c7eca528ba",
    "G6_failsoft|Commodities_FX": "fce88f00e6e0a0b014f84601e5d65a8b6bb8308b5a74d555baa7f38dfb337e4d",
    "G6_failsoft|Global_Markets": "404104c04ffafd49574681e88514f6ec5cb6366b431dc936630f683551356a33",
    "G6_failsoft|Market_Leaders": "60e107392cf4ffcc2075b6d1cd819330439a0609adee2d9cc4c4c0227e9637fa",
    "G6_failsoft|Mutual_Funds": "c67fbfb8cfaf79c0aac327cdb6c224f6d7a1316d204f81c783346d8118364cca",
    "G6_failsoft|Top_10_Investments": "1066f012e71322bdcf9dda68b38bef1436804dfaff9cc12a4a213c17d1a68af4",
    "G7_emergency|Commodities_FX": "148a3ce7e94817ab90c6351227ac275db15f26c456b7eb061e7f98487c656561",
    "G7_emergency|Global_Markets": "d0eb98d4957d3f263808d95a1d3fae77ddb44c6f42063c5416b549366898ed7d",
    "G7_emergency|Market_Leaders": "a3b4630c4d2d1bfd4cbe4409c3c7c7e39480bb66d24e7952b7795452992411ef",
    "G7_emergency|Mutual_Funds": "bd107d2b585ba02111c335fd9f7f0dc5627b8c671ddf452a886147ecb1431759",
    "G7_emergency|Top_10_Investments": "e77b66ff7825fc6c1b65d67b9583f1de5017d793bf089310af2f0f51f0c189f8",
    "G8_compact|Commodities_FX": "3bd43c5d7aa913a861e29dda6a3a714cb1d8828dd827686e14b997f1a93b75c7",
    "G8_compact|Global_Markets": "e99f0717f84a1de3dfd3c552fe09ab0e161afcc582072c3c1161f8b25bff06da",
    "G8_compact|Market_Leaders": "933f8cb8657302dd831aa586a8edcd801ba9d15266823eac37ce53a6ea57827b",
    "G8_compact|Mutual_Funds": "98c529b748862c1b985249f27c80b70b875b6f946aaf187e96cb0e54b53dddc5",
    "G8_compact|Top_10_Investments": "6493769f9a6fde71bc4a3f17c3c0e0f5370012bd2adbe22ee516a9396d200bde",
    "G9_schema_only|Commodities_FX": "7f34445d9c03e48d6cc80a1be9eab384603626a2b3eece74093a1fbbe017b959",
    "G9_schema_only|Global_Markets": "7dbf57cecbf0f7134f9c5e436aa600890ef25e3dc821d0f15e0af7a11ee64ff9",
    "G9_schema_only|Market_Leaders": "6318484f2909bd65c2b54ab4bd7db435bcb0407e9fd3865f0d8ad08739bdc163",
    "G9_schema_only|Mutual_Funds": "0d3621fa23ae4b5a8901dea4299afb07fa627c8acaccb9c677794925b5663c0a",
    "G9_schema_only|Top_10_Investments": "a14385d6d7284be875f5d2e7f79ec8fafac1e5f3cd8af8f3e1209295fb5125dd",
}


@pytest.mark.parametrize("page", PAGES)
@pytest.mark.parametrize("case", CASES)
def test_golden_http_bytes_are_unchanged(pinned_env, case, page):
    body = http_case(case, page, pinned_env)
    assert hashlib.sha256(body).hexdigest() == GOLDEN_HTTP["%s|%s" % (case, page)], (case, page)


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
