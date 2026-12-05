"""tests/test_dividend_units_v5167.py - [DIV-UNITS] (6 Dec 2026).

data_engine_v2 5.167.0, eodhd_provider 4.21.0, yahoo_fundamentals_provider
6.10.0 and yahoo_chart_provider 8.16.0 behind TFB_DIVIDEND_UNITS
(off | observe | enforce). The REAL provider classes and the REAL engine run;
only the wires are fixtures: the EODHD HTTP call, the yfinance Ticker, the
engine's EODHD module and the Redis client. Symbols are invented.

  P1-P2  EODHD: yield and payout are fractions as given (enforce), tagged; the
         cache key gets one segment per contract.
  P3-P4  Yahoo fundamentals: dividendYield / 100, payoutRatio as given; cache.
  P5     Yahoo chart: dividendYield / 100, else trailingAnnualDividendYield.
  E1-E10 engine: vocabulary, tag carry for landed fields only, cache-first and
         LKG withholding of unstamped snapshots, capture stamp, Redis L2,
         disclosure, gate-safe tags, versions and pins.
"""
from __future__ import annotations

import asyncio
import copy
import json
import time
import types
from pathlib import Path
from types import SimpleNamespace

import pytest

import core.data_engine_v2 as de
from core.providers import eodhd_provider as ep
from core.providers import yahoo_chart_provider as yc
from core.providers import yahoo_fundamentals_provider as yp

ROOT = Path(__file__).resolve().parents[1]
SYM = "DVU1.US"
SYM2 = "DVU2.US"
FORBIDDEN = ("cap", "forecast", "target", "roi", "drop", "reject", "provider_target",
             "price_bar_stale", "xprovider_price_conflict", "fundamentals_lkg", "unresolved")


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_DIVIDEND_UNITS", "TFB_EODHD_FUND_CACHE", "TFB_EODHD_FUND_CACHE_TTL_H",
              "TFB_EODHD_FUND_NEG_TTL_H", "TFB_EODHD_FUND_FALLBACK_SKIP_PAGES",
              "TFB_FUND_OF_RECORD", "TFB_MARGIN_PUBLISH", "TFB_EODHD_ANALYST_TARGET"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_EODHD_UNIT_AWARE", "1")
    monkeypatch.setenv("TFB_FUND_UNIT_SENTRY", "off")
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG", "1")
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG_REDIS", "0")
    monkeypatch.setenv("YF_ENABLE_REDIS", "0")
    monkeypatch.setenv("YF_RATE_LIMIT_PER_SEC", "0")
    monkeypatch.setenv("YF_RETRY_ATTEMPTS", "1")
    de._FUND_LKG_STORE.clear()
    de._FUND_NEG_STORE.clear()
    yield
    de._FUND_LKG_STORE.clear()
    de._FUND_NEG_STORE.clear()


def _mode(monkeypatch, mode):
    if mode == "off":
        monkeypatch.delenv("TFB_DIVIDEND_UNITS", raising=False)
    else:
        monkeypatch.setenv("TFB_DIVIDEND_UNITS", mode)


def _div_tags(warnings):
    if isinstance(warnings, str):
        parts = [p.strip() for p in warnings.split(";")]
    else:
        parts = [str(p).strip() for p in (warnings or [])]
    return [p for p in parts if p.startswith("dividend_units:")]


def _tags(row):
    return [p.strip() for p in (row.get("warnings") or "").split(";") if p.strip()]


# ----------------------------------------------------------------------------- EODHD
def eodhd_wire(monkeypatch, *, splits=None, highlights=None):
    monkeypatch.setattr(ep.httpx, "AsyncClient", lambda **kwargs: object())
    client = ep.EODHDClient()
    requests = []

    async def request_json(path, params):
        requests.append(path)
        return {
            "General": {"Code": "DVU1", "Exchange": "US", "CurrencyCode": "USD"},
            "Highlights": dict(highlights or {}),
            "SplitsDividends": dict(splits or {}),
            "Financials": {},
        }, None

    monkeypatch.setattr(client, "_request_json", request_json)
    return client, requests


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
def test_p1_eodhd_yield_and_payout_are_fractions(monkeypatch, mode):
    _mode(monkeypatch, mode)
    client, requests = eodhd_wire(monkeypatch, splits={
        "ForwardAnnualDividendYield": 0.0226, "PayoutRatio": 0.6386,
    }, highlights={"DividendYield": 0.0219})
    row, error = asyncio.run(client.fetch_fundamentals(SYM))
    assert error is None and requests == ["fundamentals/DVU1.US"]
    tags = _div_tags(row.get("warnings"))
    if mode == "enforce":
        assert row["dividend_yield"] == 0.0226 and row["payout_ratio"] == 0.6386
        assert tags == ["dividend_units:dividend_yield:eodhd", "dividend_units:payout_ratio:eodhd"]
    else:   # the v4.15.0 reading: raw / 100
        assert row["dividend_yield"] == pytest.approx(0.000226)
        assert row["payout_ratio"] == pytest.approx(0.006386)
        assert tags == ([] if mode == "off" else [
            "dividend_units:dividend_yield:eodhd:observe",
            "dividend_units:payout_ratio:eodhd:observe"])


def test_p1b_eodhd_fallback_source_unchanged_value_and_kill_switch(monkeypatch):
    _mode(monkeypatch, "enforce")
    # Highlights fields serve when SplitsDividends is empty; payout 1.75 (175%) stays 1.75.
    client, _ = eodhd_wire(monkeypatch, highlights={"DividendYield": 0.0554, "PayoutRatio": 1.75})
    row, _ = asyncio.run(client.fetch_fundamentals(SYM))
    assert row["dividend_yield"] == 0.0554 and row["payout_ratio"] == 1.75
    assert _div_tags(row.get("warnings")) == [
        "dividend_units:dividend_yield:eodhd", "dividend_units:payout_ratio:eodhd"]
    # A zero yield is the same in both readings: no tag.
    client0, _ = eodhd_wire(monkeypatch, splits={"ForwardAnnualDividendYield": 0})
    row0, _ = asyncio.run(client0.fetch_fundamentals(SYM))
    assert not row0.get("dividend_yield")
    assert _div_tags(row0.get("warnings")) == []
    # TFB_EODHD_UNIT_AWARE=0 (the v4.14.1 size guess keeps 0.0226): same value, no tag.
    monkeypatch.setenv("TFB_EODHD_UNIT_AWARE", "0")
    client2, _ = eodhd_wire(monkeypatch, splits={"ForwardAnnualDividendYield": 0.0226})
    row2, _ = asyncio.run(client2.fetch_fundamentals(SYM))
    assert row2["dividend_yield"] == 0.0226
    assert _div_tags(row2.get("warnings")) == []


def test_p2_eodhd_cache_segment_per_contract(monkeypatch):
    assert ep._dividend_units_cache_segment() == ""
    client, requests = eodhd_wire(monkeypatch, splits={"ForwardAnnualDividendYield": 0.0226})

    async def drive():
        seen = []
        for mode in ("off", "off", "observe", "observe", "enforce", "enforce", "off"):
            _mode(monkeypatch, mode)
            seen.append((ep._dividend_units_cache_segment(), (await client.fetch_fundamentals(SYM))[0]))
        return seen

    seen = asyncio.run(drive())
    assert [s for s, _ in seen] == ["", "", "divo1:", "divo1:", "div1:", "div1:", ""]
    assert len(requests) == 3          # one request per contract; repeats served from the cache
    assert seen[4][1]["dividend_yield"] == seen[5][1]["dividend_yield"] == 0.0226
    assert seen[0][1]["dividend_yield"] == seen[6][1]["dividend_yield"] == pytest.approx(0.000226)
    assert _div_tags(seen[6][1].get("warnings")) == []      # the off entry never carries a tag


# ----------------------------------------------------------------------------- Yahoo fundamentals
def yahoo_wire(monkeypatch, values):
    constructions = []
    ticker = SimpleNamespace(
        info={"symbol": "DVU1", "currency": "USD", "currentPrice": 20.0, **values},
        fast_info=None,
    )

    def construct(symbol, session):
        constructions.append(symbol)
        return ticker

    monkeypatch.setattr(yp, "_HAS_YFINANCE", True)
    monkeypatch.setattr(yp, "yf", object())
    monkeypatch.setattr(yp, "_configured", lambda: True)
    monkeypatch.setattr(yp, "_create_yf_session", lambda rotate: object())
    monkeypatch.setattr(yp, "_construct_ticker", construct)
    monkeypatch.setattr(yp.YahooFundamentalsProvider, "_history_rows", lambda *args, **kwargs: [])
    return yp.YahooFundamentalsProvider(), constructions


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
def test_p3_yahoo_yield_points_payout_fraction(monkeypatch, mode):
    _mode(monkeypatch, mode)
    provider, _ = yahoo_wire(monkeypatch, {"dividendYield": 0.30, "payoutRatio": 2.5})
    row = provider._blocking_fetch("DVU1")
    tags = _div_tags(row.get("warnings"))
    if mode == "enforce":
        assert row["dividend_yield"] == pytest.approx(0.003) and row["payout_ratio"] == 2.5
        assert tags == ["dividend_units:dividend_yield:yahoo", "dividend_units:payout_ratio:yahoo"]
    else:   # the > 1.5 size guess: 0.30 kept (30%), 2.5 divided (2.5%)
        assert row["dividend_yield"] == 0.30 and row["payout_ratio"] == pytest.approx(0.025)
        assert tags == ([] if mode == "off" else [
            "dividend_units:dividend_yield:yahoo:observe",
            "dividend_units:payout_ratio:yahoo:observe"])


def test_p3b_yahoo_values_the_guess_already_got_right_are_untagged(monkeypatch):
    _mode(monkeypatch, "enforce")
    provider, _ = yahoo_wire(monkeypatch, {"dividendYield": 2.21, "payoutRatio": 0.6195})
    row = provider._blocking_fetch("DVU1")
    assert row["dividend_yield"] == pytest.approx(0.0221) and row["payout_ratio"] == 0.6195
    assert _div_tags(row.get("warnings")) == []


def test_p4_yahoo_cache_segment_per_contract(monkeypatch):
    provider, constructions = yahoo_wire(monkeypatch, {"dividendYield": 0.30})

    async def drive():
        out = []
        for mode in ("off", "off", "enforce", "enforce", "off"):
            _mode(monkeypatch, mode)
            out.append(await provider.fetch_fundamentals("DVU1"))
        return out

    out = asyncio.run(drive())
    assert constructions == ["DVU1", "DVU1"]     # one fetch per contract
    assert out[0]["dividend_yield"] == out[1]["dividend_yield"] == out[4]["dividend_yield"] == 0.30
    assert out[2]["dividend_yield"] == out[3]["dividend_yield"] == pytest.approx(0.003)
    assert yp._dividend_units_cache_segment() == ""


# ----------------------------------------------------------------------------- Yahoo chart
def _chart(info):
    return yc._enrich_data("DVU1", dict(info), {}, [])


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
def test_p5_chart_yield_by_contract(monkeypatch, mode):
    _mode(monkeypatch, mode)
    out = _chart({"currentPrice": 20.0, "dividendYield": 0.30, "trailingAnnualDividendYield": 0.0029})
    if mode == "enforce":
        assert out["dividend_yield"] == pytest.approx(0.003)
        assert out["warnings"] == ["dividend_units:dividend_yield:yahoo_chart"]
    else:
        assert out["dividend_yield"] == 0.30
        assert out.get("warnings") == (None if mode == "off" else
                                       ["dividend_units:dividend_yield:yahoo_chart:observe"])
    same = _chart({"currentPrice": 20.0, "dividendYield": 2.21})
    assert same["dividend_yield"] == pytest.approx(0.0221) and "warnings" not in same
    trailing = _chart({"currentPrice": 20.0, "trailingAnnualDividendYield": 0.0042})
    assert trailing["dividend_yield"] == 0.0042 and "warnings" not in trailing


# ----------------------------------------------------------------------------- engine
@pytest.mark.parametrize("raw,expected", [
    (None, "off"), ("", "off"), ("1", "off"), ("true", "off"), ("on", "off"),
    ("observe", "observe"), (" Observe ", "observe"), ("ENFORCE", "enforce"), ("enforced", "off"),
])
def test_e1_one_vocabulary_in_four_modules(monkeypatch, raw, expected):
    if raw is None:
        monkeypatch.delenv("TFB_DIVIDEND_UNITS", raising=False)
    else:
        monkeypatch.setenv("TFB_DIVIDEND_UNITS", raw)
    assert [m._dividend_units_mode() for m in (de, ep, yp, yc)] == [expected] * 4


def test_e2_carry_only_the_fields_that_landed(monkeypatch):
    _mode(monkeypatch, "observe")
    row = {"symbol": SYM, "warnings": "eodhd_fundamentals_fallback_applied"}
    patch = {"warnings": ["dividend_units:dividend_yield:eodhd:observe",
                          "dividend_units:payout_ratio:eodhd:observe",
                          "fund_unit_contract:eodhd:gross_margin",
                          "dividend_units:gross_margin:eodhd"]}
    assert de._div_units_carry(row, patch, {"dividend_yield": 0.0226}) == 1
    assert _tags(row) == ["eodhd_fundamentals_fallback_applied",
                          "dividend_units:dividend_yield:eodhd:observe"]
    row2 = {"symbol": SYM}
    assert de._div_units_carry(row2, {"warnings": "x; dividend_units:payout_ratio:yahoo"},
                               {"payout_ratio": 1.1}) == 1
    assert _tags(row2) == ["dividend_units:payout_ratio:yahoo"]
    assert de._div_units_carry(row2, patch, {}) == 0
    assert de._div_units_carry(None, patch, {"dividend_yield": 1.0}) == 0
    assert de._div_units_carry(row2, None, {"dividend_yield": 1.0}) == 0
    _mode(monkeypatch, "off")                                # off: the helper returns at once
    row3 = {"symbol": SYM}
    assert de._div_units_carry(row3, patch, {"dividend_yield": 0.0226}) == 0 and row3 == {"symbol": SYM}


class _Wire:
    def __init__(self, table):
        self.table = table
        self.calls = []

    def module(self):
        mod = types.ModuleType("eodhd_fixture_provider")

        def fetch_fundamentals_patch(symbol):
            self.calls.append(symbol)
            return copy.deepcopy(self.table.get(symbol, {}))

        mod.fetch_fundamentals_patch = fetch_fundamentals_patch
        return mod


def _engine(table):
    wire = _Wire(table)
    eng = de.DataEngineV5()
    eng._provider_registry._modules["eodhd"] = wire.module()
    return eng, wire


def _fallback(eng, row, sym=SYM):
    return asyncio.run(eng._apply_eodhd_fundamentals_fallback(copy.deepcopy(row), sym, "Global_Markets"))


# A Global_Markets row that lacks the fallback's gap fields (debt_to_equity,
# free_cash_flow_ttm) and the dividend yield, but carries a payout ratio.
BASE = {
    "symbol": SYM, "name": "Synthetic Dividend One", "currency": "USD", "country": "USA",
    "market_cap": 5.0e9, "pe_ttm": 18.0, "eps_ttm": 2.5, "revenue_ttm": 1.2e9,
    "beta_5y": 0.9, "current_price": 45.0, "payout_ratio": 0.55,
}
PATCH = {
    "debt_to_equity": 0.4, "free_cash_flow_ttm": 1.5e8,
    "dividend_yield": 0.0226, "payout_ratio": 0.6386,
    "warnings": ["dividend_units:dividend_yield:eodhd", "dividend_units:payout_ratio:eodhd"],
}


def test_e3_eodhd_fallback_carries_tags_for_landed_fields_only(monkeypatch):
    _mode(monkeypatch, "enforce")
    eng, wire = _engine({SYM: PATCH})
    row = _fallback(eng, BASE)
    assert wire.calls == [SYM]
    assert row["dividend_yield"] == 0.0226 and row["debt_to_equity"] == 0.4
    assert row["payout_ratio"] == 0.55                       # fill-only: the row's own value stays
    tags = _tags(row)
    assert "eodhd_fundamentals_fallback_applied" in tags
    assert "dividend_units:dividend_yield:eodhd" in tags
    assert "dividend_units:payout_ratio:eodhd" not in tags   # that value did not land


def test_e3b_off_carries_nothing_even_when_a_patch_has_tags(monkeypatch):
    eng, _ = _engine({SYM: PATCH})
    row = _fallback(eng, BASE)
    assert row["dividend_yield"] == 0.0226
    assert _div_tags(row.get("warnings")) == []


SNAP = {
    "market_cap": 5.0e9, "pe_ttm": 18.0, "eps_ttm": 2.5, "revenue_ttm": 1.2e9, "beta_5y": 0.9,
    "debt_to_equity": 0.4, "free_cash_flow_ttm": 1.5e8,
    "dividend_yield": 0.000226, "payout_ratio": 0.006386,
}


def _seed(sym, fields, *, stamped):
    entry = {"ts": time.time(), "name": "Synthetic", "fields": dict(fields),
             "margin_contract_version": de._MARGIN_CACHE_CONTRACT_VERSION}
    if stamped:
        entry["dividend_contract_version"] = de._DIV_CACHE_CONTRACT_VERSION
    de._FUND_LKG_STORE[sym] = entry
    return entry


ROW_GAP = {k: v for k, v in BASE.items() if k != "payout_ratio"}


@pytest.mark.parametrize("mode,stamped,withheld", [
    ("off", False, False), ("observe", False, False), ("enforce", False, True), ("enforce", True, False),
])
def test_e4_cache_first_withholds_unstamped_dividends_under_enforce(monkeypatch, mode, stamped, withheld):
    _mode(monkeypatch, mode)
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE", "enforce")
    _seed(SYM, SNAP, stamped=stamped)
    eng, wire = _engine({SYM: PATCH})
    row = _fallback(eng, ROW_GAP)
    assert wire.calls == []                                   # served from the snapshot
    assert row["debt_to_equity"] == 0.4 and row["free_cash_flow_ttm"] == 1.5e8
    assert de._DIV_WITHHELD_KEY not in row
    if withheld:
        assert "dividend_yield" not in row and "payout_ratio" not in row
        assert "dividend_units:snapshot_withheld" in _tags(row)
    else:
        assert row["dividend_yield"] == 0.000226 and row["payout_ratio"] == 0.006386
        assert "dividend_units:snapshot_withheld" not in _tags(row)
    assert de._FUND_LKG_STORE[SYM]["fields"]["dividend_yield"] == 0.000226   # a read never mutates


def test_e4b_withheld_dividends_never_block_a_fresh_request(monkeypatch):
    _mode(monkeypatch, "enforce")
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE", "enforce")
    # The snapshot could fill only the dividend fields: withheld -> a miss -> one request.
    _seed(SYM, {"market_cap": 5.0e9, "pe_ttm": 18.0, "dividend_yield": 0.000226}, stamped=False)
    eng, wire = _engine({SYM: PATCH})
    row = _fallback(eng, ROW_GAP)
    assert wire.calls == [SYM]
    assert row["dividend_yield"] == 0.0226 and row["debt_to_equity"] == 0.4
    assert "dividend_units:snapshot_withheld" not in _tags(row)


def test_e4c_no_withheld_tag_when_the_row_already_has_its_dividends(monkeypatch):
    _mode(monkeypatch, "enforce")
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE", "enforce")
    _seed(SYM, SNAP, stamped=False)
    eng, wire = _engine({SYM: PATCH})
    row = _fallback(eng, dict(BASE, dividend_yield=0.021))     # has both dividend fields
    assert wire.calls == [] and row["debt_to_equity"] == 0.4
    assert row["dividend_yield"] == 0.021 and row["payout_ratio"] == 0.55
    assert _div_tags(row.get("warnings")) == []


@pytest.mark.parametrize("mode,stamped", [("off", False), ("observe", False), ("enforce", False), ("enforce", True)])
def test_e5_lkg_restore(monkeypatch, mode, stamped):
    _mode(monkeypatch, mode)
    _seed(SYM, SNAP, stamped=stamped)
    row = {"symbol": SYM}
    assert de._fund_lkg_restore(SYM, row).startswith("fundamentals_lkg:")
    assert row["debt_to_equity"] == 0.4 and row["market_cap"] == 5.0e9
    if mode == "enforce" and not stamped:
        assert "dividend_yield" not in row and "payout_ratio" not in row
        assert _tags(row) == ["dividend_units:snapshot_withheld"]
    else:
        assert row["dividend_yield"] == 0.000226 and row["payout_ratio"] == 0.006386
        assert _div_tags(row.get("warnings")) == []
    assert de._FUND_LKG_STORE[SYM]["fields"]["payout_ratio"] == 0.006386


def test_e5d_restore_tags_only_a_row_that_lacked_the_field(monkeypatch):
    _mode(monkeypatch, "enforce")
    _seed(SYM, SNAP, stamped=False)
    row = {"symbol": SYM, "dividend_yield": 0.02, "payout_ratio": 0.5}
    assert de._fund_lkg_restore(SYM, row).startswith("fundamentals_lkg:")
    assert row["dividend_yield"] == 0.02 and row["payout_ratio"] == 0.5
    assert _div_tags(row.get("warnings")) == []


def test_e5b_quarantine_helper():
    fields = {"dividend_yield": 0.01, "payout_ratio": None, "pe_ttm": 9.0}
    assert de._div_units_quarantine({}, fields) == []          # off: untouched
    assert fields == {"dividend_yield": 0.01, "payout_ratio": None, "pe_ttm": 9.0}


def test_e5c_quarantine_helper_enforce(monkeypatch):
    _mode(monkeypatch, "enforce")
    fields = {"dividend_yield": 0.01, "payout_ratio": None, "pe_ttm": 9.0}
    assert de._div_units_quarantine({"fields": fields}, fields) == ["dividend_yield"]
    assert fields == {"pe_ttm": 9.0}                          # both keys removed, one held a value
    stamped = {"dividend_contract_version": "dividend_units_v1"}
    kept = {"dividend_yield": 0.01}
    assert de._div_units_quarantine(stamped, kept) == [] and kept == {"dividend_yield": 0.01}


CAPTURE_ROW = {"symbol": SYM, "name": "Synthetic", **SNAP}


@pytest.mark.parametrize("mode", ["off", "observe", "enforce"])
def test_e6_only_an_enforce_capture_is_stamped(monkeypatch, mode):
    _mode(monkeypatch, mode)
    assert de._fund_lkg_capture(SYM, dict(CAPTURE_ROW)) is True
    entry = de._FUND_LKG_STORE[SYM]
    assert ("dividend_contract_version" in entry) == (mode == "enforce")
    if mode == "enforce":
        assert entry["dividend_contract_version"] == "dividend_units_v1"


class _RedisWire:
    def __init__(self):
        self.values = {}

    def setex(self, key, ttl, payload):
        self.values[key] = payload

    def get(self, key):
        return self.values.get(key)


def test_e7_redis_l2_carries_the_stamp(monkeypatch):
    _mode(monkeypatch, "enforce")
    wire = _RedisWire()
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG_REDIS", "1")
    monkeypatch.setenv("REDIS_URL", "redis://synthetic.invalid:6379/0")
    monkeypatch.setitem(de._FUND_LKG_REDIS_STATE, "client", wire)
    monkeypatch.setitem(de._FUND_LKG_REDIS_STATE, "consecutive_errors", 0)
    monkeypatch.setitem(de._FUND_LKG_REDIS_STATE, "breaker_until", 0.0)
    assert de._fund_lkg_capture(SYM, dict(CAPTURE_ROW)) is True
    payload = json.loads(wire.values[de._fund_lkg_redis_key(SYM)])
    assert payload["dividend_contract_version"] == "dividend_units_v1"
    de._FUND_LKG_STORE.clear()
    row = {"symbol": SYM}
    assert de._fund_lkg_restore(SYM, row).startswith("fundamentals_lkg:")   # memory miss -> L2
    assert row["dividend_yield"] == 0.000226 and _div_tags(row.get("warnings")) == []
    # An unstamped L2 entry (written before enforce) reads back unstamped -> withheld.
    _mode(monkeypatch, "observe")
    assert de._fund_lkg_capture(SYM2, dict(CAPTURE_ROW, symbol=SYM2)) is True
    assert "dividend_contract_version" not in json.loads(wire.values[de._fund_lkg_redis_key(SYM2)])
    de._FUND_LKG_STORE.clear()
    _mode(monkeypatch, "enforce")
    row2 = {"symbol": SYM2}
    assert de._fund_lkg_restore(SYM2, row2).startswith("fundamentals_lkg:")
    assert "dividend_yield" not in row2 and _tags(row2) == ["dividend_units:snapshot_withheld"]


def test_e8_disclosure(monkeypatch):
    src = (ROOT / "core" / "data_engine_v2.py").read_text(encoding="utf-8")
    assert src.count("div_units=%s") == 1
    assert src.count("_div_units_carry(row, canon_patch, filtered)") == 2   # Yahoo pass + EODHD fallback
    assert de.surface_gate_states()["dividend_units"] == "off"
    _mode(monkeypatch, "observe")
    assert de.surface_gate_states()["dividend_units"] == "observe"


def test_e9_tags_are_gate_safe():
    tags = ["dividend_units:%s:%s%s" % (f, s, sfx)
            for f in ("dividend_yield", "payout_ratio")
            for s in ("eodhd", "yahoo", "yahoo_chart") for sfx in ("", ":observe")]
    tags.append(de._DIV_SNAPSHOT_WITHHELD_TAG)
    for tag in tags:
        assert not any(bad in tag for bad in FORBIDDEN), tag
    assert de._DIV_WITHHELD_KEY not in de._YAHOO_FUNDAMENTAL_FIELDS
    assert de._DIV_WITHHELD_KEY not in de._FUND_LKG_FIELDS


def test_e10_versions_and_pins():
    assert de.__version__ == "5.167.0"
    assert ep.PROVIDER_VERSION == "4.21.0"
    assert yp.PROVIDER_VERSION == "6.10.0"
    assert yc.PROVIDER_VERSION == "8.16.0"
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("core.data_engine_v2", "__version__", "5.167.0",' in vd
    assert "(\"core.providers.eodhd_provider\", \"PROVIDER_VERSION\", '4.21.0'," in vd
    assert '("core.providers.yahoo_fundamentals_provider", "PROVIDER_VERSION", "6.10.0",' in vd
    assert '("core.providers.yahoo_chart_provider", "PROVIDER_VERSION", "8.16.0",' in vd
    src = (ROOT / "core" / "data_engine_v2.py").read_text(encoding="utf-8")
    assert "Data Engine V2 - GLOBAL-FIRST ORCHESTRATOR - v5.167.0" in src
    assert "WHY v5.167.0 - DIVIDEND YIELD AND PAYOUT RATIO IN ONE UNIT [DIV-UNITS]" in src
