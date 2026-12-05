"""tests/test_de_fund_of_record_v5166.py - data_engine_v2 5.166.0 [FUND-OF-RECORD] (5 Dec 2026).

Outside review by ChatGPT, 5 Dec 2026, finding 7, checked on the archive: every fundamentals pass is fill-only, so a
row carries Yahoo's figures when Yahoo answers and the EODHD fallback's (or the fund cache's) when it does not; on 69%
of the names the two disagree. 5.166.0 labels each of eight fields with the pass that filled it, keeps one value of
record per symbol and field (yahoo over eodhd; copies only compared), and, in observe, tags the fields that differ
from a higher-ranked live record. Nothing on the row changes.

  F1  the switch and the TTL
  F2  reading a field: margins in points through their unit receipt, bad values
  F3  when two readings agree, per kind of field
  F4  the decision: adopt, agree, hold, skip; the TTL; the ranks
  F5  the labels: the quote provider, the fallback (live or the fund cache), the first label stays
  F6  the pass over runs: the store, the tag, off, a failure
  F7  the store: memory, Redis (a fake client), bad entries, the size cap
  F8  the real quote factory with fake providers: observe tags, off is byte-identical
  F9  version, pin, lane

Synthetic figures only. Run: pytest -q tests/test_de_fund_of_record_v5166.py
"""
from __future__ import annotations

import asyncio
import copy
import json
import os
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from core import data_engine_v2 as de

ROOT = Path(__file__).resolve().parents[1]
DAY = 86400.0
T0 = 1_796_400_000.0
YAHOO = {"revenue_ttm": 583.1e6, "revenue_growth_yoy": 0.117, "gross_margin": 37.76, "operating_margin": 12.0,
         "profit_margin": 9.5, "eps_ttm": 2.32, "free_cash_flow_ttm": 90e6}
EODHD = {"revenue_ttm": 659.1e6, "revenue_growth_yoy": 0.1809, "gross_margin": 25.5, "operating_margin": 12.2,
         "profit_margin": 9.5, "eps_ttm": 2.32, "free_cash_flow_ttm": 91e6, "debt_to_equity": 0.4}


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for key in tuple(os.environ):
        if key.startswith("TFB_"):
            monkeypatch.delenv(key)
    monkeypatch.setattr(de, "_FOR_STORE", {})
    monkeypatch.setattr(de, "_FOR_STATS", {"rows": 0, "held_rows": 0, "held_fields": 0, "adopted": 0})
    monkeypatch.setattr(de, "_fund_lkg_redis_client", lambda: None)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **kw: pytest.fail("unexpected external HTTP"))


def observe(monkeypatch):
    monkeypatch.setenv("TFB_FUND_OF_RECORD", "observe")


# ----------------------------------------------------------------------------- F1
@pytest.mark.parametrize("value, mode", [(None, "off"), ("observe", "observe"), (" OBSERVE ", "observe"),
                                         ("off", "off"), ("enforce", "off"), ("on", "off"), ("1", "off")])
def test_f1_the_switch(monkeypatch, value, mode):
    if value is not None:
        monkeypatch.setenv("TFB_FUND_OF_RECORD", value)
    assert de._fund_of_record_mode() == mode


@pytest.mark.parametrize("value, days", [(None, 10), ("3", 3), ("0", 1), ("-5", 1), ("500", 120), ("x", 10),
                                         ("nan", 10), ("2.5", 2.5)])
def test_f1_the_ttl(monkeypatch, value, days):
    if value is not None:
        monkeypatch.setenv("TFB_FUND_OF_RECORD_TTL_D", value)
    assert de._fund_of_record_ttl_s() == days * DAY


# ----------------------------------------------------------------------------- F2
def test_f2_reading_a_field():
    key = de._MPC_UNIT_KEY
    assert de._for_value({"gross_margin": 0.3776, key: {"gross_margin": {"unit": "fraction", "value": 0.3776}}},
                         "gross_margin") == pytest.approx(37.76)
    assert de._for_value({"gross_margin": 25.5, key: {"gross_margin": {"unit": "percent_points", "value": 25.5}}},
                         "gross_margin") == 25.5
    for field in ("operating_margin", "profit_margin"):                                  # all three margins
        assert de._for_value({field: 0.095, key: {field: {"unit": "fraction", "value": 0.095}}},
                             field) == pytest.approx(9.5)
    assert de._for_close("profit_margin", 9.5, 10.0) and not de._for_close("profit_margin", 9.5, 10.01)
    assert de._for_value({"gross_margin": 37.76}, "gross_margin") == 37.76            # no receipt: legacy points
    assert de._for_value({"gross_margin": 37.76, key: {"gross_margin": {"unit": "fraction", "value": 0.5}}},
                         "gross_margin") is None                                       # a stale receipt proves nothing
    assert de._for_value({"revenue_ttm": 5e8}, "revenue_ttm") == 5e8
    for bad in (None, "", "nan", "inf", True, "n/a"):
        assert de._for_value({"revenue_ttm": bad}, "revenue_ttm") is None
    assert de._for_value({}, "eps_ttm") is None


# ----------------------------------------------------------------------------- F3
@pytest.mark.parametrize("field, a, b, close", [
    ("gross_margin", 25.5, 26.0, True), ("gross_margin", 25.5, 26.01, False), ("operating_margin", -3, -3.4, True),
    ("revenue_growth_yoy", 0.117, 0.1809, False), ("revenue_growth_yoy", -0.4772, -0.477, True),
    ("revenue_growth_yoy", 1.5652, 0.0156, False), ("revenue_growth_yoy", 0.50, 0.51, True),
    ("revenue_growth_yoy", 0.10, 0.106, False),
    ("debt_to_equity", 1.00, 1.05, True), ("debt_to_equity", 1.00, 1.06, False), ("debt_to_equity", 0.0, 0.01, True),
    ("eps_ttm", 2.32, 2.33, True), ("eps_ttm", 2.0, 2.05, False), ("eps_ttm", 100.0, 102.0, True),
    ("revenue_ttm", 583.1e6, 659.1e6, False), ("revenue_ttm", 100e6, 102e6, True), ("revenue_ttm", 100e6, 102.1e6, False),
    ("free_cash_flow_ttm", 0.0, 1.0, True), ("free_cash_flow_ttm", 0.0, 2.0, False),
])
def test_f3_when_two_readings_agree(field, a, b, close):
    assert de._for_close(field, a, b) is close and de._for_close(field, b, a) is close


# ----------------------------------------------------------------------------- F4
TTL = 10 * DAY


@pytest.mark.parametrize("rec, source, value, verdict, kept", [
    (None, "yahoo", 5.0, "adopt", [5.0, "yahoo", T0]),
    (None, "eodhd", 5.0, "adopt", [5.0, "eodhd", T0]),
    (None, "cache", 5.0, "skip", None), (None, "lkg", 5.0, "skip", None), (None, "copy", 5.0, "skip", None),
    ([9.0, "yahoo", T0 - TTL - 1], "eodhd", 5.0, "adopt", [5.0, "eodhd", T0]),       # expired: the source that answers
    ([9.0, "yahoo", T0 - TTL - 1], "cache", 5.0, "skip", None),
    ([9.0, "yahoo", T0 - TTL], "eodhd", 5.0, "hold", [9.0, "yahoo", T0 - TTL]),      # TTL exactly: still live
    ([9.0, "yahoo", T0 - DAY], "eodhd", 5.0, "hold", [9.0, "yahoo", T0 - DAY]),
    ([9.0, "yahoo", T0 - DAY], "eodhd", 9.1, "agree", [9.0, "yahoo", T0 - DAY]),
    ([9.0, "yahoo", T0 - DAY], "cache", 5.0, "hold", [9.0, "yahoo", T0 - DAY]),
    ([9.0, "yahoo", T0 - DAY], "lkg", 9.0, "agree", [9.0, "yahoo", T0 - DAY]),
    ([9.0, "yahoo", T0 - DAY], "yahoo", 5.0, "adopt", [5.0, "yahoo", T0]),            # the source of record reports
    ([9.0, "eodhd", T0 - DAY], "yahoo", 5.0, "adopt", [5.0, "yahoo", T0]),            # the higher rank takes over
    ([9.0, "eodhd", T0 - DAY], "eodhd", 5.0, "adopt", [5.0, "eodhd", T0]),
    ([9.0, "eodhd", T0 - DAY], "cache", 5.0, "hold", [9.0, "eodhd", T0 - DAY]),
    ([9.0, "yahoo", "bad"], "eodhd", 5.0, "adopt", [5.0, "eodhd", T0]),                 # a broken time: not live
])
def test_f4_the_decision(rec, source, value, verdict, kept):
    assert de._for_decide("eps_ttm", rec, value, source, T0, TTL) == (verdict, kept)


# ----------------------------------------------------------------------------- F5
def test_f5_the_labels():
    src = de._for_track({"revenue_ttm": 1.0, "eps_ttm": None, "gross_margin": "n/a"}, {}, "eodhd")
    assert src == {"revenue_ttm": "eodhd"}
    de._for_track({"revenue_ttm": 2.0, "eps_ttm": 3.0, "gross_margin": 20.0}, src, "yahoo")
    assert src == {"revenue_ttm": "eodhd", "eps_ttm": "yahoo", "gross_margin": "yahoo"}   # the first label stays
    de._for_track({"debt_to_equity": 0.5, "pe_ttm": 9.0}, src, "lkg")
    assert src["debt_to_equity"] == "lkg" and "pe_ttm" not in src                         # only the eight fields
    assert [de._for_provider_label({"data_provider": dp}) for dp in
            ("eodhd", "EODHD", "yahoo_chart", "yahoo", "snapshot:eodhd", "history_or_fallback", "", None)] == \
        ["eodhd", "eodhd", "yahoo", "yahoo", "copy", "copy", "copy", "copy"]
    assert de._for_fallback_label("a; b", {"warnings": "a; b; fund_cache:hit:8h:23"}) == "cache"
    assert de._for_fallback_label("a; b", {"warnings": "a; b; eodhd_fundamentals_fallback_applied"}) == "eodhd"
    assert de._for_fallback_label("fund_cache:hit:8h:23", {"warnings": "fund_cache:hit:8h:23"}) == "eodhd"
    assert de._for_fallback_label(None, {"warnings": ["x", "fund_cache:hit:3h:20:nt"]}) == "cache"
    assert de._for_fallback_label(None, {"warnings": "fund_cache:would_hit:3h"}) == "eodhd"   # observe: not filled
    assert de._FOR_FIELDS == ("revenue_ttm", "revenue_growth_yoy", "gross_margin", "operating_margin",
                              "profit_margin", "eps_ttm", "free_cash_flow_ttm", "debt_to_equity")
    assert de._FOR_RANK == {"yahoo": 2, "eodhd": 1}


# ----------------------------------------------------------------------------- F6
def labels(row, src):
    return {f: src for f in de._FOR_FIELDS if row.get(f) is not None}


def test_f6_the_pass_over_runs(monkeypatch):
    assert de._fund_of_record_pass("SYN.US", dict(YAHOO), labels(YAHOO, "yahoo"), T0) is None   # off
    assert de._FOR_STORE == {}
    observe(monkeypatch)
    # day 1, Yahoo answers: its figures become the record; nothing to flag
    assert de._fund_of_record_pass("syn.us", dict(YAHOO), labels(YAHOO, "yahoo"), T0) is None
    rec = de._FOR_STORE["SYN.US"]["fields"]
    assert rec["revenue_ttm"] == [583.1e6, "yahoo", T0] and "debt_to_equity" not in rec
    # day 2, Yahoo is down, EODHD fills: the fields that differ are named; equal ones and D/E are not
    tag = de._fund_of_record_pass("SYN.US", dict(EODHD), labels(EODHD, "eodhd"), T0 + DAY)
    assert tag == ("fund_of_record:observe:revenue_ttm@eodhd~yahoo+revenue_growth_yoy@eodhd~yahoo+"
                   "gross_margin@eodhd~yahoo")
    rec = de._FOR_STORE["SYN.US"]["fields"]
    assert rec["revenue_ttm"] == [583.1e6, "yahoo", T0]                                   # kept
    assert rec["debt_to_equity"] == [0.4, "eodhd", T0 + DAY]                              # no record yet: adopted
    assert rec["operating_margin"] == [12.0, "yahoo", T0]                                 # agree: kept as is
    # day 3, the fund cache fills with Yahoo's figures: they agree
    assert de._fund_of_record_pass("SYN.US", dict(YAHOO), labels(YAHOO, "cache"), T0 + 2 * DAY) is None
    # day 4, Yahoo again with a new quarter: the record follows its source, no flag
    q2 = dict(YAHOO, revenue_ttm=600e6)
    assert de._fund_of_record_pass("SYN.US", q2, labels(q2, "yahoo"), T0 + 3 * DAY) is None
    assert de._FOR_STORE["SYN.US"]["fields"]["revenue_ttm"] == [600e6, "yahoo", T0 + 3 * DAY]
    # 11 days without Yahoo: its record has expired and EODHD's figures are adopted, unflagged
    assert de._fund_of_record_pass("SYN.US", dict(EODHD), labels(EODHD, "eodhd"), T0 + 14 * DAY) is None
    assert de._FOR_STORE["SYN.US"]["fields"]["revenue_ttm"] == [659.1e6, "eodhd", T0 + 14 * DAY]
    # Yahoo comes back: it takes the record over without a flag
    assert de._fund_of_record_pass("SYN.US", dict(YAHOO), labels(YAHOO, "yahoo"), T0 + 15 * DAY) is None
    assert de._FOR_STATS == {"rows": 6, "held_rows": 1, "held_fields": 3, "adopted": 30}


def test_f6_the_rows_it_does_not_change_and_its_failures(monkeypatch):
    observe(monkeypatch)
    row = dict(YAHOO)
    de._fund_of_record_pass("SYN.US", row, labels(row, "yahoo"), T0)
    same = dict(EODHD)
    de._fund_of_record_pass("SYN.US", same, labels(same, "eodhd"), T0 + DAY)
    assert same == EODHD and row == YAHOO                                    # observe never writes on the row
    assert de._fund_of_record_pass("", dict(YAHOO), labels(YAHOO, "yahoo"), T0) is None
    assert de._fund_of_record_pass("SYN.US", None, {}, T0) is None
    assert de._fund_of_record_pass("SYN.US", {"revenue_ttm": "x"}, {"revenue_ttm": "eodhd"}, T0) is None
    assert de._fund_of_record_pass("NEW.US", {"revenue_ttm": 5.0}, {}, T0) is None    # no label: not read
    assert "NEW.US" not in de._FOR_STORE
    assert de._fund_of_record_pass("NEW.US", {"revenue_ttm": 5.0}, {"revenue_ttm": "cache"}, T0) is None
    assert "NEW.US" not in de._FOR_STORE                                     # a copy never seeds a record

    def boom(*a, **kw):
        raise RuntimeError("store down")
    monkeypatch.setattr(de, "_for_load", boom)
    assert de._fund_of_record_pass("SYN.US", dict(EODHD), labels(EODHD, "eodhd"), T0 + DAY) is None


# ----------------------------------------------------------------------------- F7
class FakeRedis:
    def __init__(self, fail=False):
        self.data, self.ttl, self.fail = {}, {}, fail

    def get(self, key):
        if self.fail:
            raise ConnectionError("down")
        return self.data.get(key)

    def setex(self, key, ttl, value):
        if self.fail:
            raise ConnectionError("down")
        self.data[key], self.ttl[key] = value, ttl


def test_f7_the_store(monkeypatch):
    observe(monkeypatch)
    fake = FakeRedis()
    monkeypatch.setattr(de, "_fund_lkg_redis_client", lambda: fake)
    de._fund_of_record_pass("SYN.US", dict(YAHOO), labels(YAHOO, "yahoo"), T0)
    key = "tfb:fund_of_record:v1:SYN.US"
    assert json.loads(fake.data[key])["fields"]["eps_ttm"] == [2.32, "yahoo", T0]
    assert fake.ttl[key] == int(10 * DAY + 7 * DAY)
    # another worker (empty memory) reads Redis and flags the same switch
    monkeypatch.setattr(de, "_FOR_STORE", {})
    tag = de._fund_of_record_pass("SYN.US", dict(EODHD), labels(EODHD, "eodhd"), T0 + DAY)
    assert tag.startswith("fund_of_record:observe:revenue_ttm@eodhd~yahoo")
    # bad entries are ignored field by field
    fake.data[key] = json.dumps({"fields": {"eps_ttm": [1, "yahoo", T0], "revenue_ttm": [1, "nobody", T0],
                                            "gross_margin": [1, "yahoo"], "profit_margin": ["x", "yahoo", T0],
                                            "operating_margin": [1, "yahoo", 0], "pe_ttm": [1, "yahoo", T0]}})
    monkeypatch.setattr(de, "_FOR_STORE", {})
    assert de._for_load("SYN.US") == {"eps_ttm": [1.0, "yahoo", T0]}
    for raw in ("not json", json.dumps([1, 2]), json.dumps({"fields": "x"}), ""):
        fake.data[key] = raw
        monkeypatch.setattr(de, "_FOR_STORE", {})
        assert de._for_load("SYN.US") == {}
    # a client that fails: memory only, no exception
    monkeypatch.setattr(de, "_fund_lkg_redis_client", lambda: FakeRedis(fail=True))
    monkeypatch.setattr(de, "_FOR_STORE", {})
    assert de._for_load("SYN.US") == {}
    de._for_save("SYN.US", {"eps_ttm": [2.0, "yahoo", T0]}, T0)
    assert de._FOR_STORE["SYN.US"]["fields"] == {"eps_ttm": [2.0, "yahoo", T0]}
    # the size cap keeps the newest
    monkeypatch.setattr(de, "_fund_lkg_redis_client", lambda: None)
    monkeypatch.setattr(de, "_FOR_MAX_SYMBOLS", 3)
    monkeypatch.setattr(de, "_FOR_STORE", {})
    for i in range(5):
        de._for_save("S%d.US" % i, {"eps_ttm": [1.0, "yahoo", T0 + i]}, T0 + i)
    assert sorted(de._FOR_STORE) == ["S2.US", "S3.US", "S4.US"]


# ----------------------------------------------------------------------------- F8
SOURCE = {
    "symbol": "SYNTH.US", "name": "Synthetic equity", "asset_class": "Equity", "currency": "USD",
    "exchange": "NASDAQ", "country": "USA", "sector": "Technology", "current_price": 100.0,
    "previous_close": 99.0, "open_price": 99.5, "day_high": 101.0, "day_low": 99.0,
    "week_52_high": 120.0, "week_52_low": 80.0, "pe_ttm": 10.0, "market_cap": 1e10,
    "volume": 1e6, "avg_volume_10d": 1e6, "avg_volume_30d": 1e6, "float_shares": 1e8, "rsi_14": 55.0,
    "volatility_30d": .2, "volatility_90d": .2, "max_drawdown_1y": -.1, "beta_5y": 1.0, "var_95_1d": -.02,
    "sharpe_1y": 1.0, "data_provider": "eodhd", "data_quality": "GOOD",
}


def run_factory(monkeypatch, yahoo_up, cache_hit=False):
    async def yahoo(row, *args):
        row = dict(row)
        if yahoo_up:
            row.update({k: v for k, v in YAHOO.items() if row.get(k) is None})
            de._aq_append_warning(row, "yahoo_enrichment_applied")
        return row

    async def fallback(row, *args):
        row = dict(row)
        missing = {k: v for k, v in EODHD.items() if row.get(k) is None}
        if missing:
            row.update(missing)
            de._aq_append_warning(row, "fund_cache:hit:8h:23" if cache_hit else "eodhd_fundamentals_fallback_applied")
        return row

    engine = de.DataEngineV5(settings=SimpleNamespace(), providers=["eodhd"])
    monkeypatch.setattr(engine, "_providers_for_instrument", lambda *args: ["eodhd"])
    monkeypatch.setattr(engine, "_fetch_patch", AsyncMock(side_effect=lambda *a, **kw: copy.deepcopy(SOURCE)))
    monkeypatch.setattr(engine, "_apply_yahoo_enrichment_pass", yahoo)
    monkeypatch.setattr(engine, "_apply_eodhd_fundamentals_fallback", fallback)
    monkeypatch.setattr(engine, "_get_history_patch_best_effort", AsyncMock(return_value={}))
    monkeypatch.setattr(engine, "_apply_news_veto", AsyncMock(return_value=None))
    return asyncio.run(engine._get_enriched_quote_impl("SYNTH.US", "Global_Markets"))


def tags(row):
    return [t for t in de._mpc_warning_parts(row) if t.startswith("fund_of_record")]


@pytest.fixture
def quiet(monkeypatch):
    for k, v in (("TFB_ENGINE_XPROVIDER_VERIFY", "0"), ("TFB_ENGINE_BAR_AGE_GATE", "0"), ("TFB_ENGINE_FUND_LKG", "0")):
        monkeypatch.setenv(k, v)


def test_f8_the_real_factory_in_observe(monkeypatch, quiet):
    observe(monkeypatch)
    quiet_env = dict(os.environ)
    first = run_factory(monkeypatch, yahoo_up=True)
    assert tags(first) == [] and de._FOR_STORE["SYNTH.US"]["fields"]["revenue_ttm"][1] == "yahoo"
    assert de._FOR_STORE["SYNTH.US"]["fields"]["debt_to_equity"][1] == "eodhd"     # Yahoo has none: EODHD's
    second = run_factory(monkeypatch, yahoo_up=False)
    assert tags(second) == ["fund_of_record:observe:revenue_ttm@eodhd~yahoo+revenue_growth_yoy@eodhd~yahoo+"
                            "gross_margin@eodhd~yahoo"]
    assert second["revenue_ttm"] == EODHD["revenue_ttm"]                            # observe: the row is as filled
    third = run_factory(monkeypatch, yahoo_up=False, cache_hit=True)
    assert tags(third) == ["fund_of_record:observe:revenue_ttm@cache~yahoo+revenue_growth_yoy@cache~yahoo+"
                           "gross_margin@cache~yahoo"]
    assert dict(os.environ) == quiet_env


def test_f8_off_is_byte_identical(monkeypatch, quiet):
    plain = run_factory(monkeypatch, yahoo_up=False)
    monkeypatch.setenv("TFB_FUND_OF_RECORD", "off")
    off = run_factory(monkeypatch, yahoo_up=False)
    clock = ("last_updated_utc", "last_updated_riyadh", "scoring_updated_utc", "scoring_updated_riyadh",
             "warnings")                                                       # the run's own times

    def timeless(row):
        out = {k: v for k, v in row.items() if k not in clock}
        out["warnings"] = [w for w in de._mpc_warning_parts(row) if not w.startswith("acquisition_acquired_at:")]
        return out
    assert tags(plain) == tags(off) == [] and de._FOR_STORE == {}
    assert timeless(plain) == timeless(off)
    src = Path(de.__file__).read_text(encoding="utf-8")
    i = src.index("async def _get_enriched_quote_impl")
    body = src[i:src.index("async def get_enriched_quote(", i)]
    order = [body.index(s) for s in (
        "_for_on = _fund_of_record_mode() != \"off\" and not _is_empty_data_row(merged)",
        "_for_track(merged, _for_src, _for_provider_label(merged))",
        "merged = await self._apply_yahoo_enrichment_pass(merged, sym, page_ctx)",
        "_for_track(merged, _for_src, \"yahoo\")",
        "merged = await self._apply_eodhd_fundamentals_fallback(merged, sym, page_ctx)",
        "_for_track(merged, _for_src, _for_fallback_label(_for_w0, merged))",
        "_fund_lkg_capture(sym, merged)",
        "_for_track(merged, _for_src, \"lkg\")",
        "_for_tag = _fund_of_record_pass(sym, merged, _for_src)",
        "merged = _apply_phase_bb_sanity(merged)")]
    assert order == sorted(order)                       # labels at each pass, the record after every source spoke


# ----------------------------------------------------------------------------- F9
def test_f9_version_pin_lane():
    assert de.__version__ == "5.166.0"
    src = Path(de.__file__).read_text(encoding="utf-8")
    assert "Data Engine V2 - GLOBAL-FIRST ORCHESTRATOR - v5.166.0" in src
    assert "WHY v5.166.0 - ONE SOURCE OF RECORD PER FUNDAMENTALS FIELD (observe first)" in src
    vd = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("core.data_engine_v2", "__version__", "5.166.0", "data engine")' in vd
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_de_fund_of_record_v5166.py" in ci
