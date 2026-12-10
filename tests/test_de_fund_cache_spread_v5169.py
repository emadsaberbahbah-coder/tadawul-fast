#!/usr/bin/env python3
"""tests/test_de_fund_cache_spread_v5169.py
core/data_engine_v2.py v5.169.0 [FUND-SPREAD]: the fundamentals cache window
is spread over the symbols (TFB_EODHD_FUND_CACHE_SPREAD_PCT, default 0 = off).

The real _fund_cache_window_s, _fund_cache_lookup and
_apply_eodhd_fundamentals_fallback are run; only the provider wire is the
counting fixture of tests/test_de_fund_cache_first_p154c.py. Symbols are
invented. No Redis (memory layer), stores cleared per test.
"""
from __future__ import annotations

import time

import pytest

import core.data_engine_v2 as de
from tests.test_de_fund_cache_first_p154c import REAL_ROWS, _Calls, _engine, _fc, _run, _table

H = 3600.0
BASE_TS = 1_796_800_000.0                      # a fixed capture time for the pure checks
SYMBOLS = ["ZQ%04d.XX" % i for i in range(1200)]
GRID_H = (7.85, 8.13, 8.02)                    # the three daily syncs are about 8 hours apart


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    for k in ("TFB_EODHD_FUND_CACHE", "TFB_EODHD_FUND_CACHE_TTL_H", "TFB_EODHD_FUND_CACHE_SPREAD_PCT",
              "TFB_EODHD_FUND_NEG_TTL_H", "TFB_EODHD_FUND_FALLBACK_SKIP_PAGES", "TFB_ENGINE_FUND_LKG_TTL_H"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG", "1")
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG_REDIS", "0")
    monkeypatch.setenv("TFB_FUND_UNIT_SENTRY", "off")
    de._FUND_LKG_STORE.clear()
    de._FUND_NEG_STORE.clear()
    yield
    de._FUND_LKG_STORE.clear()
    de._FUND_NEG_STORE.clear()


def _arm(monkeypatch, ttl_h, spread, lkg_h=240):
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG_TTL_H", str(lkg_h))
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE_TTL_H", str(ttl_h))
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE_SPREAD_PCT", str(spread))


def test_version_is_5_169_0():
    assert de.__version__ == "5.169.0"


@pytest.mark.parametrize("raw,want", [
    (None, 0.0), ("", 0.0), ("0", 0.0), ("50", 50.0), (" 37.5 ", 37.5), ("90", 90.0),
    ("150", 90.0), ("-5", 0.0), ("nan", 0.0), ("half", 0.0), ("1e-9", 1e-9),
])
def test_spread_setting_is_read_as_a_bounded_number(monkeypatch, raw, want):
    if raw is not None:
        monkeypatch.setenv("TFB_EODHD_FUND_CACHE_SPREAD_PCT", raw)
    assert de._fund_cache_spread_pct() == want


def test_spread_off_keeps_one_window_for_every_symbol(monkeypatch):
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE_TTL_H", "24")
    for raw in (None, "0", "-3", "x"):
        if raw is None:
            monkeypatch.delenv("TFB_EODHD_FUND_CACHE_SPREAD_PCT", raising=False)
        else:
            monkeypatch.setenv("TFB_EODHD_FUND_CACHE_SPREAD_PCT", raw)
        assert {de._fund_cache_window_s(s, BASE_TS + i * 977.0) for i, s in enumerate(SYMBOLS)} == {24 * H}


def test_window_lies_between_the_spread_floor_and_the_ttl(monkeypatch):
    _arm(monkeypatch, 72, 50)
    ws = [de._fund_cache_window_s(s, BASE_TS) for s in SYMBOLS]
    assert min(ws) > 36 * H and max(ws) <= 72 * H
    assert min(ws) < 37 * H and max(ws) > 71 * H            # the whole range is used
    mean_h = sum(ws) / len(ws) / H
    assert 52.5 < mean_h < 55.5                              # even over the range: the middle is 54 h
    quarters = [sum(1 for w in ws if 36 * H + q * 9 * H < w <= 36 * H + (q + 1) * 9 * H) for q in range(4)]
    assert min(quarters) > 0.2 * len(ws) and max(quarters) < 0.3 * len(ws)


def test_window_scales_with_the_spread(monkeypatch):
    _arm(monkeypatch, 100, 20)
    ws = [de._fund_cache_window_s(s, BASE_TS) for s in SYMBOLS]
    assert min(ws) > 80 * H and max(ws) <= 100 * H and min(ws) < 81 * H
    _arm(monkeypatch, 100, 90)
    ws = [de._fund_cache_window_s(s, BASE_TS) for s in SYMBOLS]
    assert min(ws) > 10 * H and min(ws) < 11 * H and max(ws) <= 100 * H


def test_window_is_fixed_by_the_symbol_and_the_capture_hour(monkeypatch):
    _arm(monkeypatch, 72, 50)
    hour_start = (BASE_TS // H) * H
    for s in SYMBOLS[:200]:
        a = de._fund_cache_window_s(s, hour_start + 5.0)
        assert a == de._fund_cache_window_s(s, hour_start + 3590.0)          # same hour, same window
        assert a == de._fund_cache_window_s(s.lower(), hour_start + 5.0)     # the symbol's case does not matter
        assert a == de._fund_cache_window_s("  %s " % s, hour_start + 5.0)
    changed = sum(1 for s in SYMBOLS
                  if de._fund_cache_window_s(s, hour_start) != de._fund_cache_window_s(s, hour_start + 8 * H))
    assert changed > 0.99 * len(SYMBOLS)                                      # a refresh draws a new share
    same_hour = {de._fund_cache_window_s(s, hour_start) for s in SYMBOLS}
    assert len(same_hour) > 0.99 * len(SYMBOLS)                               # symbols differ from one another


def test_window_never_under_one_hour_nor_over_the_ttl(monkeypatch):
    _arm(monkeypatch, 1, 90)
    assert {de._fund_cache_window_s(s, BASE_TS) for s in SYMBOLS} == {H}
    _arm(monkeypatch, 2, 90)
    ws = [de._fund_cache_window_s(s, BASE_TS) for s in SYMBOLS]
    assert min(ws) == H and max(ws) <= 2 * H and max(ws) > 1.9 * H


def test_window_fails_open_to_the_ttl(monkeypatch):
    _arm(monkeypatch, 48, 50)
    for sym, ts in ((None, BASE_TS), ("ZQ0001.XX", None), ("ZQ0001.XX", "soon"), ("ZQ0001.XX", float("nan")),
                    ("ZQ0001.XX", float("inf"))):
        w = de._fund_cache_window_s(sym, ts)
        assert w == 48 * H or 24 * H < w <= 48 * H            # never raises, never outside the range
    assert de._fund_cache_window_s("ZQ0001.XX", "soon") == 48 * H
    assert de._fund_cache_window_s("ZQ0001.XX", float("nan")) == 48 * H


def _seed(sym, age_h, now):
    de._FUND_LKG_STORE[sym] = {"ts": now - age_h * H, "fields": {"debt_to_equity": 0.5}}


def test_lookup_expires_a_snapshot_at_its_own_window(monkeypatch):
    _arm(monkeypatch, 72, 50)
    now = time.time()
    checked = 0
    for s in SYMBOLS[:300]:
        for age_h in (20.0, 35.9, 40.0, 50.0, 60.0, 71.0, 72.5, 100.0):
            _seed(s, age_h, now)
            ts = de._FUND_LKG_STORE[s]["ts"]
            want_hit = age_h * H <= de._fund_cache_window_s(s, ts) - 2.0   # 2 s of slack for the clock
            want_miss = age_h * H > de._fund_cache_window_s(s, ts) + 2.0
            got = de._fund_cache_lookup(s)
            if want_hit:
                assert got is not None and got[0]["debt_to_equity"] == 0.5 and abs(got[1] - age_h * H) < 5.0
                checked += 1
            elif want_miss:
                assert got is None
                checked += 1
    assert checked > 2000
    for s in SYMBOLS[:300]:                       # the ends hold for every symbol
        _seed(s, 35.9, now)
        assert de._fund_cache_lookup(s) is not None
        _seed(s, 72.5, now)
        assert de._fund_cache_lookup(s) is None


def test_lookup_with_the_spread_off_uses_the_ttl(monkeypatch):
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE_TTL_H", "24")
    now = time.time()
    for s in SYMBOLS[:200]:
        _seed(s, 23.9, now)
        assert de._fund_cache_lookup(s) is not None
        _seed(s, 24.1, now)
        assert de._fund_cache_lookup(s) is None


def test_spread_never_serves_a_snapshot_older_than_the_ttl(monkeypatch):
    for spread in ("0", "30", "90"):
        _arm(monkeypatch, 48, spread)
        now = time.time()
        for s in SYMBOLS[:200]:
            _seed(s, 48.1, now)
            assert de._fund_cache_lookup(s) is None


def _refresh_shares(ttl_h, syncs=60):
    """Share of the symbols whose snapshot is due at each sync, when a due
    symbol is refreshed in that sync. Uses the real window."""
    cap = {s: 0.0 for s in SYMBOLS}
    t, shares = 0.0, []
    for k in range(syncs):
        t += GRID_H[k % 3]
        due = 0
        for s in SYMBOLS:
            if (t - cap[s]) * H > de._fund_cache_window_s(s, BASE_TS + cap[s] * H):
                cap[s] = t
                due += 1
        shares.append(due / len(SYMBOLS))
    return shares


def test_without_the_spread_every_symbol_comes_due_in_one_sync(monkeypatch):
    _arm(monkeypatch, 24, 0)
    shares = _refresh_shares(24)
    assert max(shares) == 1.0 and set(shares) == {0.0, 1.0}


def test_with_the_spread_no_sync_refreshes_more_than_a_third(monkeypatch):
    _arm(monkeypatch, 120, 50)
    shares = _refresh_shares(120, syncs=90)
    assert all(x == 0.0 for x in shares[:7])                 # nothing is due before half the TTL (60 h)
    assert max(shares) < 0.30                                # 1.0 without the spread
    late = shares[45:]
    days = [sum(late[i:i + 3]) for i in range(0, len(late) - 2, 3)]
    assert 0.15 < sum(days) / len(days) < 0.35               # about a quarter of the symbols a day
    assert max(days) < 0.45


def test_a_window_fixed_by_the_symbol_alone_would_pile_up_again(monkeypatch):
    """Why the capture hour is part of the key: with the symbol alone, the
    groups that share a period meet again in one sync."""
    _arm(monkeypatch, 72, 50)
    real = de._fund_cache_window_s
    monkeypatch.setattr(de, "_fund_cache_window_s", lambda s, ts: real(s, BASE_TS))
    lumpy = max(_refresh_shares(72, syncs=90)[45:])
    monkeypatch.setattr(de, "_fund_cache_window_s", real)
    mixed = max(_refresh_shares(72, syncs=90)[45:])
    assert lumpy > 0.5 and mixed < 0.35


def test_the_fallback_asks_the_provider_again_only_after_the_window(monkeypatch):
    """End to end through the real fallback: a cache hit inside the symbol's
    window, a provider request after it."""
    monkeypatch.setenv("TFB_EODHD_FUND_CACHE", "enforce")
    _arm(monkeypatch, 72, 50)
    calls = _Calls()
    eng = _engine(_table(), calls)
    row = REAL_ROWS["hit"][2]["input"]
    sym = row["symbol"].upper()
    _run(eng, row)
    assert calls.n == 1
    window_h = de._fund_cache_window_s(sym, de._FUND_LKG_STORE[sym]["ts"]) / H
    assert 36.0 < window_h <= 72.0
    de._FUND_LKG_STORE[sym]["ts"] = time.time() - 30 * H     # under every window
    out = _run(eng, row)
    assert calls.n == 1 and any(t.startswith("fund_cache:hit:30h:") for t in _fc(out))
    ts_old = time.time() - 73 * H                            # over every window
    de._FUND_LKG_STORE[sym]["ts"] = ts_old
    out = _run(eng, row)
    assert calls.n == 2 and _fc(out) == []
    assert de._FUND_LKG_STORE[sym]["ts"] > ts_old            # the refresh was captured again


def test_health_reports_the_window_in_force(monkeypatch):
    gates = de.surface_gate_states()
    assert gates["fund_cache_ttl_h"] == 24.0 and gates["fund_cache_spread_pct"] == 0.0
    _arm(monkeypatch, 120, 50)
    gates = de.surface_gate_states()
    assert gates["fund_cache_ttl_h"] == 120.0 and gates["fund_cache_spread_pct"] == 50.0
    monkeypatch.setenv("TFB_ENGINE_FUND_LKG_TTL_H", "72")     # the store's own life caps the window
    assert de.surface_gate_states()["fund_cache_ttl_h"] == 72.0


def test_shipped_with_its_pins():
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    src = (root / "core" / "data_engine_v2.py").read_text(encoding="utf-8")
    assert "Data Engine V2 - GLOBAL-FIRST ORCHESTRATOR - v5.169.0" in src
    assert "WHY v5.169.0 - THE FUNDAMENTALS CACHE DOES NOT COME DUE ALL AT ONCE" in src
    vd = (root / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("core.data_engine_v2", "__version__", "5.169.0", "data engine")' in vd
    ci = (root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_de_fund_cache_spread_v5169.py \\" in ci
    assert ("VERSION 1.1.156 (2026-12-10) -- THE FUNDAMENTALS CACHE IS SPREAD OVER THE SYMBOLS" in ci
            or "(1.1.156, 2026-12-10: THE FUNDAMENTALS CACHE IS SPREAD OVER THE SYMBOLS)" in ci)
    contract = (root / "docs" / "render_env_contract.md").read_text(encoding="utf-8")
    assert "| `fund_cache_spread_pct` | `TFB_EODHD_FUND_CACHE_SPREAD_PCT` |" in contract
