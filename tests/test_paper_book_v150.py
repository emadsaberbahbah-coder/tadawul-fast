"""tests/test_paper_book_v150.py - scripts/paper_book.py 1.5.0 [REAL] (the outside review of 8 Dec, CG-3 and CG-7).

Invented names only.
  R1 kept(): the part of a dividend step the account keeps; no step is left as it is
  R2 entry_stop: a buy whose session low reaches its stop is sold at the stop that day; off is 1.4.0
  R3 entry_stop leaves a buy whose low stays above the stop, and a position held from before, as 1.4.0
  R4 div_keep: a held position, SPY (arm D) and doing nothing (arm C) grow by 70 % of the dividend step
  R5 the knobs and the page note; the workflow, the version, the pin and the CI lane
  R6 each dividend step is kept, then compounded; SPY in arm D and in arm K agree (Codex P2 on #1212)
"""
from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest
import yaml

from scripts import paper_book as pb
from tests.test_paper_book import SESSIONS, _orders, bar, bars_rows, spy_flat

D = dt.date
ROOT = Path(__file__).resolve().parents[1]


def test_r1_kept():
    assert pb.kept(1.10, 0.7) == pytest.approx(1.07)
    assert pb.kept(1.10, 1.0) == pytest.approx(1.10) and pb.kept(1.10, 0.0) == 1.0
    assert pb.kept(1.0, 0.7) == 1.0 and pb.kept(0.98, 0.7) == 0.98


def table_entry_day(low):
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    t["AAA.US"][D(2026, 11, 3)] = bar(99, 100, low, 99.5)                     # filled at the open 99
    return pb.Bars(bars_rows(t))


def test_r2_a_buy_that_falls_through_its_stop_the_same_day():
    bars = table_entry_day(low=91.0)                                          # the stop 92 is reached that day
    orders = _orders({"symbol": "AAA.US", "qty": 10, "limit": 101.0, "stop": 92.0})
    on = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, entry_stop=True)
    a = on["arms"]["A"]["orders"][0]
    assert (a["fill"], a["fill_date"], a["exit"], a["exit_date"]) == (99, D(2026, 11, 3), 92.0, D(2026, 11, 3))
    assert a["result"].endswith("stopped the day it was bought")
    assert a["pl_sar"] == pytest.approx(10 * 92 * 3.75 - 7.5 - (10 * 99 * 3.75 + 7.5))
    assert on["arms"]["A"]["open"] == 0
    # off (1.4.0): the position is carried; the next sessions' lows (99) never reach the stop
    off = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)
    b = off["arms"]["A"]["orders"][0]
    assert b["exit"] is None and b["result"].endswith("; open") and off["arms"]["A"]["open"] == 1
    # every buying arm reads it (F and J and K place A's orders too)
    for arm in ("A", "F", "J", "K"):
        o = dict(orders, **{arm: orders["A"]})
        got = pb.run_arms(o, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, entry_stop=True)
        assert got["arms"][arm]["orders"][0]["result"].endswith("stopped the day it was bought"), arm


def test_r3_what_entry_stop_leaves_alone():
    bars = table_entry_day(low=93.0)                                          # the low stays above 92
    orders = _orders({"symbol": "AAA.US", "qty": 10, "limit": 101.0, "stop": 92.0})
    on = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, entry_stop=True)
    off = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)
    assert on["arms"]["A"]["values"] == off["arms"]["A"]["values"]
    assert on["arms"]["A"]["orders"][0]["result"] == off["arms"]["A"]["orders"][0]["result"]
    # a position bought earlier is stopped by the 1.4.0 rule, once
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS}}
    t["AAA.US"][D(2026, 11, 3)] = bar(99, 100, 98, 99.5)
    t["AAA.US"][D(2026, 11, 6)] = bar(95, 96, 91, 93)
    bars2 = pb.Bars(bars_rows(t))
    got = pb.run_arms(orders, bars2, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, entry_stop=True)
    a = got["arms"]["A"]["orders"][0]
    assert a["exit_date"] == D(2026, 11, 6) and a["result"].endswith("stopped")


def test_r4_dividends_as_the_account_keeps_them():
    t = {"SPY": {d: bar(500, 500, 500, 500, 500.0) for d in SESSIONS},
         "AAA.US": {d: bar(100, 101, 99, 100, 95.0) for d in SESSIONS[:2]}}
    for d in SESSIONS[2:]:
        t["AAA.US"][d] = bar(100, 101, 99, 100, 100.0)                       # the factor steps up 100 / 95
    for d in SESSIONS[5:]:
        t["SPY"][d] = bar(500, 500, 500, 500, 510.0)                         # SPY's factor steps up 1.02
    bars = pb.Bars(bars_rows(t))
    orders = _orders({"symbol": "AAA.US", "qty": 20, "limit": 101.0, "stop": 50.0})
    full = pb.run_arms(orders, bars, [], D(2026, 11, 2), 10000.0, 7.5, 50, 10.0)
    kept = pb.run_arms(orders, bars, [], D(2026, 11, 2), 10000.0, 7.5, 50, 10.0, div_keep=0.7)
    pos = 20 * 100 * 3.75
    last = SESSIONS[-1]
    assert full["arms"]["A"]["values"][last] == pytest.approx(10000.0 - 7.5 - pos + pos * (100 / 95.0))
    assert kept["arms"]["A"]["values"][last] == pytest.approx(10000.0 - 7.5 - pos + pos * (1 + (100 / 95.0 - 1) * 0.7))
    assert kept["arms"]["A"]["orders"][0]["pl_sar"] == pytest.approx(pos * (1 + (100 / 95.0 - 1) * 0.7) - pos - 7.5)
    # SPY, arm D
    sh = int((10000.0 - 7.5) // (500 * 3.75))
    assert kept["arms"]["D"]["values"][last] == pytest.approx(10000.0 - 7.5 - sh * 500 * 3.75 + sh * 500 * 1.014 * 3.75)
    assert full["arms"]["D"]["values"][last] == pytest.approx(10000.0 - 7.5 - sh * 500 * 3.75 + sh * 500 * 1.02 * 3.75)
    # doing nothing, arm C: a held lot grows by the kept part too
    lots = [{"symbol": "AAA.US", "ccy": "USD", "shares": 10, "buy": D(2026, 10, 1), "sell": None, "buy_price": 90}]
    c = pb.run_arms({"A": [], "B": []}, bars, lots, D(2026, 11, 2), 3750.0, 7.5, 21, 10.0, div_keep=0.7)["arms"]["C"]
    assert c["values"][last] == pytest.approx(3750.0 * (1 + (100 / 95.0 - 1) * 0.7))


def test_r5_knobs_page_workflow_version_pin_lane(monkeypatch):
    raw = (ROOT / ".github/workflows/paper_book.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PAPER_ENTRY_STOP"] == "${{ vars.TFB_PAPER_ENTRY_STOP || 'on' }}"
    assert env["TFB_PAPER_DIV_KEEP_PCT"] == "${{ vars.TFB_PAPER_DIV_KEEP_PCT || '70' }}"
    assert "# VERSION 1.5.0 (2026-12-08)" in raw
    src = (ROOT / "scripts/paper_book.py").read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ in ("1.5.0", "1.6.0", "1.7.0", "1.8.0", "1.9.0", "1.9.1") and "v1.5.0 (2026-12-08) - [REAL]" in src
    assert 'entry_stop = _env("TFB_PAPER_ENTRY_STOP", "off")' in src
    assert '_env_num("TFB_PAPER_DIV_KEEP_PCT", 100.0, 0.0, 100.0)' in src
    assert ('("paper_book", "%s", "paper book")' % pb.__version__
            in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8"))
    assert "tests/test_paper_book_v150.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


def test_r6_each_dividend_step_is_kept_then_compounded():
    """Codex P2 on #1212: two 10 % steps at a 70 % keep give 1.07 x 1.07, not 1 + 0.21 x 0.7 - and SPY held by arm D
    and by arm K's index agree."""
    t = {"SPY": {}}
    for i, d in enumerate(SESSIONS):
        a = 500.0 if i < 3 else (550.0 if i < 6 else 605.0)                 # factor 1.0 -> 1.1 -> 1.21, close flat
        t["SPY"][d] = bar(500, 500, 500, 500, a)
    bars = pb.Bars(bars_rows(t))
    assert bars.growth("SPY", SESSIONS[0], SESSIONS[-1], None, 0.7) == pytest.approx(1.07 * 1.07)
    assert bars.growth("SPY", SESSIONS[0], SESSIONS[-1], None, 1.0) == pytest.approx(1.21)
    assert bars.growth("SPY", SESSIONS[0], SESSIONS[2], None, 0.7) == pytest.approx(1.0)
    assert bars.growth("SPY", SESSIONS[3], SESSIONS[-1], None, 0.7) == pytest.approx(1.07)   # from after the first step
    res = pb.run_arms({"A": [], "B": []}, bars, [], SESSIONS[0], 37500.0, 0.0, 21, 0.0, div_keep=0.7)
    sh = int(37500.0 // (500 * 3.75))
    assert res["arms"]["D"]["values"][SESSIONS[-1]] == pytest.approx(sh * 500 * 3.75 * 1.07 * 1.07)
    assert res["arms"]["D"]["values"][SESSIONS[-1]] == pytest.approx(res["arms"]["K"]["values"][SESSIONS[-1]], rel=1e-3)
