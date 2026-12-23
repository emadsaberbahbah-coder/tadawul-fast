#!/usr/bin/env python3
"""
tests/test_exit_plan_v1141_basis_exact.py - exit_plan 1.14.1 [BASIS-EXACT]
==========================================================================
The ledger stores a row's Stop and its dividend Basis to four decimals. Read back as Stop / rounded Basis and
multiplied by the exact factor of today's bars, the stop of a lot that has been paid a dividend came out a rounding
higher on every run and "the stop never moves down" kept it: the stop of record rose with every run, with no new
close behind it. These tests hold the record still:

    B1  _row_basis: the stored figure is replaced by the exact factor only when it is that factor's rounding
    B2  prior_row with the factor gives the stored stop back - also when the factor rounds UP
    B3  twenty runs on the same close: the stop is the same on each (and rises on each without the factor)
    B4  a dividend paid since the row was written still rebases the stop, once
    B5  Was and the stop without the news take the same path; BasisExact says a row was read on the factor
    B6  a carried record (LOT-CARRY) is read on the earlier lot's factor
    B7  the setting: on by default, off = 1.14.0's arithmetic; the workflow passes it; the version and the doc
    B8  a lot through twelve closes, twenty runs a close: the stop moves only on a close that gives a reason
    B9  run(): eight runs write one stop, and the run log counts the lots without naming them

All symbols, prices and factors are invented.
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import exit_plan as ep  # noqa: E402

TODAY = dt.date(2026, 11, 11)
D0 = dt.date(2026, 9, 1)
F_DOWN = 0.978134            # stored as 0.9781: the stored figure is BELOW the factor (the stop used to rise)
F_UP = 0.843168              # stored as 0.8432: the stored figure is ABOVE the factor (the stop used to sag)


def days(n, start=D0):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


def mk(closes, spread=0.01, start=D0, factor=1.0):
    return [(d, c, c * (1 + spread), c * (1 - spread), c, factor) for d, c in zip(days(len(closes), start), closes)]


def adjusted(closes, factor, spread=0.01):
    """A history whose bars up to the buy carry `factor` (a dividend was paid after the buy) and whose last bars
    carry 1.0 - what the provider returns after an ex-dividend date."""
    ds = days(len(closes))
    out = []
    for i, (d, c) in enumerate(zip(ds, closes)):
        f = factor if i < len(closes) - 3 else 1.0
        out.append((d, c * f, c * f * (1 + spread), c * f * (1 - spread), c * f, f))
    return out


def K(**over):
    k = ep.knobs()
    k.update(over)
    return k


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    import os
    for name in list(os.environ):
        if name.startswith("TFB_EXIT_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setenv("TFB_EXIT_EVIDENCE", "off")           # 1.16.0: this suite's bars end weeks before its clock; the rule has its own suite


def row(stop, basis, day="2026-11-10", bars_to="2026-11-10", **more):
    d = {"Date": day, "Lot": "L", "Symbol": "AAA.US", "Stop": stop, "TP1 Reached": "no",
         "Basis": basis, "Bars To": bars_to, "Action": "HOLD"}
    d.update(more)
    return d


# ----------------------------------------------------------------------------- B1
@pytest.mark.parametrize("stored,factor,want", [
    (0.9781, 0.978134, 0.978134),        # the factor's rounding: read on the factor
    (0.8432, 0.843168, 0.843168),        # rounded up: the same
    (0.9781, 0.97815, 0.97815),          # exactly half a unit away
    (1.0, 1.0, 1.0),                     # no dividend: nothing to do
    (1.0, 0.978134, 1.0),                # a dividend since the row: the row keeps its own basis
    (0.9781, 0.9779, 0.9781),            # two units away: another basis
    (0.9781, 0.97821, 0.9781),           # just over half a unit: another basis
    (0.9781, None, 0.9781),              # no factor given: 1.14.0
    (0.9781, 0.0, 0.9781),               # a factor that is no factor
])
def test_b1_row_basis(stored, factor, want):
    assert ep._row_basis({"Basis": stored}, factor) == want


def test_b1_row_basis_blank_and_text():
    assert ep._row_basis({}, 0.978134) == 1.0                      # no Basis = 1, and 1 is not this factor's rounding
    assert ep._row_basis({"Basis": ""}, 1.00002) == 1.00002        # blank = 1: read on a factor that rounds to 1
    assert ep._row_basis({"Basis": "0.9781"}, 0.978134) == 0.978134
    assert ep.BASIS_SNAP == 0.00005


# ----------------------------------------------------------------------------- B2
@pytest.mark.parametrize("factor", [F_DOWN, F_UP, 0.991011, 0.5, 1.0])
def test_b2_the_stored_stop_comes_back(factor):
    stop = 35.7616
    led = [row(stop, round(factor, 4))]
    pr = ep.prior_row(led, "L", TODAY, None, factor)
    assert pr["StopNorm"] * factor == pytest.approx(stop, abs=1e-12)
    old = ep.prior_row(led, "L", TODAY)                            # 1.14.0: a rounding off
    if round(factor, 4) != factor:
        assert abs(old["StopNorm"] * factor - stop) > 1e-4


def test_b2_the_highest_row_rules_and_each_row_on_its_own_basis():
    led = [row(40.0, 1.0, "2026-11-05"),                           # before the dividend: 40 on basis 1
           row(39.2, 0.9781, "2026-11-06"),                        # after it: 39.2 on the new basis
           row(39.3, 0.9781, "2026-11-10")]
    pr = ep.prior_row(led, "L", TODAY, None, F_DOWN)
    assert pr["Stop"] == 40.0                                      # the highest figure ever stored
    assert pr["StopNorm"] == pytest.approx(39.3 / F_DOWN)          # 40/1 < 39.3/0.978134
    assert pr["StopNorm"] * F_DOWN == pytest.approx(39.3, abs=1e-12)


# ----------------------------------------------------------------------------- B3
def _rerun(bars, factor_for_reader, runs=20, first_stop=None, entry=100.0):
    """`runs` runs of exit_levels on the same bars, each reading the row the one before wrote (four decimals)."""
    entry_date = bars[29][0]
    led, stops = [], []
    if first_stop is not None:
        led = [row(first_stop, round(ep.factor_at(bars, entry_date), 4))]
    for _ in range(runs):
        prev = ep.prior_row(led, "L", TODAY, bars[-1][0], factor_for_reader) if led else {}
        r = ep.exit_levels("AAA.US", entry, entry_date, bars, {}, prev, K(), TODAY)
        assert r["ok"]
        stops.append(r["stop"])
        led = [row(ep._round(r["stop"]), ep._round(r["basis"]), bars_to=bars[-1][0].isoformat())]
    return stops


@pytest.mark.parametrize("factor", [F_DOWN, 0.991011, 0.843138])
def test_b3_twenty_runs_one_stop(factor):
    bars = adjusted([100.0] * 33, factor)
    f = ep.factor_at(bars, bars[29][0])
    assert f == factor and round(f, 4) < f                         # these factors round DOWN
    fixed = _rerun(bars, f)
    assert max(fixed) - min(fixed) < 1e-9                          # the same stop on every run
    assert fixed[0] == pytest.approx(fixed[-1])
    drift = _rerun(bars, None)                                     # 1.14.0's arithmetic
    assert all(b > a for a, b in zip(drift[1:], drift[2:]))        # it rose on every run
    # by the factor over its rounding on each run (the ledger's own fourth decimal makes the figure approximate)
    assert drift[-1] - drift[1] == pytest.approx(drift[1] * ((f / round(f, 4)) ** 18 - 1), rel=0.08)


def test_b3_a_factor_that_rounds_up_no_longer_sags():
    bars = adjusted([100.0] * 33, F_UP)
    f = ep.factor_at(bars, bars[29][0])
    assert round(f, 4) > f
    high = ep.exit_levels("AAA.US", 100.0, bars[29][0], bars, {}, {}, K(), TODAY)["stop"] + 2.0   # a ratcheted stop
    fixed = _rerun(bars, f, first_stop=ep._round(high))
    assert max(fixed) - min(fixed) < 1e-9 and fixed[0] == pytest.approx(ep._round(high), abs=1e-9)
    old = _rerun(bars, None, first_stop=ep._round(high))
    assert old[0] < ep._round(high) - 1e-4                         # 1.14.0 gave back less than was stored


def test_b3_no_dividend_was_never_affected():
    bars = mk([100.0] * 33)
    assert _rerun(bars, 1.0) == _rerun(bars, None)


# ----------------------------------------------------------------------------- B4
def test_b4_a_dividend_since_the_row_still_rebases_the_stop():
    before = mk([100.0] * 30 + [104.0, 110.0], 0.015)
    led = [row(91.0, 1.0)]
    adj = [(b[0], b[1] * 0.77, b[2] * 0.77, b[3] * 0.77, b[4] * 0.77, 0.77) for b in before[:-1]]
    adj.append((days(33)[32], 85.0, 86.0, 84.0, 85.0, 1.0))
    f = ep.factor_at(adj, adj[29][0])
    assert f == 0.77
    reb = ep.exit_levels("AAA.US", 100.0, adj[29][0], adj, {}, ep.prior_row(led, "L", TODAY, None, f), K(), TODAY)
    assert reb["prev_stop"] == pytest.approx(91.0 * 0.77)          # as 1.14.0: the row was written on basis 1
    same = ep.exit_levels("AAA.US", 100.0, adj[29][0], adj, {}, ep.prior_row(led, "L", TODAY), K(), TODAY)
    assert same["prev_stop"] == reb["prev_stop"] and same["stop"] == reb["stop"]


def test_b4_after_the_rebase_the_next_runs_hold():
    bars = adjusted([100.0] * 33, F_DOWN)
    f = ep.factor_at(bars, bars[29][0])
    led = [row(95.0, 1.0, "2026-11-07", "2026-11-07")]             # written before the dividend
    stops = []
    for _ in range(6):
        r = ep.exit_levels("AAA.US", 100.0, bars[29][0], bars, {},
                           ep.prior_row(led, "L", TODAY, bars[-1][0], f), K(), TODAY)
        stops.append(r["stop"])
        led = led[:1] + [row(ep._round(r["stop"]), ep._round(r["basis"]), bars_to=bars[-1][0].isoformat())]
    assert stops[0] == pytest.approx(95.0 * f)                     # rebased once
    assert max(stops) - min(stops) < 6e-5                          # then held (the ledger's own fourth decimal)
    assert stops[1:] == [stops[1]] * 5


# ----------------------------------------------------------------------------- B5
def test_b5_was_and_the_stop_without_the_news_take_the_same_path():
    c9, c10 = "2026-11-09", "2026-11-10"
    led = [row(35.5, 0.9781, c9, c9, **{"Stop Without News": 35.1}),
           row(35.9, 0.9781, c10, c10, **{"Stop Without News": 35.2})]
    pr = ep.prior_row(led, "L", TODAY, dt.date(2026, 11, 10), F_DOWN)
    assert pr["StopNorm"] * F_DOWN == pytest.approx(35.9, abs=1e-12)
    assert pr["WasNorm"] * F_DOWN == pytest.approx(35.5, abs=1e-12)          # the stop before this close
    assert pr["StopNNNorm"] * F_DOWN == pytest.approx(35.2, abs=1e-12)
    assert pr["BasisExact"] is True
    old = ep.prior_row(led, "L", TODAY, dt.date(2026, 11, 10))
    assert old["BasisExact"] is False and old["StopNorm"] == pytest.approx(35.9 / 0.9781)


def test_b5_basis_exact_is_false_when_nothing_was_read_on_the_factor():
    assert ep.prior_row([row(35.9, 1.0)], "L", TODAY, None, 1.0)["BasisExact"] is False     # 1.0 is its own rounding
    assert ep.prior_row([row(35.9, 1.0)], "L", TODAY, None, F_DOWN)["BasisExact"] is False  # another basis
    assert ep.prior_row([row("", 0.9781)], "L", TODAY, None, F_DOWN)["BasisExact"] is False  # no stop on the row
    assert ep.prior_row([], "L", TODAY, None, F_DOWN) == {}


# ----------------------------------------------------------------------------- B6
def test_b6_a_carried_record_is_read_on_the_earlier_lots_factor():
    old_key, new_key = "AAA.US|2026-10-01|50.0000", "AAA.US|2026-11-05|52.0000"
    led = [{"Date": "2026-11-10", "Lot": old_key, "Symbol": "AAA.US", "Stop": 47.25, "TP1 Reached": "no",
            "Basis": 0.9781, "Bars To": "2026-11-10", "Action": "HOLD"}]
    seen = []

    def factor_of(day):
        seen.append(day)
        return F_DOWN
    key, prev = ep.carried_row(led, "AAA.US", new_key, TODAY, None, [dt.date(2026, 10, 1)], factor_of)
    assert key == old_key and seen == [dt.date(2026, 10, 1)]       # asked for the EARLIER lot's buy date
    assert prev["StopNorm"] * F_DOWN == pytest.approx(47.25, abs=1e-12)
    key2, prev2 = ep.carried_row(led, "AAA.US", new_key, TODAY, None, [dt.date(2026, 10, 1)])
    assert key2 == old_key and prev2["StopNorm"] == pytest.approx(47.25 / 0.9781)           # without it: 1.14.0
    # the rebase to the new lot's basis then gives the old stop on today's bars, whatever the new lot's factor
    bars = [(dt.date(2026, 10, 1), 50.0, 50.5, 49.5, 50.0, F_DOWN), (dt.date(2026, 11, 5), 52.0, 52.5, 51.5, 52.0, 1.0)]
    reb = ep.rebase_carried(prev, bars, dt.date(2026, 10, 1), dt.date(2026, 11, 5))
    assert reb["StopNorm"] * ep.factor_at(bars, dt.date(2026, 11, 5)) == pytest.approx(47.25, abs=1e-12)


# ----------------------------------------------------------------------------- B7
@pytest.mark.parametrize("value,want", [(None, "on"), ("on", "on"), ("ON", "on"), ("yes", "on"), ("anything", "on"),
                                        ("off", "off"), ("OFF", "off"), ("0", "off"), ("false", "off"), ("no", "off")])
def test_b7_the_setting(monkeypatch, value, want):
    if value is None:
        monkeypatch.delenv("TFB_EXIT_BASIS_SNAP", raising=False)
    else:
        monkeypatch.setenv("TFB_EXIT_BASIS_SNAP", value)
    assert ep.basis_snap_mode() == want and ep.knobs()["basis_snap"] == want


def test_b7_version_doc_and_workflow():
    assert ep.__version__ in ("1.14.1", "1.14.2", "1.15.0", "1.16.0", "1.17.0")                    # moved: 1.14.2 [TAB-ORDERS-CAPTURE]
    doc = ep.__doc__ or ""
    assert "1.14.1 (13 Dec 2026)" in doc and "[BASIS-EXACT]" in doc and "TFB_EXIT_BASIS_SNAP" in doc
    wf = (ROOT / ".github" / "workflows" / "exit_plan.yml").read_text(encoding="utf-8")
    assert "VERSION 1.14.1 (2026-12-13)" in wf
    assert "TFB_EXIT_BASIS_SNAP: ${{ vars.TFB_EXIT_BASIS_SNAP || 'on' }}" in wf
    assert "Rollback: TFB_EXIT_BASIS_SNAP=off" in wf
    yaml.safe_load(wf)
    # the rule itself is untouched: the knobs that set a stop are 1.14.0's
    k = ep.knobs()
    assert (k["atr_init"], k["min_pct"], k["max_pct"], k["trail"], k["trail_tight"]) == (3.0, 8.0, 12.0, 3.0, 2.0)


def test_b7_the_call_site_passes_the_lots_own_factor():
    src = (ROOT / "scripts" / "exit_plan.py").read_text(encoding="utf-8")
    assert 'factor_at(sym_bars, lot["date"]) if snap else None)' in src
    assert '(lambda day, _b=sym_bars: factor_at(_b, day)) if snap else None)' in src
    assert 'snap = k.get("basis_snap", "on") == "on" and bool(sym_bars)' in src
    assert src.count('num(d.get("Basis")) or 1.0') == 2            # _row_basis and BasisExact: no other reader


# ----------------------------------------------------------------------------- B8
def test_b8_the_ledger_round_trip_over_many_closes():
    """A lot through twelve closes with twenty runs a close: the stop moves only on a close that gives a reason."""
    closes = [100.0] * 30 + [100.5, 101.0, 100.8, 101.2, 100.9, 101.1, 100.7, 101.0, 100.6, 100.9, 101.3, 100.8]
    ds = days(len(closes))
    led, per_close = [], []
    for n in range(31, len(closes) + 1):
        f_series = [F_DOWN] * (n - 1) + [1.0]
        bars = [(ds[i], closes[i] * f_series[i], closes[i] * f_series[i] * 1.01, closes[i] * f_series[i] * 0.99,
                 closes[i] * f_series[i], f_series[i]) for i in range(n)]
        f = ep.factor_at(bars, bars[29][0])
        run_stops = []
        for _ in range(20):
            prev = ep.prior_row(led, "L", ds[n - 1], bars[-1][0], f) if led else {}
            r = ep.exit_levels("AAA.US", 100.0, bars[29][0], bars, {}, prev, K(), ds[n - 1])
            run_stops.append(r["stop"])
            mine = [d for d in led if d["Date"] != ds[n - 1].isoformat()]
            led = mine + [row(ep._round(r["stop"]), ep._round(r["basis"]), ds[n - 1].isoformat(), bars[-1][0].isoformat())]
        assert max(run_stops) - min(run_stops) < 6e-5              # one stop a close
        per_close.append(run_stops[-1])
    assert all(b >= a - 1e-9 for a, b in zip(per_close, per_close[1:]))      # it never moves down
    assert per_close[-1] - per_close[0] < 6e-5                     # and with no +1R reached it did not move at all


# ----------------------------------------------------------------------------- B9
from tests import test_exit_plan as base  # noqa: E402 - the fake workbook and the chart payload of the main suite

NOW = dt.datetime(2026, 11, 11, 4, 30, tzinfo=dt.timezone.utc)


def _adj_opener(factor):
    closes = [100.0] * 33
    ds = days(len(closes))

    def opener(req, timeout):
        sym = req.full_url.split("/chart/")[1].split("?")[0]
        if sym != "ZZZ":
            e = Exception("404")
            e.code = 404
            raise e
        ts = [int(dt.datetime(d.year, d.month, d.day, 14, 30, tzinfo=dt.timezone.utc).timestamp()) for d in ds]
        adj = [c * (factor if i < len(closes) - 3 else 1.0) for i, c in enumerate(closes)]
        p = base.chart(ts, closes, [c * 1.01 for c in closes], [c * 0.99 for c in closes], closes, adj=adj, off=0)
        return base.Resp(__import__("json").dumps(p).encode())
    return opener


def _book():
    port = [["Symbol", "Name", "Asset Class", "Current Price", "Forecast Price (1M)", "Forecast Reliability Score"],
            ["ZZZ.US", "Invented", "Equity", 100.0, 101.0, 75]]
    lots = [["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"],
            ["ZZZ.US", "Invented", "USD", "Active", days(30)[29].isoformat(), "100", "10"]]
    return base.Book({"_Portfolio_CostBasis": base.Sheet(lots), "My_Portfolio": base.Sheet(port)})


def _ledger_stop(b):
    rows = b.tabs["_Exit_Plan"].values
    h = rows[0]
    mine = [r for r in rows[1:] if r[h.index("Symbol")] == "ZZZ.US"]
    assert len(mine) == 1
    return float(mine[0][h.index("Stop")]), float(mine[0][h.index("Basis")])


@pytest.mark.parametrize("mode,moves", [("on", False), (None, False), ("off", True)])
def test_b9_run_writes_one_stop_however_often_it_runs(monkeypatch, capsys, mode, moves):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    if mode is not None:
        monkeypatch.setenv("TFB_EXIT_BASIS_SNAP", mode)
    b, op = _book(), _adj_opener(F_DOWN)
    stops = []
    for i in range(8):
        assert ep.run(False, False, book=b, now=NOW + dt.timedelta(hours=i), opener=op) == 0
        stop, basis = _ledger_stop(b)
        assert basis == 0.9781                                     # the ledger keeps its four decimals
        stops.append(stop)
    out = capsys.readouterr().out
    if moves:
        assert all(y > x for x, y in zip(stops, stops[1:]))        # 1.14.0: a rounding higher on every run
        assert "0 of 1 lot(s) read their stop record on the exact factor" in out
        assert "TFB_EXIT_BASIS_SNAP=off" in out
    else:
        assert stops == [stops[0]] * 8                             # the same figure, eight runs
        assert "1 of 1 lot(s) read their stop record on the exact factor" in out
        assert "TFB_EXIT_BASIS_SNAP=on" in out
    assert "ZZZ" not in [ln for ln in out.splitlines() if "dividend basis (1.14.1)" in ln][0]   # a count, no name


def test_b9_the_first_run_has_no_record_to_read(monkeypatch, capsys):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    b = _book()
    assert ep.run(False, False, book=b, now=NOW, opener=_adj_opener(F_DOWN)) == 0
    assert "0 of 1 lot(s) read their stop record on the exact factor" in capsys.readouterr().out
    stop, _ = _ledger_stop(b)
    assert stop == pytest.approx(100.0 * F_DOWN * 0.92, abs=1e-4)  # the rule's first stop: 8 % under the entry


def test_b9_no_dividend_no_change(monkeypatch):
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    got = {}
    for mode in ("on", "off"):
        monkeypatch.setenv("TFB_EXIT_BASIS_SNAP", mode)
        b, op = _book(), _adj_opener(1.0)
        for i in range(4):
            assert ep.run(False, False, book=b, now=NOW + dt.timedelta(hours=i), opener=op) == 0
        got[mode] = _ledger_stop(b)
    assert got["on"] == got["off"] and got["on"][1] == 1.0


def test_b7_ci_runs_this_file():
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ("            tests/test_stop_cover_confirmed.py \\\n"
            "            tests/test_exit_plan_v1141_basis_exact.py \\\n") in ci      # in the lane's own list
    assert "# VERSION 1.1.164 (2026-12-13)" in ci
    assert "# VERSION 1.1.163 (2026-12-12)" in ci                  # the line before it is kept
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in vd
