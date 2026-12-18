"""research_track_a 1.0.0 - known answers on synthetic series (the shared implementation checks of the staging file).

Every series here is invented. The fund codes are the registry's own track A codes; no stock appears.

TA1  the calendar: month ends, the next session, a missing month stops
TA2  bills: the last quote within ten days; none stops; the month compounds to exactly 1 + yield / 1200 (C3)
TA3  the period: 1 in bills at the start, formations at month ends, trades at the next session
TA4  A1: above the 10-month mean holds SPY; below, equal or a missing price holds bills; neighbours change the window
TA5  A3: rank by 12-month return, ties by code, a slot below the 12-month bill proxy holds bills, short lists leave bills
TA6  A5: weight min(1, target / annualised sample deviation of 63 daily returns), known answer
TA7  A2 inside A6: mean rank of 6- and 12-month returns, ties by the higher 12-month return then the code; A6 is bills when A1 is
TA8  the book: a purchase pays rate x notional (C1); a sale pays again; turnover counts both; the SPY comparator pays nothing
TA9  execution: no executable price leaves a purchase in bills and locks a sale; nothing is filled later
TA10 figures: growth over 263 months (C4), the largest fall on daily wealth, annual returns, each half
TA11 the gate and the verdict: a failed base case is final; the cost stress and the neighbours can only reject
TA12 the fund check: duplicates, gaps, flags; the bill check: a missing month end blocks, a provider difference is listed
TA13 registry 1.0.4: 1.0.3 byte-for-byte, both pinned; only the amendment record and the order differ; tampering stops
TA14 a whole run on synthetic data: four rules, comparators, no figure of A2 or A4 anywhere
TA15 main(): check writes nothing without --write and fails without the tests; run refuses without an accepted report
TA16 the workflow (tests, then the check, then the run only after an acceptance), the deployment pin and the CI list
TA17 1.0.1: fund rows reconciled with their fetch receipt; a non-finite yield stops
TA18 1.0.1: the acceptance is bound to one stored report, its bytes, both registry hashes, the data and the code
TA19 1.0.1: one run - reserved before measuring, written in one load, read back before anything is published;
     1.0.2: an orphan, a contested reservation or a partial result is reported, a verified complete run is a no-op
TA20 1.0.2: a reservation that appears during the measurement stops the run before any result is written
"""
import datetime as dt
import hashlib
import json
import math
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import research_track_a as ta  # noqa: E402

D = dt.date
REG = json.loads((ROOT / "config" / "research_registry_v1.json").read_text(encoding="utf-8"))


def weekdays(a, b):
    d, out = a, []
    while d <= b:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


DAYS = weekdays(D(2003, 1, 1), D(2007, 3, 31))


def bars(prices, days=DAYS, volume=1000.0):
    """prices: a function of (index, date) -> price, or None for a missing bar."""
    out = []
    for i, d in enumerate(days):
        p = prices(i, d)
        if p is None:
            continue
        out.append({"date": d.isoformat(), "close": p, "adj_close": p, "volume": volume})
    return out


def flat_bills(y=1.2, days=DAYS):
    return ta.Bills({d: y for d in days})


def fund(code, f):
    return ta.Fund(code, bars(f))


def period(first="2005-01", last="2006-12", y=1.2, spy=None):
    spy = spy or fund("SPY", lambda i, d: 100.0)
    cal = ta.Calendar(spy.rows)
    return ta.Period(cal, flat_bills(y), first, last), cal


# TA1
def test_ta1_calendar():
    cal = ta.Calendar(bars(lambda i, d: 1.0))
    assert cal.end_of(2005, 1) == D(2005, 1, 31) and cal.end_of(2005, 4) == D(2005, 4, 29)
    assert cal.next_session(D(2004, 12, 31)) == D(2005, 1, 3)
    with pytest.raises(ta.Stop):
        cal.end_of(2010, 1)
    assert ta.add_months(2005, 1, -13) == (2003, 12) and ta.add_months(2004, 12, 1) == (2005, 1)


# TA2
def test_ta2_bills():
    b = ta.Bills({D(2005, 1, 3): 2.0, D(2005, 1, 20): 2.4})
    assert b.at(D(2005, 1, 25)) == (D(2005, 1, 20), 2.4)
    assert b.at(D(2005, 1, 30)) == (D(2005, 1, 20), 2.4)                 # ten days
    with pytest.raises(ta.Stop):
        b.at(D(2005, 1, 31))                                             # eleven days
    with pytest.raises(ta.Stop):
        b.at(D(2005, 1, 1))
    per, cal = period("2005-01", "2005-03", y=1.2)
    for (y, m) in per.months:
        prod = 1.0
        for d in cal.sessions_of_month(y, m):
            prod *= 1.0 + per.bill_daily[d]
        assert prod == pytest.approx(1.001, abs=1e-14)                  # C3


# TA3
def test_ta3_period():
    per, cal = period("2005-01", "2005-03")
    assert per.start == D(2004, 12, 31) and per.end == D(2005, 3, 31)
    assert per.formations == [D(2004, 12, 31), D(2005, 1, 31), D(2005, 2, 28)]
    assert per.trades == {D(2005, 1, 3): D(2004, 12, 31), D(2005, 2, 1): D(2005, 1, 31), D(2005, 3, 1): D(2005, 2, 28)}
    assert per.days[0] == D(2005, 1, 3) and per.days[-1] == D(2005, 3, 31)
    bills = ta.simulate("B", {}, per, {}, 0.0)
    assert bills.wealth[0] == (D(2004, 12, 31), 1.0) and bills.wealth[-1][1] == pytest.approx(1.001 ** 3, abs=1e-14)


# TA4
def test_ta4_a1():
    up = fund("SPY", lambda i, d: 100.0 + i)
    per, _ = period(spy=up)
    f = per.formations[0]
    assert ta.a1_holds_spy(up, per, f, 10) and ta.targets_a1({"SPY": up}, per, f) == {"SPY": 1.0}
    down = fund("SPY", lambda i, d: 1000.0 - i)
    per2, _ = period(spy=down)
    assert ta.targets_a1({"SPY": down}, per2, per2.formations[0]) == {}
    flat = fund("SPY", lambda i, d: 100.0)
    per3, _ = period(spy=flat)
    assert ta.targets_a1({"SPY": flat}, per3, per3.formations[0]) == {}     # equal is not above
    # 300 to April 2004, 100 from May to November, 150 in December: above the 8-month mean (106.25),
    # below the 12-month mean (170.83)
    v = fund("SPY", lambda i, d: 150.0 if d >= D(2004, 12, 1) else (100.0 if d >= D(2004, 5, 1) else 300.0))
    per4, _ = period(spy=v)
    f = D(2004, 12, 31)
    assert ta.a1_holds_spy(v, per4, f, 8) and not ta.a1_holds_spy(v, per4, f, 12)
    assert ta.a1_holds_spy(v, per4, f, 10)                             # 10-month mean (300*2 + 100*7 + 150) / 10 = 145
    # a missing price at a month end inside the window: bills
    gap = fund("SPY", lambda i, d: None if d == D(2004, 7, 30) else 100.0 + i)
    per5, _ = period(spy=fund("SPY", lambda i, d: 100.0 + i))
    assert not ta.a1_holds_spy(gap, per5, D(2004, 12, 31), 10)


# TA5
def test_ta5_a3():
    per, _ = period(y=1.2)                                             # 12-month bill proxy = 1.001**12 - 1
    f = D(2005, 6, 30)
    back = D(2004, 6, 30)

    def growth(r):
        return lambda i, d: 100.0 * (1.0 + r) if d >= f else 100.0

    assets = {"EFA": fund("EFA", growth(0.10)), "EEM": fund("EEM", growth(0.10)), "GLD": fund("GLD", growth(0.005)),
              "TLT": fund("TLT", growth(0.05)), "IEF": fund("IEF", lambda i, d: None if d == back else 100.0)}
    proxy = 1.001 ** 12 - 1
    assert per.bill_proxy_12(f) == pytest.approx(proxy, abs=1e-14)
    t = ta.targets_a3(assets, per, f, 3)
    assert t == pytest.approx({"EEM": 1 / 3, "EFA": 1 / 3, "TLT": 1 / 3})   # tie by code; IEF not eligible
    t4 = ta.targets_a3(assets, per, f, 4)
    assert t4 == pytest.approx({"EEM": 0.25, "EFA": 0.25, "TLT": 0.25})      # GLD 0.5% < proxy 1.2%: bills
    assert ta.targets_a3({"EFA": assets["EFA"]}, per, f, 3) == pytest.approx({"EFA": 1 / 3})  # short list: bills
    near = {"DBC": fund("DBC", growth(proxy + 0.00005)), "LQD": fund("LQD", growth(proxy - 0.00005))}
    assert ta.targets_a3(near, per, f, 2) == pytest.approx({"DBC": 0.5})     # at or above the proxy holds; below, bills
    ew = ta.targets_ew(assets, per, f, 12)
    assert ew == pytest.approx({c: 0.25 for c in ("EEM", "EFA", "GLD", "TLT")})


# TA6
def test_ta6_a5():
    x = 0.01
    spy = fund("SPY", lambda i, d: 100.0 * (1 + x) ** (i % 2))           # returns +x, -x/(1+x), alternating
    per, cal = period(spy=spy)
    f = per.formations[3]
    i = cal.index[f]
    px = [spy.at(d) for d in cal.sessions[i - 63:i + 1]]
    rs = [px[k] / px[k - 1] - 1 for k in range(1, 64)]
    m = sum(rs) / 63
    s = math.sqrt(sum((r - m) ** 2 for r in rs) / 62) * math.sqrt(252)
    assert ta.targets_a5({"SPY": spy}, per, f, 0.12)["SPY"] == pytest.approx(min(1.0, 0.12 / s), rel=1e-12)
    assert 0.0 < 0.12 / s < 1.0
    calm = fund("SPY", lambda i, d: 100.0 * (1.0001) ** (i % 2))
    per2, _ = period(spy=calm)
    assert ta.targets_a5({"SPY": calm}, per2, per2.formations[3], 0.12) == {"SPY": 1.0}


# TA7
def test_ta7_a2_inside_a6():
    per, _ = period(spy=fund("SPY", lambda i, d: 100.0 + i))
    f = D(2005, 6, 30)
    m6, m12 = D(2004, 12, 31), D(2004, 6, 30)

    def two(r6, r12):
        def p(i, d):
            if d >= f:
                return 100.0
            if d >= m6:
                return 100.0 / (1 + r6)
            return 100.0 / (1 + r12)
        return p

    sectors = {"XLB": fund("XLB", two(0.10, 0.10)), "XLE": fund("XLE", two(0.20, 0.05)),
               "XLF": fund("XLF", two(0.05, 0.20)), "XLK": fund("XLK", two(0.01, 0.01)),
               "XLV": fund("XLV", two(0.10, 0.10))}
    # ranks: 6m XLE1 XLB2 XLV3 XLF4 XLK5 ; 12m XLF1 XLB2 XLV3 XLE4 XLK5 ; scores XLE2.5 XLF2.5 XLB2 XLV3 XLK5
    assert ta.a2_picks(sectors, per, f, 3) == ["XLB", "XLF", "XLE"]       # tie 2.5: the higher 12-month return
    up = {"SPY": fund("SPY", lambda i, d: 100.0 + i)}
    assert ta.targets_a6(up, sectors, per, f) == pytest.approx({"XLB": 1 / 3, "XLF": 1 / 3, "XLE": 1 / 3})
    down = {"SPY": fund("SPY", lambda i, d: 1000.0 - i)}
    assert ta.targets_a6(down, sectors, per, f) == {}


# TA8
def test_ta8_costs_and_comparator():
    spy = fund("SPY", lambda i, d: 100.0)
    per, _ = period("2005-01", "2005-03", y=0.0, spy=spy)
    funds = {"SPY": spy}
    hold = {f: {"SPY": 1.0} for f in per.formations}
    r = ta.simulate("x", funds, per, hold, 0.003)
    assert r.wealth[-1][1] == pytest.approx(0.997, abs=1e-12) and r.costs == pytest.approx(0.003)
    assert r.notional == pytest.approx(1.0) and r.trades == 3
    seq = {per.formations[0]: {"SPY": 1.0}, per.formations[1]: {}, per.formations[2]: {"SPY": 0.5}}
    r2 = ta.simulate("y", funds, per, seq, 0.003)
    w = 0.997
    w -= 0.003 * w
    w -= 0.003 * 0.5 * w
    assert r2.wealth[-1][1] == pytest.approx(w, abs=1e-12)
    c = ta.simulate("SPY", funds, per, {}, 0.0, hold_from_first_trade="SPY")
    assert c.wealth[-1][1] == pytest.approx(1.0) and c.costs == 0.0


# TA9
def test_ta9_execution():
    spy = fund("SPY", lambda i, d: 100.0)
    gap_day = D(2005, 2, 1)                                              # the second trade
    efa = fund("EFA", lambda i, d: None if d == gap_day else 50.0)
    per, _ = period("2005-01", "2005-03", y=0.0, spy=spy)
    funds = {"SPY": spy, "EFA": efa}
    seq = {per.formations[0]: {"SPY": 1.0}, per.formations[1]: {"EFA": 1.0}, per.formations[2]: {"EFA": 1.0}}
    r = ta.simulate("x", funds, per, seq, 0.0)
    assert r.unfilled == 1 and r.unfilled_weight == pytest.approx(1.0)  # bought only at the third trade
    held = {f: t for f, t, _a in r.holdings}
    actual = {f: a for f, _t, a in r.holdings}
    assert held[per.formations[1]] == {"EFA": 1.0} and actual[per.formations[1]] == {}   # the target, and bills held
    assert actual[per.formations[2]] == pytest.approx({"EFA": 1.0})
    assert r.trades == 3 and r.executed == 3                                             # SPY sold at the second trade
    seq2 = {per.formations[0]: {"EFA": 1.0}, per.formations[1]: {}, per.formations[2]: {}}
    r2 = ta.simulate("y", funds, per, seq2, 0.0)
    assert r2.locked == 1 and r2.locked_weight == pytest.approx(1.0)


# TA10
def test_ta10_figures():
    w = [(D(2005, 1, 3), 1.0), (D(2005, 1, 4), 1.2), (D(2005, 1, 5), 0.9), (D(2005, 1, 6), 1.5), (D(2005, 1, 7), 1.2)]
    assert ta.max_drawdown(w) == pytest.approx(0.25)
    assert ta.cagr(2.0, 263) == pytest.approx(2.0 ** (12 / 263) - 1)
    spy = fund("SPY", lambda i, d: 100.0 * 1.0005 ** i)
    per, _ = period("2005-01", "2006-12", y=0.0, spy=spy)
    c = ta.simulate("SPY", {"SPY": spy}, per, {}, 0.0, hold_from_first_trade="SPY")
    fig = ta.figures(c, per, [2005, 2006])
    n05 = len([d for d in DAYS if d.year == 2005]) - 1                  # bought at the first close of 2005
    assert fig["annual"]["2005"] == pytest.approx(1.0005 ** n05 - 1, rel=1e-9)
    assert fig["max_drawdown"] == 0.0 and fig["largest_daily_fall"] >= 0
    h = ta.window(c, per, (2006, 1), (2006, 12))
    n06 = len([d for d in DAYS if d.year == 2006])
    assert h["months"] == 12 and h["cagr"] == pytest.approx(1.0005 ** n06 - 1, rel=1e-9)


# TA11
def test_ta11_gate_and_verdict():
    years = list(range(2005, 2026))
    spy_ann = {str(y): (0.10 if y not in (2008, 2002, 2011, 2015, 2018, 2022) else -0.2 + (y % 7) / 100) for y in years}
    spy = {"cagr": 0.08, "max_drawdown": 0.50, "annual": spy_ann}
    bills = {"cagr": 0.015}
    worst = sorted(years, key=lambda y: (spy_ann[str(y)], y))[:5]
    good_ann = {k: (v + 0.05 if int(k) in worst else v - 0.01) for k, v in spy_ann.items()}
    rule = {"cagr": 0.071, "max_drawdown": 0.30, "annual": good_ann}
    g = ta.protection_gate(rule, spy, bills, years)
    assert g["meets"] and g["worst_years_list"] == worst and len(g["worst_years_beaten"]) == 5
    assert not ta.protection_gate(dict(rule, cagr=0.0699), spy, bills, years)["growth"]
    assert not ta.protection_gate(dict(rule, max_drawdown=0.3001), spy, bills, years)["drawdown"]
    three = {k: (v + 0.05 if int(k) in worst[:3] else v) for k, v in spy_ann.items()}
    assert not ta.protection_gate(dict(rule, annual=three), spy, bills, years)["worst_years"]
    eq = {k: v for k, v in spy_ann.items()}                              # equal is not higher
    assert not ta.protection_gate(dict(rule, annual=eq), spy, bills, years)["worst_years"]
    assert not ta.protection_gate(dict(rule, cagr=0.015), spy, dict(bills), years)["bills"]
    ok = ta.protection_gate(rule, spy, bills, years)
    bad = ta.protection_gate(dict(rule, max_drawdown=0.40), spy, bills, years)
    nb_ok = [{"setting": "months=8", "max_drawdown": 0.45}, {"setting": "months=12", "max_drawdown": 0.49}]
    assert ta.verdict(ok, ok, nb_ok, 0.50) == ("pass", "base case meets the four conditions; no veto applies")
    assert ta.verdict(bad, ok, nb_ok, 0.50)[0] == "fail" and "base case" in ta.verdict(bad, ok, nb_ok, 0.50)[1]
    assert ta.verdict(ok, bad, nb_ok, 0.50)[1].startswith("cost stress veto")
    nb_bad = [{"setting": "months=8", "max_drawdown": 0.45}, {"setting": "months=12", "max_drawdown": 0.50}]
    assert ta.verdict(ok, ok, nb_bad, 0.50) == ("fail", "neighbour veto: months=12")   # strictly smaller


# TA12
def test_ta12_checks():
    cal = ta.Calendar(bars(lambda i, d: 1.0))
    gaps = set(DAYS[100:109])                                            # nine missing sessions: allowed
    f = ta.Fund("XLB", bars(lambda i, d: None if d in gaps else 10.0 + (5.0 if i >= 300 else 0.0)))
    rep = ta.check_fund(f, cal, DAYS[-1])
    assert rep["ok"] and rep["longest_missing_run"] == 9 and rep["missing_runs_3_or_more"] == [[DAYS[100].isoformat(), 9]]
    assert rep["daily_moves_over_20pct"] == [[DAYS[300].isoformat(), 0.5]]
    gaps10 = set(DAYS[100:110])
    f10 = ta.Fund("XLB", bars(lambda i, d: None if d in gaps10 else 10.0))
    assert not ta.check_fund(f10, cal, DAYS[-1])["ok"]
    dup = ta.Fund("XLB", bars(lambda i, d: 10.0) + bars(lambda i, d: 10.0 if i == 5 else None))
    assert ta.check_fund(dup, cal, DAYS[-1])["duplicates"] == 1 and not ta.check_fund(dup, cal, DAYS[-1])["ok"]
    zero = ta.Fund("XLB", bars(lambda i, d: 10.0, volume=0.0))
    assert ta.check_fund(zero, cal, DAYS[-1])["valid"] == 0 and not ta.check_fund(zero, cal, DAYS[-1])["ok"]
    reg = json.loads(json.dumps(REG))
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2006-12", "count": 24}
    codes = sorted(set(reg["track_a"]["sector_funds"]) | set(reg["track_a"]["asset_funds"]))
    funds = {c: ta.Fund(c, bars(lambda i, d: 10.0)) for c in codes}
    bills = flat_bills(1.2)
    prov = ta.Bills({d: (1.2 if d != D(2005, 6, 30) else 1.25) for d in DAYS})
    rep = ta.check_report(funds, bills, prov, reg, True, dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc))
    assert rep["status"] == "pass" and rep["bills"]["needed"] == 36 and rep["bills"]["first_needed"] == "2003-12-31"
    assert [r["month_end"] for r in rep["bills"]["provider_differs_or_absent"]] == ["2005-06-30"]
    holes = ta.Bills({d: 1.2 for d in DAYS if not (D(2005, 3, 1) <= d <= D(2005, 4, 30))})
    rep2 = ta.check_report(funds, holes, prov, reg, True, dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc))
    assert rep2["status"] == "fail" and "bills" in rep2["blocks"] and rep2["bills"]["missing"] == ["2005-03-31", "2005-04-29"]
    rep3 = ta.check_report(funds, bills, prov, reg, False, dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc))
    assert rep3["status"] == "fail" and rep3["blocks"] == ["implementation"]
    assert rep["digests"]["funds"] == ta.fund_digest(funds, D(2006, 12, 29)) and len(rep["digests"]["bills"]) == 64
    assert rep["digests"]["funds"] != ta.fund_digest(funds) and rep["period_end"] == "2006-12-29"   # later bars are not read
    assert "cagr" not in json.dumps(rep) and "wealth" not in json.dumps(rep)      # no return in a check


# TA13
def test_ta13_registry_1_0_4():
    new, old_sha, new_sha = ta.load_registries()
    raw_old = (ROOT / "config" / "research_registry_v1.json").read_bytes()
    raw_new = (ROOT / "config" / "research_registry_v1_0_4.json").read_bytes()
    assert old_sha == hashlib.sha256(raw_old).hexdigest() == ta.REGISTRY_SHA256
    assert new_sha == hashlib.sha256(raw_new).hexdigest() == ta.REGISTRY_NEXT_SHA256
    old = json.loads(raw_old)
    changed = sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k))
    assert changed == sorted(ta.UNCHANGED_EXCEPT)                          # only the record and the order of the runs
    for k in ("rules", "routes", "gate", "statistics", "costs", "cash", "calendar", "exits", "comparators", "forward_check"):
        assert new[k] == old[k]
    assert new["amendments"][:-1] == old["amendments"] and new["amendments"][-1]["replaces_sha256"] == old_sha
    assert new["before_the_run"][1:] == old["before_the_run"][1:]
    assert "Protection rules of track A" in new["before_the_run"][0]
    st = new["staging"]
    assert st["protection_first"] == ["A1", "A3", "A5", "A6"] and set(st["sealed"]) == {"A2", "A4"}
    assert set(st["conventions"]) == {"C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8"} and len(st["order"]) == 4
    # tampering stops
    with pytest.raises(ta.Stop):
        ta.check_amendment(old, old_sha, dict(new, gate={}))
    with pytest.raises(ta.Stop):
        ta.check_amendment(old, "0" * 64, new)
    with pytest.raises(ta.Stop):
        ta.check_amendment(old, old_sha, dict(new, staging=dict(st, sealed={"A4": "x"})))
    with pytest.raises(ta.Stop):
        ta.check_amendment(old, old_sha, dict(new, staging=dict(st, protection_first=["A1", "A3", "A5"])))
    with pytest.raises(ta.Stop):
        ta.check_amendment(old, old_sha, dict(new, amendments=new["amendments"][1:]))
    with pytest.raises(ta.Stop):
        ta.load_registries(pins=(ta.REGISTRY_SHA256, "f" * 64))
    with pytest.raises(ta.Stop):
        ta.load_registries(pins=("f" * 64, ta.REGISTRY_NEXT_SHA256))
    acc = json.loads((ROOT / "config" / "research_track_a_acceptance_v1.json").read_text())
    assert acc["accepted"] is None or ta.accepted_check(acc) == acc["accepted"]   # unaccepted, or a well-formed SHA-256
    assert ta.accepted_check({"accepted": None}) is None and ta.accepted_check({}) is None
    assert ta.accepted_check({"accepted": "a" * 64}) == "a" * 64 and ta.accepted_check({"accepted": "A" * 64}) is None
    for rid in ta.PROTECTION:                                                # what the script reads of the rules
        assert new["rules"][rid]["route"] == "protection" and new["rules"][rid]["comparator"] == "SPY"
    assert set(new["routes"]["protection"]) == set(ta.PROTECTION) | {"B4"}
    assert new["costs"]["base_per_side"] == 0.003 and new["costs"]["stress_per_side"] == 0.006
    # the other pins of 1.0.3 are untouched
    assert ta.REGISTRY_SHA256 in (ROOT / "config" / "research_identity_v1.json").read_text()
    assert ta.REGISTRY_SHA256 in (ROOT / "config" / "score_v6_shadow_protocol_v1.json").read_text()


# TA14
def test_ta14_whole_run_on_synthetic_data():
    reg = json.loads(json.dumps(REG))
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2007-02", "count": 26}
    reg["calendar"]["halves"] = {"first": ["2005-01", "2005-12", 12], "second": ["2006-01", "2007-02", 14]}
    codes = sorted(set(reg["track_a"]["sector_funds"]) | set(reg["track_a"]["asset_funds"]))
    funds = {}
    for k, c in enumerate(codes):
        funds[c] = ta.Fund(c, bars(lambda i, d, k=k: 100.0 * (1.0 + 0.0002 * (k - 8)) ** i * (1 + 0.02 * math.sin(i / 17.0 + k))))
    per = ta.Period(ta.Calendar(funds["SPY"].rows), flat_bills(1.2), "2005-01", "2007-02")
    out = ta.run_rules(funds, reg, per)
    assert set(out["rules"]) == {"A1", "A3", "A5", "A6"}
    for rid, r in out["rules"].items():
        assert r["verdict"] in ("pass", "fail") and len(r["neighbours"]) == 2
        assert r["base"]["costs_paid"] >= 0 and len(r["halves"]) == 2
    assert out["rules"]["A6"]["reported_against"]["A2"].startswith("withheld")
    text = json.dumps(out, default=str)
    assert '"A2"' in text and text.count('"A2"') == 1 and '"A4"' not in text      # only the sealed note
    assert out["BILLS"]["cagr"] == pytest.approx(1.001 ** 12 - 1, rel=1e-9)
    assert out["SPY"]["costs_paid"] == 0.0
    assert set(out["valid_observation_impact"]) == {"A1", "A3", "A5", "A6", "EW_ASSETS"}
    assert all(set(v) == {"eligibility", "targets", "holdings", "exits"} and all(isinstance(x, int) for x in v.values())
               for v in out["valid_observation_impact"].values())
    assert out["rules"]["A3"]["valid_observation_impact"] == out["valid_observation_impact"]["A3"]
    assert out["SPY"]["valid_observation_impact"]["exits"] == 0
    assert all(len(h) == 3 for h in out["rules"]["A1"]["holdings"])


# TA15
class _FakeQuery:
    def __init__(self, funds_rows, bill_rows, checks=None):
        self.funds_rows, self.bill_rows, self.checks = funds_rows, bill_rows, checks or []

    def __call__(self, session, project, location, sql, label=None, **kw):
        if "research_fund_bars" in sql:
            return self.funds_rows
        if "research_bill_rates" in sql:
            return self.bill_rows
        if "research_track_a_checks" in sql:
            return self.checks
        raise AssertionError(sql[:80])


def test_ta15_main(monkeypatch, tmp_path, capsys):
    import capture_safety as cs
    import archive_symbol_deep as asd
    codes = sorted(set(REG["track_a"]["sector_funds"]) | set(REG["track_a"]["asset_funds"]))
    long_days = weekdays(D(2003, 1, 1), D(2026, 12, 16))
    rows = []
    for c in codes:
        rows += [dict(r, symbol=c + ".US", receipt_bars=len(long_days), receipt_first=long_days[0].isoformat(),
                      receipt_last=long_days[-1].isoformat()) for r in bars(lambda i, d: 10.0, days=long_days)]
    bill_rows = [{"date": d.isoformat(), "coupon": 1.2} for d in long_days]
    monkeypatch.setattr(cs, "query_all", _FakeQuery(rows, bill_rows))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no write")))
    monkeypatch.delenv("TFB_TRACK_A_TESTS", raising=False)
    monkeypatch.setattr(ta, "ACCEPT_PATH", tmp_path / "accept.json")
    (tmp_path / "accept.json").write_text(json.dumps({"accepted": None}))
    out = tmp_path / "c.json"
    assert ta.main(["check", "--out", str(out)], session=object()) == 1                # tests not recorded as passed
    rep = json.loads(out.read_text())
    assert rep["blocks"] == ["implementation"] and "SPY" in rep["funds"] and rep["bills"]["needed"] == 275
    monkeypatch.setenv("TFB_TRACK_A_TESTS", "passed")
    assert ta.main(["check", "--out", str(out)], session=object()) == 0
    assert json.loads(out.read_text())["status"] == "pass"
    assert ta.main(["run", "--out", str(tmp_path / "r.json")], session=object()) == 1
    assert "a run without --write measures nothing" in capsys.readouterr().out
    assert ta.main(["run", "--write", "--out", str(tmp_path / "r.json")], session=object()) == 1
    assert "no check report is accepted" in capsys.readouterr().out and not (tmp_path / "r.json").exists()
    monkeypatch.setenv("TFB_RESEARCH_TRACK_A", "off")
    assert ta.main(["check"], session=object()) == 0


# TA16
def test_ta16_workflow_pin_and_ci():
    import re
    wf = (ROOT / ".github" / "workflows" / "research_track_a.yml").read_text(encoding="utf-8")
    assert "python scripts/research_track_a.py" in wf and "TFB_RESEARCH_TRACK_A" in wf and "persist-credentials: false" in wf
    assert "contents: read" in wf and "tests/test_research_track_a.py" in wf and "TFB_TRACK_A_TESTS" in wf
    assert wf.index("Shared implementation checks") < wf.index("Check (no return is computed)") < wf.index("Run the four Protection rules")
    assert "research_track_a_acceptance_v1.json" in wf
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", wf)
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_track_a", "1.0.4", "research track A")' in pins and ta.__version__ == "1.0.4"
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_research_track_a.py \\") == 1


# TA17 (1.0.1)
def test_ta17_receipts_and_finite_bills():
    reg = json.loads(json.dumps(REG))
    reg["calendar"]["months"] = {"first": "2005-01", "last": "2006-12", "count": 24}
    codes = sorted(set(reg["track_a"]["sector_funds"]) | set(reg["track_a"]["asset_funds"]))
    funds = {c: ta.Fund(c, bars(lambda i, d: 10.0)) for c in codes}
    good = {c: {"bars": len(funds[c].rows), "first_date": DAYS[0].isoformat(), "last_date": DAYS[-1].isoformat()} for c in codes}
    at = dt.datetime(2026, 12, 18, tzinfo=dt.timezone.utc)
    assert ta.check_report(funds, flat_bills(), flat_bills(), reg, True, at, good)["status"] == "pass"
    bad = dict(good, XLK=dict(good["XLK"], bars=good["XLK"]["bars"] + 1))           # a row lost against the receipt
    rep = ta.check_report(funds, flat_bills(), flat_bills(), reg, True, at, bad)
    assert rep["status"] == "fail" and "fund XLK" in rep["blocks"] and rep["funds"]["XLK"]["receipt_mismatch"]
    with pytest.raises(ta.Stop):
        ta.Bills({D(2005, 1, 3): float("inf")})
    assert ta.receipts_from([{"symbol": "SPY.US", "receipt_bars": 3, "receipt_first": "2003-01-02", "receipt_last": "2003-01-06"}]) == \
        {"SPY": {"bars": 3, "first_date": "2003-01-02", "last_date": "2003-01-06"}}
    assert ta.receipts_from([{"symbol": "SPY.US"}]) == {"SPY": None}                   # absent: judged per fund
    two = [{"symbol": "SPY.US", "receipt_bars": 3, "receipt_first": "a", "receipt_last": "b"},
           {"symbol": "SPY.US", "receipt_bars": 4, "receipt_first": "a", "receipt_last": "b"},
           {"symbol": "EFA.US", "receipt_bars": 1, "receipt_first": "a", "receipt_last": "b"}]
    assert ta.receipts_from(two) == {"SPY": None, "EFA": {"bars": 1, "first_date": "a", "last_date": "b"}}
    rep4 = ta.check_report(funds, flat_bills(), flat_bills(), reg, True, at, dict(good, XLB=None))
    assert rep4["status"] == "fail" and rep4["blocks"] == ["fund XLB"]


# TA18 (1.0.1)
def test_ta18_verify_accepted():
    text = json.dumps({"status": "pass", "blocks": [], "registry_sha256": "r", "registry_1_0_4_sha256": "n",
                       "digests": {"funds": "f", "bills": "b", "provider": "p"},
                       "code": {"script_sha256": "s", "tests_sha256": "t"}}, sort_keys=True, separators=(",", ":"))
    sha = hashlib.sha256(text.encode()).hexdigest()
    row = {"report": text, "report_sha256": sha, "status": "pass", "registry_sha256": "r", "registry_1_0_4_sha256": "n",
           "funds_sha256": "f", "bills_sha256": "b", "provider_sha256": "p", "script_sha256": "s", "tests_sha256": "t"}
    cur = {"registry": "r", "registry_1_0_4": "n", "funds": "f", "bills": "b", "provider": "p", "script": "s", "tests": "t"}
    assert ta.verify_accepted([row], sha, cur)["status"] == "pass"
    for broken in ([row, row], [dict(row, report=text + " ")], [dict(row, status="fail")], [dict(row, provider_sha256="x")]):
        with pytest.raises(ta.Stop):
            ta.verify_accepted(broken, sha, cur)
    for k in cur:
        with pytest.raises(ta.Stop):
            ta.verify_accepted([row], sha, dict(cur, **{k: "changed"}))          # code or data changed after acceptance


# TA19 (1.0.1, 1.0.2)
def test_ta19_run_once_reserved_and_read_back(monkeypatch, tmp_path, capsys):
    import capture_safety as cs
    import archive_symbol_deep as asd
    codes = sorted(set(REG["track_a"]["sector_funds"]) | set(REG["track_a"]["asset_funds"]))
    long_days = weekdays(D(2003, 1, 1), D(2026, 11, 30))
    rows = [dict(r, symbol=c + ".US", receipt_bars=len(long_days), receipt_first=long_days[0].isoformat(),
                 receipt_last=long_days[-1].isoformat()) for c in codes for r in bars(lambda i, d: 10.0, days=long_days)]
    bill_rows = [{"date": d.isoformat(), "coupon": 1.2} for d in long_days]
    tables = {ta.TABLE_CHECKS: [], ta.TABLE_RESERVATIONS: [], ta.TABLE_RESULTS: []}
    mode = {"fail_results": False}

    def q(session, project, location, sql, label=None, **kw):
        if "research_fund_bars" in sql:
            return rows
        if "research_bill_rates" in sql:
            return bill_rows
        for t in tables:
            if t in sql:
                return [dict(r) for r in tables[t]]
        raise AssertionError(sql[:60])

    def load(session, project, dataset, location, table, day, rows_, run_id, **kw):
        if table == ta.TABLE_RESULTS and mode["fail_results"]:
            raise TimeoutError("uncertain")
        tables[table] += [dict(r) for r in rows_]
        return len(rows_)

    entered = []

    def fake_rules(funds, reg, per):
        entered.append(1)
        return {"SPY": {"cagr": 0.08, "max_drawdown": 0.5}, "BILLS": {"cagr": 0.01}, "EW_ASSETS": {"cagr": 0.02},
                "rules": {k: {"name": k, "verdict": "fail", "reason": "base case: drawdown", "base": {"cagr": 0.05, "max_drawdown": 0.4},
                              "gate": {"drawdown_ratio": 0.8, "worst_years_beaten": []}} for k in ta.PROTECTION}}

    monkeypatch.setattr(cs, "query_all", q)
    monkeypatch.setattr(cs, "table_present", lambda *a, **k: bool(tables[a[-1]]))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", load)
    monkeypatch.setattr(ta, "run_rules", fake_rules)
    monkeypatch.setattr(ta, "ACCEPT_PATH", tmp_path / "accept.json")
    monkeypatch.setenv("TFB_TRACK_A_TESTS", "passed")
    at = lambda: dt.datetime(2026, 12, 18, 5, tzinfo=dt.timezone.utc)  # noqa: E731
    chk = tmp_path / "check.json"
    assert ta.main(["check", "--write", "--out", str(chk)], session=object(), now_fn=at) == 0
    sha = tables[ta.TABLE_CHECKS][0]["report_sha256"]
    assert hashlib.sha256(chk.read_bytes()).hexdigest() == sha                          # the file is the hashed bytes
    (tmp_path / "accept.json").write_text(json.dumps({"accepted": sha}))
    out = tmp_path / "run.json"
    mode["fail_results"] = True                                                        # an uncertain write
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 2
    assert not out.exists() and "no result is published" in capsys.readouterr().out
    mode["fail_results"] = False                                                       # the orphan blocks, visibly
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 1
    assert "reserved without results: reconcile" in capsys.readouterr().out and len(entered) == 1
    nxt = ta.load_registries()[2]
    tables[ta.TABLE_RESERVATIONS] = [{"reservation": "ta-a", "kind": "reserve", "registry_1_0_4_sha256": nxt},
                                     {"reservation": "ta-b", "kind": "reserve", "registry_1_0_4_sha256": nxt}]
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 1   # two reservations
    assert "contested" in capsys.readouterr().out and len(entered) == 1 and not out.exists()
    tables[ta.TABLE_RESERVATIONS] = []
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 0
    printed = capsys.readouterr().out
    assert out.exists() and "A1 A1: FAIL" in printed and len(tables[ta.TABLE_RESULTS]) == 7 and len(entered) == 2
    assert {r["rule"] for r in tables[ta.TABLE_RESULTS]} == set(ta.RESULT_RULES)
    assert all(r["reservation"] == tables[ta.TABLE_RESERVATIONS][0]["reservation"] for r in tables[ta.TABLE_RESULTS])
    out.unlink()
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 0   # a verified complete run
    assert "already run" in capsys.readouterr().out and len(entered) == 2 and not out.exists()
    tables[ta.TABLE_RESULTS].pop()                                                     # a partial result is visible
    assert ta.main(["run", "--write", "--out", str(out)], session=object(), now_fn=at) == 1
    assert "partial" in capsys.readouterr().out and len(entered) == 2


# TA20 (1.0.2)
def test_ta20_a_late_reservation_stops_before_any_result_is_written(monkeypatch, tmp_path, capsys):
    import capture_safety as cs
    import archive_symbol_deep as asd
    codes = sorted(set(REG["track_a"]["sector_funds"]) | set(REG["track_a"]["asset_funds"]))
    long_days = weekdays(D(2003, 1, 1), D(2026, 11, 30))
    rows = [dict(r, symbol=c + ".US", receipt_bars=len(long_days), receipt_first=long_days[0].isoformat(),
                 receipt_last=long_days[-1].isoformat()) for c in codes for r in bars(lambda i, d: 10.0, days=long_days)]
    tables = {ta.TABLE_CHECKS: [], ta.TABLE_RESERVATIONS: [], ta.TABLE_RESULTS: []}

    def q(session, project, location, sql, label=None, **kw):
        if "research_fund_bars" in sql:
            return rows
        if "research_bill_rates" in sql:
            return [{"date": d.isoformat(), "coupon": 1.2} for d in long_days]
        return [dict(r) for t in tables if t in sql for r in tables[t]]

    def load(session, project, dataset, location, table, day, rows_, run_id, **kw):
        tables[table] += [dict(r) for r in rows_]
        return len(rows_)

    def rules_with_a_late_claim(funds, reg, per):
        tables[ta.TABLE_RESERVATIONS].append({"reservation": "ta-late", "kind": "reserve",
                                              "registry_1_0_4_sha256": ta.load_registries()[2]})
        return {"SPY": {}, "BILLS": {}, "EW_ASSETS": {}, "rules": {k: {"verdict": "fail", "reason": "x"} for k in ta.PROTECTION}}

    monkeypatch.setattr(cs, "query_all", q)
    monkeypatch.setattr(cs, "table_present", lambda *a, **k: bool(tables[a[-1]]))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **k: None)
    monkeypatch.setattr(asd, "load", load)
    monkeypatch.setattr(ta, "run_rules", rules_with_a_late_claim)
    monkeypatch.setattr(ta, "ACCEPT_PATH", tmp_path / "accept.json")
    monkeypatch.setenv("TFB_TRACK_A_TESTS", "passed")
    assert ta.main(["check", "--write", "--out", str(tmp_path / "c")], session=object()) == 0
    (tmp_path / "accept.json").write_text(json.dumps({"accepted": tables[ta.TABLE_CHECKS][0]["report_sha256"]}))
    assert ta.main(["run", "--write", "--out", str(tmp_path / "r")], session=object()) == 2
    assert tables[ta.TABLE_RESULTS] == [] and not (tmp_path / "r").exists()
    assert "another reservation appeared during the measurement" in capsys.readouterr().out
