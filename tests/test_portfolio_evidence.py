"""tests/test_portfolio_evidence.py - portfolio_evidence 1.0.1 (F1 portfolio evidence, F2 trial C-3).

Invented codes only (ZQ...): no real symbol or holding appears here. Each test names the rule of
config/portfolio_evidence_v1.json (agreed with ChatGPT on 17 Dec 2026, B1-B10, R-1, R-2) that it holds the script to.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import portfolio_evidence as pe  # noqa: E402

UTC = dt.timezone.utc
CFG = json.loads((ROOT / "config" / "portfolio_evidence_v1.json").read_text(encoding="utf-8"))
CAL = pe.Calendar.from_config(CFG)


def sess(a, b):
    return CAL.sessions(a, b)


def bar(sym, d, o, c, a=None, v=1000):
    return {"symbol": sym, "date": d, "open": o, "close": c, "adj_close": c if a is None else a, "volume": v}


def names(spec):
    """{code: rank-or-None}: an eligible code with a rank gets upside 50 - rank; None is ineligible."""
    out = {s: {"eligible": r is not None, "upside": None if r is None else 50.0 - r, "record_id": s, "recorded_at": None,
               "known_at": None} for s, r in spec.items()}
    pe.rank_c2(out)
    return out


def mem_of(days):
    return {d: {"captures": 1, "names": names(spec)} for d, spec in days.items()}


def flat(syms, days, px=None):
    rows = []
    for i, d in enumerate(days):
        for s in syms:
            p = (px or {}).get(s, lambda i: 10.0)(i)
            rows.append(bar(s, d, p, p))
    return rows


ALL = ["SPY.US"] + [f"ZQ{c}.US" for c in "ABCDEFGHIJ"]


def book(arm, spec, sectors=None, rows=None, start="2026-09-04", end_s="2026-11-27", entry=None, terminal=False,
         level="base", scenario="D1", venues=None, regime=None, end=None):
    days = sess(start, end_s)
    mem = mem_of({d: spec(d) for d in days})
    forms = [(f, e) for f, e in pe.formations(days, start) if e]
    b = pe.Bars(rows if rows is not None else flat(ALL, days))
    sim = pe.simulate(arm, forms, days, mem, b, sectors or {}, {}, regime or {}, venues or {}, level,
                      end or days[-1], entry, terminal, scenario)
    return sim, forms, days


def by_form(sim, f):
    return sorted(t["symbol"] for t in sim["trades"] if t["formation"] == f)


# --------------------------------------------------------------------------- P1 the config is the frozen one
def test_p1_the_config_is_pinned_and_checked(tmp_path):
    cfg, sha = pe.load_config()
    assert sha == hashlib.sha256((ROOT / "config" / "portfolio_evidence_v1.json").read_bytes()).hexdigest() == pe.CONFIG_SHA256
    # 1.0.4: the config's dated 1.0.2 amendment (the registered vetoes) follows the 1.0.1 one; both stay recorded
    assert cfg["version"] == "1.0.2" and cfg["amendments"][0]["replaces_sha256"].startswith("9c13ada8") \
        and cfg["amendments"][1]["replaces_sha256"].startswith("c4c6d5bc")
    assert cfg["periods"]["forward_enabled"] is False and cfg["captures"]["freeze_from"] == "2027-01-04" == pe.FREEZE_FROM
    assert pe.FORWARD_FROM == "2027-01-08" and "2027-01-08" in cfg["periods"]["forward"]
    f = tmp_path / "c.json"
    f.write_text(json.dumps(cfg), encoding="utf-8")
    with pytest.raises(pe.Stop, match="not the frozen version"):
        pe.load_config(f)
    for path, bad in ((("arms", "c3"), "present on at least two of the five"), (("statistics", "promotion", "forward_weeks"), 52),
                      (("statistics", "promotion", "min_c3_investments"), 20), (("portfolio", "capital_usd"), 10000),
                      (("captures", "freeze_from"), "2026-12-14"), (("statistics", "bootstrap_draws"), 999)):
        c = json.loads(json.dumps(cfg))
        node = c
        for k in path[:-1]:
            node = node[k]
        node[path[-1]] = bad
        with pytest.raises(pe.Stop):
            pe.check_config(c)


# --------------------------------------------------------------------------- P2 the exchange calendar (B1)
def test_p2_holidays_early_closes_and_the_spy_check():
    s = sess("2026-11-23", "2026-12-31")
    assert "2026-11-26" not in s and "2026-12-25" not in s and "2026-11-27" in s and "2026-12-24" in s
    assert CAL.close_at("2026-11-27").hour == 18 and CAL.close_at("2026-11-30").hour == 21      # 13:00 and 16:00 EST, in UTC
    assert CAL.open_at("2026-09-01").hour == 13 and CAL.open_at("2026-12-01").hour == 14        # 09:30 EDT and EST
    assert pe.windows(s, CAL)["2026-11-27"] == (CAL.close_at("2026-11-27"), CAL.open_at("2026-11-30"))
    days = sess("2026-08-20", "2026-10-30")
    assert pe.check_spy_calendar(days, CAL, "2026-08-20") == days
    with pytest.raises(pe.Stop, match="do not match"):
        pe.check_spy_calendar([d for d in days if d != "2026-09-15"], CAL, "2026-08-20")
    with pytest.raises(pe.Stop, match="do not match"):
        pe.check_spy_calendar(days + ["2026-09-07"], CAL, "2026-08-20")                        # a bar on Labor Day
    with pytest.raises(pe.Stop, match="does not cover"):
        CAL.sessions("2026-12-01", "2029-01-05")


# --------------------------------------------------------------------------- P3 session lists and C-2 per session (B1, R-1)
def iso(t):
    return None if t is None else t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def rec(sym, t, el=True, up=30.0, known=None, after=0, before=None):
    """A first-appearance record: el=False is HIGH confidence; its analyst target comes from a signal `after` seconds
    after it (None: no such signal) or, failing that, `before` (an upside from three days earlier)."""
    return {"record_id": f"{sym}-{t.isoformat()}", "symbol": sym, "recorded_at": iso(t), "known_at": iso(known),
            "conf": "MEDIUM" if el else "HIGH", "rel": "50",
            "after_at": None if after is None or up is None else iso(t + dt.timedelta(seconds=after)),
            "after_upside": None if after is None or up is None else str(up),
            "before_at": None if before is None else iso(t - dt.timedelta(days=1)), "before_upside": None if before is None else str(before)}


def test_p3_windows_one_code_a_session_and_c2_ranked_from_the_session_alone():
    s = sess("2026-12-01", "2026-12-04")
    c1 = CAL.close_at(s[0])
    recs = [rec("ZQA.US", c1 + dt.timedelta(hours=1), up=20.0), rec("ZQA.US", c1 + dt.timedelta(hours=2), up=25.0),
            rec("ZQB.US", c1 + dt.timedelta(hours=1), up=30.0), rec("ZQC.US", c1 + dt.timedelta(hours=1), up=30.0),
            rec("ZQD.US", c1 + dt.timedelta(hours=1), up=None), rec("ZQE.US", c1 + dt.timedelta(hours=1), el=False, up=60.0),
            rec("ZQF.US", c1 - dt.timedelta(hours=2)), rec("ZQG.US", c1 + dt.timedelta(hours=30))]
    mem, unused = pe.assign(recs, s, CAL, [c1 + dt.timedelta(days=3)], "first_appearance")
    assert unused == 1                                                                         # recorded during a session
    n = mem[s[0]]["names"]
    assert set(n) == {"ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US", "ZQE.US"} and mem[s[0]]["captures"] == 2
    assert n["ZQA.US"]["upside"] == 25.0                                                       # its latest record
    assert sorted((v["c2_rank"], k) for k, v in n.items() if v["c2_rank"]) == [(1, "ZQB.US"), (2, "ZQC.US"), (3, "ZQA.US")]
    assert sorted(k for k in n if n[k]["c2_keep"]) == ["ZQB.US", "ZQC.US"]                    # ceil(3/2) = 2; tie by code
    assert n["ZQD.US"]["c2_rank"] is None and n["ZQE.US"]["c2_rank"] is None                   # no target; not eligible
    assert set(mem[s[1]]["names"]) == {"ZQG.US"}
    o2 = CAL.open_at(s[1])
    cut = [rec("ZQH.US", o2 - dt.timedelta(seconds=20), up=40.0, after=30, before=10.0),         # its signal lands after the open
           rec("ZQI.US", o2 - dt.timedelta(seconds=60), up=40.0, after=30, before=10.0),
           rec("ZQJ.US", o2 - dt.timedelta(seconds=60), up=40.0, after=30, el=False)]
    m2, _ = pe.assign(cut, s, CAL, [c1 + dt.timedelta(days=3)], "first_appearance")
    nn = m2[s[0]]["names"]
    assert nn["ZQH.US"]["upside"] == 10.0 and nn["ZQI.US"]["upside"] == 40.0                 # no signal after the cutoff
    assert nn["ZQJ.US"]["eligible"] is False                                                   # C-2's own HIGH-confidence rule


def test_p3_capture_vintage_rules():
    s = sess("2026-12-01", "2026-12-04")
    c1, o2 = CAL.close_at(s[0]), CAL.open_at(s[1])
    early, late = o2 - dt.timedelta(hours=2), o2 + dt.timedelta(hours=1)
    recs = [rec("ZQA.US", c1 + dt.timedelta(hours=1), known=early), rec("ZQB.US", c1 + dt.timedelta(hours=1), known=late)]
    a, _ = pe.assign(recs, s, CAL, [early, late], "first_appearance")
    assert set(a[s[0]]["names"]) == {"ZQA.US", "ZQB.US"} and a[s[0]]["late"] == 1
    b, _ = pe.assign(recs, s, CAL, [early, late], "pre_open_snapshot")
    assert set(b[s[0]]["names"]) == {"ZQA.US"}                                                 # known before the open only
    assert pe.assign(recs, s, CAL, [late], "pre_open_snapshot")[0] == {}                       # no snapshot inside the window
    assert pe.assign(recs, s, CAL, [early], "first_appearance")[0] == {}                       # nothing yet shows it whole


# --------------------------------------------------------------------------- P4 arms and C-3
def test_p4_champion_c2_c3_and_the_missing_capture_rule():
    s = sess("2026-11-30", "2026-12-04")
    m = mem_of({s[0]: {"ZQA.US": 1}, s[1]: {"ZQA.US": 1, "ZQB.US": 2}, s[2]: {"ZQB.US": 1}, s[3]: {"ZQA.US": 1, "ZQB.US": 2},
                s[4]: {"ZQA.US": 2, "ZQB.US": 1, "ZQC.US": 3, "ZQX.US": None}})
    f = s[4]
    assert pe.candidates("c2", f, s, m, {}) == ["ZQB.US", "ZQA.US"]
    assert pe.candidates("champion", f, s, m, {}) == ["ZQB.US", "ZQA.US", "ZQC.US", "ZQX.US"]
    assert pe.candidates("c3", f, s, m, {}) == ["ZQB.US", "ZQA.US"]                           # 4 of 5 each
    assert pe.candidates("c2_calm", f, s, m, {f: "weak"}) == [] and pe.candidates("c3_calm", f, s, m, {}) is None
    m2 = dict(m)
    m2[s[1]] = mem_of({s[1]: {"ZQC.US": 1}})[s[1]]
    m2[s[3]] = mem_of({s[3]: {"ZQC.US": 1}})[s[3]]
    assert pe.candidates("c3", f, s, m2, {}) == []                                            # A and B on 2 of 5; C not kept
    del m2[s[2]]
    assert pe.candidates("c3", f, s, m2, {}) is None and pe.candidates("c2", f, s, m2, {}) == ["ZQB.US", "ZQA.US"]
    assert pe.fresh_picks(["ZQA.US", "ZQB.US", "ZQC.US"], {"ZQA.US": "F", "ZQB.US": "F"}) == ["ZQA.US", "ZQC.US"]


# --------------------------------------------------------------------------- P5 costs, dividends and corporate actions (B10)
def test_p5_costs_events_and_restated_history():
    assert pe.fee(100, 10.0, 1.0) == pytest.approx(1.15 * 1.99 + 3.0) and pe.fee(100, 10.0, 0.0) == 0.0
    n = pe.whole_shares(2500.0, 33.0, 1.0)
    assert n * 33.0 + pe.fee(n, 33.0, 1.0) <= 2500.0 < (n + 1) * 33.0 + pe.fee(n + 1, 33.0, 1.0)
    rows = [bar("ZQA.US", "2026-12-01", 50, 50, 49.0), bar("ZQA.US", "2026-12-02", 49, 49, 49.0),
            bar("ZQB.US", "2026-12-01", 100, 100, 100), bar("ZQB.US", "2026-12-02", 50, 50, 100)]  # a raw 2-for-1
    ev = pe.detect_events(rows, "2026-08-20")
    assert ev["ZQA.US"]["2026-12-02"] == ("dividend", pytest.approx(1.0))
    assert ev["ZQB.US"]["2026-12-02"][0] == "corporate_action"                                # never a dividend
    frozen = [{"symbol": "ZQB.US", "date": "2026-12-01", "close": 100}, {"symbol": "ZQB.US", "date": "2026-12-02", "close": 50},
              {"symbol": "ZQA.US", "date": "2026-12-01", "close": 50}]
    live = [{"symbol": "ZQB.US", "date": "2026-12-01", "close": 50}, {"symbol": "ZQB.US", "date": "2026-12-02", "close": 50},
            {"symbol": "ZQA.US", "date": "2026-12-01", "close": 50}]
    assert pe.readjusted(frozen, live) == {"ZQB.US": "2026-12-02"}                             # the provider restated the past
    assert pe.Bars([bar("ZQA.US", "2026-12-01", 10, 10, v=0)]).close("ZQA.US", "2026-12-01") is None   # no volume: missing


# --------------------------------------------------------------------------- P6 the portfolio (B3-B7, R-2b)
def test_p6_cohorts_exits_matched_book_and_no_repurchase():
    sec = {"ZQA.US": "F", "ZQB.US": "E", "ZQC.US": "F", "ZQD.US": "I"}
    fill = {f"ZQ{c}.US": 5 + i for i, c in enumerate("STUV")}                                # eligible, never kept: C-2 keeps four of eight
    sim, forms, _ = book("c2", lambda d: {"ZQA.US": 1, "ZQB.US": 2, "ZQC.US": 3, "ZQD.US": 4, **fill}, sec)
    assert by_form(sim, forms[0][0]) == ["ZQA.US", "ZQB.US"]
    a = next(t for t in sim["trades"] if t["symbol"] == "ZQA.US" and t["formation"] == forms[0][0])
    assert a["entry_date"] == forms[0][1] and a["exit_date"] == forms[4][1] and a["exit_rule"] == "scheduled"
    assert a["shares"] == pe.whole_shares(pe.CAPITAL * pe.SLOT, 10.0, 1.0)
    assert by_form(sim, forms[1][0]) == ["ZQC.US", "ZQD.US"]                                   # A and B held: never re-bought
    assert by_form(sim, forms[4][0]) == []                                                     # A, B leave at that open: not re-bought there
    assert by_form(sim, forms[5][0]) == ["ZQA.US", "ZQB.US"]
    first = next(x for x in sim["daily"] if x["date"] == forms[0][1])
    assert first["holdings"] == 2 and first["matched_wealth"] == pytest.approx(first["wealth"])   # same dollars, same fees
    assert sim["daily"][0]["date"] == forms[0][0] and sim["at_formation"][forms[0][0]][0] == pe.CAPITAL


def test_p6_missing_open_leaves_cash_and_a_failed_exit_drops_the_lowest_pick():
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    sec = {s: s[2] for s in ALL[1:]}
    order = ALL[1:] + [f"ZQ{c}.US" for c in "KLMNOPQRST"]                                    # C-2 keeps ten of twenty
    spec = lambda d: {s: order.index(s) + 1 for s in order}  # noqa: E731
    rows = [r for r in flat(ALL, days) if not (r["symbol"] == "ZQA.US" and r["date"] == forms[0][1])]
    sim, *_ = book("c2", spec, sec, rows)
    assert by_form(sim, forms[0][0]) == ["ZQB.US"] and sim["flags"]["unfilled"] == 1           # ZQA had no open: no replacement
    rows3 = [r for r in flat(ALL, days) if not (r["symbol"] == "ZQA.US" and r["date"] == forms[4][1])]
    sim3, *_ = book("c2", spec, sec, rows3)
    a = next(t for t in sim3["trades"] if t["symbol"] == "ZQA.US" and t["formation"] == forms[0][0])
    assert a["exit_rule"] == "late" and a["exit_date"] == forms[5][1] and sim3["flags"]["failed_exits"] == 1
    assert sim3["flags"]["dropped"] == 1 and max(d["holdings"] for d in sim3["daily"]) == pe.MAX_HOLDINGS


def test_p6_sector_caps_and_the_genuine_difference_flag():
    sec = {"ZQA.US": "F", "ZQB.US": "F", "ZQC.US": "F", "ZQD.US": "E"}
    fill = {f"ZQ{c}.US": 5 + i for i, c in enumerate("STUV")}
    sim, forms, _ = book("c2", lambda d: {"ZQA.US": 1, "ZQB.US": 2, "ZQC.US": 3, "ZQD.US": 4, **fill}, sec)
    assert by_form(sim, forms[0][0]) == ["ZQA.US", "ZQD.US"]                                    # one new name a sector
    assert by_form(sim, forms[1][0]) == ["ZQB.US"] and by_form(sim, forms[2][0]) == []        # F at its cap of two
    friday = lambda d: dt.date.fromisoformat(d).weekday() == 4  # noqa: E731
    spec = lambda d: {**({"ZQA.US": 1} if friday(d) else {}), "ZQB.US": 2, "ZQC.US": 3}  # noqa: E731
    sim3, forms3, _ = book("c3", spec, {"ZQA.US": "F", "ZQB.US": "E", "ZQC.US": "I"})
    f = forms3[1][0]                                                                           # five complete sessions behind it
    assert sim3["meta"][f]["differs"] is True and "ZQA.US" not in by_form(sim3, f)            # persistence removed ZQA
    sim4, forms4, _ = book("c3", lambda d: {"ZQA.US": 1, "ZQB.US": 2, "ZQC.US": 3}, {"ZQA.US": "F", "ZQB.US": "E", "ZQC.US": "I"})
    assert sim4["meta"][forms4[1][0]]["differs"] is False


def test_p6_registry_lifecycle_d0_d1_d2_restore_and_no_exit_cash_without_a_document():
    days = sess("2026-09-04", "2027-01-29")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    i0 = days.index(forms[0][1])
    gone = set(days[i0 + 1:])                                                                  # the bars stop for good
    rows = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] in gone)]
    spec = lambda d: {"ZQA.US": 1, "ZQX.US": None}  # noqa: E731
    marks = {"D0": 10.0, "D1": 7.0, "D2": 0.0}                                                 # NYSE: last close less 30%
    for sc, m in marks.items():
        sim, *_ = book("c2", spec, {}, rows, end_s="2027-01-29", entry={forms[0][0]}, scenario=sc, venues={"ZQA.US": "NYSE"})
        t = next(x for x in sim["trades"] if x["symbol"] == "ZQA.US")
        assert t["status"] == "provisional" and t["exit_rule"] is None                        # never cash: an outage cannot be ruled out
        assert t["result"] == pytest.approx(t["shares"] * (m - 10.0) - t["entry_fee"])
        assert sim["flags"]["provisional"] == 1 and sim["flags"]["final"] == 0 and sim["flags"]["final_withheld"] == 1
        assert sim["daily"][-1]["cash"] == pytest.approx(sim["daily"][days.index(forms[0][1]) - days.index(forms[0][0])]["cash"])
        assert sim["reconciliation_error"] < 1e-6
    back = set(days[i0 + 1: i0 + 21])                                                          # a bar returns after 20 sessions
    rows2 = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] in back)]
    sim2, *_ = book("c2", spec, {}, rows2, end_s="2027-01-29", entry={forms[0][0]})
    t2 = next(x for x in sim2["trades"] if x["symbol"] == "ZQA.US")
    assert sim2["flags"]["restored"] == 1 and t2["exit_rule"] == "late" and t2["exit_price"] == 10.0
    short = set(days[i0 + 1: i0 + 10])                                                         # nine missing sessions: locked only
    rows9 = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] in short)]
    sim9, *_ = book("c2", spec, {}, rows9, end_s="2027-01-29", entry={forms[0][0]})
    assert sim9["flags"]["provisional"] == 0 and any(d["locked"] > 0 for d in sim9["daily"])
    afternoon = [dict(r, open=None) if r["symbol"] == "ZQA.US" and r["date"] == forms[4][1] else r for r in rows2]
    sim10, *_ = book("c2", spec, {}, afternoon, end_s="2027-01-29", entry={forms[0][0]})
    assert next(x for x in sim10["trades"] if x["symbol"] == "ZQA.US")["exit_date"] != forms[4][1]  # a close alone never restores at the open


def test_p6_dividends_on_overnight_holdings_and_corporate_action_lock():
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    run = lambda ev, level="gross": pe.simulate("c2", forms, days, mem, pe.Bars(flat(["SPY.US", "ZQA.US"], days), ev), {}, {}, {}, {},  # noqa: E731
                                               level, days[-1], {forms[0][0]})
    shares = run({})["trades"][0]["shares"]
    for ex, paid in ((forms[0][1], False), (days[days.index(forms[0][1]) + 3], True), (forms[4][1], True)):
        assert run({"ZQA.US": {ex: ("dividend", 1.0)}})["trades"][0]["dividends"] == (pytest.approx(shares * 0.7) if paid else 0.0)
    sim = run({"ZQA.US": {days[days.index(forms[0][1]) + 3]: ("corporate_action", 0.5)}}, "base")
    assert sim["trades"][0]["status"] == "corporate_action" and sim["flags"]["corporate_actions"] == 1


def test_p6_terminal_open_spy_held_and_the_equal_weight_divisor():
    days = sess("2026-09-04", "2026-11-27")
    px = {"SPY.US": lambda i: 100.0 - 0.5 * i, "ZQA.US": lambda i: 10.0 + 0.1 * i}
    rows = flat(ALL, days, px)
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    spec = lambda d: {"ZQA.US": 1, "ZQB.US": 2, "ZQX.US": None, "ZQY.US": None}  # noqa: E731
    sim, *_ = book("c2", spec, {"ZQA.US": "F", "ZQB.US": "E"}, rows, entry={forms[0][0]}, terminal=True, end=forms[4][1])
    last = sim["daily"][-1]
    assert last["at_open"] and last["date"] == forms[4][1] and last["holdings"] == 0          # all exits at the terminal open
    assert all(t["status"] == "closed" for t in sim["trades"]) and last["wealth"] == pytest.approx(last["cash"])
    bh, *_ = book("spy_bh", spec, {}, rows)
    t = bh["trades"][0]
    assert t["symbol"] == "SPY.US" and t["entry_fee"] > 0 and t["shares"] == pe.whole_shares(pe.CAPITAL, t["entry_price"], 1.0)
    two = lambda d: {"ZQA.US": 1, "ZQB.US": 2}  # noqa: E731
    ew, f2, _ = book("ew_universe", two, {}, rows)
    assert by_form(ew, f2[0][0]) == ["ZQA.US", "ZQB.US"] and by_form(ew, f2[1][0]) == []     # both held: nothing to divide
    ew2, f3, _ = book("ew_universe", lambda d: {**two(d), **({"ZQC.US": 3} if d > "2026-09-04" else {})}, {}, rows)
    c = next(x for x in ew2["trades"] if x["symbol"] == "ZQC.US")
    assert c["shares"] * c["entry_price"] > 0.15 * pe.CAPITAL                                 # the 20% budget divided by one new call
    assert sim["flags"]["max_matched_exposure_ratio"] > 0


# --------------------------------------------------------------------------- P7 statistics and the promotion reading (B8)
def test_p7_statistics():
    x = [0.01, -0.02, 0.015, 0.0, 0.005, -0.01, 0.02, 0.01]
    n, m = len(x), sum(x) / len(x)
    e = [v - m for v in x]
    var = sum(v * v for v in e) / n + sum(2 * (1 - L / 5) * sum(e[i] * e[i - L] for i in range(L, n)) / n for L in range(1, 5))
    assert pe.newey_west_t(x) == pytest.approx(m / math.sqrt(var / n)) and pe.newey_west_t([0.01] * 3) is None
    lo = pe.stationary_bootstrap_lower(x, 8, draws=500)
    assert lo == pe.stationary_bootstrap_lower(x, 8, draws=500) and lo <= m
    assert pe.max_drawdown([24000, 26000, 23400]) == pytest.approx(-0.1)                       # starting capital is the first peak
    assert pe.max_drawdown([20000]) == pytest.approx(-0.2) and pe.compounded([0.1, -0.1]) == pytest.approx(-0.01)


def weeks(rets, unresolved=()):
    return [{"formation": f"w{i:03d}", "ret": r, "matched_ret": 0.0, "opened_by": f"w{i - 1:03d}",
             "matched_inconclusive": i in unresolved} for i, r in enumerate(rets)]


def test_p7_reading_needs_every_threshold(monkeypatch):
    monkeypatch.setattr(pe, "stationary_bootstrap_lower", lambda x, b, **k: 1e-4 if min(x) > 0 else -1.0)
    good, zero, bad = [0.004 + 0.001 * (i % 3) for i in range(110)], [0.0] * 110, [-0.0004] * 110
    z = {"base": weeks(zero), "stress": weeks(zero)}
    r = pe.reading({"base": weeks(good), "stress": weeks(good)}, z, 31, 30, -0.05, -0.05)
    assert r["weeks"] == 104 and r["reading"].startswith("all thresholds met") and all(r["checks"].values())
    r2 = pe.reading({"base": weeks(good), "stress": weeks(bad)}, z, 31, 30, -0.12, 0.0)        # ChatGPT's synthetic case
    assert r2["reading"] == "not met" and not r2["checks"]["stress_vs_c2"] and not r2["checks"]["drawdown"]
    r3 = pe.reading({"base": weeks(good, unresolved={5}), "stress": weeks(good)}, z, 31, 30, -0.05, -0.05)
    assert not r3["checks"]["matched_resolved"] and r3["matched_unresolved_weeks"] == 1
    for k in ("mean_vs_matched", "nw_t_vs_matched", "stress_advantage_vs_matched", "matched_max_drawdown", "boot_lower_vs_matched_b8"):
        assert r3[k] is None                                                                   # nothing leans on the unresolved leg
    assert r3["nw_t_vs_c2"] is not None and r3["stress_advantage_vs_c2"] > 0                  # C-3 against C-2 stands
    rq = pe.reading({"base": weeks(good[:14]), "stress": weeks(good[:14])}, z, 3, 2, -0.05, -0.05, unresolved_at_end=1)
    assert rq["matched_queued_at_end"] == 1 and rq["matched_unresolved_weeks"] == 0 and rq["stress_advantage_vs_matched"] is None
    assert rq["nw_t_vs_matched"] is None and rq["mean_vs_c2"] is not None
    r3b = pe.reading({"base": weeks(good), "stress": weeks(good)}, z, 31, 30, -0.05, -0.05, matched_min=0.0)
    assert not r3b["checks"]["matched_resolved"]
    r4 = pe.reading({"base": weeks(good), "stress": weeks(good)}, z, 29, 25, -0.05, -0.05)
    assert not r4["checks"]["investments"] and not r4["checks"]["differences"]
    r5 = pe.reading({"base": weeks(good[:60]), "stress": weeks(good[:60])}, z, 31, 30, 0, 0)
    assert r5["reading"].startswith("interim review (diagnostic): 60 of 104") and "checks" not in r5


# --------------------------------------------------------------------------- P8 the run, end to end
class Archive:
    def __init__(self, days, calls):
        self.days, self.calls, self.sql, self.loads, self.ensured = days, calls, [], [], []

    def query(self, sql):
        self.sql.append(sql)
        if "signal_history" in sql and "performance_log" in sql:
            return [dict(c) for c in self.calls]
        if "DISTINCT FORMAT_TIMESTAMP" in sql:
            return [{"captured_at": (CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")} for d in self.days]
        if "symbol_bars_daily" in sql:
            rows = []
            for i, d in enumerate(self.days):
                rows += [bar("SPY.US", d, 600 + i * 0.3, 600 + i * 0.3), bar("ZQA.US", d, 20 + 0.05 * i, 20 + 0.05 * i),
                         bar("ZQB.US", d, 50 - 0.02 * i, 50 - 0.02 * i), bar("ZQC.US", d, 30, 30)]
            return rows
        if "v_symbol_sector" in sql:
            return [{"symbol": "ZQA.US", "sector": "Financials"}, {"symbol": "ZQB.US", "sector": "Energy"}]
        if "v_market_regime" in sql:
            return [{"date": d, "regime": "calm"} for d in self.days]
        raise AssertionError("unexpected query " + sql[:80])


def world():
    days = sess("2026-08-20", "2027-01-29")
    calls = []
    for d in days:
        t = CAL.close_at(d) + dt.timedelta(hours=1)
        for s, up in (("ZQA.US", 40.0), ("ZQB.US", 30.0), ("ZQC.US", 20.0)):
            calls.append(dict(rec(s, t, up=up, known=t), record_id=f"{s}-{d}"))
    return days, calls


def run(monkeypatch, arc, tmp_path, *args, tables=()):
    monkeypatch.setenv("TFB_BQ_PROJECT", "p")
    monkeypatch.setenv("TFB_BQ_DATASET", "d")
    monkeypatch.setattr(pe.cs, "query_all", lambda session, project, location, sql, label=None: arc.query(sql))
    monkeypatch.setattr(pe.cs, "table_present", lambda session, project, dataset, table: table in tables)
    monkeypatch.setattr(pe.asd, "ensure_table", lambda *a, **k: arc.ensured.append(a[3]) or False)
    monkeypatch.setattr(pe.asd, "load", lambda s, p, d, loc, table, day, rows, run_id, **k: arc.loads.append((table, rows)) or len(rows))
    out = tmp_path / "r.json"
    rc = pe.main(["--out", str(out), *args], session=object(), now_fn=lambda: dt.datetime(2027, 1, 30, 12, tzinfo=UTC))
    return rc, (json.loads(out.read_text()) if out.exists() else None)


def test_p8_the_history_run_records_books_and_holds_the_forward_record(monkeypatch, tmp_path, capsys):
    days, calls = world()
    arc = Archive(days, calls)
    rc, rep = run(monkeypatch, arc, tmp_path, "--write")
    err = capsys.readouterr().err
    assert rc == 0, err
    assert [t for t, _ in arc.loads] == [pe.T_DAILY, pe.T_TRADES, pe.T_WEEKLY, pe.T_RUNS]     # nothing frozen; run row last
    assert not set(arc.ensured) & {pe.T_MEMBERS, pe.T_SESSIONS, pe.T_BARS, pe.T_EVENTS}
    assert rep["periods"]["forward"]["held"].startswith("forward record held") and rep["sessions_frozen_now"] == 0
    h = rep["periods"]["history"]
    assert h["label"].startswith("in-sample") and all(h["arms"][a]["weeks"] > 0 for a in pe.ARMS)
    assert h["arms"]["c2"]["ended_at_open"] and h["arms"]["c2"]["completed"] == h["arms"]["c2"]["holdings_opened"]
    c2w = [w for w in dict(arc.loads)[pe.T_WEEKLY] if w["arm"] == "c2"]
    assert c2w[0]["opened_by"] == "2026-09-04" and c2w[0]["new_entries"] == 2                 # the week carries its opening entries
    assert max(w["formation"] for w in c2w) == "2027-01-08"
    run_row = arc.loads[-1][1][0]
    assert run_row["report_sha256"] == hashlib.sha256(run_row["report"].encode()).hexdigest()
    assert not re.search(r"ZQ[A-Z]\.US", err + run_row["report"])
    # isolation: a manual write with the forward record held writes no forward row and no qualification verdict
    assert {r["period"] for t, rows in arc.loads if t != pe.T_RUNS for r in rows} == {"history"}
    assert "checks" not in h["c3_vs_c2"] and "never a qualification verdict" in h["c3_vs_c2"]["reading"]
    assert "thresholds met" not in run_row["report"] and h["status"].startswith("final")


def test_p8_switch_no_write_and_stops(monkeypatch, tmp_path, capsys):
    days, calls = world()
    arc = Archive(days, calls)
    rc, rep = run(monkeypatch, arc, tmp_path)
    assert rc == 0 and arc.loads == [] and rep["periods"]["history"]["formations"] > 0
    monkeypatch.setenv("TFB_PORTFOLIO_EVIDENCE", "off")
    arc2 = Archive(days, calls)
    assert run(monkeypatch, arc2, tmp_path)[0] == 0 and arc2.sql == []
    monkeypatch.setenv("TFB_PORTFOLIO_EVIDENCE", "on")
    arc3 = Archive([d for d in days if d != "2026-10-14"], calls)                             # a session without SPY's bar
    assert run(monkeypatch, arc3, tmp_path)[0] == 1
    assert "do not match the exchange calendar" in capsys.readouterr().err
    assert pe.safe_error(KeyError("ZQA.US")).startswith("KeyError (its text is not printed")
    assert pe.safe_error(pe.Stop("a stop naming ZQB.US")) == "Stop: a stop naming <symbol>"


def test_p8_frozen_publication_is_verified():
    days, calls = world()
    snaps = [(CAL.open_at(d) - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") for d in days]
    bars = Archive(days, calls).query("symbol_bars_daily")
    now = dt.datetime(2027, 1, 30, tzinfo=UTC)
    res = pe.compute(calls, snaps, bars, {"ZQA.US": "F"}, {d: "calm" for d in days}, {}, [], {}, [], [], CAL,
                     "pre_open_snapshot", now, forward_enabled=True)
    assert min(res["new_frozen"]) == pe.FREEZE_FROM and "forward" in res["periods"] and res["new_bars"]
    fz = pe.freeze_rows(res, "pe-x", "2027-01-30T00:00:00.000000Z", "pre_open_snapshot")
    back = pe.read_frozen(fz["sessions"], fz["members"])
    assert set(back) == set(res["new_frozen"]) and back[pe.FREEZE_FROM]["names"]["ZQA.US"]["sector"] == "F"
    with pytest.raises(pe.Stop, match="interrupted or altered"):
        pe.read_frozen(fz["sessions"], fz["members"][1:])
    with pytest.raises(pe.Stop, match="frozen twice"):
        pe.read_frozen(fz["sessions"] + fz["sessions"][:1], fz["members"])
    res2 = pe.compute(calls, snaps, bars, {}, {}, {}, [], back, fz["bars"], [], CAL, "pre_open_snapshot", now,
                      forward_enabled=True, frozen_owners=fz["owners"], owner_receipts=fz["owner_receipts"])
    assert res2["new_frozen"] == {} and res2["new_bars"] == []                                 # nothing frozen twice
    assert pe.report_of(res, bootstrap=False)["periods"]["forward"]["c3_vs_c2"]["reading"].startswith("collecting")


# --------------------------------------------------------------------------- P9 the workflow and the wiring
def test_p9_workflow_ci_and_pin():
    wf = (ROOT / ".github" / "workflows" / "portfolio_evidence.yml").read_text(encoding="utf-8")
    assert 'cron: "17 7 * * 2-6"' in wf and "python scripts/portfolio_evidence.py" in wf
    assert "TFB_PORTFOLIO_EVIDENCE: ${{ vars.TFB_PORTFOLIO_EVIDENCE || 'on' }}" in wf
    assert "persist-credentials: false" in wf and "contents: read" in wf
    assert not re.search(r"\b[A-Z]{1,5}\.US\b", wf.replace("SPY.US", ""))
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert ci.count("tests/test_portfolio_evidence.py \\") == 1
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert f'("portfolio_evidence", "{pe.__version__}", "portfolio evidence")' in pins


# --------------------------------------------------------------------------- P10 ChatGPT's recheck of #1279
def test_p10_observations_matched_deferral_restoration_and_reconciliation():
    b = pe.Bars([{"symbol": "ZQA.US", "date": "2026-12-01", "open": 10, "close": 10, "volume": None},
                 {"symbol": "ZQA.US", "date": "2026-12-02", "open": None, "close": 11, "volume": 5}])
    assert b.close("ZQA.US", "2026-12-01") is None                                             # no volume: missing
    assert b.close("ZQA.US", "2026-12-02") == 11 and b.open("ZQA.US", "2026-12-02") is None    # valued, not tradable
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    spec = lambda d: {"ZQA.US": 1, "ZQX.US": None}  # noqa: E731
    rows = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] == forms[4][1] else r for r in flat(["SPY.US", "ZQA.US"], days)]
    sim, *_ = book("c2", spec, {}, rows, level="gross")
    assert sim["meta"][forms[4][0]]["matched_inconclusive"] and min(d["matched_wealth"] for d in sim["daily"]) == pytest.approx(pe.CAPITAL)
    i0 = days.index(forms[0][1])
    back_on = forms[4][1]                                                                      # the bar returns on its exit day
    gone = {d for d in days if days[i0] < d < back_on}
    rows2 = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] in gone)]
    sim2, *_ = book("c2", spec, {}, rows2, entry={forms[0][0]}, end_s="2026-12-31")
    t = sim2["trades"][0]
    assert sim2["flags"]["restored"] == 1 and t["exit_rule"] == "scheduled"                    # restored before its exit
    for arm in ("c2", "c3", "champion", "ew_universe", "spy_bh"):
        for sc in ("D0", "D1", "D2"):
            s3, *_ = book(arm, lambda d: {"ZQA.US": 1, "ZQB.US": 2, "ZQX.US": None}, {"ZQA.US": "F", "ZQB.US": "E"}, rows2,
                          end_s="2026-12-31", scenario=sc)
            assert s3["reconciliation_error"] < 1e-6                                          # trade results equal the wealth change
    s4, f4, _ = book("c2", spec, {}, rows2, entry={forms[0][0]}, terminal=True, end=forms[4][1])
    assert s4["reconciliation_error"] < 1e-6 and s4["daily"][-1]["at_open"]


def test_p10_genuine_differences_need_funded_selections():
    friday = lambda d: dt.date.fromisoformat(d).weekday() == 4  # noqa: E731
    spec = lambda d: {**({"ZQA.US": 1} if friday(d) else {}), "ZQB.US": 2, "ZQC.US": 3}  # noqa: E731
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    no_opens = [dict(r, open=None) if r["symbol"] != "SPY.US" and r["date"] == forms[1][1] else r for r in flat(ALL, days)]
    sim, *_ = book("c3", spec, {"ZQA.US": "F", "ZQB.US": "E", "ZQC.US": "I"}, no_opens)
    assert sim["meta"][forms[1][0]]["differs"] is False                                        # neither book could fund anything


def test_p10_spy_dividend_entitlement_with_deferred_matched_trades_and_ca_on_provisional():
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    nxt = lambda d: days[days.index(d) + 1]  # noqa: E731
    run = lambda rows, ev: pe.simulate("c2", forms, days, mem, pe.Bars(rows, ev), {}, {}, {}, {}, "gross", days[-1], {forms[0][0]})  # noqa: E731
    flat_rows = flat(["SPY.US", "ZQA.US"], days)
    # a delayed matched purchase (no SPY open at the entry) is not entitled to the next morning's SPY dividend
    rows = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] == forms[0][1] else r for r in flat_rows]
    base = run(rows, {})["daily"][-1]["matched_wealth"]
    paid = run(rows, {"SPY.US": {nxt(forms[0][1]): ("dividend", 1.0)}})["daily"][-1]["matched_wealth"]
    assert paid == pytest.approx(base)
    # a delayed matched sale (no SPY open at the exit) was held overnight and is entitled
    rows = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] == forms[4][1] else r for r in flat_rows]
    sim = run(rows, {"SPY.US": {nxt(forms[4][1]): ("dividend", 1.0)}})
    units = sim["trades"][0]["shares"] * 10.0 / 10.0
    assert sim["daily"][-1]["matched_wealth"] - run(rows, {})["daily"][-1]["matched_wealth"] == pytest.approx(units * 0.7)
    # a corporate action reaches a provisional holding too
    i0 = days.index(forms[0][1])
    gone = set(days[i0 + 1:])
    rows = [r for r in flat_rows if not (r["symbol"] == "ZQA.US" and r["date"] in gone)]
    sim = run(rows, {"ZQA.US": {days[i0 + 15]: ("corporate_action", 0.5)}})
    assert sim["trades"][0]["status"] == "corporate_action" and sim["flags"]["corporate_actions"] == 1


def test_p10_a_close_without_an_open_never_restores_at_the_open():
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    i0, ex = days.index(forms[0][1]), forms[4][1]
    rows = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and days[i0] < r["date"] < ex)]
    rows = [dict(r, open=None) if r["symbol"] == "ZQA.US" and r["date"] == ex else r for r in rows]   # an afternoon bar only
    sim, *_ = book("c2", lambda d: {"ZQA.US": 1, "ZQX.US": None}, {}, rows, entry={forms[0][0]}, terminal=True, end=ex,
                   venues={"ZQA.US": "NYSE"})
    t = sim["trades"][0]
    assert t["status"] == "provisional" and t["result"] == pytest.approx(t["shares"] * (7.0 - 10.0) - t["entry_fee"])


def test_p10_corporate_action_keeps_the_mark_and_unresolved_matched_legs_are_suppressed(monkeypatch, tmp_path):
    days = sess("2026-09-04", "2026-11-27")
    forms = [(f, e) for f, e in pe.formations(days, "2026-09-04") if e]
    mem = mem_of({d: {"ZQA.US": 1, "ZQX.US": None} for d in days})
    i0 = days.index(forms[0][1])
    rows = [r for r in flat(["SPY.US", "ZQA.US"], days) if not (r["symbol"] == "ZQA.US" and r["date"] > days[i0])]
    sim = pe.simulate("c2", forms, days, mem, pe.Bars(rows, {"ZQA.US": {days[i0 + 15]: ("corporate_action", 0.5)}}), {}, {}, {},
                      {"ZQA.US": "NYSE"}, "base", days[-1], {forms[0][0]})
    t = sim["trades"][0]
    assert t["status"] == "corporate_action" and t["result"] == pytest.approx(t["shares"] * (7.0 - 10.0) - t["entry_fee"])
    simt = pe.simulate("c2", forms[:5], days, mem, pe.Bars(rows, {"ZQA.US": {days[i0 + 15]: ("corporate_action", 0.5)}}), {}, {}, {},
                       {"ZQA.US": "NYSE"}, "base", forms[4][1], {forms[0][0]}, True)
    assert simt["trades"][0]["result"] == pytest.approx(t["result"]) and simt["reconciliation_error"] < 1e-6   # the same mark at the terminal open
    # a matched sale still queued at the terminal open: no selection or matched return is published
    ex = forms[4][1]
    rows2 = [dict(r, open=None) if r["symbol"] == "SPY.US" and r["date"] == ex else r for r in flat(["SPY.US", "ZQA.US"], days)]
    sim2 = pe.simulate("c2", forms[:5], days, mem, pe.Bars(rows2), {}, {}, {}, {}, "base", ex, {forms[0][0]}, True)
    assert sim2["flags"]["matched_unresolved_at_end"] == 1
    res = {"sessions": 1, "records_outside_windows": 0, "new_frozen": {}, "new_bars": [], "new_events": [], "late_records": 0,
           "history_late_records": 0, "code_level_issuers": 0,
           "periods": {"history": {"forms": forms[:5], "entry": {forms[0][0]}, "empty_book_differences": 0, "scenarios": {}, "terminal": True,
                                   "sims": {arm: {lv: (sim2 if arm == "c2" else pe.simulate(arm, forms[:5], days, mem, pe.Bars(rows2), {}, {}, {}, {},
                                                                                         lv, ex, {forms[0][0]}, True)) for lv in pe.FEE_MULT}
                                            for arm in pe.ARMS}}}}
    a = pe.report_of(res, bootstrap=False)["periods"]["history"]["arms"]["c2"]
    assert a["matched_unresolved"] >= 1 and "selection_pp" not in a and "matched_spy_pct" not in a
