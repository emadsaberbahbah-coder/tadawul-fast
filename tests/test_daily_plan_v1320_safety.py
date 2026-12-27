"""daily_plan 1.32.0 [REBOUND-SAFE] [REVOKE] [NAV-SCOPE]: one safety rule for every source, a frozen pick withdrawn after
the cut, and the broker account's own value.

Owner, Tue 8 Dec 2026 11:30 Riyadh: the outside review of that morning, to be checked and built where it holds. The
day's pick came from the rebound list although the engine called it STRONG_SELL with a risk score of 91.3 (the second
source lifted the risk limit to 101), and nothing re-read the frozen pick once the list's code was corrected. Invented
names only, except the ledger fixture's, which the older suites already use.

S1  the knobs: the code's defaults are 1.31.0's; the words of the lists
S2  rebound_unsafe: a bad call (today's page first, else the list's), a risk score at or over the limit, none to read
S3  rebound_rows leaves those names out, with the reason; 101 and no call list is 1.31.0
S4  second_source: the second pass's evidence rule reads the same limit
S5  revocations: the engine's call now bad; a rebound pick failing today's checks; off; bought or already invalid
S6  refresh_status: a withdrawn pick reads INVALIDATED with its reason; a bought one stays EXECUTED
S7  NAV-SCOPE: a holding in a currency the plan does not fund leaves the account's value with fundable only
S8  the workflow, the version, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import K, ROOT, _env, lots, plan  # noqa: F401  (_env: autouse)
from tests.test_daily_plan_v1270_state import FALLING, QUAL3
from tests.test_daily_plan_v1310_rebound import TODAY, add, on, page, prow, setup, syms

HEAD = ["Symbol", "Name", "Currency", "Sector", "Current Price", "Warnings", "Risk Score", "Target Price",
        "Recommendation", "52W High", "Last Updated (UTC)"]
NOWQ = dt.datetime(2026, 11, 10, 14, 0, tzinfo=dt.timezone.utc)
FRESH = "2026-11-10 13:30:00"


def src(*rows):
    return dp.read_sources([[HEAD] + [list(r) + ([FRESH] if len(r) == 10 else []) for r in rows]])


# ----------------------------------------------------------------------------- S1
def test_s1_knobs(monkeypatch):
    k = dp.knobs()
    assert (k["rebound_risk_max"], k["rebound_bad_calls"], k["revoke"], k["revoke_calls"], k["nav_scope"]) == (
        101, [], "off", ["STRONG_SELL", "AVOID"], "all")
    monkeypatch.setenv("TFB_PLAN_REBOUND_RISK_MAX", "70")
    monkeypatch.setenv("TFB_PLAN_REBOUND_BAD_CALLS", "strong sell, Avoid")
    monkeypatch.setenv("TFB_PLAN_REVOKE", " ON ")
    monkeypatch.setenv("TFB_PLAN_REVOKE_CALLS", "none")
    monkeypatch.setenv("TFB_PLAN_NAV_SCOPE", "Fundable")
    k = dp.knobs()
    assert (k["rebound_risk_max"], k["rebound_bad_calls"], k["revoke"], k["revoke_calls"], k["nav_scope"]) == (
        70, ["STRONG_SELL", "AVOID"], "on", [], "fundable")
    monkeypatch.setenv("TFB_PLAN_REVOKE", "observe")
    monkeypatch.setenv("TFB_PLAN_NAV_SCOPE", "broker")
    monkeypatch.setenv("TFB_PLAN_REBOUND_RISK_MAX", "500")                     # out of range: the default
    k = dp.knobs()
    assert (k["revoke"], k["nav_scope"], k["rebound_risk_max"]) == ("off", "all", 101)


# ----------------------------------------------------------------------------- S2
def test_s2_rebound_unsafe():
    k = K(rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=70)
    s = src(["AAA.US", "", "USD", "Tech", "30", "", "55", "45", "Strong Sell", "50"])["AAA.US"]
    assert dp.rebound_unsafe({"engine": "SELL"}, s, k) == "the engine's call is STRONG_SELL"     # today's page first
    s2 = src(["AAA.US", "", "USD", "Tech", "30", "", "55", "45", "", "50"])["AAA.US"]
    assert dp.rebound_unsafe({"engine": "AVOID"}, s2, k) == "the engine's call is AVOID"         # else the list's
    assert dp.rebound_unsafe({"engine": "SELL"}, s2, k) == ""
    hi = src(["AAA.US", "", "USD", "Tech", "30", "", "70", "45", "SELL", "50"])["AAA.US"]
    assert dp.rebound_unsafe({}, hi, k) == "risk score at or over 70"
    none = src(["AAA.US", "", "USD", "Tech", "30", "", "", "45", "SELL", "50"])["AAA.US"]
    assert dp.rebound_unsafe({}, none, k) == "no risk score to read"
    assert dp.rebound_unsafe({"engine": "STRONG_SELL"}, none, K()) == ""                          # 1.31.0: 101, no list


# ----------------------------------------------------------------------------- S3
def test_s3_rebound_rows_leave_the_unsafe_names_out():
    from tests.test_daily_plan_v1310_rebound import SRC
    k = K(rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=50)
    sources = dp.read_sources([SRC])
    rows, left = dp.rebound_rows(dp.read_rebound(page()), sources, TODAY, k, ["LOW1.US"], {}, 1)
    # FALA.US (risk 55) is out at a limit of 50; FALC.US (48) stays; the other reasons are 1.31.0's
    assert [r["symbol"] for r in rows] == ["FALC.US"]
    assert left["risk score at or over 50"] == 1
    rows, left = dp.rebound_rows(dp.read_rebound(page()), sources, TODAY, K(), ["LOW1.US"], {}, 1)
    assert [r["symbol"] for r in rows] == ["FALA.US", "FALC.US"]                               # 1.31.0
    # the list's own call: a STRONG_SELL row of the list is out when the page carries no call
    from tests.test_daily_plan_v1310_rebound import prow
    reb = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "STRONG_SELL", "2026-12-20")]))
    assert dp.rebound_rows(reb, sources, TODAY, K(rebound_bad_calls=["STRONG_SELL"]), [], {}, 1) == (
        [], {"the engine's call is STRONG_SELL": 1})


# ----------------------------------------------------------------------------- S4
def test_s4_second_source_reads_the_same_limit(monkeypatch):
    on(monkeypatch)
    p, sources, k = setup(FALLING, qual=QUAL3[1:])                          # as 1.31.0's R4: no engine pick
    out = add(p, sources, k)
    assert out["picked"] == 1 and syms(p) == ["FALA.US"]                     # 1.31.0: the limit is 101
    p, sources, k = setup(FALLING, qual=QUAL3[1:], rebound_risk_max=50, rebound_bad_calls=["STRONG_SELL", "AVOID"])
    out = add(p, sources, k)
    assert syms(p) == ["LOW1.US"]                                            # the riskier first name gives way
    assert out["left"].get("risk score at or over 50") == 1
    # at 60 the name passes the re-check, and the evidence rule of the second pass reads the same 60
    p, sources, k = setup(FALLING, qual=QUAL3[1:], rebound_risk_max=60)
    out = add(p, sources, k)
    assert syms(p) == ["FALA.US"]
    assert "evidence rule PASS (risk 55.0, analyst upside +50%)" in p["picks"][0]["labels"]
    assert any(t.endswith("its risk limit is 60") for t in p["picks"][0]["labels"])


# ----------------------------------------------------------------------------- S5
def day(sym, status="OPEN", labels=""):
    return {"Kind": "PICK", "Symbol": sym, "Status": status, "Labels": labels, "Stop": "10", "Zone Low": "20",
            "Zone High": "30", "Cut Quality": "VERIFIED", "Ccy": "USD", "Qty": "3", "Status Reason": "",
            "Status At (Riyadh)": "", "Last Price": ""}


SS = "SECOND SOURCE - the rebound list of 2026-12-08, place 1: 45.7% under its 52-week high"


def test_s5_revocations():
    k = K(revoke="on", rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=70)
    sources = src(["ENG.US", "", "USD", "Tech", "25", "", "20", "40", "Strong Sell", "30"],
                  ["OKE.US", "", "USD", "Tech", "25", "", "20", "40", "BUY", "30"],
                  ["REB.US", "", "USD", "Tech", "25", "", "91.3", "40", "HOLD", "40"],
                  ["BND.US", "", "USD", "Tech", "38", "", "40", "60", "HOLD", "40"],          # 5 % under its high
                  ["GOOD.US", "", "USD", "Tech", "25", "", "40", "40", "HOLD", "40"],         # 37.5 % under, risk 40
                  ["BUY.US", "", "USD", "Tech", "25", "", "20", "40", "AVOID", "30"])
    rows = [day("ENG.US"), day("OKE.US"), day("REB.US", labels=SS), day("BND.US", labels=SS),
            day("GOOD.US", labels=SS), day("BUY.US", status="EXECUTED"), day("ENG.US", status="INVALIDATED")]
    out = dp.revocations(rows, sources, k, TODAY, NOWQ)
    assert out == {
        "ENG.US": "withdrawn after the cut: the engine's call is now STRONG_SELL",
        "REB.US": "withdrawn after the cut: the rebound list's check of today fails (risk score at or over 70)",
        "BND.US": "withdrawn after the cut: the rebound list's check of today fails (no longer 20-50% under its high)"}
    assert dp.revocations(rows, sources, K(), TODAY, NOWQ) == {}                # off: 1.31.0
    # Codex P2 on #1211: the band is read only on a current quote - a withdrawal is final
    for when in ("2026-11-05 13:30:00", "", "2026-11-10 15:00:00"):        # 4.5 days old; no time; an hour ahead
        stale = src(["BND.US", "", "USD", "Tech", "38", "", "40", "60", "HOLD", "40", when])
        assert dp.revocations([day("BND.US", labels=SS)], stale, k, TODAY, NOWQ) == {}, when
    assert dp.revocations([day("BND.US", labels=SS)], sources, k, TODAY, None) == {}     # no clock: no band read
    # the call and the risk do not need a price: they withdraw on any quote
    old = src(["REB.US", "", "USD", "Tech", "25", "", "91.3", "40", "HOLD", "40", "2026-11-01 13:30:00"])
    assert list(dp.revocations([day("REB.US", labels=SS)], old, k, TODAY, NOWQ)) == ["REB.US"]
    pipe = [dict(day("ENG.US"), Kind="PIPELINE")]
    assert dp.revocations(pipe, sources, k, TODAY, NOWQ) == {}


# ----------------------------------------------------------------------------- S6
def test_s6_refresh_status_withdraws_but_never_touches_a_bought_pick():
    sources = src(["ENG.US", "", "USD", "Tech", "25", "", "20", "40", "STRONG_SELL", "30"],
                  ["BUY.US", "", "USD", "Tech", "25", "", "20", "40", "STRONG_SELL", "30"])
    rows = [day("ENG.US"), day("BUY.US")]
    revoke = {"ENG.US": "withdrawn after the cut: the engine's call is now STRONG_SELL",
              "BUY.US": "withdrawn after the cut: the engine's call is now STRONG_SELL"}
    dp.refresh_status(rows, sources, {}, {"BUY.US": TODAY}, TODAY, 3, "2026-11-10 10:00", revoke=revoke)
    assert (rows[0]["Status"], rows[0]["Status Reason"]) == (
        "INVALIDATED", "withdrawn after the cut: the engine's call is now STRONG_SELL")
    assert rows[1]["Status"] == "EXECUTED"
    rows = [day("ENG.US")]
    dp.refresh_status(rows, sources, {}, {}, TODAY, 3, "2026-11-10 10:00")       # no revoke: 1.31.0's status
    assert rows[0]["Status"] == "OPEN"
    # a later run never reopens it
    rows = [day("ENG.US", status="INVALIDATED")]
    rows[0]["Status Reason"] = "withdrawn after the cut: the engine's call is now STRONG_SELL"
    dp.refresh_status(rows, sources, {}, {}, TODAY, 3, "2026-11-10 11:00", revoke={})
    assert rows[0]["Status"] == "INVALIDATED" and rows[0]["Status Reason"].startswith("withdrawn")


# ----------------------------------------------------------------------------- S7
def test_s7_nav_scope_leaves_a_holding_kept_elsewhere_out():
    lt = lots()
    assert lt["mv_ccy"] == {"SAR": pytest.approx(9900.0), "USD": pytest.approx(12256.0 + 34117.0)}
    assert dp.lot_ccy("X.SR", "") == "SAR" and dp.lot_ccy("X.US", "") == "USD" and dp.lot_ccy("X.L", "GBX") == "GBX"
    assert dp.lot_ccy("X.L", "") == ""
    full = plan(k=K(ccy=["USD"]))
    scoped = plan(k=K(ccy=["USD"], nav_scope="fundable"))
    assert full["nav"] - scoped["nav"] == pytest.approx(9900.0)
    both = plan(k=K(ccy=["USD", "SAR"], nav_scope="fundable"))                 # SAR funded: the sukuk stays in
    assert both["nav"] == pytest.approx(full["nav"])
    assert lt["ccy_by"] == {"5023.SR": "SAR", "DDI.US": "USD", "GLPI.US": "USD"}
    # Codex P2 on #1211: a lot counted at its cost (LOT-AT-COST on) keeps the same scope
    from tests.test_daily_plan_v1200_lot_at_cost import lot, read
    at = read(lot("SKK.SR", price=100, shares=100, ccy="SAR", fx=1), lot("NW1.US", price=20, shares=100))
    assert at["unvalued"] == {"SKK.SR": pytest.approx(10000.0), "NW1.US": pytest.approx(7500.0)}
    q = dp.read_qualified(__import__("tests.test_daily_plan", fromlist=["board"]).board())
    wide = dp.decide(q, dp.read_sources([__import__("tests.test_daily_plan", fromlist=["SRC"]).SRC]), {}, at, 20000.0,
                     2, K(ccy=["USD"], lot_at_cost="on"))
    narrow = dp.decide(q, dp.read_sources([__import__("tests.test_daily_plan", fromlist=["SRC"]).SRC]), {}, at,
                       20000.0, 2, K(ccy=["USD"], lot_at_cost="on", nav_scope="fundable"))
    assert wide["nav"] - narrow["nav"] == pytest.approx(10000.0)


# ----------------------------------------------------------------------------- S8
def test_s8_workflow_version_pin_lane():
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = [s for s in yaml.safe_load(raw)["jobs"]["daily_plan"]["steps"] if "daily_plan.py" in str(s.get("run", ""))][0]["env"]
    assert env["TFB_PLAN_REBOUND_RISK_MAX"] == "${{ vars.TFB_PLAN_REBOUND_RISK_MAX || '70' }}"
    assert env["TFB_PLAN_REBOUND_BAD_CALLS"] == "${{ vars.TFB_PLAN_REBOUND_BAD_CALLS || 'STRONG_SELL,AVOID' }}"
    assert env["TFB_PLAN_REVOKE"] == "${{ vars.TFB_PLAN_REVOKE || 'on' }}"
    assert env["TFB_PLAN_REVOKE_CALLS"] == "${{ vars.TFB_PLAN_REVOKE_CALLS || 'STRONG_SELL,AVOID' }}"
    assert env["TFB_PLAN_NAV_SCOPE"] == "${{ vars.TFB_PLAN_NAV_SCOPE || 'fundable' }}"
    assert "# VERSION 1.29.0 (2026-12-08)" in raw
    assert dp.__version__ in ("1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.32.0 (2026-12-08): ONE SAFETY RULE FOR EVERY SOURCE" in (dp.__doc__ or "")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1320_safety.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


def test_z1_a_live_run_fetches_every_column_that_the_rules_read(monkeypatch):
    """1.36.1 [REVOKE-COLUMNS] (ChatGPT, 23 Dec 2026): the withdrawal rule read two columns that read_source_page() did not fetch."""
    import inspect
    import re as _re
    names = _re.findall(r'col\.get\("([^"]+)"\)', inspect.getsource(dp.read_sources))
    assert len(names) == len(set(names)) >= 14
    page = [["a title"], [*names, "Another"], *[["%s %d" % (n, i) for n in names] + ["x"] for i in range(2)]]
    got = dp.read_source_page(_book(page), "Global_Markets")
    assert sorted(got[0]) == sorted(names) and len(got) == 3


def test_z2_a_call_that_turns_withdraws_the_pick_through_the_live_reader():
    page = [["Symbol", "Name", "Currency", "Sector", "Current Price", "52W High", "Recommendation", "Last Updated (UTC)"],
            ["ZQA.US", "Zq One", "USD", "Energy", "50", "60", "STRONG SELL", "2026-12-08 09:00:00"], ["ZQB.US", "Zq Two", "USD", "Energy", "30", "31", "HOLD", "2026-12-08 09:00:00"]]
    src = dp.read_sources([dp.read_source_page(_book(page), "Global_Markets")])
    now = dt.datetime(2026, 12, 8, 10, 0, tzinfo=dt.timezone.utc)
    k = dict(dp.knobs(), revoke="on", revoke_calls=["STRONG_SELL", "AVOID"], revoke_report=False)
    rows = [{"Kind": "PICK", "Symbol": "ZQA.US", "Status": "OPEN", "Labels": ""}, {"Kind": "PICK", "Symbol": "ZQB.US", "Status": "OPEN", "Labels": "SECOND SOURCE - the rebound list"}]
    got = dp.revocations(rows, src, k, now.date(), now)
    assert "STRONG_SELL" in got["ZQA.US"] and "under its high" in got["ZQB.US"]


def _book(page):
    from tests.test_daily_plan import Book, Sheet
    return Book({"Global_Markets": Sheet(page)})


# ----------------------------------------------------------------------------- Z3-Z5 (1.36.1, ChatGPT on 413a2ff3)
def _fala(call, when, listed="AVOID", price="30", high="50"):
    s = src(["FALA.US", "", "USD", "Tech", price, "", "55", "45", call, high, when])
    k = K(rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=70, cut_at=NOWQ, quote_max_h=96)
    reb = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", float(price), float(high), 45, listed, "2026-12-20")]))
    return dp.rebound_rows(reb, s, TODAY, k, [], {}, 1)


@pytest.mark.parametrize("call", ["", "\u2014", "N/A", "#N/A", "WATCH", "unknown"])
def test_z3_only_a_call_of_the_engine_takes_the_place_of_the_lists(call):
    rows, left = _fala(call, "2026-11-10 13:00:00")
    assert rows == [] and left == {"the engine's call is AVOID": 1}
    good, _left = _fala(call, "2026-11-10 13:00:00", listed="HOLD")
    assert good[0]["rebound"]["engine"].startswith("HOLD")


def test_z3_and_only_of_a_current_row_and_the_pick_says_both():
    rows, left = _fala("HOLD", "2026-11-10 13:00:00")
    assert [r["symbol"] for r in rows] == ["FALA.US"] and rows[0]["rebound"]["engine"] == "HOLD on today's page (AVOID on the list)"
    for when in ("2026-11-05 13:30:00", "", "2026-11-10 15:00:00"):          # 4.5 days old; no time; an hour ahead
        rows, left = _fala("HOLD", when)
        assert rows == [] and left == {"the engine's call is AVOID": 1}, when
    rows, left = _fala("AVOID", "2026-11-05 13:30:00", listed="HOLD")          # an old adverse call of the page still counts
    assert rows == [] and left == {"the engine's call is AVOID": 1}
    k = K(rebound_bad_calls=[], cut_at=NOWQ, quote_max_h=96)
    assert dp.engine_call({"reco": "BUY", "row_at": None}, "HOLD", k, NOWQ) == ("HOLD", "HOLD on the list (today's page: BUY, of an old row, or not known to be later)")


@pytest.mark.parametrize("when", ["2026-11-05 13:30:00", "", "2026-11-10 15:00:00"])
def test_z4_a_live_price_does_not_make_an_old_high_new(when):
    k = K(revoke="on", rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=70, revoke_calls=["STRONG_SELL"])
    for at, gone in ((when, False), ("2026-11-10 13:00:00", True)):
        s = src(["BND.US", "", "USD", "Tech", "30", "", "40", "60", "HOLD", "40", at])
        rows = [day("BND.US", labels=SS)]
        assert dp.live_overlay(rows, s, quote=lambda _s: (38.0, NOWQ)) and s["BND.US"]["quote_at"] == NOWQ
        assert bool(dp.revocations(rows, s, k, TODAY, NOWQ)) is gone, at


@pytest.mark.parametrize("price,high,inside", [(30, 37.5, True), (30.01, 37.5, False), (25, 50, True), (24.99, 50, False), (0.7, 1.4, True), (56, 70, True), (30, 50, True)])
def test_z5_the_ends_of_the_band_are_inside(price, high, inside):
    k = K(revoke="on", rebound_bad_calls=[], rebound_risk_max=101)
    assert dp.fall_in_band(price, high, k) is inside
    rows, _left = _fala("HOLD", "2026-11-10 13:00:00", price=str(price), high=str(high))
    assert bool(rows) is inside
    s = src(["BND.US", "", "USD", "Tech", str(price), "", "40", "60", "HOLD", str(high), "2026-11-10 13:00:00"])
    assert (dp.revocations([day("BND.US", labels=SS)], s, k, TODAY, NOWQ) == {}) is inside


@pytest.mark.parametrize("stamp,stands", [("2026-11-09 02:00:00", False), ("2026-11-10 04:19:59", False), ("2026-11-10 04:20:00", False), ("2026-11-10 04:20:59", False), ("2026-11-10 04:21:00", True), ("2026-11-10 06:30:00", True)])
def test_z6_the_later_call_governs_through_the_whole_plan(stamp, stands, monkeypatch):
    """ChatGPT P1-1 of 45a397e9: the list was cut at 07:20 Riyadh (04:20 UTC) and said STRONG_SELL; a page's HOLD of the day before opened the ticket."""
    from tests.test_daily_plan import Sheet, board, book
    from tests.test_daily_plan_v1310_rebound import SRC
    on(monkeypatch)
    for name, v in (("TFB_PLAN_REBOUND_BAD_CALLS", "STRONG_SELL,AVOID"), ("TFB_PLAN_REBOUND_RISK_MAX", "70"), ("TFB_PLAN_QUOTE_MAX_H", "96"), ("TFB_PLAN_STATE", "enforce")):
        monkeypatch.setenv(name, v)
    head = SRC[0] + ["Recommendation", "52W High", "Last Updated (UTC)"]
    rows = [head] + [r_ + [""] * (8 - len(r_)) + (["HOLD", "50", stamp] if r_[0] == "FALA.US" else ["", "", "2026-11-10 06:30:00"]) for r_ in SRC[1:]]
    listed = page(cut="2026-11-10", rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "STRONG_SELL", "2026-12-20")])
    b = book(Top_10_Investments=Sheet(board(qual=QUAL3[1:])), Global_Markets=Sheet(rows), Rebound_Watch=Sheet(listed))
    assert dp.main([], book=b, now=dt.datetime(2026, 11, 10, 7, 0, tzinfo=dt.timezone.utc), regime=FALLING) == 0
    got = [d for d in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if d["Symbol"] == "FALA.US" and d["Kind"] == "PICK"]
    assert bool(got) is stands
    assert not got or "HOLD on today's page (STRONG_SELL on the list)" in got[0]["Labels"]


def test_z6_a_list_without_a_time_keeps_its_call():
    for line, at in (("Cut 2026-11-10 07:20 Riyadh (for", dt.datetime(2026, 11, 10, 4, 20, tzinfo=dt.timezone.utc)), ("Cut 2026-11-10 (for", None), ("Cut 2026-11-10 7:20 Riyadh", None), ("Cut 2026-11-10 25:20 Riyadh", None), ("Cut 2026-11-10 07:20 (for", None)):
        rows = page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "AVOID", "2026-12-20")])
        rows[1] = [line]
        got = dp.read_rebound(rows)
        assert got["rows"][0]["cut_at"] == at and got["cut"] == dt.date(2026, 11, 10), line
    k = K(rebound_bad_calls=["AVOID"], quote_max_h=96)
    s = src(["FALA.US", "", "USD", "Tech", "30", "", "55", "45", "HOLD", "50"])["FALA.US"]
    assert dp.engine_call(s, "AVOID", k, NOWQ)[0] == "AVOID" and dp.engine_call(s, "AVOID", k, NOWQ, NOWQ - dt.timedelta(hours=5))[0] == "HOLD"


@pytest.mark.parametrize("cell_,high", [("50.0", 50.0), ("1,143.00", 1143.0), (50, 50.0), ("5.00E+01", None), ("31abc", None), ("31 USD", None), ("1,14", None), ("0", None), ("", None), ("\u2014", None), ("-50", None), (True, None)])
def test_z7_the_high_is_one_whole_number(cell_, high):
    """ChatGPT P1-2 of 45a397e9: 5.00E+01 was read as 5 and 31abc as 31, and the pick was withdrawn for good."""
    s = src(["BND.US", "", "USD", "Tech", "30", "", "40", "60", "HOLD", cell_, "2026-11-10 13:00:00"])
    assert s["BND.US"]["high52"] == high
    k = K(revoke="on", rebound_bad_calls=[], rebound_risk_max=101)
    assert bool(dp.revocations([day("BND.US", labels=SS)], s, k, TODAY, NOWQ)) is (high == 1143.0)
