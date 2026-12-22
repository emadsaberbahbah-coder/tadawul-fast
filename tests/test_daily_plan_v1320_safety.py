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
from tests.test_daily_plan_v1310_rebound import TODAY, add, on, page, setup, syms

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
    assert dp.__version__ in ("1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.37.0") and "1.32.0 (2026-12-08): ONE SAFETY RULE FOR EVERY SOURCE" in (dp.__doc__ or "")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1320_safety.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
