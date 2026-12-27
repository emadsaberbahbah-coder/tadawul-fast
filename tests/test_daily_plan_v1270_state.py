"""daily_plan 1.27.0 [STATE] and market_regime 1.1.0: the buy rule and the risk limit follow the US market's state.

Study of 6 Dec 2026 (three years of the S&P 500 fund, two years of the followed US shares): a buy made in a weak
market was the worst entry and a buy made in a shock the best; a risk score of 30 to 40 cost nothing in a calm market.

S1  state_rule is pure: off and an unread regime change nothing; each state gives its size, picks and risk limit
S2  enforce in a shock that is still falling: one name at half the size; a rising shock and a calm market: as before
S3  observe: the same picks and sizes, with a label that says what the rule would do
S4  the evidence rule reads the state's risk limit: 40 in a calm market or a rising shock, 30 otherwise
S5  the deep-fall guard holds every new US buy while the market is 20 % under its high and not rising
S6  a whole run: one read of the market for both rules, the run log says the state; off reads nothing
S7  market_regime 1.1.0: vs10, state_of, states_by_day, the keys of read()
S8  knobs, the workflow, the version pins
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from scripts import market_regime as mr
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, ROOT, SRC_EV, _env, board, book, lots, qrow,
)

DAY = dt.date(2026, 12, 4)


def reg(label, r5, vs10, dd, text=None):
    return {"ok": True, "label": label, "date": DAY, "text": text or ("%s as of 2026-12-04" % label.upper()),
            "metrics": {"r5": r5, "vs10": vs10, "dd": dd}}


CALM = reg("calm", 1.0, 0.5, -1.0)
WEAK = reg("weak", -0.5, -0.2, -4.0)
FALLING = reg("drawdown", -3.5, -2.0, -9.0)
RISING = reg("stress", 2.0, 1.0, -9.0)
DEEP = reg("drawdown", -1.0, -1.0, -21.0)
DEEP_RISING = reg("drawdown", 2.0, 1.0, -21.0)

QUAL3 = [qrow(1, "LOW1.US", "Technology", 30, ""), qrow(2, "MID1.US", "Energy", 30, ""),
         qrow(3, "HIGH1.US", "Industrials", 30, "")]
SRC3 = [SRC_EV[0],
        ["LOW1.US", "", "USD", "Technology", "50", "", "25", "70"],        # risk 25, upside +40 %
        ["MID1.US", "", "USD", "Energy", "20", "", "35", "28"],            # risk 35: fails at 30, passes at 40
        ["HIGH1.US", "", "USD", "Industrials", "10", "", "45", "14"]]      # risk 45: fails at both


def rule(r, mode="enforce"):
    return dp.state_rule(r, mode, ["USD"])


def decide(k):
    return dp.decide(dp.read_qualified(board(qual=QUAL3)), dp.read_sources([SRC3]), {}, lots(), 33125.0, 3, k)


def names(p):
    return [c["symbol"] for c in p["picks"]]


# ----------------------------------------------------------------------------- S1
def test_s1_the_rule_is_pure_and_an_unread_market_changes_nothing():
    off = rule(FALLING, "off")
    assert (off["applies"], off["size_mult"], off["picks"], off["hold"], off["words"], off["note"]) == (
        False, 1.0, None, False, "", "")
    unread = rule({"ok": False, "why": "URLError"})
    assert not unread["applies"] and unread["size_mult"] == 1.0 and not unread["hold"]
    assert unread["note"] == "market state not read (URLError): the state rule is not applied"
    assert not rule(None)["applies"]
    calm = rule(CALM)
    assert (calm["state"], calm["rising"], calm["size_mult"], calm["picks"], calm["risk_max"], calm["hold"]) == (
        "calm", True, 1.0, None, 40.0, False)
    assert calm["words"] == "US market is calm: the usual size, risk limit 40"
    rising = rule(RISING)
    assert (rising["state"], rising["rising"], rising["size_mult"], rising["risk_max"]) == ("shock", True, 1.0, 40.0)
    assert rising["words"] == "US market is in a shock and rising: the usual size, risk limit 40"
    falling = rule(FALLING)
    assert (falling["state"], falling["rising"], falling["size_mult"], falling["picks"], falling["risk_max"]) == (
        "shock", False, 0.5, 1, 30.0)
    assert falling["words"] == ("US market is in a shock and still falling: 50% of the size, 1 new name(s) a cut, "
                                "risk limit 30")
    assert falling["note"] == "US market state: shock, not rising (DRAWDOWN as of 2026-12-04)"
    weak = rule(WEAK)
    assert (weak["state"], weak["size_mult"], weak["picks"], weak["risk_max"], weak["hold"]) == (
        "weak", 1.0, None, 30.0, False)                                             # the block list holds the buy
    # crash day and stress are shocks too; rising needs BOTH figures above zero, and an unknown figure is not rising
    assert rule(reg("crash_day", -2.5, -1.0, -5.0))["state"] == "shock"
    assert not rule(reg("stress", 2.0, -0.1, -5.0))["rising"] and not rule(reg("stress", -0.1, 2.0, -5.0))["rising"]
    assert not rule(reg("stress", 2.0, None, -5.0))["rising"] and not rule(reg("stress", 0.0, 1.0, -5.0))["rising"]
    # the settings
    own = dp.state_rule(FALLING, "enforce", ["USD", "SAR"], 25, 2, 15, 45, 35)
    assert (own["size_mult"], own["picks"], own["risk_max"], own["ccy"]) == (0.25, 2, 35, ("USD", "SAR"))
    assert dp.state_rule(reg("drawdown", -1.0, -1.0, -16.0), "enforce", ["USD"], deep_pct=15)["hold"]


# ----------------------------------------------------------------------------- S2
def test_s2_a_falling_shock_buys_one_name_at_half_the_size():
    base = decide(K())
    assert names(base) == ["LOW1.US", "MID1.US", "HIGH1.US"]                        # the rule is off by default
    one = decide(K(picks=1))
    assert names(one) == ["LOW1.US"] and one["per_pick"] < one["deployable"]         # the size cap binds, not the cash
    half = decide(K(state=rule(FALLING)))
    assert names(half) == ["LOW1.US"]
    assert half["per_pick"] == pytest.approx(one["per_pick"] * 0.5)
    assert 0 < half["picks"][0]["qty"] <= one["picks"][0]["qty"] // 2 + 1
    assert half["picks"][0]["qty"] < one["picks"][0]["qty"]
    waiting = {c["symbol"] for c in half["pipeline"]}
    assert {"MID1.US", "HIGH1.US"} <= waiting
    assert any(x == "state rule: " + rule(FALLING)["words"] for x in half["picks"][0]["labels"])
    for r in (CALM, RISING, WEAK, None):                                            # no size or count changes
        same = decide(K(state=rule(r)))
        assert [(c["symbol"], c["qty"]) for c in same["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]


# ----------------------------------------------------------------------------- S3
def test_s3_observe_labels_and_changes_no_pick():
    base = decide(K())
    obs = decide(K(state=rule(FALLING, "observe")))
    assert [(c["symbol"], c["qty"], c["stop"]) for c in obs["picks"]] == [
        (c["symbol"], c["qty"], c["stop"]) for c in base["picks"]]
    want = "[observe] state rule: " + rule(FALLING)["words"]
    assert all(want in c["labels"] for c in obs["picks"])
    assert not any(x.startswith("state rule:") for c in obs["picks"] for x in c["labels"])


# ----------------------------------------------------------------------------- S4
def test_s4_the_evidence_rule_reads_the_states_risk_limit(monkeypatch):
    monkeypatch.setenv("TFB_PLAN_EVIDENCE", "on")
    assert names(decide(K())) == ["LOW1.US"]                                        # 30 without the rule
    calm = decide(K(state=rule(CALM)))
    assert names(calm) == ["LOW1.US", "MID1.US"]                                    # 40 in a calm market
    mid = [c for c in calm["picks"] if c["symbol"] == "MID1.US"][0]
    assert "evidence rule PASS (risk 35.0, analyst upside +40%)" in mid["labels"]
    high = [c for c in calm["pipeline"] if c["symbol"] == "HIGH1.US"][0]
    assert high["waiting"] == "evidence rule not met"
    assert "evidence rule FAIL (risk 45.0, analyst upside +40%; needs risk under 40)" in high["labels"]
    assert names(decide(K(state=rule(RISING)))) == ["LOW1.US", "MID1.US"]           # a rising shock too
    for r in (FALLING, WEAK):
        assert names(decide(K(state=rule(r)))) == ["LOW1.US"], r["label"]           # 30 otherwise
    obs = decide(K(state=rule(CALM, "observe")))
    assert names(obs) == ["LOW1.US"]                                                # observe never changes a pick
    mid = [c for c in obs["pipeline"] if c["symbol"] == "MID1.US"][0]
    assert "[observe] state rule: at risk limit 40 the evidence rule would read PASS" in mid["labels"]
    low = obs["picks"][0]
    assert not any("would read" in x for x in low["labels"])                        # nothing would change for it


# ----------------------------------------------------------------------------- S5
def test_s5_the_deep_fall_guard():
    deep = rule(DEEP)
    assert deep["hold"] and deep["words"] == ("US market is 21% under its high and not rising: no new US buy until "
                                              "it turns up (deep-fall guard, 20%)")
    p = decide(K(state=deep))
    assert p["picks"] == [] and all(c["waiting"] == deep["words"] for c in p["pipeline"])
    turned = rule(DEEP_RISING)
    assert not turned["hold"] and turned["size_mult"] == 1.0                        # rising: the guard steps back
    assert names(decide(K(state=turned))) == ["LOW1.US", "MID1.US", "HIGH1.US"]
    obs = decide(K(state=rule(DEEP, "observe")))
    assert names(obs) == ["LOW1.US", "MID1.US", "HIGH1.US"]
    assert all("[observe] state rule: " + deep["words"] in c["labels"] for c in obs["picks"])
    assert not rule(reg("drawdown", -1.0, -1.0, -19.9))["hold"]                     # 19.9 % is not 20 %


# ----------------------------------------------------------------------------- S6
def test_s6_one_read_for_both_rules_and_the_run_log_says_the_state(monkeypatch, capsys):
    calls = []

    def reader(now):
        calls.append(now)
        return FALLING

    monkeypatch.setattr(dp, "_read_regime", reader)
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    monkeypatch.setenv("TFB_PLAN_REGIME", "enforce")
    monkeypatch.setenv("TFB_PLAN_REGIME_BLOCK", "weak")
    assert dp.main([], book=book(), now=NOW) == 0
    out = capsys.readouterr().out
    assert len(calls) == 1                                                          # one read, two rules
    assert out.count("US market state: shock, not rising (DRAWDOWN as of 2026-12-04)") == 1
    assert "50% of the size, 1 new name(s) a cut, risk limit 30 - enforce" in out
    # the state rule alone still reads the market once
    calls.clear()
    monkeypatch.setenv("TFB_PLAN_REGIME", "off")
    assert dp.main([], book=book(), now=NOW) == 0 and len(calls) == 1
    assert "US market state: shock, not rising" in capsys.readouterr().out
    # both off: no read at all, and no line
    calls.clear()
    monkeypatch.setenv("TFB_PLAN_STATE", "off")
    assert dp.main([], book=book(), now=NOW) == 0 and calls == []
    assert "US market state" not in capsys.readouterr().out
    # a state that cannot be read does not stop the plan
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    assert dp.main([], book=book(), now=NOW, regime={"ok": False, "why": "URLError"}) == 0
    assert "market state not read (URLError): the state rule is not applied - enforce" in capsys.readouterr().out


# ----------------------------------------------------------------------------- S7
def test_s7_market_regime_states():
    flat = [100.0] * 60
    m = mr.metrics(flat + [110.0], 15.0)
    assert m["vs10"] == pytest.approx((110.0 / ((100.0 * 9 + 110.0) / 10.0) - 1.0) * 100.0)
    assert mr.metrics([100.0] * 9, None)["vs10"] is None                            # under ten closes: not known
    assert mr.state_of("calm", {"r5": 1.0, "vs10": 1.0, "dd": -1.0}) == {"state": "calm", "rising": True, "deep": False}
    assert mr.state_of("weak", {"r5": -1.0, "vs10": 1.0, "dd": -5.0}) == {"state": "weak", "rising": False,
                                                                          "deep": False}
    for label in ("stress", "drawdown", "crash_day"):
        assert mr.state_of(label, {"r5": 1.0, "vs10": None, "dd": -20.0}) == {"state": "shock", "rising": False,
                                                                              "deep": True}
    assert not mr.state_of("drawdown", {"r5": None, "vs10": None, "dd": None})["deep"]
    assert mr.state_of("drawdown", {"dd": -16.0}, deep_pct=15)["deep"]
    # states_by_day: one row per session with 50 sessions before it; the VIX is that session's own
    days = [dt.date(2026, 1, 1) + dt.timedelta(days=i) for i in range(70)]
    closes = [100.0] * 60 + [99.0, 98.0, 97.0, 96.0, 95.0, 96.0, 97.0, 98.0, 99.0, 100.5]
    spy = [(d, c, c, c, c, 1.0) for d, c in zip(days, closes)]
    vix = [(d, 30.0, 30.0, 30.0, 30.0, 1.0) for d in days[60:65]]
    by = mr.states_by_day(spy, vix)
    assert sorted(by) == days[50:] and by[days[50]] == {"state": "calm", "rising": False, "deep": False,
                                                        "label": "calm"}
    assert by[days[64]]["state"] == "shock" and not by[days[64]]["rising"]          # -5 % in five sessions, VIX 30
    assert by[days[69]] == {"state": "calm", "rising": True, "deep": False, "label": "calm"}
    assert mr.states_by_day(spy[:50], vix) == {}


def test_s7_read_carries_the_state_and_read_states_reads_once(monkeypatch):
    from scripts import exit_plan as ep  # noqa: PLC0415
    days = ep.sessions_to(dt.date(2026, 10, 19), 260)                    # market_regime 1.1.3: read() needs every one of the 250 sessions that a state reads
    closes = [100.0 + 0.1 * i for i in range(260)]
    bars = {"SPY": [(d, c, c, c, c, 1.0) for d, c in zip(days, closes)],
            "%5EVIX": [(d, 15.0, 15.0, 15.0, 15.0, 1.0) for d in days]}
    seen = []

    def fake(ysym, opener, now_ts, timeout=20.0, **kw):
        seen.append(ysym)
        return list(bars.get(ysym, []))

    monkeypatch.setattr(mr, "_bars", fake)
    now = dt.datetime(2026, 10, 20, 12, 0, tzinfo=mr.UTC)
    r = mr.read(now)
    assert r["ok"] and (r["label"], r["state"], r["rising"], r["deep"]) == ("calm", "calm", True, False)
    seen.clear()
    s = mr.read_states(now)
    assert s["ok"] and s["last"] == days[-1] and sorted(s["by_day"]) == days[50:] and seen == ["SPY", "%5EVIX"]
    assert s["by_day"][days[-1]] == {"state": "calm", "rising": True, "deep": False, "label": "calm"}
    bars["SPY"] = bars["SPY"][:30]
    assert mr.read_states(now) == {"ok": False, "why": "S&P 500 fund history not read (30 sessions)"}


# ----------------------------------------------------------------------------- S9 (Codex P2 on #1199)
QUAL_SA = [qrow(1, "SA1.SR", "Materials", 30, ""), qrow(2, "SA2.SR", "Financials", 30, ""),
           qrow(3, "SA3.SR", "Energy", 30, "")]
SRC_SA = [SRC_EV[0], ["SA1.SR", "", "SAR", "Materials", "100", "", "20", "130"],
          ["SA2.SR", "", "SAR", "Financials", "50", "", "20", "65"],
          ["SA3.SR", "", "SAR", "Energy", "25", "", "20", "33"]]
QUAL_MIX = [qrow(1, "LOW1.US", "Technology", 30, ""), qrow(2, "SA1.SR", "Materials", 30, ""),
            qrow(3, "MID1.US", "Energy", 30, ""), qrow(4, "SA2.SR", "Financials", 30, "")]
SRC_MIX = [SRC_EV[0], SRC3[1], SRC3[2], SRC_SA[1], SRC_SA[2]]


def test_s9_the_cut_acts_only_on_the_names_in_the_state_rules_currencies():
    def run(qual, src, k):
        return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([src]), {}, lots(), 33125.0, 4, k)

    def sized(p):
        return [(c["symbol"], c["qty"]) for c in p["picks"]]

    # a plan of Tadawul names only: the US market's state sizes none of them and leaves none out
    base = run(QUAL_SA, SRC_SA, K())
    assert [s for s, _ in sized(base)] == ["SA1.SR", "SA2.SR", "SA3.SR"]
    cut = run(QUAL_SA, SRC_SA, K(state=rule(FALLING)))
    assert sized(cut) == sized(base) and cut["per_pick"] == base["per_pick"] and not cut["pipeline"]
    assert not any("state rule" in x for c in cut["picks"] for x in c["labels"])
    # a mixed plan: one US name, at half its cap; the Tadawul names keep their count and their equal share
    cap = run(QUAL_MIX, SRC_MIX, K(picks=1))["per_pick"]                 # one pick: the size cap binds
    mix = run(QUAL_MIX, SRC_MIX, K(picks=4, state=rule(FALLING)))
    assert [s for s, _ in sized(mix)] == ["LOW1.US", "SA1.SR", "SA2.SR"]
    share = mix["per_pick"]
    assert share == pytest.approx(mix["deployable"] / 3) and cap / 2 < share < cap
    got = dict(sized(mix))
    assert got["LOW1.US"] == int((cap / 2) // (50 * dp.FX_TO_SAR["USD"])) == 29        # not the equal share's 42
    assert got["SA1.SR"] == int(share // 100) == 80 and got["SA2.SR"] == int(share // 50) == 161
    assert [(c["symbol"], c["waiting"]) for c in mix["pipeline"]] == [("MID1.US", "next in line (rank 3)")]
    # the same plan without the cut buys all four; a calm market changes nothing
    four = run(QUAL_MIX, SRC_MIX, K(picks=4))
    assert len(four["picks"]) == 4 and sized(run(QUAL_MIX, SRC_MIX, K(picks=4, state=rule(CALM)))) == sized(four)
    # keep-size with a cut name: a kept US pick takes its own (cut) cap's shares, a kept Tadawul pick keeps its size
    ks = dp.keep_size_plan([{"symbol": "LOW1.US", "ccy": "USD"}, {"symbol": "SA1.SR", "ccy": "SAR"}],
                           {"LOW1.US": 50.0, "SA1.SR": 100.0}, {"LOW1.US": 59, "SA1.SR": 80}, 24000.0, cap, 1000.0,
                           {"LOW1.US": cap / 2, "SA1.SR": cap})
    assert ks["applies"] and ks["qty"] == {"LOW1.US": 29, "SA1.SR": 80}
    same = dp.keep_size_plan([{"symbol": "LOW1.US", "ccy": "USD"}], {"LOW1.US": 50.0}, {"LOW1.US": 59}, 24000.0, cap,
                             1000.0)
    assert same["qty"] == {"LOW1.US": 59}                                # no caps: the plan's cap, as 1.16.0


def test_s9_read_states_refuses_a_stale_history(monkeypatch):
    from scripts import exit_plan as ep  # noqa: PLC0415
    days = ep.sessions_to(dt.date(2026, 10, 19), 260)                    # market_regime 1.1.3: the whole window, as read() asks for it
    bars = {"SPY": [(d, 100.0, 100.0, 100.0, 100.0, 1.0) for d in days],
            "%5EVIX": [(d, 15.0, 15.0, 15.0, 15.0, 1.0) for d in days]}
    monkeypatch.setattr(mr, "_bars", lambda ysym, opener, now_ts, timeout=20.0, **kw: list(bars.get(ysym, [])))
    last = days[-1]                                                      # 19 Oct 2026

    def at(n):
        return dt.datetime.combine(last + dt.timedelta(days=n), dt.time(12, 0), tzinfo=mr.UTC)

    assert mr.read_states(at(5))["ok"]                                   # five days: a long weekend still reads
    # 1.1.3: the state of the cut is the newest session's or none - Tuesday's cut reads Monday, Wednesday's no longer does
    assert mr.read(at(1))["ok"] and mr.read(at(2)) == {"ok": False, "why": "the S&P 500 fund has no close for the session of 2026-10-20; the last one read is 2026-10-19"}
    stale = {"ok": False, "why": "the last S&P 500 fund session read is 2026-10-19"}
    assert mr.read_states(at(6)) == stale and mr.read(at(6)) == stale    # the reader of the exits refuses as read() does
    assert mr.read_states(at(30), max_age_days=40)["ok"]


# ----------------------------------------------------------------------------- S8
def test_s8_knobs_workflow_and_pins(monkeypatch):
    k = dp.knobs()
    assert (k["state_mode"], k["state_half_pct"], k["state_shock_picks"], k["state_deep_pct"],
            k["ev_risk_max_calm"]) == ("off", 50, 1, 20, 40)
    for word, want in (("enforce", "enforce"), (" Observe ", "observe"), ("on", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_STATE", word)
        assert dp.state_mode() == want, word
    monkeypatch.setenv("TFB_PLAN_STATE_HALF_PCT", "25")
    monkeypatch.setenv("TFB_PLAN_STATE_SHOCK_PICKS", "2")
    monkeypatch.setenv("TFB_PLAN_STATE_DEEP_PCT", "15")
    monkeypatch.setenv("TFB_PLAN_EV_RISK_MAX_CALM", "45")
    k = dp.knobs()
    assert (k["state_half_pct"], k["state_shock_picks"], k["state_deep_pct"], k["ev_risk_max_calm"]) == (25, 2, 15, 45)
    wf = yaml.safe_load(open(ROOT / ".github" / "workflows" / "daily_plan.yml", encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_STATE"] == "${{ vars.TFB_PLAN_STATE || 'enforce' }}"
    assert env["TFB_PLAN_STATE_HALF_PCT"] == "${{ vars.TFB_PLAN_STATE_HALF_PCT || '50' }}"
    assert env["TFB_PLAN_STATE_SHOCK_PICKS"] == "${{ vars.TFB_PLAN_STATE_SHOCK_PICKS || '1' }}"
    assert env["TFB_PLAN_STATE_DEEP_PCT"] == "${{ vars.TFB_PLAN_STATE_DEEP_PCT || '20' }}"
    assert env["TFB_PLAN_EV_RISK_MAX_CALM"] == "${{ vars.TFB_PLAN_EV_RISK_MAX_CALM || '40' }}"
    # the rules that were waiting are on; the owner's standing no stays in observe
    assert env["TFB_PLAN_EVIDENCE"] == "${{ vars.TFB_PLAN_EVIDENCE || 'on' }}"
    assert env["TFB_PLAN_RANKER"] == "${{ vars.TFB_PLAN_RANKER || 'upside' }}"
    assert env["TFB_PLAN_KEEP_SIZE"] == "${{ vars.TFB_PLAN_KEEP_SIZE || 'on' }}"
    assert env["TFB_PLAN_CONFIRM"].startswith("${{ vars.TFB_PLAN_CONFIRM || 'observe' }}")
    assert env["TFB_PLAN_LOSS_LIMIT"].startswith("${{ vars.TFB_PLAN_LOSS_LIMIT || 'observe' }}")
    assert dp.__version__ in ("1.27.0", "1.28.0", "1.29.0", "1.30.0", "1.31.0", "1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and mr.__version__ in ("1.1.1", "1.1.2", "1.1.3")   # 1.28.0 [STOP-MATCH]
    src = open(ROOT / "scripts" / "daily_plan.py", encoding="utf-8").read()
    assert "1.27.0 (2026-12-06): THE BUY RULE AND THE RISK LIMIT FOLLOW THE MARKET'S STATE" in src
    pins = open(ROOT / "scripts" / "verify_deployment.py", encoding="utf-8").read()
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in pins and '("market_regime", "%s", "market regime")' % mr.__version__ in pins
    assert "tests/test_daily_plan_v1270_state.py" in open(ROOT / ".github" / "workflows" / "ci.yml",
                                                          encoding="utf-8").read()
