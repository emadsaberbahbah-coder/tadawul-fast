"""daily_plan 1.28.0 [STOP-MATCH]: a pick is sized and ticketed on the stop the Exit Plan will set for it.

Owner, Mon 7 Dec 2026 09:24 Riyadh, after an outside review: the plan sized every pick for a stop 8 % under the entry
and printed that stop on the ticket, while the Exit Plan sets the lot's first stop from its own ATR (8-12 %, and 10-15 %
for a lot bought in a calm or rising US market). A 15 % stop on a lot sized for 8 % loses 1.9 % of the account.

M1  the switch and the wide test
M2  pick_stops: the Exit Plan's distance per candidate; the top of the band when the bars are not read
M3  decide: the size cap, the ticket's stop, Risk SAR and the label follow the pick's stop; off = 1.27.0
M4  the state cut and keep-size still apply on top of the pick's own cap
M5  the workflow passes the Exit Plan's knobs with the Exit Plan's defaults; pins
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from scripts import exit_plan as ep
from tests.test_daily_plan import ROOT, K, board, lots
from tests.test_daily_plan_v1270_state import CALM, FALLING, QUAL_MIX, SRC_MIX, rule
from tests.test_exit_plan import mk

D7 = dt.date(2026, 12, 7)


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in list(__import__("os").environ):
        if name.startswith("TFB_PLAN_") or name.startswith("TFB_EXIT_"):
            monkeypatch.delenv(name, raising=False)


def _run(k):
    return dp.decide(dp.read_qualified(board(qual=QUAL_MIX)), dp.read_sources([SRC_MIX]), {}, lots(), 33125.0, 4, k)


def _pick(plan, sym):
    return next(p for p in plan["picks"] if p["symbol"] == sym)


# ----------------------------------------------------------------------------- M1
def test_m1_the_switch_and_the_wide_test(monkeypatch):
    assert dp.stop_match_mode() == "off" and dp.knobs()["stop_match"] == "off"
    for word, want in (("on", "on"), (" ON ", "on"), ("1", "on"), ("off", "off"), ("observe", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_STOP_MATCH", word)
        assert dp.stop_match_mode() == want, word
    rising = dict(rule(FALLING), state="shock", rising=True)
    assert dp.stop_wide(rule(CALM), D7, D7) and dp.stop_wide(rising, D7, D7)
    assert not dp.stop_wide(rule(FALLING), D7, D7)                                 # a falling shock: the usual band
    assert not dp.stop_wide(rule(CALM), D7, D7 + dt.timedelta(days=1))              # before the Exit Plan's start date
    assert not dp.stop_wide(dict(rule(CALM), mode="observe"), D7, D7)
    assert not dp.stop_wide(dict(rule(CALM), applies=False), D7, D7)
    assert not dp.stop_wide(None, D7, D7) and not dp.stop_wide({}, D7, D7)


# ----------------------------------------------------------------------------- M2
def test_m2_pick_stops_reads_the_exit_plans_distance():
    calm_bars, hot_bars = mk([100.0] * 40), mk([100.0] * 40, spread=0.025)       # ATR 2 % and 5 % of the price
    bars = {"LOW1.US": calm_bars, "MID1.US": hot_bars}
    rows = [{"symbol": s} for s in ("LOW1.US", "MID1.US", "SA1.SR", "GONE.US", "EUR1.PA", "LOW1.US")]
    ccy = {"LOW1.US": "USD", "MID1.US": "USD", "SA1.SR": "SAR", "GONE.US": "USD", "EUR1.PA": "EUR"}.get

    def bars_of(sym):
        if sym == "GONE.US":
            raise OSError("no answer")
        return bars.get(sym, [])

    usual = dp.pick_stops(rows, ccy, ["USD", "SAR"], False, bars_of)
    assert usual == {"LOW1.US": {"pct": 8.0, "read": True, "wide": False},       # 3 x 2 % = 6, under the floor 8
                     "MID1.US": {"pct": 12.0, "read": True, "wide": False},      # 3 x 5 % = 15, over the top 12
                     "GONE.US": {"pct": 12.0, "read": False, "wide": False}}     # not read: the top of the band
    wide = dp.pick_stops(rows, ccy, ["USD", "SAR"], True, bars_of)
    assert {s: v["pct"] for s, v in wide.items()} == {"LOW1.US": 10.0, "MID1.US": 15.0, "GONE.US": 15.0}
    assert all(v["wide"] for v in wide.values())
    # the distance is the Exit Plan's own for the same bars and knobs
    for sym, w in (("LOW1.US", False), ("MID1.US", True)):
        b = bars[sym]
        assert ep.pick_levels(sym, b[-1][4], b, ep.knobs(), w)["dist_pct"] == (usual if not w else wide)[sym]["pct"]
    assert dp.pick_stops(rows, ccy, ["USD"], False, lambda s: []) == {
        "LOW1.US": {"pct": 12.0, "read": False, "wide": False}, "MID1.US": {"pct": 12.0, "read": False, "wide": False},
        "GONE.US": {"pct": 12.0, "read": False, "wide": False}}


# ----------------------------------------------------------------------------- M3
def test_m3_the_size_and_the_ticket_follow_the_picks_stop():
    base = _run(K(picks=1))
    p0 = _pick(base, "LOW1.US")
    assert (p0["qty"], p0["stop"]) == (59, 46.0)                                 # sized for 8 %: 46 = 50 x 0.92
    by = {"LOW1.US": {"pct": 12.0, "read": True, "wide": False}}
    assert _run(K(picks=1, stop_match="off", stop_by=by)) == base                # off: 1.27.0, value for value
    on = _run(K(picks=1, stop_match="on", stop_by=by))
    p1 = _pick(on, "LOW1.US")
    nav = on["nav"]
    assert p1["stop"] == 44.0 and p1["qty"] == int((0.01 * nav / 0.12) // (50 * dp.FX_TO_SAR["USD"])) == 39
    assert p1["risk_sar"] <= 0.01 * nav and p0["risk_sar"] <= 0.01 * nav       # the same share of the account at risk
    assert "stop 12.0% under the entry: the Exit Plan's first stop from its ATR" in p1["labels"]
    wide = _run(K(picks=1, stop_match="on", stop_by={"LOW1.US": {"pct": 15.0, "read": False, "wide": True}}))
    p2 = _pick(wide, "LOW1.US")
    assert p2["stop"] == 42.5 and p2["risk_sar"] <= 0.01 * nav and p2["qty"] < p1["qty"]
    assert "stop 15.0% under the entry: the top of the Exit Plan's band (its daily bars were not read)" in p2["labels"]
    # a name without an entry in stop_by keeps TFB_PLAN_STOP_PCT
    four = _run(K(picks=4, stop_match="on", stop_by={"LOW1.US": {"pct": 15.0, "read": True, "wide": True}}))
    assert _pick(four, "SA1.SR")["stop"] == 92.0 and _pick(four, "MID1.US")["stop"] == round(20.0 * 0.92, 4)
    assert not any("under the entry:" in x for x in _pick(four, "SA1.SR")["labels"])
    low = _pick(four, "LOW1.US")
    assert low["alloc_sar"] <= 0.01 * nav / 0.15 + 1e-6 < four["per_pick"]      # its own cap binds, the others share


# ----------------------------------------------------------------------------- M4
def test_m4_the_state_cut_and_keep_size_stay_on_top():
    by = {"LOW1.US": {"pct": 12.0, "read": True, "wide": False}}
    cut = _run(K(picks=4, stop_match="on", stop_by=by, state=rule(FALLING)))
    nav = cut["nav"]
    low = _pick(cut, "LOW1.US")
    assert low["qty"] == int((0.01 * nav / 0.12 * 0.5) // (50 * dp.FX_TO_SAR["USD"]))   # half of its own cap
    assert [p["symbol"] for p in cut["picks"]] == ["LOW1.US", "SA1.SR", "SA2.SR"]  # one US name in a falling shock
    ks = dp.keep_size_plan([{"symbol": "LOW1.US", "ccy": "USD"}], {"LOW1.US": 50.0}, {"LOW1.US": 59}, 24000.0,
                           0.01 * nav / 0.08, 1000.0, {"LOW1.US": 0.01 * nav / 0.12})
    assert ks["qty"] == {"LOW1.US": int((0.01 * nav / 0.12) // (50.0 * dp.FX_TO_SAR["USD"]))}   # never over its cap


# ----------------------------------------------------------------------------- M5
def test_m5_workflow_and_pins():
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    xf = yaml.safe_load((ROOT / ".github/workflows/exit_plan.yml").read_text(encoding="utf-8"))

    def env_of(w):
        out = {}
        for job in w["jobs"].values():
            for st in job.get("steps", []):
                out.update(st.get("env") or {})
        return out

    pe, xe = env_of(wf), env_of(xf)
    assert pe["TFB_PLAN_STOP_MATCH"] == "${{ vars.TFB_PLAN_STOP_MATCH || 'on' }}"
    for name in ("TFB_EXIT_ATR_INIT", "TFB_EXIT_MIN_PCT", "TFB_EXIT_MAX_PCT", "TFB_EXIT_SR_MAX_PCT", "TFB_EXIT_STATE",
                 "TFB_EXIT_STATE_FROM", "TFB_EXIT_WIDE_ATR_INIT", "TFB_EXIT_WIDE_MIN_PCT", "TFB_EXIT_WIDE_MAX_PCT"):
        assert pe[name] == xe[name], name                                         # one set of numbers for both plans
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.25.0 (2026-12-07)" in raw
    assert dp.__version__ == "1.28.0" and "1.28.0 (2026-12-07): A PICK IS SIZED AND TICKETED" in (dp.__doc__ or "")
    assert '("daily_plan", "1.28.0", "daily plan")' in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1280_stop_match.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
