"""daily_plan 1.29.0 [DEEP-RISE][STATE-UNREAD]: a first rise from a deep fall, and a market that was not read, buy
half the size.

Owner, Mon 7 Dec 2026 10:54 Riyadh: "let's move to the next update requirements" - two of the defects found in the
review of that morning. In 1.27.0 / 1.28.0 a market 20 % or more under its high went from "no new buy" straight back
to the usual size on its first rising session, and a market state that was not read left the cut with no state rule.

G1  state_rule: deep and rising at TFB_PLAN_STATE_DEEP_RISE_PCT; 100 (the code's default) = 1.28.0; a deep fall still holds
G2  state_rule: a state not read takes the falling-shock rule with "cautious"; "ignore" (the code's default) = 1.28.0
G3  decide: enforce cuts to one US name at half the size; observe labels and changes nothing
G4  a whole run: the run log says the cautious rule applies; the knobs and the workflow
G5  pins
"""
from __future__ import annotations

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import K, NOW, ROOT, _env, book  # noqa: F401  (_env: the autouse env fixture)
from tests.test_daily_plan_v1270_state import CALM, DEEP, DEEP_RISING, FALLING, RISING, decide, names, reg

UNREAD = {"ok": False, "why": "URLError"}


def rule(r, mode="enforce", deep_rise=50.0, unread="cautious"):
    return dp.state_rule(r, mode, ["USD"], deep_rise_pct=deep_rise, unread=unread)


# ----------------------------------------------------------------------------- G1
def test_g1_a_first_rise_from_a_deep_fall_buys_half():
    old = dp.state_rule(DEEP_RISING, "enforce", ["USD"])                           # the code's default: 1.28.0
    assert (old["size_mult"], old["picks"], old["risk_max"], old["hold"]) == (1.0, None, 40.0, False)
    turned = rule(DEEP_RISING)
    assert (turned["state"], turned["rising"], turned["deep"]) == ("shock", True, True)
    assert (turned["size_mult"], turned["picks"], turned["risk_max"], turned["hold"]) == (0.5, 1, 30.0, False)
    assert turned["words"] == ("US market is 21% under its high and rising: 50% of the size, 1 new name(s) a cut, "
                               "risk limit 30 (a first rise from a deep fall)")
    assert rule(DEEP)["hold"] and rule(DEEP)["words"].endswith("(deep-fall guard, 20%)")   # falling: still no buy
    calm_deep = rule(reg("calm", 1.0, 0.5, -22.0))                                # calm but still deep: the same
    assert (calm_deep["size_mult"], calm_deep["picks"], calm_deep["risk_max"]) == (0.5, 1, 30.0)
    assert rule(DEEP_RISING, deep_rise=100.0) == old
    assert rule(DEEP_RISING, deep_rise=25.0)["size_mult"] == 0.25
    for r in (CALM, RISING, FALLING):                                               # not deep: unchanged
        assert rule(r) == dp.state_rule(r, "enforce", ["USD"]), r["label"]
    assert rule(reg("stress", 2.0, 1.0, -19.9))["size_mult"] == 1.0                 # 19.9 % is not deep


# ----------------------------------------------------------------------------- G2
def test_g2_a_state_not_read_takes_the_cautious_rule():
    old = dp.state_rule(UNREAD, "enforce", ["USD"])                                # the code's default: 1.28.0
    assert not old["applies"] and old["note"] == "market state not read (URLError): the state rule is not applied"
    assert rule(UNREAD, unread="ignore") == old
    c = rule(UNREAD)
    assert (c["applies"], c["state"], c["size_mult"], c["picks"], c["risk_max"], c["hold"]) == (
        True, "unread", 0.5, 1, 30.0, False)
    assert c["words"] == "US market state not read: 50% of the size, 1 new name(s) a cut, risk limit 30 until it is read"
    assert c["note"] == "market state not read (URLError): the cautious rule applies"
    assert rule(None)["state"] == "unread" and rule(None)["note"] == ("market state not read (no read): the cautious "
                                                                      "rule applies")
    assert not rule(UNREAD, "off")["applies"]                                       # off is off
    own = dp.state_rule(UNREAD, "enforce", ["USD"], 25, 2, unread="cautious")
    assert (own["size_mult"], own["picks"]) == (0.25, 2)


# ----------------------------------------------------------------------------- G3
def test_g3_enforce_cuts_and_observe_labels():
    base = decide(K())
    one = decide(K(picks=1))
    for r in (UNREAD, DEEP_RISING):
        st = rule(r)
        half = decide(K(state=st))
        assert names(half) == ["LOW1.US"], r
        assert half["per_pick"] == pytest.approx(one["per_pick"] * 0.5)
        assert half["picks"][0]["qty"] < one["picks"][0]["qty"]
        assert "state rule: " + st["words"] in half["picks"][0]["labels"]
        obs = decide(K(state=rule(r, "observe")))
        assert [(c["symbol"], c["qty"]) for c in obs["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]
        assert all("[observe] state rule: " + st["words"] in c["labels"] for c in obs["picks"])
    for r in (UNREAD, DEEP_RISING):                                                 # the code's defaults: 1.28.0
        old = decide(K(state=dp.state_rule(r, "enforce", ["USD"])))
        assert [(c["symbol"], c["qty"]) for c in old["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]


def test_g3_the_evidence_rule_reads_30_on_a_deep_rise(monkeypatch):
    monkeypatch.setenv("TFB_PLAN_EVIDENCE", "on")
    assert names(decide(K(state=dp.state_rule(DEEP_RISING, "enforce", ["USD"])))) == ["LOW1.US", "MID1.US"]   # 40
    assert names(decide(K(state=rule(DEEP_RISING)))) == ["LOW1.US"]                 # 30 (and one name)
    assert names(decide(K(state=rule(UNREAD)))) == ["LOW1.US"]


# ----------------------------------------------------------------------------- G4
def test_g4_a_whole_run_and_the_knobs(monkeypatch, capsys):
    k = dp.knobs()
    assert (k["state_deep_rise_pct"], k["state_unread"]) == (100, "ignore")
    assert dp.state_unread_mode() == "ignore"
    for word, want in (("cautious", "cautious"), (" CAUTIOUS ", "cautious"), ("ignore", "ignore"), ("on", "ignore"),
                       ("", "ignore")):
        monkeypatch.setenv("TFB_PLAN_STATE_UNREAD", word)
        assert dp.state_unread_mode() == want, word
    monkeypatch.setenv("TFB_PLAN_STATE_DEEP_RISE_PCT", "50")
    assert dp.knobs()["state_deep_rise_pct"] == 50
    monkeypatch.setenv("TFB_PLAN_STATE_UNREAD", "cautious")
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    assert dp.main([], book=book(), now=NOW, regime=UNREAD) == 0
    out = capsys.readouterr().out
    assert ("market state not read (URLError): the cautious rule applies: US market state not read: 50% of the size, "
            "1 new name(s) a cut, risk limit 30 until it is read - enforce") in out
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_STATE_DEEP_RISE_PCT"] == "${{ vars.TFB_PLAN_STATE_DEEP_RISE_PCT || '50' }}"
    assert env["TFB_PLAN_STATE_UNREAD"] == "${{ vars.TFB_PLAN_STATE_UNREAD || 'cautious' }}"


# ----------------------------------------------------------------------------- G5
def test_g5_pins():
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert any("# VERSION 1.%d.0 (2026-12-07)" % v in raw for v in (26, 27, 28))             # 1.28.0: daily_plan 1.31.0
    assert dp.__version__ in ("1.29.0", "1.30.0", "1.31.0", "1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.29.0 (2026-12-07): A FIRST RISE FROM A DEEP FALL" in (dp.__doc__ or "")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1290_state_gaps.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
