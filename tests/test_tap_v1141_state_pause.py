"""today_action_plan 1.14.1 [STATE-PAUSE]: the at-the-stop step says what exit_plan 1.12.0's state rule does.

Owner, Sun 6 Dec 2026 19:10 Riyadh, health check after the state rules went live: the invented holding below closed
under its first stop on a day the US market was in a shock and still falling; the Exit Plan read HOLD under its state
rule, while this page still said "its next run asks for the sale".
"""
from __future__ import annotations

from scripts import today_action_plan as tap
from tests.test_today_action_plan import ROOT, _env  # noqa: F401  (_env: the autouse fixture that clears TFB_TAP_*)

PAUSE = ("last close 83.46 is at or below the first stop 83.88 on a day the US market is in a shock and still falling: "
         "the state rule does not sell it while the close stays above 77.69 (15% under the entry); the stop of record "
         "is unchanged, and a stop order working at the broker still fills; broker stop 82.00 is under the plan's 83.88")
KD = {"symbol": "KD1.US", "qty": 10.0, "stop": 83.88, "last": 83.46, "action": "HOLD", "why": PAUSE,
      "broker_stop": 82.00, "broker_cover": 10.0}
HEAD = ("KD1.US is at 83.46, at or under the plan's stop 83.88: a sell stop at 83.88 now would fill at once - placing it "
        "is a sale at market today, not a protective stop. ")
HELD = ("The Exit Plan holds it under the state rule: the US market is in a shock and still falling, so the plan does "
        "not sell while KD1.US closes above 77.69; a close at or under 77.69, or any other market state, returns the "
        "sale. A stop working at IBKR still fills.")
OLD = "The Exit Plan's rule acts on the close: if KD1.US closes at or under 83.88, its next run asks for the sale."


def test_p1_the_floor_is_read_from_the_exit_plans_why():
    assert tap.state_pause_floor(KD) == "77.69"
    assert tap.state_pause_floor(dict(KD, why="x; the state rule does not sell it while the close stays above 1,234.50 (15%")) == "1,234.50"
    assert tap.state_pause_floor(dict(KD, why="+0.0R at the high")) is None
    assert tap.state_pause_floor(dict(KD, why=None)) is None and tap.state_pause_floor({"symbol": "KD1.US"}) is None
    obs = ("[observe] state rule: the US market is in a shock and still falling - a first stop would not be sold while "
           "the close stays above 77.69")
    assert tap.state_pause_floor(dict(KD, why=obs)) is None                     # a note changes nothing


def test_p2_the_sentence():
    tail = "The broker stop at 82.00 stays working on 10 shares until then."
    assert tap.under_text(KD, tail) == HEAD + HELD + " " + tail
    assert tap.under_text(dict(KD, why="+0.0R at the high"), tail) == HEAD + OLD + " " + tail   # = 1.14.0
    assert OLD not in tap.under_text(KD, "")


def test_p3_the_step_keeps_its_kind_urgency_and_levels(monkeypatch):
    st = tap.holding_steps(KD, 1.0)
    assert len(st) == 1 and st[0]["kind"] == "atstop" and st[0]["urgency"] == 2.0
    assert st[0]["do"] == HEAD + HELD + " The broker stop at 82.00 stays working on 10 shares until then."
    assert st[0]["levels"] == "last 83.46 · plan stop 83.88 · broker stop 82.00" and st[0]["why"] == PAUSE
    monkeypatch.setenv("TFB_TAP_STOP_UNDER", "off")                              # = 1.11.0
    assert "state rule" not in tap.holding_steps(KD, 1.0)[0]["do"]


def test_p4_version_and_pins():
    assert tap.__version__ in ("1.14.1", "1.15.0", "1.16.0", "1.16.1", "1.17.0", "1.17.1", "1.17.2", "1.18.0", "1.18.1", "1.19.0", "1.19.1", "1.19.2", "1.19.3", "1.20.0", "1.20.1", "1.20.2", "1.20.3") and "1.14.1: [STATE-PAUSE]" in (tap.__doc__ or "")
    assert '("today_action_plan", "%s", "today action plan")' % tap.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(
        encoding="utf-8")
    assert "tests/test_tap_v1141_state_pause.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
