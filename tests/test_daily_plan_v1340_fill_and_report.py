"""daily_plan 1.34.0 [FILL-WINS] [REVOKE-REPORT] [MONEY-LINE] [EXEMPT]: a fill is a fact; a rebound pick is withdrawn on
a fresh report drop; a withdrawn pick leaves the money line; the second source says which rules it runs without.

The outside review's second round of 8 Dec 2026 (CG-22, CG-23, CG-24 / CG-48 and its note on the page's third line).
Invented names only.

F1  the knobs: the code's defaults are 1.33.0's
F2  FILL-WINS: a withdrawn pick the cost basis shows bought reads EXECUTED, its reason kept; off is 1.33.0
F3  FILL-WINS never reopens a withdrawn pick that is not bought, and never touches a pick bought before the plan
F4  report_drop: the list's fresh-report rule on one name - positive evidence only
F5  revocations: a rebound pick with a fresh report drop is withdrawn; only on a current price; only a rebound pick
F6  MONEY-LINE: what was planned at the cut and what still stands; no withdrawn pick reads as 1.33.0
F7  EXEMPT: the second label of a rebound pick names the rules not applied to it
F8  the workflow, the version, the pin and the CI lane
"""
from __future__ import annotations

import datetime as dt

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import K, ROOT, _env  # noqa: F401  (_env: autouse)
from tests.test_daily_plan_v1270_state import FALLING, QUAL3
from tests.test_daily_plan_v1310_rebound import TODAY, add, on, setup, syms
from tests.test_daily_plan_v1320_safety import NOWQ, SS, day, src

STAMP = "2026-11-10 17:00"
WHY = "withdrawn after the cut: the engine's call is now STRONG_SELL"


# ----------------------------------------------------------------------------- F1
def test_f1_knobs(monkeypatch):
    k = dp.knobs()
    assert (k["fill_wins"], k["revoke_report"], k["report_drop_d"], k["report_drop_pct"]) == (False, False, 20, 10)
    monkeypatch.setenv("TFB_PLAN_FILL_WINS", " ON ")
    monkeypatch.setenv("TFB_PLAN_REVOKE_REPORT", "on")
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_D", "15")
    monkeypatch.setenv("TFB_REBOUND_EARN_DROP_PCT", "12")
    k = dp.knobs()
    assert (k["fill_wins"], k["revoke_report"], k["report_drop_d"], k["report_drop_pct"]) == (True, True, 15, 12)
    monkeypatch.setenv("TFB_PLAN_FILL_WINS", "observe")                        # anything but on is off
    assert dp.knobs()["fill_wins"] is False


# ----------------------------------------------------------------------------- F2
def _gone(sym="ENG.US"):
    r = day(sym, status="INVALIDATED")
    r["Status Reason"], r["Status At (Riyadh)"] = WHY, "2026-11-10 14:21"
    return r


def test_f2_a_fill_wins_over_a_withdrawal():
    sources = src(["ENG.US", "", "USD", "Tech", "25", "", "20", "40", "STRONG_SELL", "30"])
    rows = [_gone()]
    dp.refresh_status(rows, sources, {}, {"ENG.US": TODAY}, TODAY, 3, STAMP, fill_wins=True)
    assert rows[0]["Status"] == "EXECUTED" and rows[0]["Status At (Riyadh)"] == STAMP
    assert rows[0]["Status Reason"] == "bought %s after it was withdrawn (%s)" % (TODAY.isoformat(), WHY)
    # a later day's fill of the same plan day's order counts too; a later refresh leaves the row as it is
    rows = [_gone()]
    later = TODAY + dt.timedelta(days=1)
    dp.refresh_status(rows, sources, {}, {"ENG.US": later}, TODAY, 3, STAMP, fill_wins=True)
    assert rows[0]["Status Reason"].startswith("bought %s after it was withdrawn" % later.isoformat())
    said = rows[0]["Status Reason"]
    dp.refresh_status(rows, sources, {}, {"ENG.US": later}, TODAY, 3, "2026-11-10 18:00", fill_wins=True)
    assert rows[0]["Status Reason"] == said and rows[0]["Status At (Riyadh)"] == STAMP
    # off (the code's default): INVALIDATED is final, as 1.33.0
    rows = [_gone()]
    dp.refresh_status(rows, sources, {}, {"ENG.US": TODAY}, TODAY, 3, STAMP)
    assert (rows[0]["Status"], rows[0]["Status Reason"], rows[0]["Status At (Riyadh)"]) == (
        "INVALIDATED", WHY, "2026-11-10 14:21")
    # a withdrawn pick with no reason on the row
    bare = _gone()
    bare["Status Reason"] = ""
    dp.refresh_status([bare], sources, {}, {"ENG.US": TODAY}, TODAY, 3, STAMP, fill_wins=True)
    assert bare["Status Reason"] == "bought %s after it was withdrawn" % TODAY.isoformat()


# ----------------------------------------------------------------------------- F3
def test_f3_what_a_fill_does_not_change():
    sources = src(["ENG.US", "", "USD", "Tech", "25", "", "20", "40", "BUY", "30"])
    rows = [_gone()]
    dp.refresh_status(rows, sources, {}, {}, TODAY, 3, STAMP, fill_wins=True)              # not bought: still withdrawn
    assert (rows[0]["Status"], rows[0]["Status Reason"]) == ("INVALIDATED", WHY)
    rows = [_gone()]
    before = TODAY - dt.timedelta(days=3)                                                   # held before the plan
    dp.refresh_status(rows, sources, {}, {"ENG.US": before}, TODAY, 3, STAMP, fill_wins=True)
    assert rows[0]["Status"] == "INVALIDATED"
    rows = [dict(_gone(), Kind="PIPELINE")]                                                 # only a pick has an order
    dp.refresh_status(rows, sources, {}, {"ENG.US": TODAY}, TODAY, 3, STAMP, fill_wins=True)
    assert rows[0]["Status"] == "INVALIDATED"
    # a withdrawal in the same refresh never touches a pick that is bought (1.32.0), with or without the rule
    rows = [day("ENG.US")]
    dp.refresh_status(rows, sources, {}, {"ENG.US": TODAY}, TODAY, 3, STAMP, revoke={"ENG.US": WHY}, fill_wins=True)
    assert rows[0]["Status"] == "EXECUTED" and rows[0]["Status Reason"] == "bought %s" % TODAY.isoformat()


# ----------------------------------------------------------------------------- F4
def test_f4_report_drop_is_positive_evidence_only():
    k = K(report_drop_d=20, report_drop_pct=10)
    rep = TODAY - dt.timedelta(days=6)
    asked = []

    def last(syms):
        asked.append(list(syms))
        return {"reb.us": rep.isoformat()}

    def close(asks):
        asked.append(list(asks))
        return {"REB.US": 100.0}
    assert dp.report_drop("REB.US", 85.0, TODAY, k, last, close) == "fell 15.0%% since its report of %s" % rep.isoformat()
    assert asked == [["REB.US"], [("REB.US", rep)]]
    assert dp.report_drop("REB.US", 90.0, TODAY, k, last, close).startswith("fell 10.0%")           # exactly 10 %
    assert dp.report_drop("REB.US", 90.5, TODAY, k, last, close) == ""                              # 9.5 % under
    # nothing is assumed: no price, the rule off, no date, an old report, no close, a reader that fails
    assert dp.report_drop("REB.US", None, TODAY, k, last, close) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, K(report_drop_d=0, report_drop_pct=10), last, close) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, k, lambda s: {}, close) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, k, lambda s: {"REB.US": "not a date"}, close) == ""
    old = (TODAY - dt.timedelta(days=21)).isoformat()
    assert dp.report_drop("REB.US", 85.0, TODAY, k, lambda s: {"REB.US": old}, close) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, k, last, lambda a: {}) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, k, last, lambda a: {"REB.US": 0}) == ""

    def boom(_):
        raise OSError("network")
    assert dp.report_drop("REB.US", 85.0, TODAY, k, boom, close) == ""
    assert dp.report_drop("REB.US", 85.0, TODAY, k, last, boom) == ""


def test_f4b_a_blind_rule_says_so(monkeypatch):
    """Codex P2 on #1218: the reader off, without a key or not loadable is a fault that is said, not a silent pass."""
    import sys
    import types
    fake = types.ModuleType("core.providers.calendar_provider")
    fake.is_enabled = lambda: False
    monkeypatch.setitem(sys.modules, "core.providers.calendar_provider", fake)
    import core.providers as providers
    monkeypatch.setattr(providers, "calendar_provider", fake, raising=False)
    assert dp.report_reader_fault() == "the calendar reader is switched off or has no key"
    fake.is_enabled = lambda: True
    assert dp.report_reader_fault() == ""

    def boom():
        raise OSError("x")
    fake.is_enabled = boom
    assert dp.report_reader_fault() == "the calendar reader could not be asked (OSError)"
    monkeypatch.setitem(sys.modules, "core.providers.calendar_provider", None)            # the import fails
    monkeypatch.delattr(providers, "calendar_provider", raising=False)
    assert dp.report_reader_fault().startswith("the calendar reader could not be loaded (")
    src_text = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "the fresh-report rule reads nothing in this run - %s; no pick is withdrawn by it" in src_text


# ----------------------------------------------------------------------------- F5
def test_f5_a_rebound_pick_is_withdrawn_on_a_fresh_report_drop():
    k = K(revoke="on", revoke_report=True, rebound_bad_calls=["STRONG_SELL", "AVOID"], rebound_risk_max=70)
    sources = src(["GOOD.US", "", "USD", "Tech", "25", "", "40", "40", "HOLD", "40"],          # 37.5 % under, risk 40
                  ["ENGP.US", "", "USD", "Tech", "25", "", "20", "40", "BUY", "30"])
    rows = [day("GOOD.US", labels=SS), day("ENGP.US")]
    asked = []

    def fresh(sym, price):
        asked.append((sym, price))
        return "fell 14.0% since its report of 2026-11-04"
    out = dp.revocations(rows, sources, k, TODAY, NOWQ, fresh)
    assert out == {"GOOD.US": "withdrawn after the cut: the rebound list's check of today fails (fell 14.0% since "
                              "its report of 2026-11-04)"}
    assert asked == [("GOOD.US", 25.0)]                                  # the engine's own pick is not asked
    # no drop: nothing; a reader that fails: nothing; the rule off: not asked
    assert dp.revocations(rows, sources, k, TODAY, NOWQ, lambda s, p: "") == {}

    def boom(s, p):
        raise OSError("network")
    assert dp.revocations(rows, sources, k, TODAY, NOWQ, boom) == {}
    asked.clear()
    assert dp.revocations(rows, sources, K(revoke="on", rebound_risk_max=70), TODAY, NOWQ, fresh) == {} and not asked
    assert dp.revocations(rows, sources, dict(k, revoke="off"), TODAY, NOWQ, fresh) == {} and not asked
    # a withdrawal is final: the report is read only on a price that is current (as the band is)
    for when in ("2026-11-05 13:30:00", "", "2026-11-10 15:00:00"):
        stale = src(["GOOD.US", "", "USD", "Tech", "25", "", "40", "40", "HOLD", "40", when])
        assert dp.revocations([day("GOOD.US", labels=SS)], stale, k, TODAY, NOWQ, fresh) == {}, when
    assert not asked
    # a pick the other checks already withdraw is not asked
    risky = src(["REB.US", "", "USD", "Tech", "25", "", "91.3", "40", "HOLD", "40"])
    got = dp.revocations([day("REB.US", labels=SS)], risky, k, TODAY, NOWQ, fresh)
    assert "risk score at or over 70" in got["REB.US"] and not asked


# ----------------------------------------------------------------------------- F6
def _money(status_a="OPEN", status_b="OPEN"):
    a = dict(day("AAA.US", status=status_a), **{"Alloc SAR": "3000", "Risk SAR": "360"})
    b = dict(day("BBB.US", status=status_b), **{"Alloc SAR": "2000", "Risk SAR": "200"})
    pipe = dict(day("CCC.US"), Kind="PIPELINE", **{"Alloc SAR": "999", "Risk SAR": "99"})
    return [a, b, pipe]


def test_f6_the_money_line():
    words = "each stop is the Exit Plan's first stop for the pick"
    assert dp.money_line(_money(), words) == (
        "Planned 5,000 SAR over the picks · loss if every stop is hit 560 SAR · " + words)          # as 1.33.0
    assert dp.money_line(_money("EXECUTED", "WAIT"), words).startswith("Planned 5,000 SAR over the picks")
    one = dp.money_line(_money("INVALIDATED"), words)
    assert one == ("Planned at the cut 5,000 SAR over 2 pick(s) · 1 withdrawn since · still standing 2,000 SAR · "
                   "loss if every standing stop is hit 200 SAR (at the cut 560) · " + words)
    both = dp.money_line(_money("INVALIDATED", "INVALIDATED"), words)
    assert "2 withdrawn since · still standing 0 SAR · loss if every standing stop is hit 0 SAR (at the cut 560)" in both
    assert dp.money_line([], words) == "Planned 0 SAR over the picks · loss if every stop is hit 0 SAR · " + words


# ----------------------------------------------------------------------------- F7
def test_f7_the_second_source_says_what_it_runs_without(monkeypatch):
    on(monkeypatch)
    p, sources, k = setup(FALLING, qual=QUAL3[1:])
    add(p, sources, k)
    assert syms(p) == ["FALA.US"]
    labels = p["picks"][0]["labels"]
    assert labels[0].startswith("SECOND SOURCE - the rebound list of ") and labels[1] == dp.SECOND_SOURCE_EXEMPT
    for word in ("the forecast cap", "the honest-forecast test", "the confirm, seat-wait, choice and keep-size rules",
                 "the upside order"):
        assert word in dp.SECOND_SOURCE_EXEMPT, word
    # the label names exactly what second_source() switches off in its pass
    src_text = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert ('k2 = dict(k, picks=seats, state=st2, ranker="engine", stable="off", confirm="off", ready="on", '
            'choice="off",') in src_text
    assert 'seat_wait="off", roi_cap="off", keep_size="off"' in src_text
    assert "SECOND SOURCE" in labels[0].upper() and "SECOND SOURCE" not in labels[1]      # one row, one source mark


# ----------------------------------------------------------------------------- F8
def test_f8_workflow_version_pin_lane():
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(raw)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_FILL_WINS"] == "${{ vars.TFB_PLAN_FILL_WINS || 'on' }}"
    assert env["TFB_PLAN_REVOKE_REPORT"] == "${{ vars.TFB_PLAN_REVOKE_REPORT || 'on' }}"
    reb = (ROOT / ".github/workflows/rebound_watch.yml").read_text(encoding="utf-8")
    for name in ("TFB_REBOUND_EARN_DROP_D", "TFB_REBOUND_EARN_DROP_PCT"):                  # the list's own Variables
        assert "%s: %s" % (name, env[name]) in reb, name
    assert env["EODHD_API_KEY"] == "${{ secrets.EODHD_API_KEY }}"                          # the calendar's key, as the list's
    # Codex P2 on #1218: the reader needs its master switch and httpx, or the rule reads nothing and says nothing
    assert env["TFB_CALENDAR_ENABLED"] == "1" and env["TFB_CALENDAR_SPLIT_404"] == "on"
    for name in ("TFB_CALENDAR_ENABLED", "TFB_CALENDAR_SPLIT_404"):
        assert '%s: "%s"' % (name, env[name]) in reb, name                                 # as the Rebound Watch's step
    install = [st["run"] for job in yaml.safe_load(raw)["jobs"].values() for st in job.get("steps", [])
               if "pip install" in str(st.get("run", ""))]
    assert install and all("httpx" in cmd for cmd in install)
    provider = (ROOT / "core/providers/calendar_provider.py").read_text(encoding="utf-8")
    assert "\nimport httpx\n" in provider and '_env_str("TFB_CALENDAR_ENABLED", "0") != "1"' in provider
    assert "# VERSION 1.31.0 (2026-12-08)" in raw and "# VERSION 1.30.0 (2026-12-08)" in raw
    assert dp.__version__ in ("1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.34.0 (2026-12-08): A FILL IS A FACT" in (dp.__doc__ or "")
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in pins
    assert "tests/test_daily_plan_v1340_fill_and_report.py" in (ROOT / ".github/workflows/ci.yml").read_text(
        encoding="utf-8")
