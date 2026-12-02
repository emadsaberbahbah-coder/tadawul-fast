"""daily_plan 1.19.0 [LOSS-LIMIT]: no new buy while the account's own return is past a limit.

Full review of 1 Dec 2026: every rule of the plan reads a stock or the market; none reads the account. The rule is
off in the code and observe in the workflow. Synthetic series only.

L1  read_twr: the account's return by day from the broker tab; one reading a day, bad rows left out, oldest first
L2  the 30-day limit: the last reading against the reading at least 30 days before it, or the start of the record
L3  the drawdown limit: the last reading against the record's highest reading; the start of the record is a high
L4  both limits in one sentence; the states; off says nothing
L5  a record that is missing or too old is said and never holds a buy; a later row than the plan's day is not read
L6  in the decision: off = the plan as it was; observe labels every candidate and changes no pick; on keeps every
    candidate in the pipeline with the reason, and an earlier reason stands
L7  a whole run: the state and a count in the run log, no figure and no symbol; the labels reach the ledger; a tab
    that is not there is said on the picks; off reads nothing
L8  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    NOW, ROOT, Sheet, _env, book,
)
from tests.test_daily_plan_v1180_confirm_group import run, syms, labels, waiting

DAY = dt.date(2026, 11, 10)                                  # the plan's day in the fixtures (a Tuesday)


def d(n):
    """The day n days before the plan's day."""
    return DAY - dt.timedelta(days=n)


def rule(series, mode="observe", today=DAY, **kw):
    return dp.loss_limit_rule(series, today, mode, **kw)


FLAT = [(d(60), 0.05), (d(31), 0.05), (d(1), 0.05)]


# ----------------------------------------------------------------------------- L1
def test_l1_the_accounts_return_by_day():
    grid = [["date", "twr_cum_since_inception"], ["2026-11-03", "0.02"], ["2026-11-02", 0.01], ["", 0.5],
            ["2026-11-04", ""], ["2026-11-05", "n/a"], ["2026-11-06", -1.0], ["2026-11-03", "0.03"],
            ["2026-11-09", "-0.015"]]
    assert dp.read_twr(grid) == [(dt.date(2026, 11, 2), 0.01), (dt.date(2026, 11, 3), 0.03),
                                 (dt.date(2026, 11, 9), -0.015)]
    assert dp.read_twr([["Date", "TWR"], ["2026-11-03", 0.02]]) == [] and dp.read_twr([]) == []
    titled = [["_IBKR_NAV_History"], ["as of"], grid[0], grid[1]]                     # the header is found below a title
    assert dp.read_twr(titled) == [(dt.date(2026, 11, 3), 0.02)]
    assert dp.NAV_TAB == "_IBKR_NAV_History"


def test_l1_a_return_near_zero_is_not_read_as_a_whole_number():
    """Found on the first replay: a sheet shows a return near zero in exponent notation, and num() - written for
    prices and percents on a page - reads "4.3E-05" as 4.3. One such cell made the account's high 430 %."""
    assert dp.num("4.3E-05") == 4.3                                                   # why num() is not used here
    for raw, want in (("4.3E-05", 4.3e-05), ("-4.861e-05", -4.861e-05), ("1.2E-4", 0.00012), ("0.0109", 0.0109),
                      ("-0.0206", -0.0206), (" 0.5 ", 0.5), (".5", 0.5), ("5.", 5.0), ("+0.01", 0.01),
                      ("\u22120.02", -0.02), ("1,000.5", 1000.5), ("-2.06%", -0.0206), ("2.5 %", 0.025),
                      (0.01, 0.01), (-1, -1.0), (0, 0.0)):
        assert dp.fraction(raw) == pytest.approx(want), raw
    for raw in ("abc", "12 SAR", "", None, True, False, float("nan"), float("inf"), "1e", "e5", "0.01 (est)", "--1",
                "1.2.3", "%"):
        assert dp.fraction(raw) is None, raw
    grid = [["date", "twr_cum_since_inception"], ["2026-11-02", "0.02"], ["2026-11-03", "4.3E-05"],
            ["2026-11-04", "-1.5%"], ["2026-11-05", "about 2"]]
    assert dp.read_twr(grid) == [(dt.date(2026, 11, 2), 0.02), (dt.date(2026, 11, 3), 4.3e-05),
                                 (dt.date(2026, 11, 4), pytest.approx(-0.015))]
    # through the rule: a high of 2 %, not of 430 %
    r = dp.loss_limit_rule(dp.read_twr(grid), dt.date(2026, 11, 5), "observe")
    assert r["state"] == "inside" and r["peak_day"] == dt.date(2026, 11, 2) and r["drawdown"] == pytest.approx(-3.431, abs=1e-3)


# ----------------------------------------------------------------------------- L2
def test_l2_the_window_limit():
    # 1.00 thirty-one days ago, 0.9590 now: down 4.1 %
    r = rule([(d(40), 0.02), (d(32), 0.0), (d(20), 0.03), (d(1), -0.041)])
    assert r["blocks"] and r["state"] == "window" and r["window_ret"] == pytest.approx(-4.1)
    assert r["as_of"] == d(1)
    assert r["words"] == ("loss limit: the account is down 4.1%% over the last 30 days (limit 4%%), read to %s - no new "
                          "buy until it is back inside the limit" % d(1).isoformat())
    # down 3.9 %: inside
    r = rule([(d(40), 0.02), (d(32), 0.0), (d(1), -0.039)])
    assert not r["blocks"] and r["state"] == "inside" and r["words"] == ""
    assert r["note"] == "account return read to %s: -3.9%% over 30 days, 5.8%% under the high" % d(1).isoformat()
    # the base is the LATEST reading at least 30 days before the last one, not the oldest and not a nearer one
    s = [(d(60), 0.20), (d(31), 0.00), (d(30), 0.10), (d(1), -0.041)]
    assert rule(s)["window_ret"] == pytest.approx(-4.1)              # d(30) is 29 days before the last reading
    s = [(d(60), 0.20), (d(32), 0.10), (d(31), 0.00), (d(1), -0.041)]
    assert rule(s)["window_ret"] == pytest.approx(-4.1)              # d(31), not d(32) and not d(60)
    # a record shorter than the window: against its start
    assert rule([(d(5), 0.01), (d(1), -0.05)], dd_pct=50)["window_ret"] == pytest.approx(-5.0)
    assert rule([(d(5), 0.01), (d(1), -0.05)], dd_pct=50)["state"] == "window"
    # the owner's limits
    assert rule([(d(40), 0.0), (d(1), -0.041)], window_pct=5)["state"] == "inside"
    assert rule([(d(40), 0.0), (d(12), 0.10), (d(1), 0.05)], window_d=10)["window_ret"] == pytest.approx(-4.545, abs=1e-3)
    assert rule([(d(40), 0.0), (d(12), 0.10), (d(1), 0.05)], window_d=10)["state"] == "window"
    assert rule([(d(40), 0.0), (d(12), 0.10), (d(1), 0.05)])["state"] == "inside"   # 30 days: +5 %


# ----------------------------------------------------------------------------- L3
def test_l3_the_drawdown_limit():
    # a high of +25 %, now +11.25 %: 11.0 % under the high, and flat over the last 30 days
    s = [(d(90), 0.25), (d(40), 0.1125), (d(1), 0.1125)]
    r = rule(s)
    assert r["blocks"] and r["state"] == "drawdown" and r["drawdown"] == pytest.approx(-11.0)
    assert r["peak_day"] == d(90) and r["window_ret"] == pytest.approx(0.0)
    assert r["words"] == ("loss limit: the account is 11.0%% under its high of %s (limit 10%%), read to %s - no new buy "
                          "until it is back inside the limit" % (d(90).isoformat(), d(1).isoformat()))
    assert rule([(d(90), 0.25), (d(40), 0.14), (d(1), 0.1375)])["state"] == "inside"            # 9.0 % under
    assert rule(s, dd_pct=12)["state"] == "inside"
    # an account that only ever lost: the start of the record is its high
    low = rule([(d(80), -0.02), (d(40), -0.105), (d(1), -0.105)])
    assert low["state"] == "drawdown" and low["drawdown"] == pytest.approx(-10.5) and low["peak_day"] is None
    assert "10.5% under its high (limit 10%)" in low["words"]
    # the first of two equal highs is named; a new high today is no drawdown
    two = rule([(d(90), 0.25), (d(70), 0.25), (d(40), 0.10), (d(1), 0.10)])
    assert two["peak_day"] == d(90)
    assert rule([(d(40), 0.10), (d(1), 0.30)])["drawdown"] == pytest.approx(0.0)


# ----------------------------------------------------------------------------- L4
def test_l4_both_limits_the_states_and_off():
    s = [(d(90), 0.30), (d(31), 0.20), (d(1), 0.14)]              # 5.0 % down in 30 days, 12.3 % under the high
    r = rule(s)
    assert r["state"] == "both" and r["blocks"]
    assert r["words"] == ("loss limit: the account is down 5.0%% over the last 30 days (limit 4%%) and 12.3%% under its "
                          "high of %s (limit 10%%), read to %s - no new buy until it is back inside the limit"
                          % (d(90).isoformat(), d(1).isoformat()))
    assert set(dp.LOSS_STATES) == {"inside", "window", "drawdown", "both", "not_read"}
    off = rule(s, mode="off")
    assert off == {"mode": "off", "blocks": False, "words": "", "note": "", "state": "off", "as_of": None,
                   "window_ret": None, "drawdown": None, "peak_day": None}
    assert rule(s, mode="on")["blocks"] and rule(s, mode="on")["mode"] == "on"
    assert rule(FLAT)["state"] == "inside" and not rule(FLAT)["blocks"]


def test_l4_at_the_limit_itself_the_rule_holds():
    """Codex P2 on #1137: "10 % or more" includes 10 %. In floating point a return of exactly -10 % computes as
    -9.999999999999998, so a bare comparison let the buy through at the threshold."""
    at = rule([(d(90), 0.0), (d(40), -0.1), (d(1), -0.1)])              # exactly 10 % under the start, flat for 30 days
    assert ((1.0 - 0.1) / 1.0 - 1.0) * 100.0 > -10.0                   # the arithmetic this guards against
    assert at["state"] == "drawdown" and at["blocks"] and "10.0% under its high (limit 10%)" in at["words"]
    assert rule([(d(90), 0.25), (d(40), 0.125), (d(1), 0.125)])["state"] == "drawdown"       # 1.125 / 1.25: -10 %
    win = rule([(d(40), 0.0), (d(1), -0.04)], dd_pct=50)               # exactly 4 % down over the window
    assert win["state"] == "window" and "down 4.0% over the last 30 days (limit 4%)" in win["words"]
    assert rule([(d(40), 0.25), (d(1), 0.20)], dd_pct=50)["state"] == "window"                # 1.20 / 1.25: -4 %
    for limit in (2, 3, 5, 7, 12.5, 15, 20):                           # every whole and half limit an owner may set
        assert rule([(d(40), 0.0), (d(1), -limit / 100.0)], window_pct=limit, dd_pct=80)["state"] == "window", limit
        assert rule([(d(90), 0.0), (d(40), -limit / 100.0), (d(1), -limit / 100.0)], dd_pct=limit)["state"] == "drawdown", limit
    # a hair inside is still inside: the tolerance is far under anything a sheet can show
    assert rule([(d(90), 0.0), (d(40), -0.09999), (d(1), -0.09999)])["state"] == "inside"
    assert rule([(d(40), 0.0), (d(1), -0.03999)], dd_pct=50)["state"] == "inside"
    assert dp.LOSS_EPS == 1e-9


# ----------------------------------------------------------------------------- L5
def test_l5_a_record_that_cannot_be_read_never_holds_a_buy():
    none = rule([])
    assert none["state"] == "not_read" and not none["blocks"]
    assert none["note"] == "loss limit not read (no account return on record): the rule is not applied"
    deep = [(d(90), 0.30), (d(40), 0.0)]                           # far past both limits ...
    old = rule(deep + [(d(7), -0.20)])                             # ... but the record ends 7 days before the plan
    assert old["state"] == "not_read" and not old["blocks"] and old["words"] == "" and old["as_of"] == d(7)
    assert old["note"] == ("loss limit not read (the account's return record ends %s, 7 days before this plan; at most "
                           "6): the rule is not applied" % d(7).isoformat())
    assert rule(deep + [(d(6), -0.20)])["blocks"]                  # 6 days: read (a weekend and a late file)
    assert rule(deep + [(d(7), -0.20)], max_age_d=7)["blocks"]
    # a reading dated after the plan's day is not read: the plan of a day is cut on what was known that day
    ahead = rule(FLAT + [(DAY + dt.timedelta(days=1), -0.50)])
    assert ahead["state"] == "inside" and ahead["as_of"] == d(1)
    assert rule([(DAY + dt.timedelta(days=1), -0.50)])["state"] == "not_read"
    assert rule([(DAY, -0.50)])["blocks"]                          # the plan's own day is read


# ----------------------------------------------------------------------------- L6
PAST = {"mode": "observe", "blocks": True, "state": "window",
        "words": "loss limit: the account is down 4.1% over the last 30 days (limit 4%), read to 2026-11-09 - no new "
                 "buy until it is back inside the limit"}


def test_l6_off_is_the_plan_as_it_was():
    base = run()
    for loss in (None, {}, {"mode": "off", "blocks": False}, {"mode": "observe", "blocks": False, "state": "inside"},
                 {"mode": "on", "blocks": False, "state": "not_read"}):
        p = run(loss=loss) if loss is not None else run()
        assert [(c["symbol"], c["qty"], c["stop"], c["labels"]) for c in p["picks"]] == [
            (c["symbol"], c["qty"], c["stop"], c["labels"]) for c in base["picks"]]
        assert [(c["symbol"], c["waiting"]) for c in p["pipeline"]] == [(c["symbol"], c["waiting"]) for c in base["pipeline"]]
    assert not any("loss limit" in x for c in base["picks"] + base["pipeline"] for x in c["labels"])


def test_l6_observe_labels_every_candidate_and_changes_no_pick():
    base, p = run(), run(loss=PAST)
    assert syms(p) == syms(base) == ["AAA.US", "BBB.US", "CCC.US"] and syms(p, "pipeline") == ["DDD.US"]
    assert [(c["qty"], c["stop"], c["tp1"]) for c in p["picks"]] == [(c["qty"], c["stop"], c["tp1"]) for c in base["picks"]]
    for sym in ("AAA.US", "BBB.US", "CCC.US", "DDD.US"):
        assert "[observe] %s - would hold" % PAST["words"] in labels(p, sym)
    assert waiting(p, "DDD.US") == "next in line (rank 4)"            # no reason changes


def test_l6_on_keeps_every_candidate_in_the_pipeline():
    p = run(loss=dict(PAST, mode="on"))
    assert syms(p) == [] and sorted(syms(p, "pipeline")) == ["AAA.US", "BBB.US", "CCC.US", "DDD.US"]
    for sym in ("AAA.US", "BBB.US", "CCC.US", "DDD.US"):
        assert waiting(p, sym) == PAST["words"]
        assert not any("loss limit" in x for x in labels(p, sym))      # the reason is said once, as the reason
    # a reason found earlier stands: the market hold of a USD name is not replaced
    held = {"mode": "enforce", "blocks": True, "ccy": ("USD",), "words": "US market is CRASH: no new US buy"}
    q = run(loss=dict(PAST, mode="on"), regime=held)
    assert all(waiting(q, s) == "US market is CRASH: no new US buy" for s in ("AAA.US", "BBB.US", "CCC.US", "DDD.US"))


# ----------------------------------------------------------------------------- L7
def nav(*rows):
    return Sheet([["date", "twr_cum_since_inception"]] + [[day.isoformat(), v] for day, v in rows])


def test_l7_a_whole_run_says_the_state_and_a_count(monkeypatch, capsys):
    monkeypatch.setenv("TFB_PLAN_LOSS_LIMIT", "observe")
    b = book(_IBKR_NAV_History=nav((d(40), 0.02), (d(32), 0.0), (d(1), -0.041)))
    assert dp.main([], book=b, now=NOW) == 0
    out = capsys.readouterr().out
    line = [x for x in out.splitlines() if x.startswith("loss limit ")]
    today = [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]
    assert today and len(line) == 1
    assert line[0] == "loss limit observe: past the window limit; %d name(s) labelled" % len(today)
    assert not any(ch.isdigit() for ch in line[0].replace("%d name" % len(today), "")), "no figure in the public log"
    assert ".US" not in line[0] and ".SR" not in line[0] and "4.1" not in out
    assert all("[observe] loss limit: the account is down 4.1% over the last 30 days (limit 4%)" in r["Labels"]
               and "would hold" in r["Labels"] for r in today)
    picks = [(r["Kind"], r["Symbol"], r["Qty"]) for r in today]
    # inside the limits: one line, no label, the same picks
    b2 = book(_IBKR_NAV_History=nav((d(40), 0.02), (d(1), 0.03)))
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    t2 = [r for r in dp.parse_ledger(b2.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]
    assert "loss limit observe: inside both limits; 0 name(s) labelled" in out2
    assert not any("loss limit" in r["Labels"] for r in t2) and [(r["Kind"], r["Symbol"], r["Qty"]) for r in t2] == picks
    # on: every name is held, with the reason on its row
    monkeypatch.setenv("TFB_PLAN_LOSS_LIMIT", "on")
    b3 = book(_IBKR_NAV_History=nav((d(40), 0.02), (d(32), 0.0), (d(1), -0.041)))
    assert dp.main([], book=b3, now=NOW) == 0
    out3 = capsys.readouterr().out
    t3 = [r for r in dp.parse_ledger(b3.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]
    assert t3 and all(r["Kind"] == "PIPELINE" for r in t3)
    held = sum(1 for r in t3 if "loss limit: the account is down 4.1%" in " ".join(str(v) for v in r.values()))
    assert held >= 1 and "loss limit on: past the window limit; %d name(s) held" % held in out3


def test_l7_a_tab_that_is_not_there_is_said_and_holds_nothing(monkeypatch, capsys):
    monkeypatch.setenv("TFB_PLAN_LOSS_LIMIT", "on")
    b = book()                                                          # no _IBKR_NAV_History tab at all
    assert "_IBKR_NAV_History" not in b.tabs
    assert dp.main([], book=b, now=NOW) == 0
    out = capsys.readouterr().out
    assert "loss limit on: not read; 0 name(s) held" in out
    today = [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]
    picks = [r for r in today if r["Kind"] == "PICK"]
    assert picks and all("loss limit not read (no account return on record): the rule is not applied" in r["Labels"]
                         for r in picks)
    # a record that ended long ago: the same - said, and no buy held
    b2 = book(_IBKR_NAV_History=nav((d(90), 0.30), (d(20), -0.20)))
    assert dp.main([], book=b2, now=NOW) == 0
    t2 = [r for r in dp.parse_ledger(b2.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10" and r["Kind"] == "PICK"]
    assert [r["Symbol"] for r in t2] == [r["Symbol"] for r in picks]
    assert all("20 days before this plan; at most 6): the rule is not applied" in r["Labels"] for r in t2)
    # a read that fails (the API, not the rule): said in the run log by its type, and the cut goes on
    class Broken(Sheet):
        def get(self, *a, **kw):
            raise RuntimeError("boom")
    b4 = book(_IBKR_NAV_History=Broken([["date", "twr_cum_since_inception"]]))
    capsys.readouterr()
    assert dp.main([], book=b4, now=NOW) == 0
    out4 = capsys.readouterr().out
    assert "loss limit on: the _IBKR_NAV_History tab was not read (RuntimeError)" in out4 and "boom" not in out4
    assert "loss limit on: not read; 0 name(s) held" in out4
    t4 = [r for r in dp.parse_ledger(b4.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10" and r["Kind"] == "PICK"]
    assert [r["Symbol"] for r in t4] == [r["Symbol"] for r in picks]
    # off: the tab is not even read, nothing is printed, nothing is labelled
    monkeypatch.delenv("TFB_PLAN_LOSS_LIMIT")

    class Trap(Sheet):
        def get(self, *a, **kw):
            raise AssertionError("off must not read the account's return")
    b3 = book(_IBKR_NAV_History=Trap([["date", "twr_cum_since_inception"], [d(1).isoformat(), -0.5]]))
    capsys.readouterr()
    assert dp.main([], book=b3, now=NOW) == 0
    assert "loss limit" not in capsys.readouterr().out
    t3 = [r for r in dp.parse_ledger(b3.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]
    assert not any("loss limit" in r["Labels"] for r in t3)
    assert [r["Symbol"] for r in t3 if r["Kind"] == "PICK"] == [r["Symbol"] for r in picks]


# ----------------------------------------------------------------------------- L8
def test_l8_knobs_workflow_pin_and_lane(monkeypatch):
    k = dp.knobs()
    assert (k["loss_limit"], k["loss_window_d"], k["loss_window_pct"], k["loss_dd_pct"], k["loss_max_age_d"]) == (
        "off", 30, 4.0, 10.0, 6)
    for name, raw in (("TFB_PLAN_LOSS_LIMIT", " ON "), ("TFB_PLAN_LOSS_WINDOW_DAYS", "21"),
                      ("TFB_PLAN_LOSS_WINDOW_PCT", "5"), ("TFB_PLAN_LOSS_DD_PCT", "12"),
                      ("TFB_PLAN_LOSS_MAX_AGE_DAYS", "4")):
        monkeypatch.setenv(name, raw)
    k = dp.knobs()
    assert (k["loss_limit"], k["loss_window_d"], k["loss_window_pct"], k["loss_dd_pct"], k["loss_max_age_d"]) == (
        "on", 21, 5.0, 12.0, 4)
    for name, raw in (("TFB_PLAN_LOSS_LIMIT", "junk"), ("TFB_PLAN_LOSS_WINDOW_DAYS", "3"),
                      ("TFB_PLAN_LOSS_WINDOW_PCT", "0.5"), ("TFB_PLAN_LOSS_DD_PCT", "1"),
                      ("TFB_PLAN_LOSS_MAX_AGE_DAYS", "0")):
        monkeypatch.setenv(name, raw)                                  # out of range: the default
    k = dp.knobs()
    assert (k["loss_limit"], k["loss_window_d"], k["loss_window_pct"], k["loss_dd_pct"], k["loss_max_age_d"]) == (
        "off", 30, 4.0, 10.0, 6)
    assert dp.__version__ >= "1.19.0"                       # 1.20.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.19.0 (2026-12-01): A LOSS LIMIT ON THE ACCOUNT ITSELF" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    for name, default in (("TFB_PLAN_LOSS_LIMIT", "observe"), ("TFB_PLAN_LOSS_WINDOW_DAYS", "30"),
                          ("TFB_PLAN_LOSS_WINDOW_PCT", "4"), ("TFB_PLAN_LOSS_DD_PCT", "10"),
                          ("TFB_PLAN_LOSS_MAX_AGE_DAYS", "6")):
        assert env[name] == "${{ vars.%s || '%s' }}" % (name, default)
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1180_confirm_group.py \\\n            tests/test_daily_plan_v1190_loss_limit.py \\\n" in ci


def test_l7_the_owners_limits_reach_the_rule(monkeypatch, capsys):
    monkeypatch.setenv("TFB_PLAN_LOSS_LIMIT", "observe")
    series = ((d(40), 0.02), (d(32), 0.0), (d(12), 0.03), (d(2), -0.041))       # 4.1 % down in 30 days, 6.9 % under

    def state(**env):
        for name, raw in env.items():
            monkeypatch.setenv(name, raw)
        capsys.readouterr()
        assert dp.main([], book=book(_IBKR_NAV_History=nav(*series)), now=NOW) == 0
        for name in env:
            monkeypatch.delenv(name)
        return [x for x in capsys.readouterr().out.splitlines() if x.startswith("loss limit observe:")][0].split(";")[0]
    assert state() == "loss limit observe: past the window limit"
    assert state(TFB_PLAN_LOSS_WINDOW_PCT="5") == "loss limit observe: inside both limits"
    assert state(TFB_PLAN_LOSS_WINDOW_PCT="5", TFB_PLAN_LOSS_DD_PCT="6") == "loss limit observe: past the drawdown limit"
    assert state(TFB_PLAN_LOSS_DD_PCT="6") == "loss limit observe: past both limits"
    assert state(TFB_PLAN_LOSS_WINDOW_DAYS="10", TFB_PLAN_LOSS_WINDOW_PCT="6.5") == "loss limit observe: past the window limit"
    assert state(TFB_PLAN_LOSS_WINDOW_PCT="6.5") == "loss limit observe: inside both limits"   # 30 days: 4.1 %
    assert state(TFB_PLAN_LOSS_MAX_AGE_DAYS="1") == "loss limit observe: not read"
