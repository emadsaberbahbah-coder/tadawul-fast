"""The registered upside trial (8 Dec 2026): daily_plan 1.35.0 [TRIAL] labels what the plan would buy at an analyst
upside of 15 % and of 30 %; paper_book 1.8.0 [TRIAL] buys the labels as arms L and M and counts every session.

docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md. Invented figures; the names are the older
suites' fixtures.

U1  the knob: off in the code; observe only by its word
U2  trial_arms: the plan decided at 15 % and at 30 %, each name labelled on the plan's own row; the plan unchanged
U3  the limits are the registration's, whatever the live limit is; the second source is in neither arm
U4  a pass that fails costs the plan nothing
U5  the label is the Paper Book's contract: arm L and arm M orders, one an arm, day and name; a PIPELINE row counts
U6  run_arms simulates L and M like A; "invested" is the share of the value in positions
U7  trial_interval: the registered bootstrap - the same record, the same interval; its sign
U8  trial_stats: collecting, the first look, and the three judgements, in the registration's words
U9  the page section; the archive's read; the constants; the workflows, versions, pins and the CI lane
"""
from __future__ import annotations

import copy
import datetime as dt
import random
from pathlib import Path

import pytest
import yaml

from scripts import daily_plan as dp
from scripts import paper_book as pb
from tests.test_daily_plan import CAL_EV, K, QUAL, SRC_EV, _env, board, lots  # noqa: F401  (_env: autouse)
from tests.test_paper_book import SESSIONS, bar, bars_rows, spy_flat

ROOT = Path(__file__).resolve().parents[1]
D = dt.date


def inputs(live_limit=30.0):
    qualified = dp.read_qualified(board(qual=QUAL))
    sources, cal = dp.read_sources([SRC_EV]), dp.read_calendar(CAL_EV, [])
    k = K(ev_mode="on", ev_upside_min=live_limit)
    plan = dp.decide(qualified, sources, cal, lots(), 33125.0, 2, k)
    return plan, qualified, sources, cal, k


def trial_labels(plan):
    return {c["symbol"]: [x for x in c["labels"] if x.startswith("[observe] trial ")]
            for c in plan["picks"] + plan["pipeline"]}


# ----------------------------------------------------------------------------- U1
def test_u1_the_knob(monkeypatch):
    assert dp.knobs()["trial"] == "off"
    for word, want in (("observe", "observe"), (" Observe ", "observe"), ("on", "off"), ("enforce", "off")):
        monkeypatch.setenv("TFB_PLAN_TRIAL", word)
        assert dp.knobs()["trial"] == want, word
    assert dp.TRIAL_LIMITS == (15, 30)


# ----------------------------------------------------------------------------- U2
def test_u2_the_plan_at_fifteen_and_at_thirty():
    plan, qualified, sources, cal, k = inputs()
    before = ([c["symbol"] for c in plan["picks"]], [c["symbol"] for c in plan["pipeline"]],
              [(c["qty"], c["stop"], c["zone_high"]) for c in plan["picks"]], copy.deepcopy(qualified))
    assert before[0] == ["ITRN.US"]                                          # the live plan at 30 %: one name
    got = dp.trial_arms(plan, qualified, sources, cal, lots(), 33125.0, 2, k)
    assert got == {15: 3, 30: 1}
    labels = trial_labels(plan)
    assert [x.split(":")[0] for x in labels["ITRN.US"]] == ["[observe] trial 15", "[observe] trial 30"]
    assert [x.split(":")[0] for x in labels["NMM.US"]] == ["[observe] trial 15"]     # +28 %: in the 15 % arm only
    assert sum(1 for v in labels.values() for x in v if x.startswith("[observe] trial 15")) == 3
    assert labels["ZTO.US"] == []                                           # +6 %: in neither
    # the plan itself is as it was: picks, order, sizes; the engine's list is not touched
    assert ([c["symbol"] for c in plan["picks"]], [c["symbol"] for c in plan["pipeline"]],
            [(c["qty"], c["stop"], c["zone_high"]) for c in plan["picks"]], qualified) == before
    # the 30 % arm is the live plan's own pick when the live limit is 30
    pick = plan["picks"][0]
    assert labels["ITRN.US"][1] == "[observe] trial 30: %d share(s), limit %s, stop %s" % (
        pick["qty"], dp._plain(pick["zone_high"]), dp._plain(pick["stop"]))
    # the labels are frozen with the cut: they are in the ledger's row
    rows = dp.ledger_rows(plan, "2026-11-10", "2026-11-10 10:00", "r", "VERIFIED")
    lab = dp.LEDGER_HEADERS.index("Labels")
    assert sum("[observe] trial 15" in r[lab] for r in rows) == 3 and sum("[observe] trial 30" in r[lab] for r in rows) == 1


# ----------------------------------------------------------------------------- U3
def test_u3_the_trial_is_labelled_before_the_second_source_adds_its_pick(monkeypatch):
    """The list is in neither arm: what the trial sees of the plan has no purchase of the rebound list yet."""
    from tests.test_daily_plan_v1270_state import FALLING, QUAL3
    from tests.test_daily_plan_v1310_rebound import SRC as MORE
    from tests.test_daily_plan_v1310_rebound import on, page
    from tests.test_daily_plan import NOW, Sheet, board, book
    on(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    monkeypatch.setenv("TFB_PLAN_TRIAL", "observe")
    seen, arms = [], dp.trial_arms
    monkeypatch.setattr(dp, "trial_arms", lambda plan, *a, **k: (seen.append([p["rank"] for p in plan["picks"]]), arms(plan, *a, **k))[1])
    b = book(Top_10_Investments=Sheet(board(qual=QUAL3[1:])), Global_Markets=Sheet(MORE), Rebound_Watch=Sheet(page()))
    assert dp.main([], book=b, now=NOW, regime=FALLING) == 0
    assert seen == [[]] and [r[5] for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"] == [901]


def test_u3_the_limits_are_the_registrations():
    for live in (15.0, 30.0, 45.0):                                         # whatever the live limit is
        plan, qualified, sources, cal, k = inputs(live)
        assert dp.trial_arms(plan, qualified, sources, cal, lots(), 33125.0, 2, k) == {15: 3, 30: 1}, live
    # the evidence rule is enforced in both passes even when the live plan only observes it
    plan, qualified, sources, cal, k = inputs()
    k = dict(k, ev_mode="observe")
    plan = dp.decide(qualified, sources, cal, lots(), 33125.0, 2, k)
    assert dp.trial_arms(plan, qualified, sources, cal, lots(), 33125.0, 2, k) == {15: 3, 30: 1}
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert 'kt = dict(k, ev_mode="on", ev_upside_min=float(lim), trial="off", rebound="off")' in src
    assert dp._plain(86.4200) == "86.42" and dp._plain(1234.5) == "1234.5" and dp._plain(90) == "90"


# ----------------------------------------------------------------------------- U4
def test_u4_a_failed_pass_costs_nothing(monkeypatch):
    plan, qualified, sources, cal, k = inputs()
    picks = [c["symbol"] for c in plan["picks"]]
    real = dp.decide

    def flaky(q, s, c, lo, cash, mps, kk, prior_picks=()):
        if kk["ev_upside_min"] == 15:
            raise RuntimeError("boom")
        return real(q, s, c, lo, cash, mps, kk, prior_picks=prior_picks)
    monkeypatch.setattr(dp, "decide", flaky)
    assert dp.trial_arms(plan, qualified, sources, cal, lots(), 33125.0, 2, k) == {15: -1, 30: 1}
    assert [c["symbol"] for c in plan["picks"]] == picks
    assert not any(x.startswith("[observe] trial 15") for v in trial_labels(plan).values() for x in v)


# ----------------------------------------------------------------------------- U5
def _row(sym, labels, kind="PIPELINE", day="2026-11-03", status=""):
    return {"plan_date": day, "cut_at": day + " 09:00", "cut_quality": "VERIFIED", "kind": kind, "rank": 1,
            "symbol": sym, "ccy": "USD", "entry": 100.0, "zone_low": 99.0, "zone_high": 101.0,
            "qty": 10 if kind == "PICK" else None, "stop": 92.0 if kind == "PICK" else None, "labels": labels,
            "status": status, "status_reason": "", "status_at": ""}


def test_u5_the_label_is_the_paper_books_contract():
    plan, qualified, sources, cal, k = inputs()
    dp.trial_arms(plan, qualified, sources, cal, lots(), 33125.0, 2, k)
    for labs in trial_labels(plan).values():                                 # every label the plan writes is read
        for lab in labs:
            m = pb.TRIAL_RE.search(lab)
            assert m and m.group(1) in pb.TRIAL_ARM_OF and int(m.group(2)) > 0, lab
            assert pb.num(m.group(4)) < pb.num(m.group(3)), lab              # the stop is under the limit
    both = "x · [observe] trial 15: 12 share(s), limit 101.5, stop 93.25 · [observe] trial 30: 8 share(s), limit 101.5, stop 93.25"
    only15 = "[observe] trial 15: 40 share(s), limit 50.5, stop 46"
    o = pb.arm_orders([_row("AAA.US", both, kind="PICK", status="INVALIDATED"), _row("CCC.US", only15),
                       _row("AAA.US", both)], 8.0)                           # the same name on a second row: once
    assert [(x["symbol"], x["qty"], x["limit"], x["stop"], x["why"]) for x in o["L"]] == [
        ("AAA.US", 12, 101.5, 93.25, ""), ("CCC.US", 40, 50.5, 46.0, "")]
    assert [(x["symbol"], x["qty"]) for x in o["M"]] == [("AAA.US", 8)]
    assert o["A"][0]["why"].startswith("not ordered: INVALIDATED")           # the plan's status is the plan's alone
    bad = pb.arm_orders([_row("AAA.US", "[observe] trial 15: 0 share(s), limit 10, stop 9"),
                         _row("BBB.US", "[observe] trial 30: 5 share(s), limit 10, stop 11")], 8.0)
    assert bad["L"][0]["why"] == bad["M"][0]["why"] == "not ordered: the label has no shares, limit or stop"
    assert pb.arm_orders([_row("AAA.US", "[observe] trial 45: 5 share(s), limit 10, stop 9")], 8.0)["L"] == []
    assert "OR STRPOS(IFNULL(labels, ''), '[observe] trial ') > 0" in pb.sql_plans("p.d")


# ----------------------------------------------------------------------------- U6
def test_u6_the_arms_are_simulated_like_a():
    t = {"SPY": spy_flat(), "AAA.US": {d: bar(100, 101, 99, 100) for d in SESSIONS},
         "CCC.US": {d: bar(50, 50.5, 49.5, 50) for d in SESSIONS}}
    bars = pb.Bars(bars_rows(t))
    lab = "[observe] trial 15: 10 share(s), limit 101, stop 92 · [observe] trial 30: 10 share(s), limit 101, stop 92"
    orders = pb.arm_orders([_row("AAA.US", lab, kind="PICK", status="OPEN"),
                            _row("CCC.US", "[observe] trial 15: 20 share(s), limit 50.5, stop 46")], 8.0)
    res = pb.run_arms(orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0, extra=pb.TRIAL_ARMS)["arms"]
    assert set(pb.TRIAL_ARMS) <= set(res) and "L" not in pb.run_arms(
        orders, bars, [], D(2026, 11, 2), 100000.0, 7.5, 21, 10.0)["arms"]   # without `extra`: the book of 1.7.0
    assert [o["fill"] for o in res["L"]["orders"]] == [100, 50] and [o["fill"] for o in res["M"]["orders"]] == [100]
    a, m = res["A"]["orders"][0], res["M"]["orders"][0]
    assert (m["fill"], m["shares"], m["cost_sar"]) == (a["fill"], a["shares"], a["cost_sar"])   # the same order as A's
    assert res["M"]["values"] == res["A"]["values"]
    inv = res["L"]["invested"]
    assert inv[SESSIONS[0]] == 0.0                                           # the start: all cash
    want = (10 * 100 + 20 * 50) * 3.75 / res["L"]["values"][SESSIONS[1]]
    assert inv[SESSIONS[1]] == pytest.approx(want) and 0 < inv[SESSIONS[1]] < res["L"]["invested"][SESSIONS[1]] + 1
    assert res["M"]["invested"][SESSIONS[1]] < inv[SESSIONS[1]]              # M holds one name, L two


# ----------------------------------------------------------------------------- U7
def test_u7_the_registered_interval():
    rng = random.Random(7)
    up = [0.05 + rng.uniform(-0.04, 0.04) for _ in range(120)]              # always above zero, no period
    lo, hi = pb.trial_interval(up)
    assert 0 < lo < sum(up) / len(up) < hi
    assert pb.trial_interval(up) == (lo, hi)                                 # a fixed seed: the same record, the same
    down = [-x for x in up]
    lo2, hi2 = pb.trial_interval(down)
    assert lo2 < hi2 < 0
    mixed = [rng.gauss(0.0, 0.5) for _ in range(120)]
    lo3, hi3 = pb.trial_interval(mixed)
    assert lo3 < 0 < hi3
    assert pb.trial_interval([0.1] * 19) is None and pb.trial_interval([0.1] * 20) == (pytest.approx(0.1),) * 2
    assert (pb.TRIAL_BLOCK, pb.TRIAL_RESAMPLES, pb.TRIAL_SEED) == (10, 10000, 20261208)


# ----------------------------------------------------------------------------- U8
def _book(n, step_l, step_m, closed=(0, 0), dip_m=0.0):
    days = [D(2027, 1, 1) + dt.timedelta(days=i) for i in range(n + 1)]
    vl, vm = {days[0]: 100000.0}, {days[0]: 100000.0}
    for i, d in enumerate(days[1:], 1):
        vl[d] = vl[days[i - 1]] * (1 + step_l(i) / 100.0)
        vm[d] = vm[days[i - 1]] * (1 + step_m(i) / 100.0)
    if dip_m:
        vm[days[1]] *= (1 - dip_m / 100.0)                                   # one deep day early in M
    done = lambda k: [{"fill": 1.0, "exit": 1.0, "pl_sar": 1.0, "result": "x"}] * k  # noqa: E731
    inv = {d: 0.5 for d in days}
    return {"start": days[0], "sessions": days,
            "arms": {"L": {"values": vl, "orders": done(closed[0]), "invested": inv},
                     "M": {"values": vm, "orders": done(closed[1]), "invested": {d: 0.25 for d in days}}}}


def test_u8_the_reading_in_the_registrations_words():
    r1, r2 = random.Random(11), random.Random(13)
    noise = [r1.uniform(-0.03, 0.03) for _ in range(600)]
    half = [abs(r2.gauss(0.0, 0.5)) for _ in range(150)]
    wide = half + [-x for x in half]                                         # as many days up as down, in no order
    r2.shuffle(wide)
    wob = lambda i: noise[i]                                                 # noqa: E731 - a small wobble, no period
    t = pb.trial_stats(_book(30, lambda i: 0.0, lambda i: 0.1), 100000.0)
    assert t["sessions"] == 30 and t["reading"] == "collecting (30 of 120 sessions for the first look)"
    assert t["interval"] is None and t["mean_diff"] == pytest.approx(0.1)
    assert (t["invested"]["L"], t["invested"]["M"]) == (pytest.approx(50.0), pytest.approx(25.0))
    t = pb.trial_stats(_book(120, lambda i: 0.0, lambda i: 0.1 + wob(i), closed=(40, 40)), 100000.0)
    assert t["reading"] == "first look only, no judgement (120 of 240 sessions; closed trades L 40, M 40 of 30)"
    assert t["interval"] is not None                                         # shown from the first look
    t = pb.trial_stats(_book(240, lambda i: 0.0, lambda i: 0.1 + wob(i), closed=(40, 12)), 100000.0)
    assert t["reading"].startswith("first look only, no judgement (240 of 240 sessions; closed trades L 40, M 12")
    once = " (judged once, on the 240 sessions to 2027-08-29; later sessions do not change it)"
    ahead = pb.trial_stats(_book(240, lambda i: 0.0, lambda i: 0.1 + wob(i), closed=(30, 30)), 100000.0)
    assert ahead["reading"] == ("30 % ahead: the whole interval is above zero and its largest fall is within the "
                                "limit" + once)
    assert ahead["judged_at"] == D(2027, 1, 1) + dt.timedelta(days=240)
    behind = pb.trial_stats(_book(240, lambda i: 0.1 + wob(i), lambda i: 0.0, closed=(30, 30)), 100000.0)
    assert behind["reading"] == "15 % ahead: the whole interval is under zero" + once
    flat = pb.trial_stats(_book(240, lambda i: 0.0, lambda i: wide[i], closed=(30, 30)), 100000.0)
    assert flat["reading"] == "not decided: the interval holds zero - no limit is changed and none is fitted" + once
    deep = pb.trial_stats(_book(240, lambda i: 0.0, lambda i: 0.1 + wob(i), closed=(30, 30), dip_m=5.0), 100000.0)
    assert deep["reading"].startswith("not decided: 30 % is ahead by the interval, but its largest fall is ")
    assert "points deeper than 15 %'s (limit 2)" in deep["reading"] and deep["reading"].endswith(once)
    # Codex P2 on #1219: the judgement is made once. M leads for 240 sessions, then trails badly to session 500 -
    # the whole record would read "15 % ahead"; the registered judgement stays the one of session 240
    turn = _book(500, lambda i: 0.0, lambda i: (0.1 + wob(i)) if i <= 240 else (-0.4 + wob(i % 250)), closed=(30, 30))
    t = pb.trial_stats(turn, 100000.0)
    assert t["sessions"] == 500 and t["mean_diff"] < 0                       # the whole record, shown as it is
    assert t["reading"].startswith("30 % ahead:") and t["reading"].endswith(once)
    assert t["interval"] == ahead["interval"] and t["interval"][0] > 0       # the judgement's own interval
    # the endpoint is the first session with BOTH conditions: the trades of M close only by session 300
    late = _book(320, lambda i: 0.0, lambda i: 0.1 + wob(i), closed=(30, 0))
    days = late["sessions"]
    late["arms"]["M"]["orders"] = [{"fill": 1.0, "exit": 1.0, "exit_date": days[10 * (j + 1)], "pl_sar": 1.0,
                                    "result": "x"} for j in range(30)]       # the 30th closes on session 300
    t = pb.trial_stats(late, 100000.0)
    assert t["judged_at"] == days[300] and "judged once, on the 300 sessions to %s" % days[300].isoformat() in t["reading"]
    late["arms"]["M"]["orders"] = late["arms"]["M"]["orders"][:29]           # 29 closed: still no judgement
    assert pb.trial_stats(late, 100000.0)["reading"].startswith("first look only, no judgement (320 of 240 sessions")
    empty = pb.trial_stats({"arms": {}}, 100000.0)
    assert empty["sessions"] == 0 and empty["reading"].startswith("collecting (0 of 120")
    assert pb.daily_changes({D(2027, 1, 1): 100.0, D(2027, 1, 2): 101.0}) == {D(2027, 1, 2): pytest.approx(1.0)}


# ----------------------------------------------------------------------------- U9
def test_u9_page_archive_constants_workflows_pins_lane():
    bk = _book(30, lambda i: 0.0, lambda i: 0.1)
    bk["arms"].update({"A": {"values": bk["arms"]["M"]["values"], "orders": []},
                       "D": {"values": bk["arms"]["L"]["values"], "orders": [], "open": 1}})
    full = {"start": bk["start"], "sessions": bk["sessions"], "arms": {a: {"values": {}, "orders": []} for a in pb.ARMS}}
    page = pb.page_rows(full, None, 100000.0, "2027-02-01 10:00", (1.99, "default"), 21, 8.0, 10.0, 0, [], book_t=bk)
    first = [r[0] for r in page if r and isinstance(r[0], str)]
    head = [x for x in first if "THE UPSIDE TRIAL - the plan at an analyst upside of 15 % (L) and of 30 % (M)" in x]
    assert len(head) == 1 and "registered 8 Dec 2026" in head[0]
    assert pb.ARM_NAME["L"] in first and pb.ARM_NAME["M"] in first
    row = [r for r in page if r and r[0] == "M (30 %) less L (15 %)"][0]
    assert row[1] == 30 and row[2] == "+0.1000" and row[3] == "from 120 sessions" and row[4:6] == ["50.0", "25.0"]
    assert row[10] == "collecting (30 of 120 sessions for the first look)"
    said = [x for x in first if x.startswith("Registered before the first trial day")][0]
    for words in ("Every session counts, a day of one name or of none included", "A first look after 120 sessions",
                  "the judgement is made once", "240 sessions and 30 closed trades in each arm",
                  "later sessions do not change it", "at most 2 points deeper",
                  "no limit is changed and no other limit is fitted on this record"):
        assert words in said, words
    none = pb.page_rows(full, None, 100000.0, "2027-02-01 10:00", (1.99, "default"), 21, 8.0, 10.0, 0, [])
    assert not any("THE UPSIDE TRIAL" in str(r[0]) for r in none if r)       # no label yet: no section
    assert pb.TRIAL_ARMS == ("L", "M") and not set(pb.TRIAL_ARMS) & set(pb.ARMS)   # in no other section
    assert (pb.TRIAL_LOOK, pb.TRIAL_FINAL, pb.TRIAL_MIN_TRADES, pb.TRIAL_DD_PP) == (120, 240, 30, 2.0)
    assert tuple(int(x) for x in pb.TRIAL_ARM_OF) == dp.TRIAL_LIMITS          # one registration, two scripts
    # the registration document states the same figures
    reg = (ROOT / "docs/evidence/TFB_Preregistration_Upside_Trial_15_vs_30_2026-12-08.md").read_text(encoding="utf-8")
    for words in ("120 sessions", "240 sessions", "30 closed trades", "10,000", "20261208", "blocks of 10 sessions",
                  "2 percentage points", "The judgement is made once", "later sessions do not change the judgement"):
        assert words in reg, words
    plan_wf = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = {}
    for job in yaml.safe_load(plan_wf)["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_TRIAL"] == "${{ vars.TFB_PLAN_TRIAL || 'observe' }}"
    assert "# VERSION 1.32.0 (2026-12-08)" in plan_wf and "# VERSION 1.31.0 (2026-12-08)" in plan_wf
    book_wf = (ROOT / ".github/workflows/paper_book.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.8.0 (2026-12-08)" in book_wf and "# VERSION 1.7.0 (2026-12-08)" in book_wf
    assert dp.__version__ in ("1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.35.0 (2026-12-08): THE UPSIDE TRIAL" in (dp.__doc__ or "")
    src = (ROOT / "scripts/paper_book.py").read_text(encoding="utf-8")
    assert src.isascii() and pb.__version__ in ("1.8.0", "1.9.0", "1.9.1") and "v1.8.0 (2026-12-08) - [TRIAL]" in src
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in pins and '("paper_book", "%s", "paper book")' % pb.__version__ in pins
    assert "tests/test_upside_trial.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
