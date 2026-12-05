"""tests/test_decision_ledger_v111_sessions.py - decision_ledger 1.1.1 [SESSIONS-AND-VETOES] (5 Dec 2026).

Outside review by ChatGPT, 5 Dec 2026, findings 3, 4 and 5: the label-stability part counted snapshot days (weekends
and holidays included), its 2-of-3 shadow label could keep a name another gate held that day, a growth score that
ROSE counted as an exit cause, a missing score read "on the line", and the snapshot's quotes were not always the
close. 1.1.1 counts US sessions, ends the shadow label at any other gate, reads only a growth fall as a cause, calls
a cause it cannot read "unknown", and shows where each session's quotes were taken.

  S1  the NYSE calendar: sessions, holidays, 1 p.m. closes, summer and winter time, the session a snapshot reads
  S2  the session view: one step a session (its last snapshot after the close), replays, gaps, days without a time
  S3  label stability on sessions, the shadow label and the names another gate held
  S4  the exit causes: a growth fall only, "unknown" for a missing figure
  S5  the label without a new session (replays), and where the quotes were taken
  S6  today's names, with the names another gate holds
  S7  the page
  S8  the run: the read from 40 days back, the log (counts only)
  S9  version, pin, lane

Synthetic figures only. Run: pytest -q tests/test_decision_ledger_v111_sessions.py
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import decision_ledger as dl  # noqa: E402
from tests.test_daily_plan import Book  # noqa: E402
from tests.test_decision_ledger import DS, PROJECT, SUMMARY, WRITES, Session, at  # noqa: E402
from tests.test_decision_ledger_v110_stability import CG, INV, NAMES, I, W, _StabQuery, rows  # noqa: E402

UTC = dt.timezone.utc
EN = "Engine neutral"


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for k in ("TFB_DECISION_LEDGER", "TFB_DECISION_LEDGER_STABILITY", "TFB_BQ_LOCATION"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("TFB_BQ_PROJECT", PROJECT)
    monkeypatch.setenv("TFB_BQ_DATASET", "tfb_archive")
    monkeypatch.setenv("GITHUB_RUN_ID", "4711")
    monkeypatch.setattr(dl, "_SLEEP", lambda s: None)


def D(s):
    return dt.date.fromisoformat(s)


def T(s):
    return dl._stamp(s)


# the 1.1.0 fixture's 8 ledger days, 27 Nov to 4 Dec, with the median quote time of each day's snapshot
QUOTES = ["2026-11-25T19:50:00Z", "2026-11-27T20:00:00Z", "2026-11-28T19:49:14Z", "2026-11-29T19:51:21Z", "",
          "2026-12-02T11:43:58Z", "2026-12-03T19:49:59Z", "2026-12-04T03:49:08Z"]


def qrows(names=None):
    out = rows(names)
    for r, q in zip(out, QUOTES):
        r["quote"] = q
    return out


def view(names=None):
    quotes = {}
    days, nm = dl.parse_stability(qrows(names), quotes)
    return (days, nm, quotes) + tuple(dl.session_view(days, nm, quotes))


def stab(names=None):
    days, nm, quotes, steps, sn, info, unplaced, gaps = view(names)
    return {"stats": dl.stability(steps, sn), "exits": dl.exits(steps, sn), "today": dl.today_names(steps, sn),
            "extra": {"replays": dl.replays(info, nm), "gaps": gaps, "unplaced": unplaced,
                      "notes": {i["session"]: dl.quote_note(i["session"], i["quote"]) for i in info}}}


# ----------------------------------------------------------------------------- S1
@pytest.mark.parametrize("d, ok", [
    ("2026-12-04", True), ("2026-12-05", False), ("2026-12-06", False),       # Friday; the weekend
    ("2026-11-26", False), ("2026-11-27", True), ("2026-12-24", True), ("2026-12-25", False),
    ("2026-07-03", False), ("2026-06-19", False), ("2026-04-03", False),      # observed, Juneteenth, Good Friday
    ("2027-03-26", False), ("2027-06-18", False), ("2027-07-05", False), ("2027-12-24", False), ("2027-11-26", True),
    ("2028-01-03", True), ("2028-07-04", True),                                # after the calendar: weekdays only
])
def test_s1_the_sessions(d, ok):
    assert dl.us_session(D(d)) is ok


def test_s1_the_closes_and_the_session_a_snapshot_reads():
    assert dl.us_close(D("2026-12-03")).astimezone(UTC) == dt.datetime(2026, 12, 3, 21, 0, tzinfo=UTC)       # EST
    assert dl.us_close(D("2026-07-15")).astimezone(UTC) == dt.datetime(2026, 7, 15, 20, 0, tzinfo=UTC)       # EDT
    assert dl.us_close(D("2026-11-27")).astimezone(UTC) == dt.datetime(2026, 11, 27, 18, 0, tzinfo=UTC)      # 1 p.m.
    assert dl.us_close(D("2027-11-26")).astimezone(UTC) == dt.datetime(2027, 11, 26, 18, 0, tzinfo=UTC)
    for cap, sd in (("2026-12-04T11:29:49Z", "2026-12-03"),   # before Friday's open: Thursday's session
                    ("2026-12-03T21:00:00Z", "2026-12-03"),   # the close itself
                    ("2026-12-03T20:59:59Z", "2026-12-02"),   # a second before it: the day before
                    ("2026-12-02T18:08:02Z", "2026-12-01"),   # during a session: the last one closed
                    ("2026-11-28T04:41:18Z", "2026-11-27"),   # after the 1 p.m. close
                    ("2026-11-27T17:59:00Z", "2026-11-25"),   # before it: Thanksgiving is no session
                    ("2026-11-27T18:00:00Z", "2026-11-27"),
                    ("2026-11-26T12:00:00Z", "2026-11-25"),
                    ("2026-11-29T03:39:40Z", "2026-11-27"),   # the weekend
                    ("2026-11-30T04:06:56Z", "2026-11-27"),   # Sunday night in New York
                    ("2026-07-06T20:00:00Z", "2026-07-06"),   # summer time: 16:00 New York
                    ("2026-07-06T19:59:00Z", "2026-07-02"),   # Friday 3 July observed, then the weekend
                    ("2028-01-03T22:00:00Z", "2028-01-03")):
        assert dl.session_of(T(cap)) == D(sd), cap
    assert dl.session_of(None) is None


# ----------------------------------------------------------------------------- S2
def test_s2_one_step_a_session():
    days, nm, quotes, steps, sn, info, unplaced, gaps = view()
    assert steps == [(D("2026-11-25"), T("2026-11-27T05:10:00Z")), (D("2026-11-27"), T("2026-11-30T04:06:56Z")),
                     (D("2026-12-01"), T("2026-12-02T18:08:02Z")), (D("2026-12-03"), T("2026-12-04T11:29:49Z"))]
    # the session's snapshot is the last one after its close; the others are replays, in the order they were taken
    assert [(i["session"], i["day"], i["days"]) for i in info] == [
        (D("2026-11-25"), D("2026-11-27"), [D("2026-11-27")]),
        (D("2026-11-27"), D("2026-11-30"), [D("2026-11-28"), D("2026-11-29"), D("2026-11-30")]),
        (D("2026-12-01"), D("2026-12-02"), [D("2026-12-02")]),
        (D("2026-12-03"), D("2026-12-04"), [D("2026-12-03"), D("2026-12-04")])]
    assert unplaced == [D("2026-12-01")]                                       # no snapshot time: not placed
    assert gaps == [D("2026-11-30"), D("2026-12-02")]                          # sessions with no snapshot
    assert info[0]["quote"] == T("2026-11-25T19:50:00Z") and info[3]["quote"] == T("2026-12-04T03:49:08Z")
    # the names' rows are keyed by session, from the session's snapshot
    b = sn["BBB.US"]["rows"]
    assert sorted(b) == [D("2026-11-25"), D("2026-11-27"), D("2026-12-01"), D("2026-12-03")]
    assert b[D("2026-11-27")] == nm["BBB.US"]["rows"][D("2026-11-30")] and b[D("2026-12-03")]["action"] == "INVEST"
    assert D("2026-12-01") not in sn["DDD.US"]["rows"]                        # out of the list on 2 Dec
    assert sn["BBB.US"]["sector"] == "Financial Services"
    # a snapshot taken later in time but on an earlier ledger day still wins the session (the order is the time)
    late = [(D("2026-12-03"), T("2026-12-04T12:00:00Z")), (D("2026-12-04"), T("2026-12-04T11:00:00Z"))]
    got = dl.session_view(late, {})
    assert got[0] == [(D("2026-12-03"), T("2026-12-04T12:00:00Z"))] and got[2][0]["days"] == [D("2026-12-04"),
                                                                                                 D("2026-12-03")]
    assert dl.session_view([], {}) == ([], {}, [], [], [])


# ----------------------------------------------------------------------------- S3
def test_s3_label_stability_on_sessions():
    st = stab()["stats"]
    assert [r["d"] for r in st] == [D("2026-12-03"), D("2026-12-01"), D("2026-11-27"), D("2026-11-25")]
    by = {r["d"].isoformat(): r for r in st}
    order = ["2026-11-25", "2026-11-27", "2026-12-01", "2026-12-03"]
    assert [by[d]["invest"] for d in order] == [1, 1, 3, 2]                   # EEE's INVEST was a replay day
    assert [by[d]["new"] for d in order] == [None, 0, 2, 1]
    assert [by[d]["next"] for d in order] == [(1, 1), (1, 1), (1, 3), None]
    assert [by[d]["ahead"] for d in order] == [(1, 1), None, None, None]
    assert [by[d]["shadow"] for d in order] == [None, None, 1, 1]
    assert [by[d]["vetoed"] for d in order] == [None, None, 0, 0]
    assert [by[d]["shadow_next"] for d in order] == [None, None, (1, 1), None]
    assert dl.pooled(st, "next") == (3, 5) and dl.pooled(st, "ahead") == (1, 1)


# a name INVEST in two sessions that another gate holds in the third; one that left the list; one held by the line
VETO = {
    "AAA.US": NAMES["AAA.US"],
    "VVV.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 3 + [(I, 71, 50, 50, 9, INV)] + [(W, 70, 50, 50, 9, CG)]
               + [(I, 71, 50, 50, 9, INV), (I, 71, 50, 50, 9, INV), (W, 71, 50, 50, 9, EN)]),
    "GGG.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 3 + [(I, 71, 50, 50, 9, INV)] + [(W, 70, 50, 50, 9, CG)]
               + [(I, 71, 50, 50, 9, INV), (I, 71, 50, 50, 9, INV), None]),
    "LLL.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 3 + [(I, 71, 50, 50, 9, INV)] + [(W, 70, 50, 50, 9, CG)]
               + [(I, 71, 50, 50, 9, INV), (I, 71, 50, 50, 9, INV), (W, 69.5, 50, 50, 9, CG)]),
}


def test_s3_another_gate_ends_the_shadow_label():
    st = stab(VETO)["stats"]
    last = st[0]
    assert last["d"] == D("2026-12-03") and last["invest"] == 1                # AAA
    # sessions 27 Nov, 1 Dec, 3 Dec: V, G and L read INVEST on 27 Nov and 1 Dec - 2 of 3 each
    assert last["shadow"] == 2 and last["vetoed"] == 2                        # AAA and L; V (a gate) and G (gone) not
    assert st[1]["shadow"] == 4 and st[1]["vetoed"] == 0
    # the 1.1.0 count (no gate) would have kept all four
    days, nm, quotes, steps, sn, info, unplaced, gaps = view(VETO)
    inv = [dl._invest(sn, d) for d, _ in steps]
    assert dl._shadow(inv, 3) == {"AAA.US", "VVV.US", "GGG.US", "LLL.US"} == dl._counted(inv, 3)
    assert dl._shadow(inv, 3, dl._free(sn, steps[3][0])) == {"AAA.US", "LLL.US"}
    assert dl._shadow(inv, 1, set()) is None and dl._shadow(inv, 3, set()) == set()


# ----------------------------------------------------------------------------- S4
@pytest.mark.parametrize("before, after, cause", [
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 48}, "line"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 70}, "line"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 32}, "growth"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 32.01}, "line"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 0}, "growth"),
    ({"price": None, "momentum": 60, "growth": None}, {"fb": CG, "price": 40, "momentum": 10, "growth": 90}, "unknown"),
    ({"price": None, "momentum": 60, "growth": 40}, {"fb": CG, "price": 40, "momentum": 10, "growth": 30}, "growth"),
    ({"price": 50, "momentum": 60, "growth": None}, {"fb": CG, "price": 49, "momentum": 59, "growth": 30}, "unknown"),
    ({"price": 50, "momentum": None, "growth": 40}, {"fb": CG, "price": 49, "momentum": 10, "growth": 40}, "unknown"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": None, "momentum": 59, "growth": 40}, "unknown"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 49, "momentum": 50, "growth": None}, "momentum"),
    ({}, {"fb": CG}, "unknown"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 50, "momentum": 59, "growth": 40}, "line"),
    ({}, {"fb": EN}, "other"), ({}, None, "other"),
])
def test_s4_the_exit_causes(before, after, cause):
    assert dl.exit_cause(before, after) == cause


def test_s4_the_causes_in_their_order():
    assert [k for k, _ in dl.CAUSES] == ["momentum", "momentum_held", "growth", "line", "unknown", "other"]
    assert dict(dl.CAUSES)["growth"] == "The growth score fell 8 points or more"
    assert dict(dl.CAUSES)["unknown"].startswith("Unknown: ")
    out = stab()["exits"]
    assert [(r["d"].isoformat(), r["symbol"], r["cause"]) for r in out] == [
        ("2026-12-03", "CCC.US", "line"), ("2026-12-03", "FFF.US", "line")]   # CCC's growth rose 5: not a cause


# ----------------------------------------------------------------------------- S5
def test_s5_the_label_without_a_new_session():
    days, nm, quotes, steps, sn, info, unplaced, gaps = view()
    rep = dl.replays(info, nm)
    # 3 Dec: BBB came in (growth 52 -> 75, price 50 -> 51), EEE left (100 -> 18, 20 -> 21), FFF left (no move)
    # 27 Nov: DDD came in on 29 Nov (price 12 -> 12.5) and left on 30 Nov (12.5 -> 12.6), BBB left on 30 Nov (50 -> 48)
    assert rep == [{"session": D("2026-12-03"), "days": 2, "changes": 3, "entered": 1, "left": 2, "growth": 2,
                    "price": 2},
                   {"session": D("2026-11-27"), "days": 3, "changes": 3, "entered": 1, "left": 2, "growth": 0,
                    "price": 3}]
    # a name that leaves the tradable list on a replay counts as leaving INVEST; one that comes in with no figures too
    gone = {"QQQ.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 6 + [(I, 71, 50, 50, 9, INV), None])}
    d2, n2, q2, s2, sn2, info2, u2, g2 = view(gone)
    assert dl.replays(info2, n2)[0] == {"session": D("2026-12-03"), "days": 2, "changes": 1, "entered": 0, "left": 1,
                                        "growth": 0, "price": 0}
    assert dl.replays([], {}) == [] and dl.replays(info2[:1], n2) == []          # a session read once: nothing
    # a growth move of 8 exactly counts; under it does not; a price move under 0.05% does not
    edge = {"EDG.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 6 + [(I, 71, 50, 50, 10, INV),
                                                                 (W, 69, 50, 42, 10.004, CG)]),
            "EDH.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 6 + [(I, 71, 50, 50, 10, INV),
                                                                 (W, 69, 50, 42.01, 10.006, CG)])}
    d3, n3, q3, s3, sn3, info3, u3, g3 = view(edge)
    assert dl.replays(info3, n3)[0] == {"session": D("2026-12-03"), "days": 2, "changes": 2, "entered": 0, "left": 2,
                                        "growth": 1, "price": 1}


@pytest.mark.parametrize("sd, quote, note", [
    ("2026-12-03", "2026-12-04T03:49:08Z", "quotes after the close"),
    ("2026-12-03", "2026-12-03T21:00:00Z", "quotes after the close"),                 # the close itself
    ("2026-12-03", "2026-12-03T20:59:00Z", "quotes from 15:59 New York, before the close"),
    ("2026-11-10", "2026-11-10T19:51:37Z", "quotes from 14:51 New York, before the close"),
    ("2026-11-27", "2026-11-27T17:30:00Z", "quotes from 12:30 New York, before the close"),   # the 1 p.m. close
    ("2026-11-27", "2026-11-27T18:05:00Z", "quotes after the close"),
    ("2026-12-01", "2026-11-30T19:50:00Z", "quotes from Mon 14:50 New York, before the session"),
    ("2026-12-01", "", "quote time unknown"),
])
def test_s5_where_the_quotes_were_taken(sd, quote, note):
    assert dl.quote_note(D(sd), T(quote)) == note


# ----------------------------------------------------------------------------- S6
def test_s6_todays_names():
    got = stab()["today"]
    assert [(r["symbol"], r["invest"], r["shadow"], r["vetoed"], r["k3"], r["k5"]) for r in got] == [
        ("AAA.US", True, True, False, (3, 3), (4, 4)), ("BBB.US", True, False, False, (1, 3), (1, 4))]
    assert got[1]["jump"] == (52.0, 75.0, D("2026-12-03"))                    # 1 Dec -> 3 Dec sessions
    v = {r["symbol"]: r for r in stab(VETO)["today"]}
    assert set(v) == {"AAA.US", "VVV.US", "GGG.US", "LLL.US"}
    assert (v["VVV.US"]["shadow"], v["VVV.US"]["vetoed"], v["VVV.US"]["fb"], v["VVV.US"]["in_list"]) == \
        (False, True, EN, True)
    assert (v["GGG.US"]["shadow"], v["GGG.US"]["vetoed"], v["GGG.US"]["in_list"]) == (False, True, False)
    assert (v["LLL.US"]["shadow"], v["LLL.US"]["vetoed"], v["LLL.US"]["fb"]) == (True, False, CG)


# ----------------------------------------------------------------------------- S7
def _page(s):
    days, binds = dl.parse_summary(SUMMARY)
    return dl.page_rows(days, binds, "2026-12-05 09:00", {"held": 34, "first": "2026-10-31", "last": "2026-12-04",
                                                         "froze": 1}, s)


def test_s7_the_page():
    p = _page(stab())
    assert all(len(r) == dl.WIDTH == 9 for r in p)
    cut = [[c for c in r if c != ""] for r in p]
    assert cut[4] == ["LABEL STABILITY - the tradable US names of the Global_Markets page, the last 4 US sessions (a "
                      "session's snapshot is the last one taken after its close). OBSERVE ONLY: the shadow label "
                      "decides nothing; it shows what a label decided over 3 sessions would have kept."]
    assert cut[5] == ["US session", "Snapshot used (Riyadh), and its quotes", "INVEST",
                      "Still INVEST the next session", "Still INVEST 3 sessions later",
                      "Shadow label: INVEST on 2 of the last 3 sessions, no other gate that session",
                      "Shadow label still on the next session", "Shadow label still on 3 sessions later",
                      "New to INVEST that session"]
    assert p[6] == ["2026-12-03 Thu", "Fri 14:29, before the US open; quotes after the close", 2, "not yet",
                    "not yet", 1, "not yet", "not yet", 1]
    assert p[8] == ["2026-11-27 Fri", "Mon 07:06, weekend in New York; quotes after the close", 1, "1 of 1",
                    "not yet", "-", "not yet", "not yet", 0]
    assert p[9] == ["2026-11-25 Wed", "Fri 08:10, before the US open; quotes from 14:50 New York, before the close",
                    1, "1 of 1", "1 of 1", "-", "not yet", "not yet", ""]
    assert p[10] == ["All 4 sessions", "", 7, "3 of 5 (60%)", "1 of 1 (100%)", 2, "1 of 1 (100%)", "-", 3]
    assert cut[11] == ["Sessions read with quotes taken before the close: 1 of 4 - their label was decided on "
                       "prices that were not the session's close."]
    assert cut[12] == ["US sessions without a snapshot (the next session with one is used): 2026-11-30, 2026-12-02"]
    assert cut[13] == ["Ledger days without a snapshot time, left out: 2026-12-01"]
    assert cut[15] == ["THE LABEL WITHOUT A NEW SESSION - the same US session read again (a weekend, a holiday, a "
                       "second snapshot): 6 label change(s) on 2 session(s), 2 of them with the growth score moving "
                       "8 points or more, 5 with another price"]
    assert cut[16] == ["US session", "Snapshots of it", "Label changes", "Came to INVEST", "Left INVEST",
                       "With the growth score moving 8+", "With another price"]
    assert cut[17] == ["2026-12-03 Thu", 2, 3, 1, 2, 2, 2] and cut[18] == ["2026-11-27 Fri", 3, 3, 1, 2, 0, 3]
    i = cut.index(["WHY NAMES LEFT INVEST - the last 4 US sessions, from 2026-11-25 (the cause is read in this "
                   "order)"])
    assert [cut[i + 2 + k] for k in range(6)] == [
        ["The price fell and the momentum score was cut by 5 points or more", 0],
        ["The momentum score was cut by 5 points or more while the price held or rose", 0],
        ["The growth score fell 8 points or more", 0],
        ["On the line: the Conservative gate held it, with none of the above", 2],
        ["Unknown: a score or the price needed to read the cause is missing", 0],
        ["Other: another gate held it, or it left the tradable list", 0]]
    assert cut[i + 8][0] == "Session it stopped"
    assert p[i + 9] == ["2026-12-03", "CCC.US", "On the line", "70.2 -> 69.0", "-0.7", "70.0 -> 66.0", "50.0 -> 55.0",
                        "Conservative gate", "not since"]
    k = cut.index(["TODAY'S INVESTABLE NAMES, US session 2026-12-03, and the names only the shadow label would "
                   "keep"])
    assert cut[k + 1][3:6] == ["Shadow label (2 of 3 sessions)", "INVEST on the last 3 sessions",
                               "INVEST on the last 5 sessions"]
    assert p[k + 2] == ["AAA.US", "Technology", "INVEST", "yes", "3 of 3", "4 of 4", "75.0", "+5.0", "no"]
    assert p[k + 3] == ["BBB.US", "Financial Services", "INVEST", "no", "1 of 3", "1 of 4", "71.5", "+1.5",
                        "yes: 52.0 -> 75.0 on 2026-12-03"]
    assert cut[k + 4][0].startswith("How to read the label stability: a step is one US session")
    assert cut[k + 5] == [] and cut[k + 6][0].startswith("US names an account can trade")   # the 1.0.0 page


def test_s7_the_page_with_gates_and_the_empty_cases():
    p = [[c for c in r if c != ""] for r in _page(stab(VETO))]
    row = next(r for r in p if r and r[0] == "2026-12-03 Thu")
    assert row[5] == "2 (2 held by another gate)"
    total = next(r for r in p if r and r[0] == "All 4 sessions")
    assert total[4] == "6 (2 held by another gate)"                          # 4 on 1 Dec, 2 on 3 Dec
    assert ["VVV.US", "Energy", "WATCH", "no: Engine neutral", "2 of 3", "2 of 4", "71.0", "+1.0", "no"] in p
    assert ["GGG.US", "Energy", "not in the tradable list today", "no: not in the tradable list", "2 of 3",
            "2 of 4", "no"] in p
    assert ["LLL.US", "Energy", "WATCH", "yes", "2 of 3", "2 of 4", "69.5", "-0.5", "no"] in p
    # no quotes before the close, no gap, no day without a time, no replay: none of those lines
    one = {"stats": dl.stability([(D("2026-12-03"), T("2026-12-04T03:00:00Z"))], {}), "exits": [], "today": [],
           "extra": {"replays": [], "gaps": [], "unplaced": [], "notes": {D("2026-12-03"): "quotes after the close"}}}
    q = [[c for c in r if c != ""] for r in _page(one)]
    assert not [r for r in q if r and str(r[0]).startswith(("Sessions read with", "US sessions without",
                                                            "Ledger days without"))]
    assert ["THE LABEL WITHOUT A NEW SESSION - the same US session read again (a weekend, a holiday, a second "
            "snapshot): 0 label change(s) on 0 session(s), 0 of them with the growth score moving 8 points or more, "
            "0 with another price"] in q
    assert ["US session", "Snapshots of it", "Label changes", "Came to INVEST", "Left INVEST",
            "With the growth score moving 8+", "With another price"] not in q
    assert ["none on either label"] in q
    empty = [[c for c in r if c != ""] for r in _page({"stats": [], "exits": [], "today": []})]
    assert empty[5] == ["no US session to read yet"]
    # stale quotes (from before the session) are not the close either; a replay of the oldest session shown counts
    stale = dict(one, extra=dict(one["extra"], notes={D("2026-12-03"): "quotes from Wed 14:50 New York, before the "
                                                                       "session"},
                                 replays=[{"session": D("2026-12-03"), "days": 2, "changes": 1, "entered": 1,
                                           "left": 0, "growth": 1, "price": 0}]))
    q = [[c for c in r if c != ""] for r in _page(stale)]
    assert ["Sessions read with quotes taken before the close: 1 of 1 - their label was decided on prices that were "
            "not the session's close."] in q
    assert any(str(r[0]).startswith("THE LABEL WITHOUT A NEW SESSION") and ": 1 label change(s) on 1 session(s), 1 "
               "of them" in r[0] for r in q if r)
    # a replay older than the sessions shown is left out of the part
    old = dict(one, extra=dict(one["extra"], replays=[{"session": D("2026-11-27"), "days": 3, "changes": 4,
                                                        "entered": 2, "left": 2, "growth": 1, "price": 0}]))
    q = [[c for c in r if c != ""] for r in _page(old)]
    assert any(str(r[0]).startswith("THE LABEL WITHOUT A NEW SESSION") and ": 0 label change(s) on 0 session(s)"
               in r[0] for r in q if r)


# ----------------------------------------------------------------------------- S8
class _Q(_StabQuery):
    def __init__(self, **kw):
        super().__init__(stab=qrows(), **kw)


def test_s8_the_run(capsys):
    s, b, q = Session(), Book({}), _Q()
    assert dl.run_once(False, book=b, session=s, query=q, now=at("2026-12-04", 13)) == 0
    assert len(q.sql) == 4 and q.sql[3] == dl.sql_stability(DS, D("2026-10-31"))   # 40 days back, not before day 1
    assert "APPROX_QUANTILES(IF(market = 'US' AND tradable_us, price_at, NULL), 2)[OFFSET(1)]" in q.sql[3]
    got = [[c for c in r if c != ""] for r in b.tabs["Decision_Ledger"].values]
    assert got[3][0].startswith("LABEL STABILITY - the tradable US names of the Global_Markets page, the last 4 US")
    assert ["2026-12-03 Thu", 2, 3, 1, 2, 2, 2] in got
    out = capsys.readouterr().out
    assert ("STABILITY the last 4 US session(s) to 2026-12-03: still INVEST the next session 3 of 5, 3 sessions "
            "later 1 of 1; shadow label (2 of 3 sessions, no other gate) 1 of 1 and 0 of 0, 0 name-session(s) held by "
            "another gate; label changes without a new session 6 (2 with the growth score moving 8+); quotes before "
            "the close on 1 session(s); sessions without a snapshot 2; left INVEST in the last 4 session(s): 2 "
            "(momentum 0, momentum_held 0, growth 0, line 2, unknown 0, other 0); the latest session: 2 INVEST, 0 "
            "only under the shadow label") in out
    assert not re.search(r"\b[A-Z]{1,5}\.(US|SR)\b", out) and "ERROR" not in out   # counts only, never a symbol
    # a longer ledger: the read starts 40 days before its last day
    span = [(D("2026-10-01") + dt.timedelta(days=i)).isoformat() for i in range(64)]   # 1 Oct to 3 Dec
    q = _Q(days=span, frozen=span)
    assert dl.run_once(True, book=Book({}), session=Session(), query=q, now=at("2026-12-04", 13)) == 0
    assert q.sql[3] == dl.sql_stability(DS, D("2026-10-24"))
    # the read's day rows: one per day, with its quote time
    sql = dl.sql_stability(DS, D("2026-11-12"))
    assert re.match(r"^\s*(WITH|SELECT)\b", sql) and not WRITES.search(sql)
    assert "'' AS days, IFNULL(FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', APPROX_QUANTILES(" in sql
    assert "), '') AS quote FROM" in sql and "';' ORDER BY cut_date), '' FROM l JOIN s USING (symbol)" in sql


def test_s8_the_shadow_only_names_in_the_log(capsys):
    q = _StabQuery(stab=[dict(r, quote="") for r in rows(VETO)])
    assert dl.run_once(True, book=Book({}), session=Session(), query=q, now=at("2026-12-04", 13)) == 0
    out = capsys.readouterr().out
    assert "2 name-session(s) held by another gate" in out
    assert "the latest session: 1 INVEST, 1 only under the shadow label" in out   # L; V and G held by a gate
    assert "quotes before the close on 0 session(s)" in out                      # no quote time: not counted


# ----------------------------------------------------------------------------- S9
def test_s9_version_pin_lane():
    assert dl.__version__ == "1.1.1" and dl.LEDGER_VERSION == "1.0.0"     # the page changes, the ledger's keys do not
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("decision_ledger", "1.1.1", "decision ledger")' in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("tests/test_decision_ledger_v110_stability.py \\\n            tests/test_decision_ledger_v111_sessions.py"
            " \\\n") in ci
    assert dl.US_HOLIDAYS >= {D("2026-11-26"), D("2026-12-25"), D("2027-12-24")} and len(dl.US_HOLIDAYS) == 20
    assert dl.US_EARLY == {D("2026-11-27"), D("2026-12-24"), D("2027-11-26")} and dl.READ_DAYS == 40
    assert dl.SOFT == ("(investable)", "Conservative gate")
