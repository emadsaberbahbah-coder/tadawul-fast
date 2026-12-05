"""tests/test_decision_ledger_v110_stability.py - decision_ledger 1.1.0 [LABEL-STABILITY] (5 Dec 2026).

Owner, 4 Dec 22:59 Riyadh: a stock is bought reading INVEST and reads WATCH the same day or the next - why, and is
it solved? 1.1.0 puts on the Decision_Ledger page, every day, how long an INVEST label lasts, a shadow label
"INVEST on 2 of the last 3 days" beside it, why names left INVEST, and today's names with their days on the label.

  L1  the read: SELECT only, the ledger from the day asked, the page's tradable US names, one packed row a name
  L2  the parse: packed days, blanks, days that cannot be read, days outside the ledger's days, the snapshot times
  L3  label stability per ledger day: INVEST, still INVEST the next day and 3 days later, new names, the shadow label
  L4  why names left INVEST: the causes in their order, the last N days, back to INVEST
  L5  today's names: the label, the shadow label, k of 3 and of 5 days, the line at 70, a growth-score jump
  L6  when the snapshot was taken, against the US session (summer and winter time)
  L7  the page: first after the header, every table, the empty cases; without the part the 1.0.0 page is unchanged
  L8  the run: the fourth read and its first day, the log (counts only), the switch, a failed read
  L9  the workflow switch, the deployment pin, the CI lane

1.1.1 (5 Dec 2026, outside review findings 3 and 4): a growth score that rose is no longer an exit cause, a cause
that cannot be read is "unknown", and the shadow label ends at any other gate; the page and the run now count US
sessions - their tests are in tests/test_decision_ledger_v111_sessions.py. The tests here call the step functions on
ledger days, which they still accept.

Synthetic figures only. Run: pytest -q tests/test_decision_ledger_v110_stability.py
"""
from __future__ import annotations

import datetime as dt
import re
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import decision_ledger as dl  # noqa: E402
from tests.test_daily_plan import Book  # noqa: E402
from tests.test_decision_ledger import DS, PROJECT, SUMMARY, WRITES, Session, _Query, at  # noqa: E402

UTC = dt.timezone.utc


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


# ----------------------------------------------------------------------------- the synthetic ledger
# 8 ledger days, 27 Nov to 4 Dec 2026; each name's days: (action, overall, momentum, growth, price, first binding)
DAYS = ["2026-11-27", "2026-11-28", "2026-11-29", "2026-11-30", "2026-12-01", "2026-12-02", "2026-12-03",
        "2026-12-04"]
CAPS = ["2026-11-27T05:10:00Z", "2026-11-28T04:41:00Z", "2026-11-29T03:39:00Z", "2026-11-30T04:06:56Z", "",
        "2026-12-02T18:08:02Z", "2026-12-03T22:03:27Z", "2026-12-04T11:29:49Z"]
I, W, CG = "INVEST", "WATCH", "Conservative gate"
INV = "(investable)"
NAMES = {
    # always INVEST
    "AAA.US": ("Technology", [(I, 75, 60, 60, 100, INV)] * 8),
    # out on 30 Nov (the price fell, momentum cut 10), back on 1 Dec, out on 2 Dec (growth +12), back on 4 Dec
    "BBB.US": ("Financial Services", [
        (W, 68, 58, 40, 51, CG), (I, 71, 60, 40, 50, INV), (I, 71, 60, 40, 50, INV), (W, 66, 50, 40, 48, CG),
        (I, 70.5, 55, 40, 49, INV), (W, 69, 52, 52, 50, CG), (W, 69.5, 52, 52, 50, CG), (I, 71.5, 56, 75, 51, INV)]),
    # INVEST on 2 Dec only; out on 3 Dec on the line (the price fell, momentum cut 3, growth +5)
    "CCC.US": ("Energy", [(W, 66, 70, 50, 30, CG)] * 5 + [(I, 70.2, 70, 50, 30, INV), (W, 69.6, 67, 55, 29.9, CG),
                                                         (W, 69.0, 66, 55, 29.8, CG)]),
    # INVEST on 29 Nov and 1 Dec; another gate on 30 Nov; out of the tradable list on 2 and 3 Dec
    "DDD.US": ("Industrials", [(W, 64, 40, 30, 12, CG), (W, 65, 40, 30, 12, CG), (I, 70.1, 45, 30, 12.5, INV),
                               (W, 70.3, 46, 30, 12.6, "Engine neutral"), (I, 70.4, 46, 30, 12.7, INV), None, None,
                               (W, 66, 44, 30, 12.1, CG)]),
    # INVEST on 3 Dec; out on 4 Dec with the growth score 100 -> 18 (the fundamentals switched)
    "EEE.US": ("Real Estate", [(W, 63, 50, 18, 20, CG)] * 6 + [(I, 72, 52, 100, 20, INV), (W, 62.5, 52, 18, 21, CG)]),
    # INVEST on 2 and 3 Dec; out on 4 Dec on the line: the shadow label keeps it
    "FFF.US": ("Utilities", [(W, 67, 50, 30, 10, CG)] * 5 + [(I, 70.6, 50, 30, 10, INV), (I, 70.8, 50, 30, 10, INV),
                                                            (W, 69.0, 49, 30, 10, CG)]),
}


def pack(days):
    out = []
    for d, rec in zip(DAYS, days):
        if rec is None:
            continue
        out.append("|".join([d] + ["" if v is None else str(v) for v in rec]))
    return ";".join(out)


def rows(names=None, days=None, caps=None):
    names, days, caps = NAMES if names is None else names, DAYS if days is None else days, CAPS if caps is None else caps
    out = [{"kind": "day", "d": d, "cap": c, "symbol": "", "sector": "", "days": ""} for d, c in zip(days, caps)]
    out += [{"kind": "name", "d": "", "cap": "", "symbol": sym, "sector": sector, "days": pack(recs)}
            for sym, (sector, recs) in names.items()]
    return out


def parsed():
    return dl.parse_stability(rows())


# ----------------------------------------------------------------------------- L1
def test_l1_the_read():
    sql = dl.sql_stability(DS, D("2026-11-12"))
    assert re.match(r"^\s*(WITH|SELECT)\b", sql) and not WRITES.search(sql)
    frm = "FROM `%s.decision_ledger` WHERE cut_date >= DATE '2026-11-12' AND page = 'Global_Markets'" % DS
    assert sql.count(frm) == 2
    assert "AND market = 'US' AND tradable_us)" in sql                     # the names: the page's tradable US names
    assert "s AS (SELECT DISTINCT symbol FROM l WHERE action = 'INVEST')" in sql and "FROM l JOIN s USING (symbol) " \
        "GROUP BY symbol" in sql                                          # a name that read INVEST once, one row
    assert "MIN(captured_at)) AS cap" in sql and "GROUP BY cut_date" in sql   # the days: every day of the page
    assert "';' ORDER BY cut_date)" in sql
    assert "REPLACE(REPLACE(IFNULL(first_binding, ''), '|', '/'), ';', ',')" in sql
    for col in ("action", "overall_score", "momentum_score", "growth_score", "price"):
        assert "IFNULL(CAST(%s AS STRING), '')" % col in sql or col == "action"
    assert "IFNULL(action, '')" in sql and "ORDER BY cut_date DESC LIMIT 1)[OFFSET(0)]" in sql


# ----------------------------------------------------------------------------- L2
def test_l2_the_parse():
    days, names = parsed()
    assert [d for d, _ in days] == [D(d) for d in DAYS]
    assert days[0][1] == dt.datetime(2026, 11, 27, 5, 10, tzinfo=UTC) and days[4][1] is None   # no time: None
    assert set(names) == set(NAMES) and names["BBB.US"]["sector"] == "Financial Services"
    b = names["BBB.US"]["rows"]
    assert b[D("2026-11-30")] == {"action": "WATCH", "overall": 66.0, "momentum": 50.0, "growth": 40.0,
                                  "price": 48.0, "fb": "Conservative gate"}
    assert D("2026-12-02") not in names["DDD.US"]["rows"] and len(names["DDD.US"]["rows"]) == 6
    # blanks are None; a day that cannot be read, or that is short, is dropped; a day outside the ledger's days too
    got = dl.unpack("2026-12-01|invest||5||7|(investable);bad|INVEST|1|2|3|4|x;2026-12-02|INVEST|1|2;"
                    "2026-12-03|WATCH|60.5|1e+1|-3|0.5|Engine neutral (HOLD);2026-12-04|INVEST|1|2|3|4")
    assert got == {D("2026-12-01"): {"action": "INVEST", "overall": None, "momentum": 5.0, "growth": None,
                                     "price": 7.0, "fb": "(investable)"},
                   D("2026-12-03"): {"action": "WATCH", "overall": 60.5, "momentum": 10.0, "growth": -3.0,
                                     "price": 0.5, "fb": "Engine neutral (HOLD)"}}
    assert dl.unpack(None) == {} and dl.unpack("") == {}
    days2, names2 = dl.parse_stability([
        {"kind": "day", "d": "2026-12-02", "cap": "2026-12-02T18:08:02Z"}, {"kind": "day", "d": "nope", "cap": ""},
        {"kind": "day", "d": "2026-12-03", "cap": "2026-12-03 22:03:27"},   # no zone: UTC
        {"kind": "name", "symbol": "", "days": "2026-12-02|INVEST|1|1|1|1|x"},          # no symbol: dropped
        {"kind": "bind", "symbol": "ZZZ.US", "days": "2026-12-02|INVEST|1|1|1|1|x"},    # another kind: dropped
        {"kind": "name", "symbol": "QQQ.US", "sector": "", "days": "2026-12-01|INVEST|1|1|1|1|x;"
                                                                    "2026-12-03|INVEST|1|1|1|1|x"}])
    assert days2 == [(D("2026-12-02"), dt.datetime(2026, 12, 2, 18, 8, 2, tzinfo=UTC)),
                     (D("2026-12-03"), dt.datetime(2026, 12, 3, 22, 3, 27, tzinfo=UTC))]
    assert list(names2) == ["QQQ.US"] and list(names2["QQQ.US"]["rows"]) == [D("2026-12-03")]   # 1 Dec: no day
    assert dl.parse_stability(None) == ([], {})


# ----------------------------------------------------------------------------- L3
def test_l3_label_stability_per_day():
    days, names = parsed()
    st = dl.stability(days, names)
    assert [r["d"] for r in st] == [D(d) for d in reversed(DAYS)]          # newest first
    by = {r["d"].isoformat(): r for r in st}
    assert [by[d]["invest"] for d in DAYS] == [1, 2, 3, 1, 3, 3, 3, 2]
    assert [by[d]["new"] for d in DAYS] == [None, 1, 1, 0, 2, 2, 1, 1]
    assert [by[d]["next"] for d in DAYS] == [(1, 1), (2, 2), (1, 3), (1, 1), (1, 3), (2, 3), (1, 3), None]
    assert [by[d]["ahead"] for d in DAYS] == [(1, 1), (2, 2), (1, 3), (1, 1), (2, 3), None, None, None]
    assert [by[d]["shadow"] for d in DAYS] == [None, None, 2, 2, 3, 1, 2, 2]
    assert [by[d]["shadow_next"] for d in DAYS] == [None, None, (2, 2), (2, 2), (1, 3), (1, 1), (2, 2), None]
    assert [by[d]["shadow_ahead"] for d in DAYS] == [None, None, (1, 2), (1, 2), (1, 3), None, None, None]
    assert by["2026-12-04"]["cap"] == dt.datetime(2026, 12, 4, 11, 29, 49, tzinfo=UTC)
    assert dl.pooled(st, "next") == (9, 16) and dl.pooled(st, "ahead") == (7, 10)
    assert dl.pooled(st, "shadow_next") == (8, 10) and dl.pooled(st, "shadow_ahead") == (3, 7)
    # the last `show` days only; the days before still count for the shadow label and "new"
    three = dl.stability(days, names, show=3)
    assert [r["d"] for r in three] == [D("2026-12-04"), D("2026-12-03"), D("2026-12-02")]
    assert three[2]["shadow"] == 1 and three[2]["new"] == 2 and three[2]["next"] == (2, 3)
    assert dl.stability([], {}) == [] and dl.pooled([], "next") == (0, 0)
    # a day without an INVEST name: nothing to keep, shown as "-"
    one = dl.stability([(D("2026-12-01"), None), (D("2026-12-02"), None)], {})
    assert one[1]["next"] == (0, 0) and dl._kn(one[1]["next"]) == "-" and dl._kn(None) == "not yet"
    assert dl._kn((2, 3)) == "2 of 3" and dl._kn((2, 3), True) == "2 of 3 (67%)"


# ----------------------------------------------------------------------------- L4
def test_l4_why_names_left_invest():
    days, names = parsed()
    out = dl.exits(days, names)
    assert [(r["d"].isoformat(), r["symbol"], r["cause"]) for r in out] == [
        ("2026-12-04", "EEE.US", "growth"), ("2026-12-04", "FFF.US", "line"), ("2026-12-03", "CCC.US", "line"),
        ("2026-12-02", "BBB.US", "line"), ("2026-12-02", "DDD.US", "other"), ("2026-11-30", "BBB.US", "momentum"),
        ("2026-11-30", "DDD.US", "other")]                                     # 1.1.1: BBB's growth ROSE 12
    back = {(r["d"].isoformat(), r["symbol"]): r["back"] for r in out}
    assert back[("2026-12-02", "BBB.US")] == D("2026-12-04") and back[("2026-11-30", "BBB.US")] == D("2026-12-01")
    assert back[("2026-11-30", "DDD.US")] == D("2026-12-01") and back[("2026-12-02", "DDD.US")] is None
    assert back[("2026-12-04", "EEE.US")] is None
    gone = next(r for r in out if r["symbol"] == "DDD.US" and r["d"] == D("2026-12-02"))
    assert gone["after"] is None and gone["before"]["price"] == 12.7             # left the tradable list
    # the last N ledger days: the day the label stopped
    assert [(r["d"].isoformat(), r["symbol"]) for r in dl.exits(days, names, last=3)] == [
        ("2026-12-04", "EEE.US"), ("2026-12-04", "FFF.US"), ("2026-12-03", "CCC.US"), ("2026-12-02", "BBB.US"),
        ("2026-12-02", "DDD.US")]
    assert dl.exits([], {}) == [] and dl.exits(days[:1], names) == []


@pytest.mark.parametrize("before, after, cause", [
    ({"price": 50, "momentum": 60, "growth": 40}, None, "other"),                                  # left the list
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": "Engine neutral", "price": 40, "momentum": 10}, "other"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 49.99, "momentum": 55, "growth": 40},
     "momentum"),                                                                                  # a cut of exactly 5
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 49.99, "momentum": 55.01, "growth": 40},
     "line"),                                                                                      # a cut under 5
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 50, "momentum": 40, "growth": 40},
     "momentum_held"),                                                                             # the price held
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 55, "growth": 70},
     "momentum_held"),                                                                             # rose; and growth
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 55.01, "growth": 40}, "line"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 49, "momentum": 50, "growth": 70},
     "momentum"),                                                                                  # both: the first
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 48}, "line"),
    # 1.1.1: a growth score that rose cannot have held a name back
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 32}, "growth"),
    ({"price": 50, "momentum": 60, "growth": 40}, {"fb": CG, "price": 51, "momentum": 56, "growth": 47.99}, "line"),
    ({"price": None, "momentum": 60, "growth": None}, {"fb": CG, "price": 40, "momentum": 10, "growth": 90},
     "unknown"),                                                                                   # 1.1.1
    ({}, {"fb": CG}, "unknown"),
])
def test_l4_each_cause(before, after, cause):
    assert dl.exit_cause(before, after) == cause


# ----------------------------------------------------------------------------- L5
def test_l5_todays_names():
    days, names = parsed()
    got = dl.today_names(days, names)
    assert [r["symbol"] for r in got] == ["AAA.US", "BBB.US", "FFF.US"]   # INVEST by score, then the shadow's own
    a, b, f = got
    assert (a["invest"], a["shadow"], a["label"], a["k3"], a["k5"], a["overall"], a["vs_line"], a["jump"]) == \
        (True, True, "INVEST", (3, 3), (5, 5), 75.0, 5.0, None)
    assert (b["invest"], b["shadow"], b["k3"], b["k5"], b["vs_line"]) == (True, False, (1, 3), (2, 5), 1.5)
    assert b["jump"] == (52.0, 75.0, D("2026-12-04")) and b["sector"] == "Financial Services"
    assert (f["invest"], f["shadow"], f["label"], f["k3"], f["k5"], f["vs_line"], f["in_list"]) == \
        (False, True, "WATCH", (2, 3), (2, 5), -1.0, True)
    assert dl.today_names([], {}) == []
    # a jump older than the last 5 days does not count; 20 points exactly does; the largest is shown
    jumpy = {"JJJ.US": ("Energy", [(W, 60, 50, 10, 9, CG), (W, 60, 50, 90, 9, CG)] + [(I, 71, 50, 50, 9, INV)] * 3
                        + [(I, 71, 50, 70, 9, INV), (I, 71, 50, 70, 9, INV), (I, 71, 50, 45, 9, INV)])}
    d2, n2 = dl.parse_stability(rows(jumpy))
    assert dl.today_names(d2, n2)[0]["jump"] == (70.0, 45.0, D("2026-12-04"))   # -25 beats +20; 10 -> 90 too old
    flat = {"KKK.US": ("Energy", [(I, 71, 50, 50, 9, INV)] * 7 + [(I, 71, 50, 69.99, 9, INV)])}
    d3, n3 = dl.parse_stability(rows(flat))
    assert dl.today_names(d3, n3)[0]["jump"] is None                         # 19.99: no
    twenty = {"KKK.US": ("Energy", [(I, 71, 50, 50, 9, INV)] * 7 + [(I, 71, 50, 70, 9, INV)])}
    d3, n3 = dl.parse_stability(rows(twenty))
    assert dl.today_names(d3, n3)[0]["jump"] == (50.0, 70.0, D("2026-12-04"))   # 20 exactly: yes
    early = {"OLD.US": ("Energy", [(I, 71, 50, 50, 9, INV)] * 3 + [(I, 71, 50, 90, 9, INV)] * 5)}
    d3, n3 = dl.parse_stability(rows(early))
    assert dl.today_names(d3, n3)[0]["jump"] is None                         # 29 Nov -> 30 Nov: 6 days back
    # a name the 2-of-3 count keeps that left the tradable list today: 1.1.1 - not on the shadow label, shown as held
    left = {"LLL.US": ("Energy", [(W, 60, 50, 50, 9, CG)] * 5 + [(I, 71, 50, 50, 9, INV)] * 2 + [None])}
    d4, n4 = dl.parse_stability(rows(left))
    row = dl.today_names(d4, n4)[0]
    assert (row["invest"], row["shadow"], row["vetoed"], row["in_list"], row["overall"], row["vs_line"],
            row["label"]) == (False, False, True, False, None, None, "")
    # with fewer than 5 days, k of the days there are
    d5, n5 = dl.parse_stability(rows({"AAA.US": NAMES["AAA.US"]}, DAYS[:2], CAPS[:2]))
    assert dl.today_names(d5, n5)[0]["k5"] == (2, 2) and dl.today_names(d5, n5)[0]["shadow"] is False


# ----------------------------------------------------------------------------- L6
@pytest.mark.parametrize("stamp, shown", [
    ("2026-12-04T11:29:49Z", "Fri 14:29, before the US open"),
    ("2026-12-04T14:29:00Z", "Fri 17:29, before the US open"),             # 09:29 in New York
    ("2026-12-04T14:30:00Z", "Fri 17:30, during the US session"),          # 09:30
    ("2026-12-02T18:08:02Z", "Wed 21:08, during the US session"),
    ("2026-12-02T20:59:00Z", "Wed 23:59, during the US session"),
    ("2026-12-02T21:00:00Z", "Thu 00:00, after the US close"),             # 16:00
    ("2026-12-03T22:03:27Z", "Fri 01:03, after the US close"),
    ("2026-12-05T04:12:57Z", "Sat 07:12, after the US close"),             # Friday 23:12 in New York
    ("2026-11-29T03:39:00Z", "Sun 06:39, weekend in New York"),
    ("2026-07-15T13:45:00Z", "Wed 16:45, during the US session"),          # summer time: 09:45 in New York
    ("2026-01-14T13:45:00Z", "Wed 16:45, before the US open"),             # winter time: 08:45
])
def test_l6_when_the_snapshot_was_taken(stamp, shown):
    assert dl.snapshot_when(dl._stamp(stamp)) == shown


def test_l6_unknown_time():
    assert dl.snapshot_when(None) == "unknown" and dl._stamp("") is None and dl._stamp("later") is None


# ----------------------------------------------------------------------------- L7
def _page(stab):
    from tests.test_decision_ledger import SUMMARY as summary  # noqa: PLC0415
    days, binds = dl.parse_summary(summary)
    return dl.page_rows(days, binds, "2026-12-05 09:00", {"held": 34, "first": "2026-10-31", "last": "2026-12-04",
                                                         "froze": 1}, stab)


def _stab():
    days, names = parsed()
    return {"stats": dl.stability(days, names), "exits": dl.exits(days, names), "today": dl.today_names(days, names)}


def test_l7_the_page_without_the_part():
    without = _page(None)
    from tests.test_decision_ledger import SUMMARY as summary  # noqa: PLC0415
    days, binds = dl.parse_summary(summary)
    old = dl.page_rows(days, binds, "2026-12-05 09:00", {"held": 34, "first": "2026-10-31", "last": "2026-12-04",
                                                        "froze": 1})
    assert without == old and not [r for r in old if "LABEL STABILITY" in str(r[0])]   # 1.0.0's page, unchanged
    assert all(len(r) == dl.WIDTH == 9 for r in _page(_stab()))        # the page and its parts: tests/..._v111_...


# ----------------------------------------------------------------------------- L8
class _StabQuery(_Query):
    def __init__(self, stab=None, **kw):
        super().__init__(**kw)
        self.stab = rows() if stab is None else stab

    def __call__(self, session, project, location, sql):
        if "'day' AS kind" in sql:
            assert (project, location) == (PROJECT, "US") and not WRITES.search(sql)
            self.sql.append(sql)
            if self.error and len(self.sql) >= self.error[0]:
                raise self.error[1]
            return list(self.stab)
        return super().__call__(session, project, location, sql)


def test_l8_the_switch_and_a_failed_read(monkeypatch, capsys):
    monkeypatch.setenv("TFB_DECISION_LEDGER_STABILITY", "off")
    b, q = Book({}), _StabQuery()
    assert dl.run_once(False, book=b, session=Session(), query=q, now=at("2026-12-04")) == 0
    assert len(q.sql) == 3 and not [r for r in b.tabs["Decision_Ledger"].values if "LABEL STABILITY" in str(r[0])]
    assert "STABILITY" not in capsys.readouterr().out
    for word in ("on", "", "yes", "ON"):
        monkeypatch.setenv("TFB_DECISION_LEDGER_STABILITY", word)
        assert dl.stability_on()
    for word in ("off", "0", "false", "no", " OFF "):
        monkeypatch.setenv("TFB_DECISION_LEDGER_STABILITY", word)
        assert not dl.stability_on()
    monkeypatch.delenv("TFB_DECISION_LEDGER_STABILITY")
    assert dl.stability_on()
    # the fourth read fails: the run fails and the previous page stays (as any other read)
    b = Book({"Decision_Ledger": __import__("tests.test_daily_plan", fromlist=["Sheet"]).Sheet([["old"]])})
    q = _StabQuery(error=(4, RuntimeError("HTTP 403")))
    assert dl.run_once(False, book=b, session=Session(), query=q, now=at("2026-12-04")) == 2 and len(q.sql) == 4
    assert b.tabs["Decision_Ledger"].values == [["old"]]
    assert "ERROR: RuntimeError: HTTP 403; nothing written" in capsys.readouterr().out
    # a dry run reads it and writes nothing
    q = _StabQuery()
    assert dl.run_once(True, book=b, session=Session(), query=q, now=at("2026-12-04")) == 0 and len(q.sql) == 4
    assert b.tabs["Decision_Ledger"].values == [["old"]] and "STABILITY the last 4 US session(s)" in \
        capsys.readouterr().out                                              # 1.1.1: 8 ledger days, 4 sessions


# ----------------------------------------------------------------------------- L9
def test_l9_workflow_pin_and_lane():
    wf = yaml.safe_load((ROOT / ".github/workflows/decision_ledger.yml").read_text(encoding="utf-8"))
    env = {}
    for step in wf["jobs"]["ledger"]["steps"]:
        env.update(step.get("env") or {})
    assert env["TFB_DECISION_LEDGER_STABILITY"] == "${{ vars.TFB_DECISION_LEDGER_STABILITY || 'on' }}"
    assert tuple(int(x) for x in dl.__version__.split(".")) >= (1, 1, 0) and dl.LEDGER_VERSION == "1.0.0"
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("decision_ledger", "%s", "decision ledger")' % dl.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_decision_ledger.py \\\n            tests/test_decision_ledger_v110_stability.py \\\n" in ci
    assert SUMMARY                                                          # the 1.0.0 fixtures are shared
