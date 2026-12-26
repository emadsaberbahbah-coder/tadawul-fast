#!/usr/bin/env python3
"""tests/test_market_regime.py - scripts/market_regime.py 1.0.0: the US market regime for the live plan.

  R1 classify(): the five labels, first match wins, on the archive's own figures for 29 Oct - 17 Nov 2026
  R2 the thresholds at the edge; a figure that is not known never matches
  R3 metrics(): the view's arithmetic (changes, 50-session average, 250-session high, sample volatility)
  R4 the rules here are the rules of sql/bigquery/77_v_market_regime.sql
  R5 read(): the last completed session, the VIX of that day, a stale or short history is not a read
  R6 the manifest pin and the CI lane
  R7 1.1.3 [NEWEST-SESSION]: the state of the last completed session or none - an empty row, the other host, and a quote that is no close
  R8 whatever rows are empty at whichever host: a state that is given is the one of the whole series
"""
from __future__ import annotations

import datetime as dt
import json
import math
import random
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import exit_plan as ep  # noqa: E402
from scripts import market_regime as mr  # noqa: E402
from tests.test_exit_plan import Resp, chart  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 11, 18, 6, 0, tzinfo=UTC)


def M(**over):
    m = {"r1": 0.1, "r5": 0.5, "r20": 1.0, "vs50": 1.0, "vol20": 12.0, "dd": -1.0, "vix": 16.0}
    m.update(over)
    return m


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(mr, "_SLEEP", lambda s: None)


# rows of v_market_regime as archived (date, r1, r5, vs50, dd, vix, label)
ARCHIVE = [("2026-10-29", -0.38, 0.71, 0.23, -1.25, 17.2, "calm"), ("2026-10-30", -1.77, -0.56, -1.53, -3.0, 19.4, "weak"),
           ("2026-11-04", 1.65, -0.71, -0.03, -1.58, 16.6, "weak"), ("2026-11-05", -4.41, -4.73, -4.36, -5.92, 28.2, "crash_day"),
           ("2026-11-06", 0.31, -2.7, -3.97, -5.62, 25.6, "stress"), ("2026-11-09", 2.37, 0.08, -1.65, -3.39, 19.9, "weak"),
           ("2026-11-16", -1.91, -1.69, -3.13, -5.02, 22.9, "weak"), ("2026-11-17", -1.01, -2.33, -4.02, -5.99, 25.5, "stress")]


@pytest.mark.parametrize("day,r1,r5,vs50,dd,vix,label", ARCHIVE)
def test_r1_the_archives_own_days(day, r1, r5, vs50, dd, vix, label):
    assert mr.classify(M(r1=r1, r5=r5, vs50=vs50, dd=dd, vix=vix)) == label, day


def test_r2_edges_and_unknown_figures():
    assert mr.classify(M(r1=-2.0)) == "crash_day" and mr.classify(M(r1=-1.99)) == "calm"
    assert mr.classify(M(r5=-3.0)) == "drawdown" and mr.classify(M(dd=-8.0)) == "drawdown"
    assert mr.classify(M(r5=-2.99, dd=-7.99)) == "calm"
    assert mr.classify(M(vix=25.0)) == "stress" and mr.classify(M(vol20=25.0)) == "stress"
    assert mr.classify(M(vix=24.99, vol20=24.99)) == "calm"
    assert mr.classify(M(vs50=-0.01)) == "weak" and mr.classify(M(vs50=0.0)) == "calm"
    assert mr.classify(M(r1=-3.0, r5=-5.0, vix=40.0, vs50=-9.0)) == "crash_day"       # first match wins
    assert mr.classify(M(r5=-5.0, vix=40.0, vs50=-9.0)) == "drawdown"
    none = {k: None for k in M()}
    assert mr.classify(none) == "calm"                                             # nothing known, nothing matches
    assert mr.classify(M(vix=None, vs50=-1.0)) == "weak"                           # an unread VIX is not stress
    assert mr.LABELS == ("crash_day", "drawdown", "stress", "weak", "calm")


def test_r3_metrics_are_the_views_arithmetic():
    closes = [100.0] * 255 + [110.0, 108.9]
    m = mr.metrics(closes, 21.5)
    assert round(m["r1"], 4) == -1.0 and round(m["r5"], 4) == 8.9 and round(m["r20"], 4) == 8.9
    assert round(m["vs50"], 4) == round((108.9 / ((100.0 * 48 + 110.0 + 108.9) / 50.0) - 1) * 100, 4)
    assert round(m["dd"], 4) == -1.0 and m["vix"] == 21.5                           # under the 250-session high 110
    rets = [0.0] * 18 + [0.1, -0.01]
    mu = sum(rets) / 20
    want = math.sqrt(sum((r - mu) ** 2 for r in rets) / 19) * math.sqrt(252) * 100   # sample deviation, annualised
    assert abs(m["vol20"] - want) < 1e-9
    short = mr.metrics([100.0, 101.0], None)
    assert short["r5"] is None and short["vs50"] is None and short["vol20"] is None and round(short["r1"], 6) == 1.0
    old_high = mr.metrics([200.0] + [100.0] * 250, None)                            # the high left the 250-session window
    assert round(old_high["dd"], 6) == 0.0


def test_r4_the_rules_are_the_sql_views():
    sql = (ROOT / "sql/bigquery/77_v_market_regime.sql").read_text(encoding="utf-8")
    for line in ("WHEN m.spy_r1_pct <= -2 THEN 'crash_day'",
                 "WHEN m.spy_r5_pct <= -3 OR m.spy_dd_from_high_pct <= -8 THEN 'drawdown'",
                 "WHEN m.vix_close >= 25 OR m.spy_vol20_pct >= 25 THEN 'stress'",
                 "WHEN m.spy_vs_50d_pct < 0 THEN 'weak'", "ELSE 'calm'",
                 "ROWS BETWEEN 49 PRECEDING AND CURRENT ROW", "ROWS BETWEEN 249 PRECEDING AND CURRENT ROW", "STDDEV_SAMP"):
        assert line in sql, line


def _days(n, end):
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= dt.timedelta(days=1)
    return out[::-1]


def _opener(series):
    def opener(req, timeout):
        sym = req.full_url.split("/chart/")[1].split("?")[0]
        if sym not in series:
            e = Exception("404")
            e.code = 404
            raise e
        days, closes = series[sym]
        ts = [int(dt.datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC).timestamp()) for d in days]
        return Resp(json.dumps(chart(ts, closes, closes, closes, closes, off=0)).encode())
    return opener


def test_r5_read():
    end = dt.date(2026, 11, 17)
    days = ep.sessions_to(end, 260)                                                 # 1.1.3: a state is read on the 250 sessions that end with it, every one
    spy = [700.0] * 258 + [690.0, 683.0]                                            # under its average, -1.0% on the day
    vix = [18.0] * 259 + [25.5]
    r = mr.read(NOW, _opener({"SPY": (days, spy), "%5EVIX": (days, vix)}))
    assert r["ok"] and r["date"] == end and r["label"] == "stress" and r["metrics"]["vix"] == 25.5
    assert r["text"].startswith("STRESS as of 2026-11-17 (S&P 500 fund -1.0% on the day, ") and "VIX 25.5" in r["text"]
    assert "under its 50-day average" in r["text"]
    # the VIX is the close of the SPY session, not a later one
    later = mr.read(NOW, _opener({"SPY": (days, spy), "%5EVIX": (days + [dt.date(2026, 11, 18)], vix + [40.0])}))
    assert later["metrics"]["vix"] == 25.5
    # a VIX series that ends before the SPY session is not carried forward (review of #1022): an old 30 is not today's
    behind = mr.read(NOW, _opener({"SPY": (days, spy), "%5EVIX": (days[:-1], [18.0] * 258 + [30.0])}))
    assert behind["metrics"]["vix"] is None and behind["label"] == "weak" and "VIX not read" in behind["text"]
    # no VIX read: the other rules still decide, and the text says so
    nov = mr.read(NOW, _opener({"SPY": (days, spy)}))
    assert nov["ok"] and nov["label"] == "weak" and "VIX not read" in nov["text"]
    calm = mr.read(NOW, _opener({"SPY": (days, [700.0] * 258 + [705.0, 707.0]), "%5EVIX": (days, [15.0] * 260)}))
    assert calm["label"] == "calm" and "over its 50-day average" in calm["text"]
    # not a read: too little history, an old last session, nothing answered
    assert mr.read(NOW, _opener({"SPY": (days[-30:], spy[-30:])})) == {
        "ok": False, "why": "S&P 500 fund history not read (30 sessions)"}
    stale = mr.read(NOW + dt.timedelta(days=30), _opener({"SPY": (days, spy)}))
    assert not stale["ok"] and "2026-11-17" in stale["why"]
    assert mr.read(NOW, _opener({}))["ok"] is False
    # 1.1.3: 249 of the 250, or a history without one of them, is no reading
    assert mr.read(NOW, _opener({"SPY": (days[-249:], spy[-249:])})) == {"ok": False, "why": "the S&P 500 fund has no close for the session of %s; the last one read is 2026-11-17" % days[-250]}
    assert mr.read(NOW, _opener({"SPY": (days[-250:], spy[-250:])}))["ok"]


def _at(*t):
    return dt.datetime(2026, *t, tzinfo=UTC)


TUE, MON = dt.date(2026, 12, 22), dt.date(2026, 12, 21)
CUT = _at(12, 23, 4, 43)                                                           # the cut of Wednesday, before that day's session
FULL = [700.0] * 298 + [690.0, 683.0]


def _hosts(*answers):
    """Each host's own answer: {symbol: (days, closes with None for an empty row, head)}; head = (price, time) of the last trade, or None.
    An answer of None: the host fails. opener.asked: what was asked, in order."""
    def opener(req, timeout):
        host, sym = req.full_url.split("/")[2], req.full_url.split("/chart/")[1].split("?")[0]
        opener.asked.append((mr.YAHOO_HOSTS.index(host), sym))
        said = answers[min(mr.YAHOO_HOSTS.index(host), len(answers) - 1)]
        if said is None:
            raise OSError("no answer")
        days, closes, head = said.get(sym) or ([], [], None)
        ts = [int(dt.datetime(d.year, d.month, d.day, 14, 30, tzinfo=UTC).timestamp()) for d in days]
        out = chart(ts, closes, closes, closes, closes)
        if head:
            out["chart"]["result"][0]["meta"].update(regularMarketPrice=head[0], regularMarketTime=int(head[1].timestamp()))
        return Resp(json.dumps(out).encode())
    opener.asked = []
    return opener


def _said(end, closes=None, empty=(), head=None, vix=16.0, vix_head=None):
    closes = list(closes or FULL)
    days = ep.sessions_to(end, len(closes))
    return {"SPY": (days, [None if d in empty else c for d, c in zip(days, closes)], head),
            "%5EVIX": (days[-3:], [15.0, 15.0, vix], vix_head)}


def test_r7_an_empty_row_of_the_newest_session_never_gives_the_day_before():
    whole = mr.read(CUT, _hosts(_said(TUE)))
    assert whole["ok"] and whole["date"] == TUE and whole["label"] == "weak"
    # the first host lacks it, the second does not
    ask = _hosts(_said(TUE, empty=[TUE]), _said(TUE))
    assert mr.read(CUT, ask) == whole and ask.asked == [(0, "SPY"), (1, "SPY"), (0, "%5EVIX")]
    assert mr.read(CUT, _hosts(None, _said(TUE))) == whole
    # neither has it: no state, and not Monday's. The price in the head of an answer is a quote, whatever its time: it stands for no close
    # (P1-1 of ChatGPT's review of 5fe4943f: "A lone metadata quote has no authority to establish the market state in this release")
    for head in (None, (683.0, _at(12, 22, 21, 0, 1)), (683.0, _at(12, 22, 23, 0)), (683.0, _at(12, 22, 20, 59)), (690.0, _at(12, 21, 21, 0)), (0.0, _at(12, 22, 21, 0)), (float("nan"), _at(12, 22, 21, 0))):
        assert mr.read(CUT, _hosts(_said(TUE, empty=[TUE], head=head))) == {
            "ok": False, "why": "the S&P 500 fund has no close for the session of 2026-12-22; the last one read is 2026-12-21"}, head
    # and where the other host has the bar, a quote of the first changes nothing of it
    assert mr.read(CUT, _hosts(_said(TUE, empty=[TUE], head=(701.0, _at(12, 22, 21, 0))), _said(TUE))) == whole
    assert "2026-12-22" in mr.read(_at(12, 23, 15, 0), _hosts(_said(TUE, empty=[TUE], head=(701.0, _at(12, 23, 14, 59)))))["why"]


def test_r7_a_missing_close_inside_the_history_and_the_exchanges_own_days():
    two = mr.read(CUT, _hosts(_said(TUE, empty=[MON, dt.date(2026, 12, 18)])))
    assert two == {"ok": False, "why": "the S&P 500 fund has no close for the session of 2026-12-21 and 1 earlier; the last one read is 2026-12-22"}
    old = ep.sessions_to(TUE, 251)[0]                                               # the 251st close back is read by no figure
    assert mr.read(CUT, _hosts(_said(TUE, empty=[old]))) == mr.read(CUT, _hosts(_said(TUE)))
    first = ep.sessions_to(TUE, 250)[0]                                             # the 250th is: the high may be there
    assert mr.read(CUT, _hosts(_said(TUE, empty=[first]))) == {"ok": False, "why": "the S&P 500 fund has no close for the session of %s; the last one read is 2026-12-22" % first}
    # half a session on 24 December, none on the 25th: the bar of 13:00 counts from 13:00 on, and until then the day before is the newest
    eve, day_before = dt.date(2026, 12, 24), dt.date(2026, 12, 23)
    for now, newest in ((_at(12, 24, 18, 30), eve), (_at(12, 25, 12, 0), eve), (_at(12, 28, 4, 30), eve), (_at(12, 24, 18, 0), eve), (_at(12, 24, 17, 59), day_before)):
        r = mr.read(now, _hosts(_said(eve)))
        assert r["ok"] and r["date"] == newest, (now, r)
    assert not mr.read(_at(12, 24, 18, 30), _hosts(_said(day_before)))["ok"]         # Wednesday's bars are not Thursday's state
    assert [mr.last_session(t) for t in (_at(12, 24, 17, 59), _at(12, 24, 18, 0), _at(12, 26, 12, 0), _at(12, 28, 20, 59), _at(12, 28, 21, 0))] == [
        day_before, eve, eve, eve, dt.date(2026, 12, 28)]


def test_r7_the_vix_of_that_session():
    end = [dt.date(2026, 12, 22)]
    gone = _said(TUE, vix=None)
    r = mr.read(CUT, _hosts(gone))
    assert r["ok"] and r["metrics"]["vix"] is None and "VIX not read" in r["text"]            # as before: the other rules decide, and the text says so
    # P1-2 of 5fe4943f: a quote of the index is no close of it either, at its own closing time or after it
    for at in (_at(12, 22, 21, 5), _at(12, 22, 21, 15), _at(12, 22, 23, 0)):
        assert mr.read(CUT, _hosts(_said(TUE, vix=None, vix_head=(26.0, at)))) == r
    ask = _hosts(gone, _said(TUE, vix=26.0))
    got = mr.read(CUT, ask)
    assert got["label"] == "stress" and got["date"] == end[0] and ask.asked == [(0, "SPY"), (0, "%5EVIX"), (1, "%5EVIX")]


@pytest.mark.parametrize("code", [404, 500, 503])
def test_r7_a_host_that_fails_leaves_the_other_one_to_answer(code):
    """P2 of 5fe4943f: "A first-host 404 prevents the second reading ... try the alternate host in both cases" - for the plan's reading; the registered reader of
    the exits is as it was."""
    from urllib.error import HTTPError  # noqa: PLC0415
    hosts = _hosts(_said(TUE))

    def opener(req, timeout):
        if mr.YAHOO_HOSTS[0] in req.full_url:
            raise HTTPError(req.full_url, code, "no bar", {}, None)
        return hosts(req, timeout)
    assert mr.read(CUT, opener) == mr.read(CUT, hosts) and mr.read(CUT, opener)["ok"]
    assert mr.read_states(CUT, opener)["ok"] is (code != 404)


def _adjusted(answer, holes=(), basis=700.0, none=False):
    """An opener over one host's answer in which SPY carries adjusted closes of `basis`, without those at the places `holes` (from the end), or none at all."""
    hosts = _hosts(answer)

    def opener(req, timeout):
        data = json.loads(hosts(req, timeout).read())
        if "/SPY?" in req.full_url:
            n = len(data["chart"]["result"][0]["timestamp"])
            prices = [None if n - i in holes else basis for i in range(n)]
            data["chart"]["result"][0]["indicators"]["adjclose"] = [{"adjclose": [None] * n if none else prices}]
        return Resp(json.dumps(data).encode())
    return opener


def test_r7_the_closes_of_a_state_stand_on_one_basis():
    """P1-3 of 5fe4943f: one adjusted close was missing, its unadjusted one stood in its place, and the state was another one."""
    raw = [703.0] * 299 + [700.0]
    whole = mr.read(CUT, _adjusted(_said(TUE, raw)))
    assert whole["ok"] and whole["label"] == "calm"
    for hole in (2, 50, 250):                                                       # inside the 250 sessions: no reading
        assert mr.read(CUT, _adjusted(_said(TUE, raw), holes=[hole])) == {"ok": False, "why": "the S&P 500 fund has 1 close(s) without the dividend adjustment that the others have (%s); the last one read is 2026-12-22" % ep.sessions_to(TUE, hole)[0]}
    assert mr.read(CUT, _adjusted(_said(TUE, raw), holes=[251, 300])) == whole      # before them: read by no figure
    bare = mr.read(CUT, _adjusted(_said(TUE, raw), none=True))                      # an answer without any adjusted close is on one basis, its own
    assert bare["ok"] and bare["label"] == "weak"
    assert mr.evidence_gap([], TUE) == "no close for the session of 2026-12-22 and 249 earlier" and mr.evidence_gap([(TUE,)], TUE, 1) == ""


def test_r7_outside_the_calendars_table_the_window_is_counted():
    far = dt.date(2028, 3, 1)                                                       # us_sessions' table ends with 2027
    days = [far - dt.timedelta(days=i) for i in range(260)][::-1]
    assert ep.sessions_to(far, 250) is None and mr.lost_sessions(days, far) == [] and mr.lost_sessions(days[-249:], far) == [far] == mr.lost_sessions(days[:-1], far)
    assert mr.evidence_gap([(d,) for d in days], far) == "" and mr.lost_sessions([], far, 1) == [far]


def test_r8_a_state_that_is_given_is_the_one_of_the_whole_series():
    rnd, given, held = random.Random(1), 0, 0
    days = ep.sessions_to(TUE, 300)
    for _ in range(300):
        closes, p = [], 700.0
        for i in range(300):
            p *= 1 + rnd.gauss(0, 0.004 if i < 280 else 0.012)
            closes.append(round(p, 2))
        vix = rnd.choice([15.0, 24.9, 25.0])
        truth = mr.read(CUT, _hosts(_said(TUE, closes, vix=vix)))
        answers, some = [], False
        for _host in mr.YAHOO_HOSTS:
            empty = [days[-1 - rnd.choice([0, 0, 1, 2, 5, 19, 48, 120, 249, 260])] for _ in range(rnd.choice([0, 1, 1, 2]))]
            head = rnd.choice([None, (closes[-1], _at(12, 22, 21, 0, 2)), (closes[-1] * 0.9, _at(12, 22, 19, 0)), (closes[-1] * 1.1, _at(12, 21, 21, 0))])
            answers.append(_said(TUE, closes, empty=empty, head=head, vix=rnd.choice([vix, None]), vix_head=rnd.choice([None, (vix, _at(12, 22, 21, 15))])))
            lost = {d for d in empty if d in days[-250:]}                                # a quote in the head restores none of them
            some = some or not lost
        r = mr.read(CUT, _hosts(*answers))
        assert r["ok"] is some, (r, answers)
        if not some:
            held += 1
            continue
        given += 1
        assert r["date"] == TUE and all(r["metrics"][k] == truth["metrics"][k] for k in truth["metrics"] if k != "vix")
        assert r["metrics"]["vix"] in (vix, None) and (r["metrics"]["vix"] is None or r == truth)
    assert given > 100 and held > 40


def _hours(hosts, said):
    """The answers of `hosts`, each host's VIX with the regular hours that `said` gives it: {host number: (start, end) | None for no hours at all}."""
    def opener(req, timeout):
        data = json.loads(hosts(req, timeout).read())
        times = said.get(mr.YAHOO_HOSTS.index(req.full_url.split("/")[2]))
        if "VIX" in req.full_url and times is not None:
            data["chart"]["result"][0]["meta"]["currentTradingPeriod"] = {"regular": {k: v.timestamp() for k, v in zip(("start", "end"), times) if v is not None}}
        return Resp(json.dumps(data).encode())
    return opener


LIVE = (_at(12, 22, 14, 30), _at(12, 22, 21, 15))                                  # the index's own hours of Tuesday: it ends 15 minutes after the exchange


def test_r9_what_an_answer_says_of_the_indexs_session():
    """index_open(): the hours end after the reading, on the wanted New York day. Hours of another day, hours without an end, or none, say nothing."""
    say = lambda end: {"chart": {"result": [{"meta": {"currentTradingPeriod": {"regular": {"end": end}}}}]}}  # noqa: E731
    now = _at(12, 22, 21, 6).timestamp()
    assert mr.index_open(say(_at(12, 22, 21, 15).timestamp()), now, TUE) and mr.index_open(say(str(int(_at(12, 22, 21, 15).timestamp()))), now, TUE)
    assert not mr.index_open(say(_at(12, 22, 21, 15).timestamp()), _at(12, 22, 21, 15).timestamp(), TUE)      # at its end it has ended
    assert not mr.index_open(say(_at(12, 21, 21, 15).timestamp()), now, TUE)       # yesterday's hours
    assert not mr.index_open(say(_at(12, 23, 21, 15).timestamp()), now, TUE)       # tomorrow's: the hours have moved on, and Tuesday's session is over
    assert not mr.index_open(say(_at(12, 22, 21, 15).timestamp()), now, MON)
    assert mr.index_open(say(_at(12, 23, 0, 30).timestamp()), now, TUE)            # the day is New York's: half past seven on Tuesday evening there
    for bad in (say(None), say("soon"), say(float("nan")), say(float("inf")), say(1e30), {}, {"chart": {"result": []}}, {"chart": None}, None, []):
        assert not mr.index_open(bad, now, TUE)


@pytest.mark.parametrize("first", ["open", "fails", "no bar"])
@pytest.mark.parametrize("other", [None, (None, _at(12, 22, 21, 15)), (_at(12, 21, 14, 30), _at(12, 21, 21, 15)), LIVE])
def test_r9_an_index_that_one_host_says_is_open_is_not_read_from_another(first, other):
    """P1 of a4db04a4: "once a host establishes that the wanted VIX session has not ended, that fact stands for the whole reading." Whichever host says
    so: the first one, with the other not asked any more; or the second one, after a first that failed or had no bar of the session."""
    calm = [700.0] * 250
    with_bar, without = _said(TUE, closes=calm, vix=26.0), _said(TUE, closes=calm, vix=None)
    hosts = {"open": _hosts(with_bar), "fails": _hosts(dict(with_bar, **{"%5EVIX": None}), with_bar), "no bar": _hosts(without, with_bar)}[first]
    if first == "fails":
        inner = hosts

        def hosts(req, timeout):                                              # the first host has no answer for the index
            if "VIX" in req.full_url and mr.YAHOO_HOSTS[0] in req.full_url:
                inner.asked.append((0, "%5EVIX"))
                raise OSError("no answer")
            return inner(req, timeout)
        hosts.asked = inner.asked
    said = {0: LIVE, 1: other} if first == "open" else {1: LIVE}
    got = mr.read(_at(12, 22, 21, 6), _hours(hosts, said))
    assert got["ok"] and got["label"] == "calm" and got["metrics"]["vix"] is None and "VIX not read" in got["text"]
    assert hosts.asked == [(0, "SPY"), (0, "%5EVIX")] + [(1, "%5EVIX")] * (first != "open")
    after = mr.read(_at(12, 22, 21, 16), _hours(hosts, said))                  # a minute after its end the same answers are a close
    assert after["label"] == "stress" and after["metrics"]["vix"] == 26.0


def test_r9_hours_that_have_moved_on_to_the_next_session_leave_the_close_a_close():
    """In the evening the provider names the hours of Wednesday. They end after the reading and are not Tuesday's: Tuesday's close is read."""
    calm = _said(TUE, closes=[700.0] * 250, vix=26.0)
    got = mr.read(_at(12, 23, 4, 43), _hours(_hosts(calm), {0: (_at(12, 23, 14, 30), _at(12, 23, 21, 15))}))
    assert got["label"] == "stress" and got["metrics"]["vix"] == 26.0 and got["date"] == TUE


def test_r9_the_registered_reader_and_the_fund_are_as_they_were(monkeypatch):
    """ "limited to the plan's reading and VIX": read_states() asks without a wanted session, and the fund is read by the exchange's calendar."""
    calm = _said(TUE, closes=[700.0] * 250, vix=26.0)
    now = _at(12, 22, 21, 6)
    hosts = _hosts(calm)
    old = mr._bars(mr.VIX, _hours(hosts, {0: LIVE}), now.timestamp())           # as read_states() asks: the open session's bar is set aside, the rest is there
    assert [b[0] for b in old] == [dt.date(2026, 12, 18), MON] and hosts.asked == [(0, "%5EVIX")]
    assert [b[0] for b in mr._bars(mr.VIX, _hours(_hosts(calm), {0: LIVE}), now.timestamp(), want=TUE, n=1)] == []

    def fund_hours(req, timeout):                                             # the same hours on the fund's answer say nothing of the fund
        data = json.loads(_hosts(calm)(req, timeout).read())
        data["chart"]["result"][0]["meta"]["currentTradingPeriod"] = {"regular": {"start": LIVE[0].timestamp(), "end": LIVE[1].timestamp()}}
        return Resp(json.dumps(data).encode())
    assert mr._bars("SPY", fund_hours, now.timestamp(), want=TUE)[-1][0] == TUE


def test_r6_manifest_and_ci():
    vd = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("market_regime", "%s", "market regime")' % mr.__version__ in vd and mr.__version__ == "1.1.3"
    ci = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8"))
    assert any("tests/test_market_regime.py" in s.get("run", "") for s in ci["jobs"]["lean-unit"]["steps"])
