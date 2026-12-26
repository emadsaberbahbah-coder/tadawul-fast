#!/usr/bin/env python3
"""
scripts/market_regime.py - the US market regime, for the live plan
==================================================================
VERSION 1.1.3 (2026-12-25) - first written 2026-11-18 (1.0.0)
1.1.3 [NEWEST-SESSION]: read() gives the state of the last completed session or none. It gave the state of the last session it had
found, up to five days old, without a word: Yahoo can leave a session's row empty for a day, and the cut of 23 Dec 2026 stood on
21 Dec (stress, a buy) while the close of 22 Dec had made the market weak (no new US buy); 16 Dec stood on 14 Dec. Now the session
wanted is the exchange calendar's (last_session). A host whose answer lacks its completed bar, or one of the 250 closes that the state
reads, or holds them on two bases (an adjusted close missing beside adjusted ones), is not the last word: the other host is asked,
after a 404 too. When neither gives the whole window on one basis the state is not read, and the plan's rule for a state that was not
read decides (TFB_PLAN_STATE_UNREAD). A price in the head of an answer is a quote and never stands for a close, of the fund or of
the VIX (ChatGPT's review of 5fe4943f: "A lone metadata quote has no authority to establish the market state in this release").
And once a host has said that the VIX's own session of that day has not ended, no other host's answer makes its bar a close: the VIX is
not read (index_open; its review of a4db04a4).
read_states(), the labels and every figure are unchanged. Rollback: git revert.
1.1.2: read_states() also says which sessions each of its two series was read on ("fund_days", "vix_days") and on which
of the fund's sessions the dividend adjustment was not read ("fund_unadjusted"; None: the answer carries no adjusted
close at all, which establishes no factor). A state is dated by the fund's last bar whatever lies behind it: with a fund close missing among the 250
it reads, a close standing unadjusted beside adjusted ones, or the day's own VIX close missing, the state of that date
is another one. The reader of the states can now tell (exit_plan 1.16.0). No label, state or figure changes.
1.1.1: SPY's completed bars follow the exchange's calendar, half days and closed days included (exit_plan 1.15.0,
scripts/us_sessions.py). The VIX, an index with hours of its own, stays with the provider's session times.
1.1.0 [STATE]: the three market states of the study of 6 Dec 2026 (calm, weak, shock) with "rising" (the
5-session change above zero and the close above its 10-session average) and "deep" (20 % or more under the
250-session high): state_of(), the "state", "rising" and "deep" keys of read(), and states_by_day() /
read_states() for a rule that needs the state of an earlier session (exit_plan 1.12.0). metrics() adds "vs10".
The five labels and every figure of 1.0.0 are unchanged.

WHY (owner, Wed 18 Nov 2026 14:51 and 14:56 Riyadh, after two weeks of market shocks: "do we need to change the
limits ... or the scoring? ... on a scientific basis and continuous learning" - "yes, let's start building and
activating"). Measured that day on the archive (v_regime_outcomes, seats of 20 Jun - 17 Nov 2026):
  - a USD pick made while the US market was 'weak' closed higher five sessions later 37.8% of the time, average
    -1.03% (143 picks); in a 'calm' market 54.1%, average +0.29% (229 picks);
  - the market had been 'weak' or worse on every session since 30 Oct, and the four buys of 12 and 16 Nov were all
    made in it;
  - the regime label existed only in BigQuery (77_v_market_regime.sql, a research view the live system never
    reads), so no page and no rule could use it.

WHAT. The same label, computed for the live system from the same inputs and the same rules, first match wins:
    crash_day   the S&P 500 fund (SPY) fell 2% or more on the last session
    drawdown    it fell 3% or more over 5 sessions, or stands 8% or more under its 250-session high
    stress      the VIX closed at 25 or more, or SPY's 20-session volatility (annualised) is 25% or more
    weak        SPY closed under its 50-session average
    calm        everything else
classify() is pure and mirrors the SQL line for line (tests pin both to the same cases). read() fetches the daily
bars of SPY and ^VIX from the Yahoo chart service and returns the label of the last COMPLETED session, with the
figures behind it. The Daily Plan (1.10.0) uses it to hold new US buys in a weak market.

This file decides nothing by itself and writes nothing.
"""
from __future__ import annotations

import datetime as _dt
import json
import math
import os
import sys
import time
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Sequence

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scripts import us_sessions  # noqa: E402
from scripts.exit_plan import YAHOO_HOSTS, YAHOO_UA, parse_chart, sessions_to, split_open_session, unadjusted_days  # noqa: E402

__version__ = "1.1.3"
UTC = _dt.timezone.utc
LABELS = ("crash_day", "drawdown", "stress", "weak", "calm")
PATH = "/v8/finance/chart/{sym}?range=2y&interval=1d"
READS = 250                                      # 1.1.3: the closes one state reads (metrics: the fall from the highest of 250)
VIX = "%5EVIX"                                   # the index, as the chart is asked for it
_SLEEP = time.sleep


def _pct(a: float, b: Optional[float]) -> Optional[float]:
    return None if not b else (a / b - 1.0) * 100.0


def metrics(closes: Sequence[float], vix: Optional[float]) -> Dict[str, Optional[float]]:
    """The figures of 77_v_market_regime.sql for the last close in `closes` (oldest first)."""
    n = len(closes)
    c = closes[-1]
    rets = [closes[i] / closes[i - 1] - 1.0 for i in range(max(1, n - 20), n)]
    vol = None
    if len(rets) == 20:
        mu = sum(rets) / 20.0
        vol = math.sqrt(sum((r - mu) ** 2 for r in rets) / 19.0) * math.sqrt(252.0) * 100.0   # STDDEV_SAMP
    return {"r1": _pct(c, closes[-2]) if n >= 2 else None,
            "r5": _pct(c, closes[-6]) if n >= 6 else None,
            "r20": _pct(c, closes[-21]) if n >= 21 else None,
            "vs50": _pct(c, sum(closes[-50:]) / 50.0) if n >= 50 else None,
            "vs10": _pct(c, sum(closes[-10:]) / 10.0) if n >= 10 else None,     # 1.1.0 [STATE]
            "vol20": vol,
            "dd": _pct(c, max(closes[-250:])),
            "vix": vix}


def classify(m: Dict[str, Optional[float]]) -> str:
    """One label, first match wins; a figure that is not known never matches (as NULL does not in the view)."""
    def le(key: str, x: float) -> bool:
        return m.get(key) is not None and m[key] <= x

    def ge(key: str, x: float) -> bool:
        return m.get(key) is not None and m[key] >= x

    if le("r1", -2.0):
        return "crash_day"
    if le("r5", -3.0) or le("dd", -8.0):
        return "drawdown"
    if ge("vix", 25.0) or ge("vol20", 25.0):
        return "stress"
    if m.get("vs50") is not None and m["vs50"] < 0:
        return "weak"
    return "calm"


SHOCK_LABELS = ("stress", "drawdown", "crash_day")
DEEP_PCT = 20.0


def state_of(label: str, m: Dict[str, Optional[float]], deep_pct: float = DEEP_PCT) -> Dict[str, Any]:
    """1.1.0 [STATE] PURE: {"state": calm | weak | shock, "rising", "deep"}. Shock groups stress, drawdown and crash
    day. Rising = the 5-session change above zero AND the close above its 10-session average; a figure that is not
    known is never rising and never deep."""
    state = "calm" if label == "calm" else "weak" if label == "weak" else "shock"
    r5, vs10, dd = m.get("r5"), m.get("vs10"), m.get("dd")
    return {"state": state,
            "rising": r5 is not None and vs10 is not None and r5 > 0 and vs10 > 0,
            "deep": dd is not None and dd <= -abs(deep_pct)}


def states_by_day(spy: Sequence[Any], vix: Sequence[Any], deep_pct: float = DEEP_PCT) -> Dict[_dt.date, Dict[str, Any]]:
    """1.1.0 [STATE] PURE: the label and the state of every session that has 50 sessions before it (bars oldest
    first, as _bars returns them). The VIX close is that session's own, as in read()."""
    vix_at = {b[0]: b[4] / (b[5] or 1.0) for b in vix}
    closes = [b[4] for b in spy]
    out: Dict[_dt.date, Dict[str, Any]] = {}
    for i in range(50, len(spy)):
        m = metrics(closes[: i + 1], vix_at.get(spy[i][0]))
        label = classify(m)
        row = state_of(label, m, deep_pct)
        row["label"] = label
        out[spy[i][0]] = row
    return out


def describe(label: str, m: Dict[str, Optional[float]], day: Optional[_dt.date]) -> str:
    """'STRESS as of 2026-11-17 (S&P 500 fund -1.0% on the day, 4.0% under its 50-day average, VIX 25.5)'."""
    parts: List[str] = []
    if m.get("r1") is not None:
        parts.append("S&P 500 fund %+.1f%% on the day" % m["r1"])
    if m.get("vs50") is not None:
        parts.append("%.1f%% %s its 50-day average" % (abs(m["vs50"]), "under" if m["vs50"] < 0 else "over"))
    parts.append("VIX %.1f" % m["vix"] if m.get("vix") is not None else "VIX not read")
    return "%s as of %s (%s)" % (label.upper().replace("_", " "), day.isoformat() if day else "n/a", ", ".join(parts))


def _default_opener(req: urllib.request.Request, timeout: float):  # pragma: no cover - network
    return urllib.request.urlopen(req, timeout=timeout)


class _Bars(list):
    """The completed bars of one answer. `unadjusted` = exit_plan.unadjusted_days() of that answer: the days whose dividend
    adjustment was not read; None when the answer carries no adjusted close at all."""
    unadjusted: Optional[List[_dt.date]] = None


def last_session(now: _dt.datetime) -> _dt.date:
    """1.1.3: the newest US session whose regular hours have ended at `now`, by the exchange's calendar."""
    day = now.astimezone(us_sessions.NEW_YORK).date()
    while us_sessions.bar_state(day, now) != "done":
        day -= _dt.timedelta(days=1)
    return day


def lost_sessions(days: Sequence[_dt.date], want: _dt.date, n: int = READS) -> List[_dt.date]:
    """1.1.3 (pure): which of the `n` US sessions that end on `want` have no close among `days`. Every one of them is asked for: a history
    that begins later has lost what lies before it, and the highest close of the 250 may lie there (P1-3 of ChatGPT's review of 5fe4943f:
    "A host that supplies only 249 or 51 observations can therefore satisfy the check"). Where the calendar's table does not hold the
    window, `want` itself and `n` days up to it are asked for."""
    have = set(days)
    asked = sessions_to(want, n)
    if asked is None:
        return [] if want in have and sum(1 for d in have if d <= want) >= n else [want]
    return [d for d in asked if d not in have]


def evidence_gap(bars: Sequence[Any], want: _dt.date, n: int = READS) -> str:
    """1.1.3 (pure): '' when `bars` hold a close for each of the `n` sessions that end on `want`, all on one basis; else what they lack, in words.
    One basis: every one of those closes with its dividend adjustment, or the answer without any adjusted close at all (_Bars.unadjusted)."""
    days = [b[0] for b in bars]
    lost = lost_sessions(days, want, n)
    if lost:
        return "no close for the session of %s%s" % (lost[-1].isoformat(), " and %d earlier" % (len(lost) - 1) if len(lost) > 1 else "")
    read = set(sessions_to(want, n) or sorted(d for d in days if d <= want)[-n:])
    bare = [d for d in (getattr(bars, "unadjusted", None) or []) if d in read]
    return "%d close(s) without the dividend adjustment that the others have (%s)" % (len(bare), bare[-1].isoformat()) if bare else ""


def index_open(payload: Any, now_ts: float, want: _dt.date) -> bool:
    """1.1.3 (pure): whether an answer says that the index's own session of `want` has not ended: its regular hours end after the reading, on that
    New York day. Hours of another day, or none, say nothing."""
    try:
        end = float(payload["chart"]["result"][0]["meta"]["currentTradingPeriod"]["regular"]["end"])
        return end > now_ts and _dt.datetime.fromtimestamp(end, UTC).astimezone(us_sessions.NEW_YORK).date() == want
    except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError, OSError):
        return False


def _bars(ysym: str, opener: Callable[..., Any], now_ts: float, timeout: float = 20.0,
          want: Optional[_dt.date] = None, n: int = READS) -> List[Any]:
    """The completed bars of the first host that answers. 1.1.3: with `want`, of the first whose answer has the whole evidence of the `n`
    sessions that end on it (evidence_gap), whatever the other one failed with; else of the first, for the reader to refuse. A completed
    bar is one of the series itself: split_open_session() sets the bar of an open session aside, by the exchange's calendar for the fund
    and by the index's own hours for the VIX, and nothing puts it back: once a host has said that the VIX's session of `want` has not
    ended, no other host is asked, and the VIX is not read (P1 of ChatGPT's review of a4db04a4: "Missing or stale metadata from another
    host cannot establish completion")."""
    first: List[Any] = []
    for host in YAHOO_HOSTS:
        req = urllib.request.Request("https://" + host + PATH.format(sym=ysym),
                                     headers={"User-Agent": YAHOO_UA, "Accept": "application/json"})
        try:
            with opener(req, timeout) as resp:
                payload = json.loads(resp.read().decode("utf-8", "replace"))
            if want is not None and ysym == VIX and index_open(payload, now_ts, want):
                return _Bars()
            bars = parse_chart(payload)
            if bars:
                out = _Bars(split_open_session(payload, bars, now_ts, ysym)[0])
                out.unadjusted = unadjusted_days(payload)                               # 1.1.2
                if want is None or not evidence_gap(out, want, n):
                    return out
                first = first or out
        except Exception as exc:  # noqa: BLE001
            if getattr(exc, "code", None) == 404 and want is None:                    # the registered reader, as it was; the plan's asks the other host too
                return first
        _SLEEP(1.0)
    return first


def read(now: Optional[_dt.datetime] = None, opener: Optional[Callable[..., Any]] = None,
         max_age_days: int = 5) -> Dict[str, Any]:
    """{"ok", "label", "date", "metrics", "text"} for the last completed US session, or {"ok": False, "why"}. 1.1.3: for that session and no
    earlier one (last_session), and only on the whole evidence of the 250 sessions that its state reads (evidence_gap).
    Unadjusted closes are not available from parse_chart; its dividend-adjusted closes move SPY's figures by a few
    hundredths of a percent, well inside every threshold's margin except on the line itself."""
    now = now or _dt.datetime.now(UTC)
    opener = opener or _default_opener
    want = last_session(now)
    spy = _bars("SPY", opener, now.timestamp(), want=want)
    if len(spy) < 51:
        return {"ok": False, "why": "S&P 500 fund history not read (%d sessions)" % len(spy)}
    day = spy[-1][0]
    if (now.date() - day).days > max_age_days:
        return {"ok": False, "why": "the last S&P 500 fund session read is %s" % day.isoformat()}
    gap = evidence_gap(spy, want)                                                # 1.1.3
    if gap:
        return {"ok": False, "why": "the S&P 500 fund has %s; the last one read is %s" % (gap, day.isoformat())}
    vix_bars = _bars(VIX, opener, now.timestamp(), want=want, n=1)
    # the VIX close of the SAME session, as the view joins it; an earlier close is never carried forward
    vix = next((b[4] / (b[5] or 1.0) for b in vix_bars if b[0] == day), None)
    m = metrics([b[4] for b in spy], vix)
    label = classify(m)
    out = {"ok": True, "label": label, "date": day, "metrics": m, "text": describe(label, m, day)}
    out.update(state_of(label, m))                                              # 1.1.0 [STATE]
    return out


def read_states(now: Optional[_dt.datetime] = None, opener: Optional[Callable[..., Any]] = None,
                deep_pct: float = DEEP_PCT, max_age_days: int = 5) -> Dict[str, Any]:
    """1.1.0 [STATE]: {"ok", "by_day", "last", "fund_days", "vix_days", "fund_unadjusted"} - the state of every session read (states_by_day), or
    {"ok": False, "why"}. One read of the same two series as read(), with read()'s freshness test: a history whose
    last session is more than `max_age_days` old is refused, so an old shock or an old calm never stands for today
    (Codex P2 on #1199)."""
    now = now or _dt.datetime.now(UTC)
    opener = opener or _default_opener
    spy = _bars("SPY", opener, now.timestamp())
    if len(spy) < 51:
        return {"ok": False, "why": "S&P 500 fund history not read (%d sessions)" % len(spy)}
    if (now.date() - spy[-1][0]).days > max_age_days:
        return {"ok": False, "why": "the last S&P 500 fund session read is %s" % spy[-1][0].isoformat()}
    vix = _bars("%5EVIX", opener, now.timestamp())
    by_day = states_by_day(spy, vix, deep_pct)
    out = {"ok": True, "by_day": by_day, "last": spy[-1][0],
           "fund_days": [b[0] for b in spy], "vix_days": [b[0] for b in vix]}        # 1.1.2: what the states stand on
    if isinstance(spy, _Bars):                                                       # ... and the fund's adjustment, when the reading says
        out["fund_unadjusted"] = spy.unadjusted
    return out
