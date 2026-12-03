#!/usr/bin/env python3
# scripts/earnings_expectations.py
"""
================================================================================
TFB Earnings Expectations - v1.0.0 (read-only provider probe; PEAD-1 slice 1a)
================================================================================
v1.0.0 (2026-12-03) -- NEW SCRIPT, PROBE ONLY
WHY (owner, 3 Dec 2026 11:54 and 13:13 Riyadh, with an external research
  brief): test whether an EPS beat is worth more when revenue beats too.
  That test needs what was expected BEFORE each report, with the time it was
  seen. The archive has none: 38 daily calendar snapshots hold the next
  report date, the last report date and the surprise percent, never an
  estimate ahead of a report. core/providers/calendar_provider.py already
  asks the provider's earnings calendar every day and keeps the date only.
  Before anything is stored, four things have to be known and the build
  container cannot reach the provider to find them out:
    - does the calendar carry the EPS estimate for reports still to come,
      and for how many of them;
    - does the provider carry a revenue estimate for the quarter about to
      be reported, with an analyst count;
    - how soon after a report does the reported revenue appear;
    - what each of these requests costs against the daily limit.
WHAT: a read-only probe that asks EODHD five questions and answers each in
  counts:
    P1 the earnings calendar by date window (no symbol list): reports due in
       the next TFB_EARN_PROBE_DAYS days, how many carry an estimate, a
       timing and a fiscal period, the currencies, the US listings
    P2 the same calendar for a symbol list (the request the calendar sync
       makes today)
    P3 earnings trends for the symbol list: per period label, how many
       symbols carry an EPS estimate, a revenue estimate and their analyst
       counts; how many symbols carry both for the current quarter. The
       answer is a history (a label repeats across fiscal dates), so each
       symbol is read at its latest fiscal date for the label, and a "0q"
       whose fiscal period ended more than 120 days ago, or ends more than
       100 days ahead, is not the current quarter (Codex P2 on #1149)
    P4 fundamentals for the first TFB_EARN_PROBE_DEEP symbols: the earnings
       history (the next report's estimate, the last report's actual and
       timing), the trend, and the latest quarterly income statement
       (reported revenue, its filing date and the days from the period end)
    P5 whether two fundamentals filters can be asked in one request
  and the provider's own count of calls used before and after.
OUTPUT: a markdown report (stdout and the job summary) and a JSON evidence
  file. Counts, field names, period labels and currency codes only: no
  symbol, no estimate, no price, and the key never appears.
NOTHING DECIDES ON THIS: no workbook, no BigQuery, no Render, no state, no
  schedule. Dispatch only. The capture that stores expectations is the next
  change and is shaped by what this probe reports.
ENV
  EODHD_API_KEY (or EODHD_API_TOKEN / EODHD_KEY)   the existing secret
  TFB_EARN_PROBE_SYMBOLS   comma list, at most 25 (default: twelve large US
                           names of different sectors)
  TFB_EARN_PROBE_DAYS      days ahead for the calendar window (14; 1 to 45)
  TFB_EARN_PROBE_DEEP      symbols asked for fundamentals (2; 0 to 5)
  TFB_EARN_EVIDENCE_DIR    where the evidence files go (unset: none written)
Exit: 0 at least one question answered, 1 none answered, 2 no key.
ROLLBACK: delete this file and .github/workflows/earnings_expectations.yml;
  nothing else reads them.
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import statistics
import sys
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

UTC = _dt.timezone.utc
BASE = "https://eodhd.com/api"
UA = "TFB-earnings-expectations/1.0"
DEFAULT_SYMBOLS = ("AAPL.US", "MSFT.US", "NVDA.US", "AMZN.US", "JPM.US", "XOM.US",
                   "UNH.US", "PG.US", "HD.US", "COST.US", "ORCL.US", "ADBE.US")
MAX_SYMBOLS = 25
CAL_FIELDS = ("code", "report_date", "date", "before_after_market", "currency", "actual", "estimate",
              "difference", "percent")
TREND_FIELDS = ("date", "period", "growth", "earningsEstimateAvg", "earningsEstimateLow", "earningsEstimateHigh",
                "earningsEstimateNumberOfAnalysts", "revenueEstimateAvg", "revenueEstimateLow",
                "revenueEstimateHigh", "revenueEstimateNumberOfAnalysts")
HISTORY_FIELDS = ("reportDate", "date", "beforeAfterMarket", "currency", "epsActual", "epsEstimate",
                  "epsDifference", "surprisePercent")
INCOME_FIELDS = ("date", "filing_date", "currency_symbol", "totalRevenue")
EMPTY = ("", "na", "n/a", "none", "null", "nan", "-")
CURRENT_QUARTER = "0q"
CURRENT_MAX_AGE_DAYS = 120       # a "0q" whose fiscal period ended longer ago than this is history, not the quarter
#                                  awaiting its report (a quarter is reported within about 90 days of its end)
CURRENT_MAX_AHEAD_DAYS = 100     # and one that ends further ahead than a quarter's length is not the current one


# ----------------------------------------------------------------------------- #
# small readers                                                                 #
# ----------------------------------------------------------------------------- #
def _out(msg: str) -> None:
    sys.stdout.write(msg + "\n")
    sys.stdout.flush()


def _scrub(text: Any, secret: str) -> str:
    s = str(text)
    if secret:
        s = s.replace(secret, "***")
    return s


def filled(x: Any) -> bool:
    """A value the provider actually gave: not None, not an empty or not-available word. Zero is a value."""
    if x is None:
        return False
    if isinstance(x, bool):
        return True
    if isinstance(x, (int, float)):
        return x == x                                     # NaN is not a value
    return str(x).strip().lower() not in EMPTY


def num(x: Any) -> Optional[float]:
    try:                                                    # None, "NA" and a bool read as words: not numbers
        v = float(str(x).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return v if v == v and v not in (float("inf"), float("-inf")) else None


def day(x: Any) -> Optional[_dt.date]:
    try:
        return _dt.date.fromisoformat(str(x or "").strip()[:10])
    except ValueError:
        return None


def env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        v = int(float((os.environ.get(name) or "").strip()))
    except ValueError:
        return default
    return max(lo, min(hi, v))


def symbols_from(raw: str) -> List[str]:
    """The probe's symbol list: upper-case EODHD codes, a bare ticker read as a US one, no repeats, at most 25."""
    out: List[str] = []
    for tok in (raw or "").replace(";", ",").split(","):
        s = tok.strip().upper()
        if not s:
            continue
        if "." not in s:
            s += ".US"
        if s not in out:
            out.append(s)
    return (out or list(DEFAULT_SYMBOLS))[:MAX_SYMBOLS]


def records(payload: Any, key: Optional[str] = None) -> List[Dict[str, Any]]:
    """Every record of a provider answer, whatever its wrapping: {"earnings": [...]}, {"trends": [[...], ...]},
    a list, a list of lists, or an object keyed by date. Anything that is not a record is left out."""
    if isinstance(payload, dict) and key and key in payload:
        payload = payload[key]
    out: List[Dict[str, Any]] = []

    def walk(node: Any, depth: int) -> None:
        if depth > 3:
            return
        if isinstance(node, list):
            for item in node:
                if isinstance(item, dict):
                    out.append(item)
                elif isinstance(item, list):
                    walk(item, depth + 1)
        elif isinstance(node, dict):
            vals = list(node.values())
            if vals and all(isinstance(v, dict) for v in vals):
                full = [v for v in vals if v]
                if full and all(isinstance(x, dict) for v in full for x in v.values()):
                    for v in full:                        # sections holding objects keyed by date; an empty
                        walk(v, depth + 1)                # section beside them adds nothing
                else:
                    out.extend(vals)                      # an object keyed by date
            elif vals and any(isinstance(v, (list, dict)) for v in vals) and depth == 0:
                for v in vals:
                    if isinstance(v, (list, dict)):
                        walk(v, depth + 1)
    walk(payload, 0)
    return out


def field_stats(recs: Sequence[Dict[str, Any]], fields: Iterable[str]) -> Dict[str, Dict[str, int]]:
    """Per field: how many records carry the key, and how many carry a value."""
    return {f: {"present": sum(1 for r in recs if f in r), "filled": sum(1 for r in recs if filled(r.get(f)))}
            for f in fields}


def other_fields(recs: Sequence[Dict[str, Any]], known: Iterable[str]) -> List[str]:
    """Field names the answer carries beyond the ones this probe reads (names only), at most 40."""
    seen = sorted({str(k) for r in recs for k in r} - set(known))
    return seen[:40]


# ----------------------------------------------------------------------------- #
# the five readings (pure)                                                      #
# ----------------------------------------------------------------------------- #
def calendar_summary(recs: Sequence[Dict[str, Any]], today: _dt.date) -> Dict[str, Any]:
    """Reports still to come in a calendar answer: how many, and what each carries. Counts only."""
    ahead = [r for r in recs if (day(r.get("report_date")) or _dt.date.min) >= today]
    cur: Dict[str, int] = {}
    for r in ahead:
        c = str(r.get("currency") or "").strip().upper() or "(none)"
        cur[c] = cur.get(c, 0) + 1
    top = dict(sorted(cur.items(), key=lambda kv: (-kv[1], kv[0]))[:8])
    us = [r for r in ahead if str(r.get("code") or "").upper().endswith(".US")]
    buckets = {"0-3": 0, "4-7": 0, "8+": 0}
    for r in ahead:
        d = (day(r.get("report_date")) - today).days
        buckets["0-3" if d <= 3 else "4-7" if d <= 7 else "8+"] += 1

    def with_est(rows: Sequence[Dict[str, Any]]) -> int:
        return sum(1 for r in rows if num(r.get("estimate")) is not None)

    return {
        "records": len(recs), "ahead": len(ahead), "past_in_answer": len(recs) - len(ahead),
        "codes": len({str(r.get("code") or "").upper() for r in ahead if filled(r.get("code"))}),
        "with_estimate": with_est(ahead),
        "with_timing": sum(1 for r in ahead if filled(r.get("before_after_market"))),
        "with_fiscal_period": sum(1 for r in ahead if day(r.get("date")) is not None),
        "with_actual_already": sum(1 for r in ahead if num(r.get("actual")) is not None),
        "us": len(us), "us_with_estimate": with_est(us),
        "currencies": top, "by_days_ahead": buckets,
        "fields": field_stats(ahead, CAL_FIELDS), "other_fields": other_fields(recs, CAL_FIELDS),
    }


def trend_summary(recs: Sequence[Dict[str, Any]], asked: int, today: _dt.date) -> Dict[str, Any]:
    """Earnings trends. The answer is a history: the same period label repeats across fiscal dates, so a label alone
    does not name today's quarter (Codex P2 on #1149). Per symbol and label only the record with the latest fiscal
    date is read; the current quarter is a symbol's latest 0q whose fiscal period ended at most
    CURRENT_MAX_AGE_DAYS ago and ends at most CURRENT_MAX_AHEAD_DAYS ahead. One outside that window is counted
    apart and is never coverage."""
    latest: Dict[Tuple[str, str], Dict[str, Any]] = {}
    seen: Dict[str, int] = {}
    for r in recs:
        sym = str(r.get("code") or "").strip().upper()
        label = str(r.get("period") or "").strip() or "(none)"
        seen[label] = seen.get(label, 0) + 1
        have = latest.get((sym, label))
        if have is None or (day(r.get("date")) or _dt.date.min) >= (day(have.get("date")) or _dt.date.min):
            latest[(sym, label)] = r
    periods: Dict[str, Dict[str, int]] = {}
    for (_sym, label), r in latest.items():
        slot = periods.setdefault(label, {"records": seen[label], "symbols": 0, "eps_avg": 0, "revenue_avg": 0,
                                          "eps_analysts": 0, "revenue_analysts": 0, "both": 0})
        eps, rev = num(r.get("earningsEstimateAvg")), num(r.get("revenueEstimateAvg"))
        slot["symbols"] += 1
        slot["eps_avg"] += eps is not None
        slot["revenue_avg"] += rev is not None
        slot["eps_analysts"] += (num(r.get("earningsEstimateNumberOfAnalysts")) or 0) > 0
        slot["revenue_analysts"] += (num(r.get("revenueEstimateNumberOfAnalysts")) or 0) > 0
        slot["both"] += eps is not None and rev is not None
    now: Dict[str, Any] = {"listed": 0, "outside": 0, "eps": 0, "revenue": 0, "both": 0}
    ends: List[_dt.date] = []
    for (_sym, label), r in latest.items():
        if label != CURRENT_QUARTER:
            continue
        end = day(r.get("date"))
        if end is None or not -CURRENT_MAX_AHEAD_DAYS <= (today - end).days <= CURRENT_MAX_AGE_DAYS:
            now["outside"] += 1
            continue
        eps, rev = num(r.get("earningsEstimateAvg")), num(r.get("revenueEstimateAvg"))
        ends.append(end)
        now["listed"] += 1
        now["eps"] += eps is not None
        now["revenue"] += rev is not None
        now["both"] += eps is not None and rev is not None
    now["fiscal_end_first"] = min(ends).isoformat() if ends else None
    now["fiscal_end_last"] = max(ends).isoformat() if ends else None
    coded = {str(r.get("code") or "").strip().upper() for r in recs if filled(r.get("code"))}
    return {"records": len(recs), "asked": asked, "symbols_answered": len(coded),
            "symbols_with_both_current_quarter": now["both"], "current_quarter": now,
            "periods": dict(sorted(periods.items())),
            "fields": field_stats(recs, TREND_FIELDS), "other_fields": other_fields(recs, TREND_FIELDS + ("code",))}


def history_summary(recs: Sequence[Dict[str, Any]], today: _dt.date) -> Dict[str, Any]:
    """One symbol's earnings history: the next report still to come and the last one out."""
    dated = sorted(((day(r.get("reportDate")), r) for r in recs if day(r.get("reportDate")) is not None),
                   key=lambda t: t[0])
    nxt = next((r for d, r in dated if d >= today), None)
    last = next((r for d, r in reversed(dated) if d < today), None)
    return {
        "records": len(recs),
        "next_report_listed": nxt is not None,
        "next_has_estimate": bool(nxt) and num(nxt.get("epsEstimate")) is not None,
        "next_has_timing": bool(nxt) and filled(nxt.get("beforeAfterMarket")),
        "last_report_listed": last is not None,
        "last_has_actual": bool(last) and num(last.get("epsActual")) is not None,
        "last_has_estimate": bool(last) and num(last.get("epsEstimate")) is not None,
        "last_has_timing": bool(last) and filled(last.get("beforeAfterMarket")),
        "last_age_days": (today - day(last.get("reportDate"))).days if last else None,
    }


def income_summary(recs: Sequence[Dict[str, Any]], today: _dt.date) -> Dict[str, Any]:
    """One symbol's quarterly income statements: is the latest quarter's revenue there, and how long after the
    period end was it filed."""
    dated = sorted(((day(r.get("date")), r) for r in recs if day(r.get("date")) is not None), key=lambda t: t[0])
    if not dated:
        return {"records": len(recs), "latest_listed": False, "latest_has_revenue": False,
                "latest_has_filing_date": False, "latest_period_age_days": None, "filing_lag_days": None}
    end, last = dated[-1]
    filed = day(last.get("filing_date"))
    return {"records": len(recs), "latest_listed": True,
            "latest_has_revenue": num(last.get("totalRevenue")) is not None,
            "latest_has_filing_date": filed is not None,
            "latest_period_age_days": (today - end).days,
            "filing_lag_days": (filed - end).days if filed else None}


def used_calls(user: Any) -> Optional[int]:
    """The provider's own count of calls used today, from its /user answer."""
    if not isinstance(user, dict):
        return None
    v = num(user.get("apiRequests"))
    return int(v) if v is not None else None


# ----------------------------------------------------------------------------- #
# the provider                                                                  #
# ----------------------------------------------------------------------------- #
class Provider:
    def __init__(self, http: Any, key: str, sleep: Callable[[float], None] = time.sleep, timeout: float = 30.0):
        self.http, self.key, self.sleep, self.timeout = http, key, sleep, timeout
        self.calls = 0
        self.answered = 0

    def get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Tuple[int, Any]:
        """(HTTP status or 0, parsed JSON or None). One retry on a network error or a busy answer."""
        q = dict(params or {})
        q.update({"api_token": self.key, "fmt": "json"})
        for attempt in (1, 2):
            self.calls += 1
            try:
                resp = self.http.get(BASE + path, params=q, headers={"User-Agent": UA}, timeout=self.timeout)
            except Exception:                               # the message could carry the URL: never printed
                if attempt == 1:
                    self.sleep(3.0)
                    continue
                return 0, None
            code = int(getattr(resp, "status_code", 0) or 0)
            if code in (429, 500, 502, 503, 504) and attempt == 1:
                self.sleep(5.0)
                continue
            try:
                payload = resp.json()
            except ValueError:
                payload = None
            if code == 200 and payload is not None:
                self.answered += 1
            return code, payload
        return 0, None

    def used(self) -> Optional[int]:
        code, payload = self.get("/user")
        return used_calls(payload) if code == 200 else None


def _median_days(days: List[int]) -> Optional[float]:
    """The median of whole days: a whole number when it is one (30, not 30.0), else one decimal."""
    if not days:
        return None
    m = statistics.median(days)
    return int(m) if float(m).is_integer() else round(float(m), 1)


def _cost(p: Provider, before: Optional[int]) -> Tuple[Optional[int], Optional[int]]:
    """(calls used since `before` by the provider's own count, the new count)."""
    after = p.used()
    if before is None or after is None or after < before:
        return None, after
    return after - before, after


def probe(p: Provider, symbols: Sequence[str], today: _dt.date, days: int, deep: int) -> Dict[str, Any]:
    rep: Dict[str, Any] = {"version": __version__, "date": today.isoformat(), "symbols_asked": len(symbols),
                           "days_ahead": days, "deep_symbols": min(deep, len(symbols))}
    window = {"from": today.isoformat(), "to": (today + _dt.timedelta(days=days)).isoformat()}
    count = p.used()
    rep["calls_used_at_start"] = count

    code, payload = p.get("/calendar/earnings", window)                           # P1
    rep["p1_calendar_window"] = dict(calendar_summary(records(payload, "earnings"), today), status=code)
    rep["p1_calendar_window"]["cost"], count = _cost(p, count)

    code, payload = p.get("/calendar/earnings", dict(window, symbols=",".join(symbols)))   # P2
    rep["p2_calendar_symbols"] = dict(calendar_summary(records(payload, "earnings"), today), status=code)
    rep["p2_calendar_symbols"]["cost"], count = _cost(p, count)

    code, payload = p.get("/calendar/trends", {"symbols": ",".join(symbols)})    # P3
    rep["p3_trends"] = dict(trend_summary(records(payload, "trends"), len(symbols), today), status=code)
    rep["p3_trends"]["cost"], count = _cost(p, count)

    hist, trend, income = [], [], []
    for sym in symbols[:deep]:                                                   # P4
        code, payload = p.get("/fundamentals/" + sym, {"filter": "Earnings::History"})
        hist.append(dict(history_summary(records(payload), today), status=code))
        code, payload = p.get("/fundamentals/" + sym, {"filter": "Earnings::Trend"})
        trend.append(dict(trend_summary(records(payload), 1, today), status=code))
        code, payload = p.get("/fundamentals/" + sym, {"filter": "Financials::Income_Statement::quarterly"})
        income.append(dict(income_summary(records(payload), today), status=code))
    lags = [x["filing_lag_days"] for x in income if x.get("filing_lag_days") is not None]
    rep["p4_fundamentals"] = {
        "symbols": len(hist),
        "next_report_with_estimate": sum(1 for x in hist if x["next_has_estimate"]),
        "last_report_with_actual": sum(1 for x in hist if x["last_has_actual"]),
        "last_report_with_timing": sum(1 for x in hist if x["last_has_timing"]),
        "trend_with_both_current_quarter": sum(1 for x in trend if x["current_quarter"]["both"] > 0),
        "trend_with_outside_current_quarter": sum(1 for x in trend if x["current_quarter"]["outside"] > 0),
        "latest_quarter_with_revenue": sum(1 for x in income if x["latest_has_revenue"]),
        "latest_quarter_with_filing_date": sum(1 for x in income if x["latest_has_filing_date"]),
        "filing_lag_days_median": _median_days(lags),
        "statuses": sorted({x["status"] for x in hist + trend + income}),
        "history": hist, "trend": trend, "income": income,
    }
    rep["p4_fundamentals"]["cost"], count = _cost(p, count)

    if deep > 0 and symbols:                                                     # P5
        code, payload = p.get("/fundamentals/" + symbols[0], {"filter": "Earnings::History,Earnings::Trend"})
        keys = sorted(str(k) for k in payload)[:6] if isinstance(payload, dict) else []
        both = isinstance(payload, dict) and len(payload) == 2 and all(isinstance(v, dict) for v in payload.values())
        rep["p5_two_filters"] = {"status": code, "answered_as_two_sections": bool(code == 200 and both),
                                 "top_level_keys": len(payload) if isinstance(payload, dict) else 0,
                                 "key_names": keys if both else []}
        rep["p5_two_filters"]["cost"], count = _cost(p, count)
    rep["calls_used_at_end"] = count
    rep["requests"], rep["answered"] = p.calls, p.answered
    asked = [rep["p1_calendar_window"]["status"], rep["p2_calendar_symbols"]["status"], rep["p3_trends"]["status"]]
    asked += rep["p4_fundamentals"]["statuses"]
    asked += [rep["p5_two_filters"]["status"]] if "p5_two_filters" in rep else []
    rep["questions_answered"] = sum(1 for code in asked if code == 200)
    return rep


# ----------------------------------------------------------------------------- #
# the report                                                                    #
# ----------------------------------------------------------------------------- #
def _share(n: int, d: int) -> str:
    return "%d of %d (%.0f%%)" % (n, d, 100.0 * n / d) if d else "%d of 0" % n


def _said(x: Any) -> str:
    return "not read" if x is None else str(x)


def verdicts(rep: Dict[str, Any]) -> List[Tuple[str, str]]:
    """What the capture needs to know, one line each. Fixed wording; counts only."""
    c1, c2, t, f = (rep["p1_calendar_window"], rep["p2_calendar_symbols"], rep["p3_trends"], rep["p4_fundamentals"])
    out = [
        ("EPS estimate before a report, whole calendar",
         "not answered (HTTP %s)" % c1["status"] if c1["status"] != 200 else
         "%s of the reports due carry one; US listings %s" % (
             _share(c1["with_estimate"], c1["ahead"]), _share(c1["us_with_estimate"], c1["us"]))),
        ("EPS estimate before a report, by symbol list",
         "not answered (HTTP %s)" % c2["status"] if c2["status"] != 200 else
         "%s of the listed reports due carry one" % _share(c2["with_estimate"], c2["ahead"])),
        ("Report timing (before or after the market)",
         "not answered" if c1["status"] != 200 else _share(c1["with_timing"], c1["ahead"])),
        ("Revenue estimate for the quarter about to be reported",
         "not answered (HTTP %s)" % t["status"] if t["status"] != 200 else
         "%s of the symbols asked carry an EPS and a revenue estimate for the current quarter%s" % (
             _share(t["symbols_with_both_current_quarter"], t["asked"]),
             "" if not t["current_quarter"]["outside"] else
             "; %d more list only an older or a far-off one, which is not counted" % t["current_quarter"]["outside"])),
        ("Reported revenue after a report",
         "not asked" if not f["symbols"] else
         "%s of the symbols show the latest quarter's revenue; filed a median of %s days after the period end" % (
             _share(f["latest_quarter_with_revenue"], f["symbols"]), _said(f["filing_lag_days_median"]))),
        ("The next report's estimate in fundamentals",
         "not asked" if not f["symbols"] else _share(f["next_report_with_estimate"], f["symbols"])),
    ]
    if "p5_two_filters" in rep:
        out.append(("Two fundamentals filters in one request",
                    "yes" if rep["p5_two_filters"]["answered_as_two_sections"] else
                    "no (HTTP %s, %d top-level keys)" % (rep["p5_two_filters"]["status"],
                                                         rep["p5_two_filters"]["top_level_keys"])))
    return out


def render_markdown(rep: Dict[str, Any]) -> str:
    c1, c2, t, f = (rep["p1_calendar_window"], rep["p2_calendar_symbols"], rep["p3_trends"], rep["p4_fundamentals"])
    lines = [
        "## Earnings expectations probe v%s - %s" % (rep["version"], rep["date"]),
        "",
        "Read-only. Counts, field names, period labels and currency codes only.",
        "Asked: %d symbol(s), %d day(s) ahead, fundamentals for %d." % (
            rep["symbols_asked"], rep["days_ahead"], rep["deep_symbols"]),
        "",
        "| What the capture needs | Answer |",
        "|---|---|",
    ]
    lines += ["| %s | %s |" % row for row in verdicts(rep)]
    lines += [
        "",
        "| Question | HTTP | Records | Calls used |",
        "|---|---|---|---|",
        "| P1 calendar by date window | %s | %d (%d still to come, %d codes) | %s |" % (
            c1["status"], c1["records"], c1["ahead"], c1["codes"], _said(c1["cost"])),
        "| P2 calendar by symbol list | %s | %d (%d still to come) | %s |" % (
            c2["status"], c2["records"], c2["ahead"], _said(c2["cost"])),
        "| P3 earnings trends | %s | %d for %d symbol(s) | %s |" % (
            t["status"], t["records"], t["symbols_answered"], _said(t["cost"])),
        "| P4 fundamentals, three filters a symbol | %s | %d symbol(s) | %s |" % (
            ", ".join(str(s) for s in f["statuses"]) or "not asked", f["symbols"], _said(f["cost"])),
    ]
    if "p5_two_filters" in rep:
        lines.append("| P5 two filters in one request | %s | %d top-level key(s) | %s |" % (
            rep["p5_two_filters"]["status"], rep["p5_two_filters"]["top_level_keys"],
            _said(rep["p5_two_filters"]["cost"])))
    lines += ["", "P1 reports still to come, by days ahead: %s. Currencies: %s." % (
        ", ".join("%s: %d" % kv for kv in c1["by_days_ahead"].items()),
        ", ".join("%s %d" % kv for kv in c1["currencies"].items()) or "none")]
    if t["periods"]:
        lines += ["", "P3 by period label. The answer is a history, so each symbol is read at its latest fiscal date "
                  "for the label: Records is every record with the label, the other columns count symbols.",
                  "", "| P3 period | Records | Symbols | EPS estimate | Revenue estimate | EPS analysts | "
                  "Revenue analysts |", "|---|---|---|---|---|---|---|"]
        lines += ["| %s | %d | %d | %d | %d | %d | %d |" % (
            name, s["records"], s["symbols"], s["eps_avg"], s["revenue_avg"], s["eps_analysts"],
            s["revenue_analysts"]) for name, s in t["periods"].items()]
        q = t["current_quarter"]
        lines += ["", "Current quarter (a symbol's latest %s, its fiscal period ending from %d days ago to %d days "
                  "ahead): %d symbol(s), %d with an EPS estimate, %d with a revenue estimate, %d with both; %d list "
                  "only one outside that window. Their fiscal periods end %s." % (
                      CURRENT_QUARTER, CURRENT_MAX_AGE_DAYS, CURRENT_MAX_AHEAD_DAYS, q["listed"], q["eps"],
                      q["revenue"], q["both"],
                      q["outside"], "on no date read" if q["fiscal_end_first"] is None else
                      "from %s to %s" % (q["fiscal_end_first"], q["fiscal_end_last"]))]
    extra = sorted(set(c1["other_fields"]) | set(t["other_fields"]))
    if extra:
        lines += ["", "Other field names seen: %s." % ", ".join(extra)]
    lines += ["", "Calls used by the provider's own count: %s at the start, %s at the end. Requests sent: %d, "
              "answered: %d. The count is the whole account's, so a call the live service made in the same "
              "minute is in it." % (_said(rep["calls_used_at_start"]), _said(rep["calls_used_at_end"]),
                                    rep["requests"], rep["answered"]), ""]
    return "\n".join(lines)


# ----------------------------------------------------------------------------- #
# entry point                                                                   #
# ----------------------------------------------------------------------------- #
def api_key() -> str:
    for name in ("EODHD_API_KEY", "EODHD_API_TOKEN", "EODHD_KEY"):
        v = (os.environ.get(name) or "").strip()
        if v:
            return v
    return ""


def make_http_session():  # pragma: no cover - live run
    import requests
    return requests.Session()


def main(argv: Optional[Sequence[str]] = None, *, http: Any = None, today: Optional[_dt.date] = None,
         sleep: Optional[Callable[[float], None]] = None) -> int:
    ap = argparse.ArgumentParser(description="TFB earnings expectations (v%s): read-only provider probe" % __version__)
    ap.add_argument("--probe", action="store_true", help="run the provider probe (the only mode of 1.0.0)")
    ap.add_argument("--symbols", default="", help="comma list of symbols (default: TFB_EARN_PROBE_SYMBOLS)")
    args = ap.parse_args(argv)
    if not args.probe:
        _out("[earnings_expectations v%s] nothing to do: this version only probes (--probe)" % __version__)
        return 0
    key = api_key()
    if not key:
        _out("[earnings_expectations v%s] no provider key in the environment: nothing asked" % __version__)
        return 2
    symbols = symbols_from(args.symbols or os.environ.get("TFB_EARN_PROBE_SYMBOLS", ""))
    days = env_int("TFB_EARN_PROBE_DAYS", 14, 1, 45)
    deep = env_int("TFB_EARN_PROBE_DEEP", 2, 0, 5)
    p = Provider(http or make_http_session(), key, sleep=sleep or time.sleep)
    rep = probe(p, symbols, today or _dt.datetime.now(UTC).date(), days, deep)
    md = _scrub(render_markdown(rep), key)
    _out(md)
    ev = (os.environ.get("TFB_EARN_EVIDENCE_DIR") or "").strip()
    if ev:
        os.makedirs(ev, exist_ok=True)
        with open(os.path.join(ev, "earnings_expectations_probe.json"), "w", encoding="utf-8") as fh:
            fh.write(_scrub(json.dumps(rep, indent=1, sort_keys=True), key))
        with open(os.path.join(ev, "earnings_expectations_probe.md"), "w", encoding="utf-8") as fh:
            fh.write(md)
    summary = (os.environ.get("GITHUB_STEP_SUMMARY") or "").strip()
    if summary:
        try:
            with open(summary, "a", encoding="utf-8") as fh:
                fh.write(md)
        except OSError:
            pass
    _out("[earnings_expectations v%s] probe: requests=%d answered=%d questions_answered=%d" % (
        __version__, rep["requests"], rep["answered"], rep["questions_answered"]))
    return 0 if rep["questions_answered"] else 1


if __name__ == "__main__":
    sys.exit(main())
