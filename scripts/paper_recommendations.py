#!/usr/bin/env python3
"""scripts/paper_recommendations.py - every buy the page gives, held as a paper recommendation for four weeks.

VERSION 1.0.0 (2026-12-18)

WHY
Owner, 18 Dec 2026 00:58 Riyadh: "if there is a recommendation to buy it will not disappear after one day; also we
should measure whether our recommendation to buy achieved the best return or not". The audit of that night found
682 buy episodes on 317 names from 31 Oct to 17 Dec, a median life of two sessions, 44% of them one session: the
INVESTABLE label is re-decided every day against a hard threshold, so the list flickers and no buy is ever measured
over a life of its own. ChatGPT ruled the same night (P1): give every buy a lifecycle on the portfolio-evidence
calendar - formation on the last US session of each week, entry at the next scheduled open, a four-week hold, no
duplicate positions and no reset of the holding clock - and keep the daily label history apart from the active paper
recommendations. Stop- or SELL-triggered exits are separate registered experiments and are not here.

WHAT IT DOES (read only on the archive; research, nothing live reads it)
  1. Formations: the last NYSE session of each calendar week from 30 Oct 2026 (portfolio_evidence's calendar).
  2. The label at a formation: the page's own INVESTABLE label (Global_Markets or Market_Leaders, the latest row of a
     name in the capture), US listings, equity, price above 0 and 30-day dollar volume of at least 1,000,000 USD, as
     captured after the formation close and before the next open. No such capture: the formation has no new
     recommendation, and a later capture is never used in its place.
  3. A paper recommendation: a name labelled at a formation and not already held. Entry at the adjusted open of the
     next session; exit at the adjusted open of the session after the fourth formation that follows. A name held and
     labelled again is counted as re-selected; its clock is not reset and nothing is added.
  4. Its result: gross and net of 0.30% a side (the research registry's base cost), against SPY and RSP over the same
     two opens (no cost). An open recommendation is marked at its last close and is not counted as closed.
  5. A recommendation whose entry session has no valid bar (close and volume above 0) is unfilled; it is never
     filled later.

PRICES: the deep set's daily bars (symbol_bars_daily) where they cover a name, else the research history
(research_stock_bars, latest 'ok' fetch). One source for the whole of a recommendation; adjusted open = open x
adj_close / close of the same bar.

WHAT IT WRITES (only with --write; every load is an append)
  paper_rec_runs      one row a run: the counts-only report and its SHA-256
  paper_rec_episodes  one row a recommendation as it stood at that run
THE LOG prints counts and averages only - never a symbol.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import math
import os
import re
import statistics
import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

FIRST_FORMATION = "2026-10-30"
HOLD_FORMATIONS = 4
LIQUIDITY_USD = 1_000_000.0
COST_PER_SIDE = 0.003
PAGES = ("Global_Markets", "Market_Leaders")
BENCHMARKS = ("SPY.US", "RSP.US")
TABLE_RUNS, TABLE_EPISODES = "paper_rec_runs", "paper_rec_episodes"
QUERY_LABEL = "paper-recommendations"
UTC = _dt.timezone.utc
_SYM = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,15}\.US$")


class Stop(RuntimeError):
    pass


def _out(msg: str) -> None:
    print(msg, flush=True)


def _ts(v: Any) -> _dt.datetime:
    if isinstance(v, _dt.datetime):
        return v.astimezone(UTC)
    s = str(v).strip()
    if re.fullmatch(r"-?\d+(\.\d+)?(E\d+)?", s):
        return _dt.datetime.fromtimestamp(float(s), tz=UTC)
    s = s.replace(" UTC", "+00:00").replace("Z", "+00:00")
    t = _dt.datetime.fromisoformat(s)
    return (t if t.tzinfo else t.replace(tzinfo=UTC)).astimezone(UTC)


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


# --------------------------------------------------------------------- bars
class Bars:
    """One source's valid bars of one symbol: date -> (adjusted open, adjusted close)."""

    def __init__(self, rows: Sequence[Dict[str, Any]]):
        self.px: Dict[str, Tuple[float, float]] = {}
        for r in rows:
            o, c, a, v = _num(r.get("open")), _num(r.get("close")), _num(r.get("adj_close")), _num(r.get("volume"))
            if o is None or c is None or a is None or v is None or o <= 0 or c <= 0 or a <= 0 or v <= 0:
                continue
            k = a / c
            self.px[str(r["date"])[:10]] = (o * k, a)
        self.dates = sorted(self.px)

    def open_at(self, day: str) -> Optional[float]:
        x = self.px.get(day)
        return x[0] if x else None

    def last_close(self, upto: str) -> Optional[Tuple[str, float]]:
        best = None
        for d in self.dates:
            if d > upto:
                break
            best = (d, self.px[d][1])
        return best

    def covers(self, day: str) -> bool:
        return bool(self.dates) and self.dates[0] <= day <= self.dates[-1]


def pick_source(deep: Optional[Bars], research: Optional[Bars], entry: str) -> Tuple[Optional[Bars], str]:
    """The deep set's bars when they reach back to the entry session, else the research history."""
    if deep is not None and deep.covers(entry):
        return deep, "deep"
    if research is not None and research.covers(entry):
        return research, "research"
    return None, "none"


# --------------------------------------------------------------------- formations and labels
def label_at(captures: Sequence[_dt.datetime], close: _dt.datetime, next_open: _dt.datetime) -> Optional[_dt.datetime]:
    """The latest capture after the formation close and before the next open; None when there is none."""
    ok = [c for c in captures if close < c < next_open]
    return max(ok) if ok else None


def build(forms: Sequence[Tuple[str, Optional[str]]], cal: Any, captures: Dict[str, Sequence[_dt.datetime]],
          labelled: Dict[Tuple[str, _dt.datetime], List[str]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(formation rows, recommendations). captures: page -> its capture times; labelled: (page, capture time) -> the
    INVESTABLE names of that capture. A formation reads each page's latest capture in its window; a name labelled on
    either page is labelled."""
    rows: List[Dict[str, Any]] = []
    recs: List[Dict[str, Any]] = []
    active: Dict[str, Dict[str, Any]] = {}
    for i, (f, entry) in enumerate(forms):
        for sym in [s for s, r in active.items() if r["exit_formation_index"] <= i]:
            del active[sym]                                     # its exit is this formation's entry open
        row = {"formation": f, "entry": entry, "capture": None, "labelled": 0, "new": 0, "reselected": 0}
        if entry is None:
            row["note"] = "entry session not yet reached"
            rows.append(row)
            continue
        caps = {pg: label_at(ts, cal.close_at(f), cal.open_at(entry)) for pg, ts in sorted(captures.items())}
        caps = {pg: c for pg, c in caps.items() if c is not None}
        if PAGES[0] not in caps:
            row["note"] = "no capture between the close and the next open"
            rows.append(row)
            continue
        names = sorted({n for pg, c in caps.items() for n in labelled.get((pg, c), [])})
        row.update(capture=caps[PAGES[0]].strftime("%Y-%m-%dT%H:%M:%SZ"), labelled=len(names))
        for sym in names:
            if sym in active:
                active[sym]["reselected"] += 1
                row["reselected"] += 1
                continue
            j = i + HOLD_FORMATIONS
            exit_session = forms[j][1] if j < len(forms) else None
            rec = {"symbol": sym, "formation": f, "formation_index": i, "entry": entry, "exit_formation_index": j,
                   "exit": exit_session, "reselected": 0}
            active[sym] = rec
            recs.append(rec)
            row["new"] += 1
        rows.append(row)
    return rows, recs


def price(recs: List[Dict[str, Any]], deep: Dict[str, Bars], research: Dict[str, Bars], bench: Dict[str, Bars],
          last_day: str, forms: Sequence[Tuple[str, Optional[str]]], cost: float = COST_PER_SIDE) -> None:
    """Fill each recommendation's state and result in place."""
    for r in recs:
        src, name = pick_source(deep.get(r["symbol"]), research.get(r["symbol"]), r["entry"])
        r["source"] = name
        if r["entry"] > last_day:
            r["state"] = "pending"
            continue
        if src is None:
            r["state"] = "no_bars"                              # the data are missing: not the same as unfilled
            continue
        e = src.open_at(r["entry"])
        if e is None:
            r["state"] = "unfilled"
            continue
        r["entry_px"] = e
        closed = r["exit"] is not None and r["exit"] <= last_day
        if closed:
            x = src.open_at(r["exit"])
            if x is None:
                r["state"] = "exit_unpriced"
                continue
            r["state"], r["exit_px"], r["marked_on"] = "closed", x, r["exit"]
            gross = x / e - 1.0
        else:
            lc = src.last_close(last_day)
            if lc is None or lc[0] < r["entry"]:
                r["state"] = "open_unpriced"
                continue
            r["state"], r["mark_px"], r["marked_on"] = "open", lc[1], lc[0]
            gross = lc[1] / e - 1.0
        r["weeks_held"] = sum(1 for f, _e in forms if r["formation"] < f <= last_day)
        r["gross"] = gross
        r["net"] = (1.0 + gross) * (1.0 - cost) / (1.0 + cost) - 1.0
        for b in BENCHMARKS:
            bb = bench.get(b)
            key = b.split(".")[0].lower()
            if bb is None:
                continue
            b0 = bb.open_at(r["entry"])
            if closed:
                b1 = bb.open_at(r["exit"])
            else:
                lcb = bb.last_close(r["marked_on"])
                b1 = lcb[1] if lcb and lcb[0] == r["marked_on"] else None
            if b0 is not None and b1 is not None:
                r[key] = b1 / b0 - 1.0
                r["excess_" + key] = r["net"] - r[key]


def report(rows: Sequence[Dict[str, Any]], recs: Sequence[Dict[str, Any]], last_day: str) -> Dict[str, Any]:
    def stats(group: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
        out: Dict[str, Any] = {"n": len(group)}
        for k in ("gross", "net", "spy", "rsp", "excess_spy", "excess_rsp"):
            vals = [g[k] for g in group if k in g]
            if vals:
                out["mean_" + k] = sum(vals) / len(vals)
                out["median_" + k] = statistics.median(vals)
        for k in ("excess_spy", "excess_rsp"):
            vals = [g[k] for g in group if k in g]
            if vals:
                out["beat_" + k.split("_")[1]] = sum(1 for v in vals if v > 0) / len(vals)
        return out

    by_state: Dict[str, int] = {}
    for r in recs:
        by_state[r.get("state", "?")] = by_state.get(r.get("state", "?"), 0) + 1
    closed = [r for r in recs if r.get("state") == "closed"]
    opened = [r for r in recs if r.get("state") == "open"]
    labelled = sum(x["labelled"] for x in rows)
    return {"script_version": __version__, "last_day": last_day, "formations": len(rows),
            "formations_without_capture": sum(1 for x in rows if x.get("note", "").startswith("no capture")),
            "labelled": labelled, "recommendations": len(recs), "reselected": sum(x["reselected"] for x in rows),
            "by_state": by_state, "closed": stats(closed), "open": stats(opened),
            "per_formation": [{k: x.get(k) for k in ("formation", "entry", "labelled", "new", "reselected", "note")}
                              for x in rows],
            "rules": {"first_formation": FIRST_FORMATION, "hold_formations": HOLD_FORMATIONS,
                      "liquidity_usd": LIQUIDITY_USD, "cost_per_side": COST_PER_SIDE, "pages": list(PAGES),
                      "benchmarks": list(BENCHMARKS)}}


def summary(rep: Dict[str, Any]) -> List[str]:
    c, o = rep["closed"], rep["open"]
    lines = [f"paper recommendations to {rep['last_day']}: {rep['formations']} weekly formations "
             f"({rep['formations_without_capture']} without a capture), {rep['recommendations']} recommendations, "
             f"{rep['reselected']} re-selections while held",
             "  states: " + ", ".join(f"{k} {v}" for k, v in sorted(rep["by_state"].items()))]
    for name, g in (("closed (4 weeks)", c), ("open (marked)", o)):
        if g["n"] and "mean_net" in g:
            lines.append(f"  {name}: {g['n']}, mean net {g['mean_net']:+.2%}, vs SPY {g.get('mean_excess_spy', float('nan')):+.2%} "
                         f"(beat {g.get('beat_spy', float('nan')):.0%}), vs RSP {g.get('mean_excess_rsp', float('nan')):+.2%} "
                         f"(beat {g.get('beat_rsp', float('nan')):.0%})")
        else:
            lines.append(f"  {name}: {g['n']}")
    return lines


# --------------------------------------------------------------------- BigQuery
def sql_captures(p: str, d: str) -> str:
    return (f"SELECT DISTINCT source_page, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS captured_at "
            f"FROM `{p}.{d}.v_universe` WHERE source_page IN ('Global_Markets', 'Market_Leaders') "
            f"AND snapshot_date >= DATE '{FIRST_FORMATION}'")


def sql_labels(p: str, d: str) -> str:
    return f"""WITH x AS (
  SELECT source_page, symbol, captured_at, snapshot_date, UPPER(IFNULL(CAST(investability_status AS STRING), '')) AS status,
    current_price, avg_volume_30d, UPPER(CAST(asset_class AS STRING)) AS asset_class
  FROM `{p}.{d}.v_universe`
  WHERE source_page IN ('Global_Markets', 'Market_Leaders') AND snapshot_date >= DATE '{FIRST_FORMATION}'
    AND ENDS_WITH(symbol, '.US')
  QUALIFY ROW_NUMBER() OVER (PARTITION BY source_page, symbol, captured_at ORDER BY snapshot_date DESC) = 1)
SELECT source_page, symbol, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS captured_at
FROM x WHERE status = 'INVESTABLE' AND asset_class = 'EQUITY' AND current_price > 0
  AND avg_volume_30d * current_price >= {LIQUIDITY_USD:.0f}"""


def _quoted(symbols: Sequence[str]) -> str:
    ok = sorted({s for s in symbols if _SYM.match(s)})
    if not ok:
        raise Stop("no symbol to price")
    return ", ".join(f"'{s}'" for s in ok)


def sql_deep_bars(p: str, d: str, symbols: Sequence[str]) -> str:
    return f"""SELECT symbol, CAST(date AS STRING) AS date, open, close, adj_close, volume
FROM `{p}.{d}.symbol_bars_daily` WHERE date >= DATE '{FIRST_FORMATION}' AND symbol IN ({_quoted(symbols)})
QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1"""


def sql_research_bars(p: str, d: str, symbols: Sequence[str]) -> str:
    return f"""WITH ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{p}.{d}.research_fetches` WHERE status = 'ok' AND symbol IN ({_quoted(symbols)}) GROUP BY symbol)
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.open, b.close, b.adj_close, b.volume
FROM `{p}.{d}.research_stock_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{FIRST_FORMATION}'
UNION ALL
SELECT b.symbol, CAST(b.date AS STRING) AS date, b.open, b.close, b.adj_close, b.volume
FROM `{p}.{d}.research_fund_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date >= DATE '{FIRST_FORMATION}'"""


def group(rows: Sequence[Dict[str, Any]]) -> Dict[str, Bars]:
    by: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        by.setdefault(str(r["symbol"]).upper(), []).append(r)
    return {s: Bars(rs) for s, rs in by.items()}


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _F, _I = "STRING", "FLOAT", "INTEGER"
SCHEMA_RUNS = [
    _f("run", _S, "REQUIRED", "identity of the run"),
    _f("made_at", "TIMESTAMP", "REQUIRED", "when the run was made (UTC)"),
    _f("last_day", "DATE", "REQUIRED", "the last session with bars"),
    _f("report", _S, "REQUIRED", "the counts-only report (JSON)"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_EPISODES = [
    _f("run", _S, "REQUIRED", "the run (paper_rec_runs)"),
    _f("symbol", _S, "REQUIRED", "the name"),
    _f("formation", "DATE", "REQUIRED", "the formation session"),
    _f("entry", "DATE", "NULLABLE", "the entry session (its open)"),
    _f("exit", "DATE", "NULLABLE", "the exit session (its open); null until known"),
    _f("state", _S, "REQUIRED", "pending, no_bars, unfilled, open, closed, open_unpriced or exit_unpriced"),
    _f("source", _S, "REQUIRED", "deep, research or none"),
    _f("weeks_held", _I, "NULLABLE", "formations passed since the entry"),
    _f("reselected", _I, "REQUIRED", "times labelled again while held"),
    _f("entry_px", _F, "NULLABLE", "adjusted open at entry"),
    _f("exit_px", _F, "NULLABLE", "adjusted open at exit"),
    _f("mark_px", _F, "NULLABLE", "last adjusted close of an open recommendation"),
    _f("marked_on", "DATE", "NULLABLE", "the day of the exit or of the mark"),
    _f("gross", _F, "NULLABLE", "return, gross"),
    _f("net", _F, "NULLABLE", "return, net of 0.30% a side"),
    _f("spy", _F, "NULLABLE", "SPY over the same opens (or to the mark's close)"),
    _f("rsp", _F, "NULLABLE", "RSP over the same opens (or to the mark's close)"),
    _f("excess_spy", _F, "NULLABLE", "net less SPY"),
    _f("excess_rsp", _F, "NULLABLE", "net less RSP"),
]
SPEC_RUNS = (SCHEMA_RUNS, None, ["run"], "Paper recommendations: one row a run, counts only (paper_recommendations.py); append-only")
SPEC_EPISODES = (SCHEMA_EPISODES, None, ["run", "state"],
                 "Paper recommendations: every buy of the page held four weeks, as it stood at each run (paper_recommendations.py); append-only")


def episode_rows(recs: Sequence[Dict[str, Any]], run: str) -> List[Dict[str, Any]]:
    keys = [f["name"] for f in SCHEMA_EPISODES]
    out = []
    for r in recs:
        row = {k: r.get(k) for k in keys}
        row["run"] = run
        row["state"] = r.get("state", "pending")
        row["source"] = r.get("source", "none")
        out.append(row)
    return out


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Every buy the page gives, held as a paper recommendation for four weeks.")
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--out", default="paper_recommendations.json")
    args = ap.parse_args(argv)
    if os.environ.get("TFB_PAPER_RECS", "on").strip().lower() in ("off", "0", "false", "no"):
        _out("TFB_PAPER_RECS is off: nothing was read")
        return 0
    import archive_market_series as ams
    import archive_symbol_deep as asd
    import capture_safety as cs
    import portfolio_evidence as pe
    project = os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = os.environ.get("TFB_BQ_DATASET", "tfb_archive")
    location = os.environ.get("TFB_BQ_LOCATION", "US")
    try:
        cfg, _sha = pe.load_config()
        cal = pe.Calendar.from_config(cfg)
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        now = now_fn()
        last_session = cs.last_completed_session(now)
        sessions = cal.sessions(FIRST_FORMATION, (_dt.date.fromisoformat(last_session) + _dt.timedelta(days=60)).isoformat())
        forms_all = pe.formations(sessions, FIRST_FORMATION)
        forms = [(f, e if e is not None and f <= last_session else None) for f, e in forms_all if f <= last_session]
        forms_hold = forms_all                                 # exits look ahead on the calendar, never on data
        captures: Dict[str, List[_dt.datetime]] = {}
        for r in query(sql_captures(project, dataset)):
            captures.setdefault(str(r["source_page"]), []).append(_ts(r["captured_at"]))
        labelled: Dict[Tuple[str, _dt.datetime], List[str]] = {}
        for r in query(sql_labels(project, dataset)):
            labelled.setdefault((str(r["source_page"]), _ts(r["captured_at"])), []).append(str(r["symbol"]).upper())
        rows, recs = build(forms, cal, captures, labelled)
        for r in recs:                                          # the exit comes from the full calendar
            j = r["exit_formation_index"]
            r["exit"] = forms_hold[j][1] if j < len(forms_hold) else None
        symbols = sorted({r["symbol"] for r in recs})
        deep = group(query(sql_deep_bars(project, dataset, symbols + list(BENCHMARKS)))) if symbols else {}
        research = group(query(sql_research_bars(project, dataset, symbols + list(BENCHMARKS)))) if symbols else {}
        bench = {b: (deep.get(b) if deep.get(b) and deep[b].covers(FIRST_FORMATION) else research.get(b)) for b in BENCHMARKS}
        bars_last = max([b.dates[-1] for b in deep.values() if b.dates] + [b.dates[-1] for b in research.values() if b.dates] or [FIRST_FORMATION])
        last_day = min(last_session, bars_last)
        price(recs, deep, research, bench, last_day, forms)
        rep = report(rows, recs, last_day)
        text = json.dumps(rep, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(rep):
            _out(line)
        if args.write:
            run = "pr-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
            run_id = os.environ.get("GITHUB_RUN_ID") or None
            for table, spec in ((TABLE_RUNS, SPEC_RUNS), (TABLE_EPISODES, SPEC_EPISODES)):
                asd.ensure_table(session, project, dataset, table, spec=spec)
            asd.load(session, project, dataset, location, TABLE_EPISODES, None, episode_rows(recs, run), run_id,
                     schema=SCHEMA_EPISODES, disposition="WRITE_APPEND")
            asd.load(session, project, dataset, location, TABLE_RUNS, None, [{
                "run": run, "made_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "last_day": last_day, "report": text,
                "report_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(), "script_version": __version__,
                "code_commit": os.environ.get("GITHUB_SHA") or None, "run_id": run_id}], run_id,
                schema=SCHEMA_RUNS, disposition="WRITE_APPEND")
            _out(f"recorded run {run}: {len(recs)} recommendations")
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol
        _out("stopped: " + re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
