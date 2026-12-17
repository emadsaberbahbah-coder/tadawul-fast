#!/usr/bin/env python3
"""scripts/paper_recommendations.py - every buy the page gives, held as a paper recommendation for four weeks.

VERSION 1.1.0 (2026-12-18)

WHY
Owner, 18 Dec 2026 00:58 Riyadh: "if there is a recommendation to buy it will not disappear after one day; also we
should measure whether our recommendation to buy achieved the best return or not". The audit of that night found
682 buy episodes on 317 names from 31 Oct to 17 Dec, a median life of two sessions, 44% of them one session: the
INVESTABLE label is re-decided every day against a hard threshold, so the list flickers and no buy is ever measured
over a life of its own. ChatGPT ruled the same night (P1): give every buy a lifecycle on the portfolio-evidence
calendar - formation on the last US session of each week, entry at the next scheduled open, a four-week hold, no
duplicate positions and no reset of the holding clock - and keep the daily label history apart from the active paper
recommendations. Stop- or SELL-triggered exits are separate registered experiments and are not here.

1.1.0 - ChatGPT's review of 1.0.0 (370f250f; its P1 suite tests/test_paper_recommendations_review.py, 10 of 11 failed):
  membership   a formation is final only once its entry open has passed (its deadline); before that its names are
               provisional and counted apart, never as recommendations. A final formation reads, on each page, the
               latest COMPLETE capture after its close and before its deadline (rows at least 95% of the page's median
               capture); the capture times and row counts are its evidence. The first complete run that records a
               formation as final freezes those captures: later runs read the same captures, and a different latest
               capture or a different membership is flagged, never silently used. Both pages are kept; a name on both
               is one recommendation; names are sorted; each formation has a membership digest (kept in the archive,
               not in the public report) and each recommendation a stable episode id. Every formation before the
               forward start (FORWARD_START; None = the forward trial is not armed) is a replay, labelled as such.
  fills        an entry is resolved before it can block a later selection: a verified non-trading day (a bar with no
               volume) at the entry is unfilled and holds nothing; missing evidence (no_bars) is unresolved - it is not
               a holding and not a fill, and it defers a re-selection of the same name (counted as blocked) rather
               than allow a duplicate. pending is kept only for an entry session not yet completed. An exit whose
               session has passed without a price (exit_unpriced) keeps the name blocked. A closed holding's age stops
               at its exit (four weeks).
  prices       a valid close is kept even when the open is missing. Each recommendation and each benchmark chooses its
               source by the exact dates it needs (entry open; exit open, or the mark's close): the deep set when it
               decides them, else one complete alternative (the research history) for all of them - never two
               sources in one return, never chosen by outcome, and never past a verified non-trading day. A second
               source that decides differently is flagged; a mark older than the last session is flagged stale.
               A closed or unfilled outcome is final: later runs carry the archived one (a deep-set rotation cannot
               undo it) and flag, never apply, a recomputation that differs.
  reporting    every average says its denominator: per benchmark the paired count, the missing count, mean net and
               excess over the pairs and the wins among them - no bare win rate. With --universe, each closed
               recommendation is ranked within the same formation's eligible universe over identical opens
               (percentile, excess over the universe median, coverage).
  publication  the run row is written last, after the episodes are loaded, read back and matched by count and digest;
               the run row is read back too. A run whose report equals the last complete run's is not written again.

WHAT IT DOES (read only on the archive; research, nothing live reads it)
  1. Formations: the last NYSE session of each calendar week from 30 Oct 2026 (portfolio_evidence's calendar).
  2. The label at a final formation: the page's own INVESTABLE label (Global_Markets or Market_Leaders), US listings,
     equity, price above 0 and 30-day dollar volume of at least 1,000,000 USD, in the frozen captures. No complete
     Global_Markets capture in the window: the formation adds nothing, and a later capture is never used in its place.
  3. A paper recommendation: a name labelled at a final formation and not held. Entry at the adjusted open of the
     next session; exit at the adjusted open of the session after the fourth formation that follows. A held name
     labelled again is re-selected; its clock is not reset and nothing is added.
  4. Its result: gross and net of 0.30% a side (the research registry's base cost), against SPY and RSP over the same
     two opens (no cost). An open recommendation is marked at its last close and is not counted as closed.

WHAT IT WRITES (only with --write; every load is an append)
  paper_rec_runs      one row a run: the full report, its SHA-256 and the episodes' count and digest
  paper_rec_episodes  one row a recommendation as it stood at that run
THE LOG AND THE --out FILE hold counts and averages only - never a symbol, never a membership digest.
"""
from __future__ import annotations

import argparse
import copy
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

__version__ = "1.1.0"

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__file__).resolve().parent))

FIRST_FORMATION = "2026-10-30"
FORWARD_START: Optional[str] = None        # the first formation of the forward trial; None: not armed, all replay
HOLD_FORMATIONS = 4
LIQUIDITY_USD = 1_000_000.0
COST_PER_SIDE = 0.003
COMPLETE_SHARE = 0.95                       # a capture is complete with at least this share of its page's median rows
CONFLICT_TOLERANCE = 1e-6                   # two sources (or a stored and a recomputed outcome) differ beyond this
PAGES = ("Global_Markets", "Market_Leaders")
BENCHMARKS = ("SPY.US", "RSP.US")
TABLE_RUNS, TABLE_EPISODES = "paper_rec_runs", "paper_rec_episodes"
QUERY_LABEL = "paper-recommendations"
UTC = _dt.timezone.utc
_SYM = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,15}\.US$")

DECIDED = ("unfilled", "open", "closed")    # states a source can decide on its own
FINAL = ("unfilled", "closed")              # outcomes later runs carry from the archive
HOLDING = ("open", "closed", "open_unpriced", "exit_unpriced")   # an entry that was filled
UNRESOLVED_ENTRY = ("no_bars", "pending")


class Stop(RuntimeError):
    pass


def _out(msg: str) -> None:
    print(msg, flush=True)


def _ts(v: Any) -> _dt.datetime:
    if isinstance(v, _dt.datetime):
        return (v if v.tzinfo else v.replace(tzinfo=UTC)).astimezone(UTC)
    s = str(v).strip()
    if re.fullmatch(r"-?\d+(\.\d+)?([eE][+-]?\d+)?", s):
        return _dt.datetime.fromtimestamp(float(s), tz=UTC)
    s = s.replace(" UTC", "+00:00").replace("Z", "+00:00")
    t = _dt.datetime.fromisoformat(s)
    return (t if t.tzinfo else t.replace(tzinfo=UTC)).astimezone(UTC)


def _iso(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _int(v: Any) -> Optional[int]:
    f = _num(v)
    return int(f) if f is not None else None


def _day(v: Any) -> Optional[str]:
    return None if v in (None, "") else str(v)[:10]


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def episode_id(formation: str, symbol: str) -> str:
    """Stable across runs: the same formation and name are always the same recommendation."""
    return "pe-" + _sha(f"paper-rec|{formation}|{symbol}")[:20]


def origin_of(formation: str) -> str:
    return "forward" if FORWARD_START is not None and formation >= FORWARD_START else "replay"


# --------------------------------------------------------------------- bars
class Bars:
    """One source's bars of one symbol. A date has an adjusted close when its close, adjusted close and volume are
    above 0; an adjusted open (open x adj_close / close) when its open is too; a bar with no volume is a verified day
    without trading; a date without a bar is missing evidence."""

    def __init__(self, rows: Sequence[Dict[str, Any]]):
        self.opens: Dict[str, float] = {}
        self.closes: Dict[str, float] = {}
        self.halts: set = set()
        for r in rows:
            d = _day(r.get("date"))
            if d is None:
                continue
            o, c, a, v = _num(r.get("open")), _num(r.get("close")), _num(r.get("adj_close")), _num(r.get("volume"))
            if v is not None and v == 0:
                self.halts.add(d)
                self.opens.pop(d, None)
                self.closes.pop(d, None)
                continue
            if c is None or a is None or v is None or c <= 0 or a <= 0 or v < 0:
                continue
            self.halts.discard(d)
            self.closes[d] = a
            if o is not None and o > 0:
                self.opens[d] = o * a / c
            else:
                self.opens.pop(d, None)
        self.dates = sorted(self.closes)

    def open_at(self, day: str) -> Optional[float]:
        return self.opens.get(day)

    def close_at(self, day: str) -> Optional[float]:
        return self.closes.get(day)

    def last_close(self, upto: str) -> Optional[Tuple[str, float]]:
        best = None
        for d in self.dates:
            if d > upto:
                break
            best = (d, self.closes[d])
        return best

    def status(self, day: str) -> str:
        """'price' (an adjusted open), 'halt' (a verified day without trading) or 'missing'."""
        if day in self.opens:
            return "price"
        if day in self.halts:
            return "halt"
        return "missing"


def resolve_one(src: "Bars", entry: str, exit_day: Optional[str], last_day: str) -> Optional[Dict[str, Any]]:
    """What one source says about a recommendation: None when it has no evidence at the entry."""
    s = src.status(entry)
    if s == "missing":
        return None
    if s == "halt":
        return {"state": "unfilled"}
    e = src.open_at(entry)
    out: Dict[str, Any] = {"entry_px": e}
    if exit_day is not None and exit_day <= last_day:
        sx = src.status(exit_day)
        if sx == "price":
            x = src.open_at(exit_day)
            out.update(state="closed", exit_px=x, marked_on=exit_day, gross=x / e - 1.0)
        else:
            out.update(state="exit_unpriced", exit_halt=(sx == "halt"))
        return out
    lc = src.last_close(last_day)
    if lc is None or lc[0] < entry:
        out.update(state="open_unpriced")
        return out
    out.update(state="open", mark_px=lc[1], marked_on=lc[0], gross=lc[1] / e - 1.0)
    return out


def _decided(r: Dict[str, Any]) -> bool:
    return r["state"] in DECIDED or (r["state"] == "exit_unpriced" and bool(r.get("exit_halt")))


def choose(sources: Sequence[Tuple[str, Optional["Bars"]]], entry: str, exit_day: Optional[str],
           last_day: str) -> Tuple[str, Optional[Dict[str, Any]], List[str]]:
    """(source, its result, flags). The first source whose evidence decides every date the recommendation needs; else
    the first with evidence at the entry (an unresolved exit or mark); else none. A verified day without trading is
    evidence: a later source is never used past it."""
    said = [(n, resolve_one(b, entry, exit_day, last_day)) for n, b in sources if b is not None]
    said = [(n, r) for n, r in said if r is not None]
    flags: List[str] = []
    decided = [(n, r) for n, r in said if _decided(r)]
    if decided:
        name, pick = decided[0]
        for _n, other in decided[1:]:
            if other["state"] != pick["state"] or (
                    "gross" in pick and "gross" in other and abs(other["gross"] - pick["gross"]) > CONFLICT_TOLERANCE):
                flags.append("source_conflict")
                break
        return name, pick, flags
    if said:
        return said[0][0], said[0][1], flags
    return "none", None, flags


def bench_return(sources: Sequence[Tuple[str, Optional["Bars"]]], start: str, end: str,
                 end_is_close: bool) -> Tuple[Optional[float], str, bool]:
    """(return, source, conflict) of a benchmark from the open at `start` to the open (or close) at `end`, both in
    one source: the first source that has both."""
    got = []
    for n, b in sources:
        if b is None:
            continue
        p0 = b.open_at(start)
        p1 = b.close_at(end) if end_is_close else b.open_at(end)
        if p0 is not None and p1 is not None:
            got.append((n, p1 / p0 - 1.0))
    if not got:
        return None, "none", False
    conflict = any(abs(v - got[0][1]) > CONFLICT_TOLERANCE for _n, v in got[1:])
    return got[0][1], got[0][0], conflict


# --------------------------------------------------------------------- formations and membership
def label_at(captures: Sequence[_dt.datetime], close: _dt.datetime, next_open: _dt.datetime) -> Optional[_dt.datetime]:
    """The latest capture after the formation close and before the next open; None when there is none."""
    ok = [c for c in captures if close < c < next_open]
    return max(ok) if ok else None


def complete_captures(captures: Dict[str, Dict[_dt.datetime, Optional[int]]]) -> Dict[str, List[_dt.datetime]]:
    """Per page, the captures with at least COMPLETE_SHARE of the page's median rows (a capture whose rows are not
    reported is kept; its evidence says so)."""
    out: Dict[str, List[_dt.datetime]] = {}
    for page, caps in captures.items():
        known = [n for n in caps.values() if n is not None]
        floor = COMPLETE_SHARE * statistics.median(known) if known else None
        out[page] = sorted(t for t, n in caps.items() if floor is None or n is None or n >= floor)
    return out


def membership_digest(formation: str, caps: Dict[str, str], names: Sequence[Tuple[str, str]]) -> str:
    return _sha(json.dumps({"formation": formation, "captures": caps, "names": [list(x) for x in names]},
                           sort_keys=True, separators=(",", ":")))


def memberships(forms: Sequence[Tuple[str, Optional[str]]], cal: Any,
                captures: Dict[str, Dict[_dt.datetime, Optional[int]]],
                labelled: Dict[Tuple[str, _dt.datetime], List[str]], now: _dt.datetime,
                frozen: Optional[Dict[str, Dict[str, Any]]] = None) -> List[Dict[str, Any]]:
    """One row a formation. status: final (its entry open has passed), provisional (not yet), no_capture (final, no
    complete Global_Markets capture in its window) or no_entry (the calendar has no next session). `frozen`:
    formation -> the final row the last complete run recorded (its captures are read again, not re-chosen)."""
    frozen = frozen or {}
    usable = complete_captures(captures)
    rows: List[Dict[str, Any]] = []
    for f, entry in forms:
        row: Dict[str, Any] = {"formation": f, "entry": entry, "origin": origin_of(f), "labelled": 0, "new": 0,
                               "reselected": 0, "blocked": 0, "captures": {}, "flags": [], "names": []}
        rows.append(row)
        if entry is None:
            row["status"] = "no_entry"
            continue
        close, deadline = cal.close_at(f), cal.open_at(entry)
        row["deadline"] = _iso(deadline)
        chosen = {pg: label_at(usable.get(pg, []), close, deadline) for pg in PAGES}
        chosen = {pg: t for pg, t in chosen.items() if t is not None}
        held = frozen.get(f)
        if held is not None and held.get("captures"):
            stored = {pg: _ts(v["captured_at"]) for pg, v in held["captures"].items()}
            if {pg: _iso(t) for pg, t in stored.items()} != {pg: _iso(t) for pg, t in chosen.items()}:
                row["flags"].append("capture_changed")
            chosen = stored
        if now < deadline:
            row["status"] = "provisional"
        elif PAGES[0] not in chosen:
            row["status"] = "no_capture"
            continue
        else:
            row["status"] = "final"
        row["captures"] = {pg: {"captured_at": _iso(t), "rows": captures.get(pg, {}).get(t)}
                           for pg, t in sorted(chosen.items())}
        if PAGES[0] not in chosen:
            continue
        pages_of: Dict[str, List[str]] = {}
        for pg, t in sorted(chosen.items()):
            for s in labelled.get((pg, t), []):
                pages_of.setdefault(s, [])
                if pg not in pages_of[s]:
                    pages_of[s].append(pg)
        row["names"] = [(s, ",".join(sorted(p))) for s, p in sorted(pages_of.items())]
        row["labelled"] = len(row["names"])
        row["digest"] = membership_digest(f, {pg: v["captured_at"] for pg, v in row["captures"].items()}, row["names"])
        if held is not None and held.get("digest") and held["digest"] != row["digest"]:
            row["flags"].append("membership_changed")
    return rows


# --------------------------------------------------------------------- the ledger
def ledger(rows: List[Dict[str, Any]], exits: Sequence[Tuple[str, Optional[str]]],
           resolve: Callable[[Dict[str, Any]], None]) -> List[Dict[str, Any]]:
    """The recommendations of the final formations, in order. `exits`: the calendar's formations (they reach past the
    data). `resolve(rec)` fills a recommendation's state and result; it runs as the recommendation is made, so a later
    formation knows whether the entry was filled."""
    recs: List[Dict[str, Any]] = []
    active: Dict[str, Dict[str, Any]] = {}
    for i, row in enumerate(rows):
        if row["status"] != "final":
            continue
        for sym, r in list(active.items()):
            if r["exit_formation_index"] <= i and r["state"] != "exit_unpriced":
                del active[sym]                       # its exit is this formation's entry open (or earlier)
        for sym, pages in row["names"]:
            held = active.get(sym)
            if held is not None:
                if held["state"] in HOLDING:
                    held["reselected"] += 1
                    row["reselected"] += 1
                else:                                 # an unresolved entry: not a holding, and no duplicate either
                    held["blocked"] += 1
                    row["blocked"] += 1
                continue
            j = i + HOLD_FORMATIONS
            rec = {"episode_id": episode_id(row["formation"], sym), "symbol": sym, "pages": pages,
                   "origin": row["origin"], "formation": row["formation"], "formation_index": i,
                   "entry": row["entry"], "exit_formation_index": j,
                   "exit_formation": exits[j][0] if j < len(exits) else None,
                   "exit": exits[j][1] if j < len(exits) else None, "reselected": 0, "blocked": 0, "flags": []}
            resolve(rec)
            recs.append(rec)
            row["new"] += 1
            if rec["state"] != "unfilled":
                active[sym] = rec
    return recs


_CARRY = ("state", "source", "entry_px", "exit_px", "mark_px", "marked_on", "gross", "net", "spy", "rsp",
          "excess_spy", "excess_rsp", "spy_source", "rsp_source", "weeks_held")
_BENCH_FIELDS = ("spy", "rsp", "excess_spy", "excess_rsp", "spy_source", "rsp_source")


def make_resolver(deep: Dict[str, Bars], research: Dict[str, Bars], last_day: str,
                  exits: Sequence[Tuple[str, Optional[str]]], stored: Optional[Dict[str, Dict[str, Any]]] = None,
                  cost: float = COST_PER_SIDE) -> Callable[[Dict[str, Any]], None]:
    stored = stored or {}
    fdates = [f for f, _e in exits]

    def resolve(r: Dict[str, Any]) -> None:
        r.setdefault("flags", [])
        r["source"] = "none"
        if r["entry"] > last_day:
            r["state"] = "pending"
        else:
            sym = r["symbol"]
            name, got, flags = choose((("deep", deep.get(sym)), ("research", research.get(sym))),
                                      r["entry"], r["exit"], last_day)
            r["flags"].extend(flags)
            r["source"] = name
            if got is None:
                r["state"] = "no_bars"                 # missing evidence: unresolved, not unfilled
            else:
                r.update({k: v for k, v in got.items() if k != "exit_halt"})
                if got.get("exit_halt"):
                    r["flags"].append("exit_halt")
        if r["state"] in HOLDING:
            end = min(last_day, r["exit_formation"] or last_day)
            r["weeks_held"] = sum(1 for f in fdates if r["formation"] < f <= end)
        if "gross" in r:
            r["net"] = (1.0 + r["gross"]) * (1.0 - cost) / (1.0 + cost) - 1.0
            closed = r["state"] == "closed"
            if not closed and r.get("marked_on", last_day) < last_day:
                r["flags"].append("stale_mark")
            for b in BENCHMARKS:
                key = b.split(".")[0].lower()
                v, src, conflict = bench_return((("deep", deep.get(b)), ("research", research.get(b))),
                                                r["entry"], r["marked_on"], end_is_close=not closed)
                if conflict:
                    r["flags"].append("benchmark_conflict")
                if v is None:
                    r["flags"].append(key + "_missing")
                    continue
                r[key], r[key + "_source"] = v, src
                r["excess_" + key] = r["net"] - v
        old = stored.get(r["episode_id"])
        if old is not None and old.get("state") in FINAL:
            fresh = {k: r.get(k) for k in _CARRY}
            old_net = _num(old.get("net"))
            differs = fresh["state"] in DECIDED and (
                fresh["state"] != old["state"] or
                (old_net is not None and fresh.get("net") is not None and abs(fresh["net"] - old_net) > CONFLICT_TOLERANCE))
            for k in _CARRY:
                r.pop(k, None)
                v = old.get(k)
                if v is None and fresh.get(k) is not None and k in _BENCH_FIELDS:
                    v = fresh[k]                       # a benchmark the archive lacked may be filled, never changed
                if v is None:
                    continue
                if k in ("state", "source", "spy_source", "rsp_source"):
                    r[k] = str(v)
                elif k == "marked_on":
                    r[k] = _day(v)
                elif k == "weeks_held":
                    r[k] = _int(v)
                else:
                    r[k] = _num(v)
            keep = []
            for x in r["flags"]:
                if x in ("spy_missing", "rsp_missing") and r.get(x.split("_")[0]) is not None:
                    continue
                if x in ("source_conflict", "exit_halt", "stale_mark", "benchmark_conflict"):
                    continue                           # the archived outcome stands; only its own conflict is flagged
                keep.append(x)
            r["flags"] = keep + ["carried"] + (["stored_conflict"] if differs else [])
        r["flags"] = sorted(set(r["flags"]))

    return resolve


# --------------------------------------------------------------------- the eligible universe (with --universe)
def universe_rank(recs: Sequence[Dict[str, Any]], returns: Dict[str, Dict[str, Optional[float]]]) -> Dict[str, Any]:
    """Each closed recommendation within its formation's eligible universe over the same two opens.
    returns: formation -> {universe name: gross return or None (not priced)}."""
    per_form = []
    for f in sorted(returns):
        vals = [v for v in returns[f].values() if v is not None]
        per_form.append({"formation": f, "eligible": len(returns[f]), "priced": len(vals),
                         "coverage": (len(vals) / len(returns[f])) if returns[f] else None,
                         "median": statistics.median(vals) if vals else None})
    pct, exc, top = [], [], 0
    uncovered = 0
    for r in recs:
        if r.get("state") != "closed" or r.get("gross") is None:
            continue
        vals = [v for v in (returns.get(r["formation"]) or {}).values() if v is not None]
        if not vals:
            uncovered += 1
            continue
        g = r["gross"]
        below = sum(1 for v in vals if v < g - 1e-12)
        same = sum(1 for v in vals if abs(v - g) <= 1e-12)
        p = (below + 0.5 * same) / len(vals)
        r["universe_percentile"] = p
        r["universe_excess"] = g - statistics.median(vals)
        pct.append(p)
        exc.append(r["universe_excess"])
        top += p >= 0.75
    out: Dict[str, Any] = {"formations": per_form, "closed_ranked": len(pct), "closed_unranked": uncovered}
    if pct:
        out.update(mean_percentile=sum(pct) / len(pct), median_percentile=statistics.median(pct),
                   mean_excess_vs_median=sum(exc) / len(exc), median_excess_vs_median=statistics.median(exc),
                   top_quartile=top)
    return out


def sql_universe(p: str, d: str, spans: Sequence[Tuple[str, str, str, str, str]]) -> str:
    """spans: (formation, page, captured_at ISO, entry, exit). Every eligible name of those captures (the label's
    rules without the label) and its gross return from the entry open to the exit open, in one source: the deep set
    when it has both opens, else the research history; a name with a day without trading at either is not priced."""
    if not spans:
        raise Stop("no closed formation to rank")
    for f, pg, t, e, x in spans:
        if pg not in PAGES or not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", s or "") for s in (f, e, x)) \
                or not re.fullmatch(r"[0-9T:.\-]+Z", t):
            raise Stop("malformed universe span")
    structs = ",\n    ".join(
        f"STRUCT(DATE '{f}' AS formation, '{pg}' AS page, TIMESTAMP '{t}' AS captured_at, DATE '{e}' AS entry, "
        f"DATE '{x}' AS exit_day)" for f, pg, t, e, x in spans)
    days = ", ".join(sorted({f"DATE '{e}'" for _f, _p, _t, e, _x in spans} | {f"DATE '{x}'" for *_a, x in spans}))
    return f"""WITH f AS (SELECT * FROM UNNEST([
    {structs}])),
v AS (
  SELECT v.source_page, v.symbol, v.captured_at, UPPER(CAST(v.asset_class AS STRING)) AS asset_class, v.current_price,
    v.avg_volume_30d
  FROM `{p}.{d}.v_universe` v
  WHERE v.source_page IN ('Global_Markets', 'Market_Leaders') AND v.snapshot_date >= DATE '{FIRST_FORMATION}'
    AND ENDS_WITH(v.symbol, '.US')
  QUALIFY ROW_NUMBER() OVER (PARTITION BY v.source_page, v.symbol, v.captured_at ORDER BY v.snapshot_date DESC) = 1),
u AS (
  SELECT DISTINCT f.formation, f.entry, f.exit_day, v.symbol FROM f JOIN v ON v.source_page = f.page AND v.captured_at = f.captured_at
  WHERE v.asset_class = 'EQUITY' AND v.current_price > 0 AND v.avg_volume_30d * v.current_price >= {LIQUIDITY_USD:.0f}),
deep AS (
  SELECT symbol, date, open, close, adj_close, volume FROM `{p}.{d}.symbol_bars_daily`
  WHERE date IN ({days}) AND symbol IN (SELECT DISTINCT symbol FROM u)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, date ORDER BY captured_at DESC) = 1),
ok AS (
  SELECT symbol, ARRAY_AGG(fetch_id ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)] AS fetch_id
  FROM `{p}.{d}.research_fetches` WHERE status = 'ok' AND symbol IN (SELECT DISTINCT symbol FROM u) GROUP BY symbol),
hist AS (
  SELECT b.symbol, b.date, b.open, b.close, b.adj_close, b.volume
  FROM `{p}.{d}.research_stock_bars` b JOIN ok USING (symbol, fetch_id) WHERE b.date IN ({days})),
px AS (
  SELECT 'deep' AS src, symbol, date, volume = 0 AS halt,
    IF(open > 0 AND close > 0 AND adj_close > 0 AND volume > 0, open * adj_close / close, NULL) AS aopen FROM deep
  UNION ALL
  SELECT 'hist', symbol, date, volume = 0,
    IF(open > 0 AND close > 0 AND adj_close > 0 AND volume > 0, open * adj_close / close, NULL) FROM hist),
r AS (
  SELECT u.formation, u.symbol,
    MAX(IF(px.src = 'deep' AND px.date = u.entry, px.aopen, NULL)) AS d0,
    MAX(IF(px.src = 'deep' AND px.date = u.exit_day, px.aopen, NULL)) AS d1,
    MAX(IF(px.src = 'hist' AND px.date = u.entry, px.aopen, NULL)) AS h0,
    MAX(IF(px.src = 'hist' AND px.date = u.exit_day, px.aopen, NULL)) AS h1,
    LOGICAL_OR(IFNULL(px.halt, FALSE)) AS halted
  FROM u LEFT JOIN px ON px.symbol = u.symbol AND px.date IN (u.entry, u.exit_day)
  GROUP BY u.formation, u.symbol)
SELECT CAST(formation AS STRING) AS formation, symbol,
  CASE WHEN halted THEN NULL WHEN d0 IS NOT NULL AND d1 IS NOT NULL THEN d1 / d0 - 1
       WHEN h0 IS NOT NULL AND h1 IS NOT NULL THEN h1 / h0 - 1 END AS ret
FROM r"""


# --------------------------------------------------------------------- the report
def _mean(vals: Sequence[float]) -> Optional[float]:
    return sum(vals) / len(vals) if vals else None


def stats(group_: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    out: Dict[str, Any] = {"n": len(group_)}
    for k in ("gross", "net"):
        vals = [g[k] for g in group_ if g.get(k) is not None]
        out["priced_" + k] = len(vals)
        if vals:
            out["mean_" + k] = _mean(vals)
            out["median_" + k] = statistics.median(vals)
    for b in BENCHMARKS:
        key = b.split(".")[0].lower()
        pairs = [g for g in group_ if g.get(key) is not None and g.get("net") is not None]
        side: Dict[str, Any] = {"paired": len(pairs), "missing": len(group_) - len(pairs)}
        if pairs:
            exc = [g["net"] - g[key] for g in pairs]
            side.update(mean_net=_mean([g["net"] for g in pairs]), mean_bench=_mean([g[key] for g in pairs]),
                        mean_excess=_mean(exc), median_excess=statistics.median(exc),
                        wins=sum(1 for v in exc if v > 0))
        out[key] = side
    return out


def report(rows: Sequence[Dict[str, Any]], recs: Sequence[Dict[str, Any]], last_day: str,
           universe: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    by_state: Dict[str, int] = {}
    flags: Dict[str, int] = {}
    origins: Dict[str, int] = {}
    for r in recs:
        by_state[r.get("state", "?")] = by_state.get(r.get("state", "?"), 0) + 1
        origins[r.get("origin", "replay")] = origins.get(r.get("origin", "replay"), 0) + 1
        for x in r.get("flags", []):
            if x != "carried":                        # provenance, kept on the episode: a re-run must give the same report
                flags[x] = flags.get(x, 0) + 1
    for x in rows:
        for fl in x.get("flags", []):
            flags[fl] = flags.get(fl, 0) + 1
    final = [x for x in rows if x.get("status") == "final"]
    prov = [x for x in rows if x.get("status") == "provisional"]
    rep = {"script_version": __version__, "last_day": last_day,
           "formations": len(final), "formations_provisional": len(prov),
           "formations_without_capture": sum(1 for x in rows if x.get("status") == "no_capture"),
           "labelled": sum(x.get("labelled", 0) for x in final), "recommendations": len(recs),
           "reselected": sum(x.get("reselected", 0) for x in final),
           "blocked_by_unresolved": sum(x.get("blocked", 0) for x in final),
           "provisional_candidates": sum(x.get("labelled", 0) for x in prov),
           "by_state": by_state, "by_origin": origins, "flags": flags,
           "closed": stats([r for r in recs if r.get("state") == "closed"]),
           "open": stats([r for r in recs if r.get("state") == "open"]),
           "per_formation": [{k: x.get(k) for k in ("formation", "entry", "deadline", "status", "origin", "captures",
                                                     "labelled", "new", "reselected", "blocked", "flags", "digest")}
                             for x in rows],
           "rules": {"first_formation": FIRST_FORMATION, "forward_start": FORWARD_START,
                     "hold_formations": HOLD_FORMATIONS, "liquidity_usd": LIQUIDITY_USD,
                     "cost_per_side": COST_PER_SIDE, "complete_share": COMPLETE_SHARE, "pages": list(PAGES),
                     "benchmarks": list(BENCHMARKS)}}
    if universe is not None:
        rep["universe"] = universe
    return rep


def public(rep: Dict[str, Any]) -> Dict[str, Any]:
    """The report without membership digests (a digest of a short list of names can be reversed by trial)."""
    out = copy.deepcopy(rep)
    for x in out.get("per_formation", []):
        x.pop("digest", None)
    return out


def summary(rep: Dict[str, Any]) -> List[str]:
    lines = [f"paper recommendations to {rep['last_day']}: {rep['formations']} final weekly formations "
             f"({rep['formations_without_capture']} without a complete capture, {rep['formations_provisional']} "
             f"provisional with {rep['provisional_candidates']} candidates not counted), {rep['recommendations']} "
             f"recommendations, {rep['reselected']} re-selections while held, {rep['blocked_by_unresolved']} deferred "
             f"behind an unresolved entry",
             "  states: " + (", ".join(f"{k} {v}" for k, v in sorted(rep["by_state"].items())) or "none"),
             "  origin: " + (", ".join(f"{k} {v}" for k, v in sorted(rep["by_origin"].items())) or "none")]
    if rep.get("flags"):
        lines.append("  flags: " + ", ".join(f"{k} {v}" for k, v in sorted(rep["flags"].items())))
    for name, g in (("closed (4 weeks)", rep["closed"]), ("open (marked)", rep["open"])):
        if not g["n"] or "mean_net" not in g:
            lines.append(f"  {name}: {g['n']}")
            continue
        parts = [f"  {name}: {g['n']}, mean net {g['mean_net']:+.2%} over {g['priced_net']}"]
        for b in BENCHMARKS:
            key = b.split(".")[0].lower()
            s = g[key]
            if s["paired"]:
                parts.append(f"vs {key.upper()}: paired {s['paired']} of {g['n']} ({s['missing']} missing), "
                             f"mean excess {s['mean_excess']:+.2%}, wins {s['wins']} of {s['paired']} paired")
            else:
                parts.append(f"vs {key.upper()}: no pair ({s['missing']} missing)")
        lines.append("; ".join(parts))
    u = rep.get("universe")
    if u:
        cov = ", ".join(f"{x['formation']} {x['priced']}/{x['eligible']}" for x in u["formations"])
        if u.get("closed_ranked"):
            lines.append(f"  vs the eligible universe (same opens): {u['closed_ranked']} ranked, "
                         f"{u['closed_unranked']} not; mean percentile {u['mean_percentile']:.2f}, median "
                         f"{u['median_percentile']:.2f}; mean excess over the universe median "
                         f"{u['mean_excess_vs_median']:+.2%}; top quartile {u['top_quartile']} of {u['closed_ranked']}")
        lines.append(f"  universe coverage (priced/eligible): {cov or 'none'}")
    return lines


# --------------------------------------------------------------------- BigQuery
def sql_captures(p: str, d: str) -> str:
    return (f"SELECT DISTINCT source_page, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS captured_at, "
            f"COUNT(DISTINCT symbol) OVER (PARTITION BY source_page, captured_at) AS rows_n "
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


def _rid(run: str) -> str:
    if not re.fullmatch(r"pr-[0-9TZ]+-[0-9a-f]{8}", run):
        raise Stop("malformed run identity")
    return run


def sql_runs(p: str, d: str) -> str:
    return f"SELECT run, made_at, report, report_sha256, episodes_n, episodes_digest FROM `{p}.{d}.{TABLE_RUNS}`"


def sql_run_episodes(p: str, d: str, run: str) -> str:
    return f"SELECT * FROM `{p}.{d}.{TABLE_EPISODES}` WHERE run = '{_rid(run)}'"


def group(rows: Sequence[Dict[str, Any]], upto: Optional[str] = None) -> Dict[str, Bars]:
    by: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        if upto is not None and (_day(r.get("date")) or "") > upto:
            continue
        by.setdefault(str(r["symbol"]).upper(), []).append(r)
    return {s: Bars(rs) for s, rs in by.items()}


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _F, _I = "STRING", "FLOAT", "INTEGER"
SCHEMA_RUNS = [
    _f("run", _S, "REQUIRED", "identity of the run"),
    _f("made_at", "TIMESTAMP", "REQUIRED", "when the run was made (UTC)"),
    _f("last_day", "DATE", "REQUIRED", "the last completed NYSE session"),
    _f("report", _S, "REQUIRED", "the full report (JSON; membership digests included, never a symbol)"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report"),
    _f("episodes_n", _I, "REQUIRED", "episode rows of this run, read back before this row was written"),
    _f("episodes_digest", _S, "REQUIRED", "digest of those rows (episodes_digest())"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_EPISODES = [
    _f("run", _S, "REQUIRED", "the run (paper_rec_runs)"),
    _f("episode_id", _S, "REQUIRED", "stable identity of the recommendation (formation and name)"),
    _f("symbol", _S, "REQUIRED", "the name"),
    _f("pages", _S, "REQUIRED", "the pages that labelled it at the formation"),
    _f("origin", _S, "REQUIRED", "replay (reconstructed from the archive) or forward"),
    _f("formation", "DATE", "REQUIRED", "the formation session"),
    _f("entry", "DATE", "NULLABLE", "the entry session (its open)"),
    _f("exit", "DATE", "NULLABLE", "the exit session (its open); null beyond the calendar"),
    _f("state", _S, "REQUIRED", "pending, no_bars, unfilled, open, open_unpriced, exit_unpriced or closed"),
    _f("source", _S, "REQUIRED", "deep, research or none"),
    _f("weeks_held", _I, "NULLABLE", "formations passed since the formation, to the exit at most"),
    _f("reselected", _I, "REQUIRED", "times labelled again while held"),
    _f("blocked", _I, "REQUIRED", "times labelled again while its entry was unresolved"),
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
    _f("spy_source", _S, "NULLABLE", "the source of SPY's two prices"),
    _f("rsp_source", _S, "NULLABLE", "the source of RSP's two prices"),
    _f("universe_percentile", _F, "NULLABLE", "share of the formation's eligible universe below it (same opens)"),
    _f("universe_excess", _F, "NULLABLE", "gross less the eligible universe's median (same opens)"),
    _f("flags", _S, "NULLABLE", "comma-separated: carried, stored_conflict, source_conflict, stale_mark, ..."),
]
SPEC_RUNS = (SCHEMA_RUNS, None, ["run"], "Paper recommendations: one row a run, written after its episodes are read back (paper_recommendations.py); append-only")
SPEC_EPISODES = (SCHEMA_EPISODES, None, ["run", "state"],
                 "Paper recommendations: every buy of the page held four weeks, as it stood at each run (paper_recommendations.py); append-only")


def _fmt(v: Any) -> str:
    f = _num(v)
    return "" if f is None else format(f, ".9e")


def episodes_digest(rows: Sequence[Dict[str, Any]]) -> str:
    lines = []
    for r in sorted(rows, key=lambda x: str(x.get("episode_id"))):
        lines.append("|".join([str(r.get("episode_id")), str(r.get("state")), str(r.get("source")),
                               _day(r.get("entry")) or "", _day(r.get("exit")) or "", _day(r.get("marked_on")) or "",
                               _fmt(r.get("entry_px")), _fmt(r.get("exit_px")), _fmt(r.get("net")),
                               _fmt(r.get("spy")), _fmt(r.get("rsp")), str(r.get("flags") or "")]))
    return _sha("\n".join(lines))


def episode_rows(recs: Sequence[Dict[str, Any]], run: str) -> List[Dict[str, Any]]:
    keys = [f["name"] for f in SCHEMA_EPISODES]
    out = []
    for r in recs:
        row = {k: r.get(k) for k in keys}
        row.update(run=run, state=r.get("state", "pending"), source=r.get("source", "none"),
                   reselected=int(r.get("reselected", 0)), blocked=int(r.get("blocked", 0)),
                   flags=",".join(r.get("flags", [])) or None)
        out.append(row)
    return out


def last_complete(query: Callable[[str], List[Dict[str, Any]]], p: str, d: str
                  ) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """(the latest run whose episodes read back whole, its episodes). A run row whose episodes do not match its count
    and digest is skipped, and so is an episode row without a run row (a write that did not finish)."""
    runs = sorted(query(sql_runs(p, d)), key=lambda r: (_ts(r["made_at"]), str(r["run"])), reverse=True)
    for run in runs:
        eps = [e for e in query(sql_run_episodes(p, d, str(run["run"]))) if str(e.get("run")) == str(run["run"])]
        if len(eps) == _int(run.get("episodes_n")) and episodes_digest(eps) == run.get("episodes_digest"):
            return run, eps
    return None, []


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Every buy the page gives, held as a paper recommendation for four weeks.")
    ap.add_argument("--write", action="store_true")
    ap.add_argument("--universe", action="store_true", help="rank each closed recommendation in its eligible universe")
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
        cfg, _cfg_sha = pe.load_config()
        cal = pe.Calendar.from_config(cfg)
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        now = now_fn()
        last_day = cs.last_completed_session(now)
        sessions = cal.sessions(FIRST_FORMATION, (_dt.date.fromisoformat(last_day) + _dt.timedelta(days=60)).isoformat())
        exits = pe.formations(sessions, FIRST_FORMATION)         # exits look ahead on the calendar, never on data
        forms = [(f, e) for f, e in exits if f <= last_day]
        if args.write:
            for table, spec in ((TABLE_RUNS, SPEC_RUNS), (TABLE_EPISODES, SPEC_EPISODES)):
                asd.ensure_table(session, project, dataset, table, spec=spec)
            prior, prior_eps = last_complete(query, project, dataset)
        elif cs.table_present(session, project, dataset, TABLE_RUNS) and cs.table_present(session, project, dataset, TABLE_EPISODES):
            prior, prior_eps = last_complete(query, project, dataset)
        else:
            prior, prior_eps = None, []
        frozen: Dict[str, Dict[str, Any]] = {}
        if prior is not None:
            for x in json.loads(prior["report"]).get("per_formation", []):
                if x.get("status") == "final":
                    frozen[x["formation"]] = x
        stored = {str(e["episode_id"]): e for e in prior_eps}
        captures: Dict[str, Dict[_dt.datetime, Optional[int]]] = {}
        for r in query(sql_captures(project, dataset)):
            captures.setdefault(str(r["source_page"]), {})[_ts(r["captured_at"])] = _int(r.get("rows_n"))
        labelled: Dict[Tuple[str, _dt.datetime], List[str]] = {}
        for r in query(sql_labels(project, dataset)):
            labelled.setdefault((str(r["source_page"]), _ts(r["captured_at"])), []).append(str(r["symbol"]).upper())
        rows = memberships(forms, cal, captures, labelled, now, frozen)
        symbols = sorted({s for x in rows if x["status"] == "final" for s, _p in x["names"]})
        if symbols:
            deep = group(query(sql_deep_bars(project, dataset, symbols + list(BENCHMARKS))), last_day)
            research = group(query(sql_research_bars(project, dataset, symbols + list(BENCHMARKS))), last_day)
        else:
            deep, research = {}, {}
        recs = ledger(rows, exits, make_resolver(deep, research, last_day, exits, stored))
        universe = None
        if args.universe:
            spans = sorted({(x["formation"], pg, v["captured_at"], x["entry"], exits[i + HOLD_FORMATIONS][1])
                            for i, x in enumerate(rows) if x["status"] == "final" and i + HOLD_FORMATIONS < len(exits)
                            and exits[i + HOLD_FORMATIONS][1] is not None and exits[i + HOLD_FORMATIONS][1] <= last_day
                            for pg, v in x["captures"].items()})
            returns: Dict[str, Dict[str, Optional[float]]] = {}
            if spans:
                for r in query(sql_universe(project, dataset, spans)):
                    returns.setdefault(str(r["formation"])[:10], {})[str(r["symbol"])] = _num(r.get("ret"))
            universe = universe_rank(recs, returns)
        rep = report(rows, recs, last_day, universe)
        text = json.dumps(rep, sort_keys=True, separators=(",", ":"))
        digest = _sha(text)
        Path(args.out).write_text(json.dumps(public(rep), sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        for line in summary(rep):
            _out(line)
        if not args.write:
            return 0
        if prior is not None and prior.get("report_sha256") == digest:
            _out(f"nothing new since run {prior['run']}: not written again")
            return 0
        run = "pr-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
        run_id = os.environ.get("GITHUB_RUN_ID") or None
        eps = episode_rows(recs, run)
        want = episodes_digest(eps)
        loaded = asd.load(session, project, dataset, location, TABLE_EPISODES, None, eps, run_id,
                          schema=SCHEMA_EPISODES, disposition="WRITE_APPEND") if eps else 0
        if loaded != len(eps):
            raise Stop(f"episodes: loaded {loaded} of {len(eps)}; the run is not recorded")
        back = [e for e in query(sql_run_episodes(project, dataset, run)) if str(e.get("run")) == run]
        if len(back) != len(eps) or episodes_digest(back) != want:
            raise Stop(f"episodes: read back {len(back)} of {len(eps)} or a different digest; the run is not recorded")
        row = {"run": run, "made_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "last_day": last_day, "report": text,
               "report_sha256": digest, "episodes_n": len(eps), "episodes_digest": want, "script_version": __version__,
               "code_commit": os.environ.get("GITHUB_SHA") or None, "run_id": run_id}
        if asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
                    disposition="WRITE_APPEND") != 1:
            raise Stop("run row: not loaded")
        mine = [r for r in query(sql_runs(project, dataset)) if str(r.get("run")) == run]
        if len(mine) != 1 or mine[0].get("report_sha256") != digest or _int(mine[0].get("episodes_n")) != len(eps):
            raise Stop("run row: not read back whole")
        _out(f"recorded run {run}: {len(recs)} recommendations, episodes read back and matched")
        return 0
    except Exception as exc:  # noqa: BLE001 - the public log never carries a symbol
        _out("stopped: " + re.sub(r"[A-Z0-9][A-Z0-9.\-]*\.US\b", "<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
