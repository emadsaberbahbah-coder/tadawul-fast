#!/usr/bin/env python3
"""scripts/research_volume.py - step 4 of the research programme: dollar volume as traded, and the monthly
liquidity eligibility of MAIN and WIDE.

WHY
Track B's eligibility (config/research_registry_v1_0_4.json, track_b.eligible_at_formation) ranks names by their
median daily dollar volume over 63 sessions, and the registry defines dollar volume as price as traded times shares
as traded. The provider stores raw closes and volume adjusted for later splits, as of the fetch: in our own bars a
2024 ten-for-one split shows its pre-split volume ten times the shares that traded (NVDA, 7 Jun 2024: close 1208.88,
volume 412,386,000), so close x volume overstates such a name's dollar volume tenfold before its split. Without this
step the top-1,500 screen would admit names for a split they had not yet made. ChatGPT, 18 Dec 2026: "the volume
correction is essential before Track B measures any return". This script measures no return and ranks no rule.

READ ONLY on the research tables, AT ONE INSTANT (research_reconcile's snapshot discipline).

THE INPUTS ARE BOUND (ChatGPT, 18 Dec 2026, item 1)
  * the identity publication: the NEWEST complete research_identity_runs row - never an older clear run past a
    newer one that is not clear; a run that is not clear still gives a diagnostic report, never a clear one;
  * its episodes (one security a session) and its names list;
  * the accepted bar fetches and the exchange calendar: their digests at this snapshot must equal those the
    identity run bound, or nothing is decided;
  * every code's latest finished splits fetch (research_reference's rule) and the archived raw answers of the
    accepted ones.

THE RECONSTRUCTION (items 2 and 3, as amended)
  coverage    a code's split list is complete only when its latest finished splits fetch is 'ok' and was fetched at or
              after its accepted bars. 'no_data', quarantined, failed, missing or stale: unknown (ChatGPT item C).
  ratio       new/old as an exact fraction from the text the provider gave, equal to the stored numbers. The stored
              list must equal the archived raw answer exactly - an empty list an empty answer; a list that does not
              makes the code's coverage unknown (Codex P2 on #1299: its stored dates cannot bound what is missing).
  chain       S(d) = the product of the ratios of the code's events dated after d and before the accepted bar
              fetch's UTC day. An event dated after that day is a future event: the stored volume cannot carry it,
              so it is left out. An event on that day is ambiguous: the sessions before it are unresolved.
  verified    an event is applied only when the close confirms it: identity's implied factor
              close(prev)/close(d) x adj(d)/adj(prev) within 2% of new/old, within three exchange sessions, one to one.
              An event the close does not confirm (a spin-off or reorganisation in the split field, an event after
              the last bar) leaves every session before it unresolved: its volume treatment is not known.
  as traded   shares = volume / S(d); dollar volume = close x volume / S(d), in exact arithmetic.
  windows     the median volume of the 10 valid sessions before and after each event, its log change against 0 and
              against ln(new/old) within ln(1.5): DIAGNOSTIC ONLY, never a classifier (ChatGPT item B).

ONE SECURITY A SESSION (item 4)
  The identity episodes decide: a quarantined code is unresolved. Of a security's codes, the session's valid
  observation of the canonical (or sole) code is used, else that of a duplicate the identity run combined across a
  verified bridge. One code a session; volumes are never summed. Price and volume come from the same code.

ELIGIBILITY (item 5; registry 1.0.4, track_b)
  formations  the last stored SPY session of each month, December 2004 to October 2026 (263); a calendar that does
              not cover every one of those months never certifies (Codex P2 on #1299).
  universes   MAIN = tier 1, WIDE = tiers 1 and 2 (of the security's canonical or sole code).
  a name      needs a valid observation on the formation date, at least 253 valid observations up to it, a close as
              traded of 5.00 USD or more on it, a valid observation on at least 50 of the 63 sessions ending at it,
              and a rank among the 1,500 highest medians of its 63 daily dollar volumes (the 32nd of the 63 values in
              order, a session without a valid observation counting as 0). Ties: the higher median, then the code.
  unresolved  a name whose window touches an unresolved session has no liquidity figure: it is neither ranked nor
              given 0. If it otherwise qualifies it is a CONTENDER - it could displace a member - and the formation's
              membership is not clear while any contender remains (item 6).

WHAT IT WRITES (only with --write; append only; symbols never reach the log)
  research_volume_splits      one row a split event checked: ratio, coverage, applied or why not, the price match
                              and the volume diagnostic.
  research_eligibility        one row a formation and universe: the members in rank order with their medians, the
                              counts, the contenders and the comparison with the naive close x volume ranking.
  research_volume_runs        one row a run, WRITTEN LAST: the bound inputs, the report (counts only) and its SHA-256,
                              completion and clearance.
Always: the report (counts only) as JSON at --out.

SWITCH: repository Variable TFB_RESEARCH_VOLUME=off reads nothing (default on).

v1.0.0 (2026-12-18)  new, built to ChatGPT's rulings of 18 Dec 2026 on Claude's step 4 design.
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import hashlib
import json
import math
import re
import sys
import uuid
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: the collector's tables
import research_identity as ri       # same folder: the identity publication and the split matching
import research_reconcile as rr      # same folder: the snapshot reader

__version__ = "1.0.0"

QUERY_LABEL = "research-volume"
UTC = _dt.timezone.utc
REGISTRY_PATH = Path(__file__).resolve().parents[1] / "config" / "research_registry_v1_0_4.json"
FORM_BATCH = 24               # formations a candidates query (each scans the bars once: ~4.3 GB)
DETAIL_BATCH = 1500           # windows a detail query
NEAR_DAYS = 40                # calendar days around an event read for its price check and diagnostic

TABLE_RUNS = "research_volume_runs"
TABLE_SPLITS = "research_volume_splits"
TABLE_ELIG = "research_eligibility"
REF_RAW = "research_reference_raw"

# the registry's numbers (track_b.eligible_at_formation; checked against the file at start)
WINDOW = 63
MEDIAN_AT = 32                 # the 32nd of 63 values in order
MIN_TRADED = 50
MIN_BARS = 253
MIN_PRICE = Fraction(5)
TOP = 1500
FIRST_FORMATION = "2004-12"
LAST_FORMATION = "2026-10"
UNIVERSES = {"MAIN": (1,), "WIDE": (1, 2)}
# the diagnostic windows (ChatGPT item B: never a classifier)
DIAG_SESSIONS = 10
DIAG_BAND = math.log(1.5)
UNRESOLVED_ALL = "9999-12-31"

_S, _I, _B, _F = "STRING", "INTEGER", "BOOLEAN", "FLOAT"
_f = rh._f
SCHEMA_SPLITS = [
    _f("volume_run", _S, "REQUIRED", "the run (research_volume_runs.volume_run)"),
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("date", "DATE", "REQUIRED", "the event's date as the provider gives it"),
    _f("split", _S, "NULLABLE", "the ratio as given"),
    _f("ratio", _S, "NULLABLE", "the exact ratio new/old, when it parses and agrees everywhere"),
    _f("coverage", _S, "REQUIRED", "complete or unknown: the code's split list"),
    _f("treatment", _S, "REQUIRED", "applied, future, same_day, unconfirmed or unreadable"),
    _f("price_match", _B, "NULLABLE", "the close confirms the event (identity's rule)"),
    _f("diagnostic", _S, "REQUIRED", "the volume windows as JSON (diagnostic only)"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_ELIG = [
    _f("volume_run", _S, "REQUIRED", "the run (research_volume_runs.volume_run)"),
    _f("formation_date", "DATE", "REQUIRED", "the last stored SPY session of the month"),
    _f("universe", _S, "REQUIRED", "MAIN or WIDE"),
    _f("members", _S, "REQUIRED", "JSON: [security_id, code, median dollar volume] in rank order"),
    _f("members_sha256", _S, "REQUIRED", "SHA-256 of members as stored"),
    _f("counts", _S, "REQUIRED", "JSON: candidates, exclusions by reason, contenders, naive comparison"),
    _f("clear", _B, "REQUIRED", "no contender: unresolved volume cannot change this membership"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_RUNS = [
    _f("volume_run", _S, "REQUIRED", "the run's id; its rows carry it"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
    _f("snapshot_at", "TIMESTAMP", "REQUIRED", "the instant every query read the archive at"),
    _f("identity_run", _S, "REQUIRED", "the identity publication bound"),
    _f("bound", _S, "REQUIRED", "the bound inputs as JSON"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    _f("complete", _B, "REQUIRED", "every formation and universe decided, every event checked"),
    _f("clear", _B, "REQUIRED", "the identity run is clear and no formation has a contender"),
    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1_0_4.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPECS = {
    TABLE_SPLITS: (SCHEMA_SPLITS, None, ["symbol"], "Research volume: every split event checked; append-only"),
    TABLE_ELIG: (SCHEMA_ELIG, None, ["universe"], "Research volume: the monthly eligibility of MAIN and WIDE; append-only"),
    TABLE_RUNS: (SCHEMA_RUNS, None, ["identity_run"], "Research volume: one row a run, written last; append-only"),
}


class Stop(RuntimeError):
    """A stop whose message this script wrote: never data from the archive."""


def _out(msg: str) -> None:
    print(f"[research_volume v{__version__}] {msg}", file=sys.stderr, flush=True)


def enabled() -> bool:
    return (rh._env("TFB_RESEARCH_VOLUME", "on") or "on").strip().lower() not in ("off", "0", "false", "no")


def sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def check_registry(path: Path = REGISTRY_PATH) -> str:
    """The numbers applied here are the registry's: a registry that says otherwise stops the run."""
    raw = path.read_bytes()
    reg = json.loads(raw.decode("utf-8"))
    rules = " | ".join(str(x) for x in ((reg.get("track_b") or {}).get("eligible_at_formation") or []))
    for need in ("253 bars", "5.00 USD", "50 of the 63 sessions", "1500 highest by median daily dollar volume"):
        if need not in rules:
            raise Stop("the registry's eligibility rule is not the one this script applies")
    unis = (reg.get("track_b") or {}).get("universes") or {}
    if "Tier 1" not in str(unis.get("MAIN")) or "Tiers 1 and 2" not in str(unis.get("WIDE")):
        raise Stop("the registry's universes are not the ones this script applies")
    return hashlib.sha256(raw).hexdigest()


# --------------------------------------------------------------------- the ratio and the chain (pure)
_RATIO = re.compile(r"\s*(\d+(?:\.\d+)?)\s*/\s*(\d+(?:\.\d+)?)\s*")


def parse_ratio(text: Any, new_shares: Any = None, old_shares: Any = None) -> Optional[Fraction]:
    """new/old as an exact fraction from the text the provider gave; None when the text is not two positive numbers
    or disagrees with the stored numbers."""
    m = _RATIO.fullmatch(str(text or ""))
    if not m:
        return None
    new, old = Fraction(m.group(1)), Fraction(m.group(2))
    if new <= 0 or old <= 0:
        return None
    for given, mine in ((new_shares, new), (old_shares, old)):
        if given is not None:
            try:
                if Fraction(str(float(given))) != Fraction(str(float(mine))):
                    return None
            except (TypeError, ValueError):
                return None
    return new / old


def raw_events(body_b64: Any) -> Optional[Set[Tuple[str, str]]]:
    """(date, split text) of an archived raw answer; None when it is not a list of such objects."""
    try:
        data = json.loads(base64.b64decode(str(body_b64 or "")).decode("utf-8", errors="strict"))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, list):
        return None
    out: Set[Tuple[str, str]] = set()
    for e in data:
        if not isinstance(e, dict) or "date" not in e or "split" not in e:
            return None
        out.add((str(e["date"])[:10], str(e["split"])))
    return out


def factor_at(steps: Sequence[Tuple[str, Fraction]], day: str) -> Fraction:
    """S(day): the product of the ratios of the applied events dated after day."""
    f = Fraction(1)
    for d, r in steps:
        if d > day:
            f *= r
    return f


def plan_code(events: Sequence[Dict[str, Any]], coverage: str, bars_day: str, confirmed: Set[str]) -> Dict[str, Any]:
    """The reconstruction plan of one code. events: {date, split, new_shares, old_shares, raw_ok}; confirmed: the
    dates of the events the close confirms. Returns {unresolved_before, steps, treatments}: every session before
    unresolved_before is unresolved; steps are the applied events (date, exact ratio) in date order."""
    if coverage != "complete":
        return {"unresolved_before": UNRESOLVED_ALL, "steps": [], "treatments": {}}
    before = ""
    steps: List[Tuple[str, Fraction]] = []
    treatments: Dict[str, str] = {}
    for e in sorted(events, key=lambda x: str(x["date"])):
        d = str(e["date"])[:10]
        r = parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
        if r is None or not e.get("raw_ok", True):
            treatments[d] = "unreadable"
            before = max(before, d)
        elif d > bars_day:
            treatments[d] = "future"                     # the stored volume cannot carry it
        elif d == bars_day:
            treatments[d] = "same_day"
            before = max(before, d)
        elif d not in confirmed:
            treatments[d] = "unconfirmed"
            before = max(before, d)
        else:
            treatments[d] = "applied"
            steps.append((d, r))
    return {"unresolved_before": before, "steps": steps, "treatments": treatments}


def as_traded(close: float, volume: float, factor: Fraction) -> Fraction:
    """close x volume / S, exactly (the stored floats taken as given)."""
    return Fraction(close) * Fraction(volume) / factor


def volume_diagnostic(rows: Sequence[Dict[str, Any]], day: str, ratio: Optional[Fraction]) -> Dict[str, Any]:
    """The median volume of the DIAG_SESSIONS valid observations before and from the event's date, and its log
    change against 0 ('adjusted') and against ln(ratio) ('as_traded'). Diagnostic only."""
    before = [float(r["volume"]) for r in rows if str(r["date"]) < day and r.get("volume") and r.get("close")]
    after = [float(r["volume"]) for r in rows if str(r["date"]) >= day and r.get("volume") and r.get("close")]
    before, after = before[-DIAG_SESSIONS:], after[:DIAG_SESSIONS]
    if len(before) < DIAG_SESSIONS or len(after) < DIAG_SESSIONS or ratio is None:
        return {"windows": [len(before), len(after)], "looks": "insufficient"}
    mb, ma = _median(before), _median(after)
    if mb <= 0 or ma <= 0:
        return {"windows": [len(before), len(after)], "looks": "insufficient"}
    delta = math.log(ma / mb)
    adj, raw = abs(delta) <= DIAG_BAND, abs(delta - math.log(ratio)) <= DIAG_BAND
    looks = "ambiguous" if adj == raw else ("adjusted" if adj else "as_traded")
    return {"windows": [len(before), len(after)], "log_change": round(delta, 6), "looks": looks}


def _median(xs: Sequence[float]) -> float:
    s = sorted(xs)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


# --------------------------------------------------------------------- the formations and eligibility (pure)
def formations(sessions: Sequence[str], first: str = FIRST_FORMATION, last: str = LAST_FORMATION) -> List[str]:
    """The last stored session of each month from first to last (YYYY-MM), inclusive."""
    by: Dict[str, str] = {}
    for d in sessions:
        by[d[:7]] = max(by.get(d[:7], ""), d)
    return [by[m] for m in sorted(by) if first <= m <= last]


def expected_months(first: str = FIRST_FORMATION, last: str = LAST_FORMATION) -> List[str]:
    """Every month the registry's formations must cover (Codex P2 on #1299: a truncated calendar must not certify)."""
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while f"{y:04d}-{m:02d}" <= last:
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def median63(values: Sequence[Fraction], n_valid: int) -> Fraction:
    """The 32nd of the 63 window values in order, the 63 - n_valid sessions without a valid observation counting as 0."""
    zeros = WINDOW - n_valid
    if zeros >= MEDIAN_AT:
        return Fraction(0)
    vals = sorted(values)
    if len(vals) != n_valid:
        raise Stop("a window's values do not match its count of valid observations")
    return vals[MEDIAN_AT - 1 - zeros]


def rank(cands: Sequence[Dict[str, Any]], key: str = "median") -> List[Dict[str, Any]]:
    """Higher median first, then the code (registry: ties)."""
    return sorted(cands, key=lambda c: (-c[key], c["symbol"]))


def decide_formation(cands: Sequence[Dict[str, Any]], tiers: Sequence[int], top: int = TOP) -> Dict[str, Any]:
    """One formation and universe. cands: securities that pass every rule but the volume rank, each {security_id,
    symbol, tier, median (Fraction, or None when unresolved), naive (float: close x stored volume)}.
    members: the resolved names ranked by their median as traded, at most `top`.
    contenders: unresolved names; any of them could displace a member, so the membership is clear only without one.
    sensitivity (ChatGPT item 6): how many contenders the naive median would place at or above the cutoff - a guide
    to the size of the gap, never a bound.
    naive comparison (separate): the resolved names ranked by the naive median instead - how many names the naive
    ranking would admit that the as-traded ranking does not, and the reverse."""
    pool = [c for c in cands if int(c["tier"]) in tiers]
    resolved = [c for c in pool if c["median"] is not None]
    contenders = [c for c in pool if c["median"] is None]
    members = rank(resolved)[:top]
    naive = rank([dict(c, naive_key=Fraction(c["naive"])) for c in resolved], key="naive_key")[:top]
    ids, naive_ids = {c["security_id"] for c in members}, {c["security_id"] for c in naive}
    full = len(members) == top
    cut = members[-1]["median"] if full else None
    naive_cut = Fraction(naive[-1]["naive"]) if len(naive) == top else None
    above = sum(1 for c in contenders if not full or naive_cut is None or Fraction(c["naive"]) >= naive_cut)
    return {"members": members, "contenders": len(contenders),
            "counts": {"candidates": len(pool), "resolved": len(resolved), "members": len(members),
                       "contenders": len(contenders), "contenders_at_or_above_naive_cutoff": above,
                       "cutoff_median": float(cut) if cut is not None else None,
                       "naive_only": len(naive_ids - ids), "as_traded_only": len(ids - naive_ids)},
            "clear": not contenders}


# --------------------------------------------------------------------- SQL (all at the snapshot)
def sql_identity_run(t: rr.Tables) -> str:
    """The newest complete identity publication (ChatGPT item 1: never an older clear one past a newer one)."""
    return (f"SELECT r.identity_run, r.list_id, r.bound, r.report_sha256, r.clear, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.decided_at, 'UTC') AS decided_at "
            f"FROM {t.ref(ri.TABLE_RUNS, 'r')} WHERE r.complete ORDER BY r.decided_at DESC, r.identity_run DESC LIMIT 1")


def _check_run_id(run: str) -> str:
    if not re.fullmatch(r"ri-\d{8}T\d{6}Z-[0-9a-f]{8}", run or ""):
        raise Stop("the identity run has an id this script cannot read")
    return run


def sql_episodes(t: rr.Tables, run: str) -> str:
    return (f"SELECT ep.security_id, ep.symbol, ep.role, ep.status, ep.combined, ls.tier, "
            f"CAST(ep.valid_from AS STRING) AS valid_from, CAST(ep.valid_to AS STRING) AS valid_to "
            f"FROM {t.ref(ri.TABLE_EPISODES, 'ep')} LEFT JOIN {t.ref(rh.TABLE_SYMBOLS, 'ls')} "
            f"ON ls.symbol = ep.symbol AND ls.track = 'stock' AND ls.list_id = (SELECT list_id FROM "
            f"{t.ref(ri.TABLE_RUNS, 'rr0')} WHERE rr0.identity_run = '{_check_run_id(run)}') "
            f"WHERE ep.identity_run = '{_check_run_id(run)}' ORDER BY ep.security_id, ep.symbol")


def _cov_cte(t: rr.Tables) -> str:
    """Every code with an accepted bar fetch: its latest finished splits fetch and whether the list is complete
    (ok, fetched at or after the accepted bars - identity's acceptance rule; research_reference's latest-finished
    rule, never an older 'ok' past a newer no_data or quarantined answer)."""
    return f"""{ri._accepted_cte(t)},
sp AS (SELECT sf.key AS symbol, ARRAY_AGG(STRUCT(sf.fetch_id, sf.status, sf.fetched_at) ORDER BY sf.fetched_at DESC,
              sf.fetch_id DESC LIMIT 1)[OFFSET(0)] AS f
       FROM {t.ref(ri.REF_FETCHES, 'sf')} WHERE sf.part = 'splits' AND sf.status IN ('ok', 'no_data', 'quarantined')
       GROUP BY sf.key),
cov AS (SELECT acc.symbol, FORMAT_DATE('%F', DATE(acc.f.fetched_at, 'UTC')) AS bars_day, sp.f.fetch_id AS split_fetch,
               sp.f.status AS split_status,
               IFNULL(sp.f.status = 'ok' AND sp.f.fetched_at >= acc.f.fetched_at, FALSE) AS complete
        FROM acc LEFT JOIN sp USING (symbol)),
evs AS (SELECT ev.symbol, ev.date, ev.split, ev.new_shares, ev.old_shares, ev.fetch_id
        FROM {t.ref(ri.SPLIT_EVENTS, 'ev')} JOIN cov ON cov.symbol = ev.symbol AND cov.split_fetch = ev.fetch_id
        WHERE cov.complete)"""


def sql_coverage(t: rr.Tables) -> str:
    return f"WITH {_cov_cte(t)}\nSELECT symbol, bars_day, split_fetch, split_status, complete FROM cov ORDER BY symbol"


def sql_events(t: rr.Tables) -> str:
    return (f"WITH {_cov_cte(t)}\nSELECT symbol, CAST(date AS STRING) AS date, split, new_shares, old_shares, fetch_id "
            "FROM evs ORDER BY symbol, date")


def sql_raw(t: rr.Tables) -> str:
    """The archived raw pages of every complete code's accepted splits fetch - an empty list must be an empty raw
    answer too (Codex P2 on #1299)."""
    return (f"WITH {_cov_cte(t)}\nSELECT rw.fetch_id, rw.page, rw.body_b64 FROM {t.ref(REF_RAW, 'rw')} "
            "WHERE rw.outcome = 'accepted' AND rw.fetch_id IN (SELECT split_fetch FROM cov WHERE complete) "
            "ORDER BY rw.fetch_id, rw.page")


def sql_event_rows(t: rr.Tables) -> str:
    """Valid observations within NEAR_DAYS of each accepted event (date, close, adjusted close, volume), for the
    price check and the diagnostic."""
    return f"""WITH {_cov_cte(t)}
SELECT DISTINCT b.symbol, CAST(b.date AS STRING) AS date, b.close, b.adj_close, b.volume
FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
JOIN evs ON evs.symbol = b.symbol AND b.date BETWEEN DATE_SUB(evs.date, INTERVAL {NEAR_DAYS} DAY)
                                                 AND DATE_ADD(evs.date, INTERVAL {NEAR_DAYS} DAY)
WHERE b.close > 0 AND b.volume > 0 ORDER BY symbol, date"""


def _picked_cte(t: rr.Tables, run: str) -> str:
    """One valid observation a security and session: the canonical or sole code's, else a combined duplicate's (the
    first by code). Volumes are never summed. A quarantined code stays in: its security is reported unresolved."""
    return f"""{ri._accepted_cte(t)}, {ri._calendar_cte(t)},
cal AS (SELECT fb.date, ROW_NUMBER() OVER (ORDER BY fb.date) AS k FROM {t.ref(rh.TABLE_FUND_BARS, 'fb')}
        JOIN a ON fb.fetch_id = a.fetch_id WHERE fb.symbol = 'SPY.US' AND fb.close > 0),
ep AS (SELECT security_id, symbol, role, status, combined FROM {t.ref(ri.TABLE_EPISODES, 'e')}
       WHERE e.identity_run = '{_check_run_id(run)}'),
obs AS (SELECT ep.security_id, b.symbol, b.date, cal.k, b.close, b.volume,
               CASE WHEN ep.role IN ('canonical', 'sole') THEN 0 ELSE 1 END AS pref
        FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
        JOIN ep ON ep.symbol = b.symbol JOIN cal ON cal.date = b.date
        WHERE b.close > 0 AND b.volume > 0
          AND (ep.role IN ('canonical', 'sole') OR IFNULL(ep.combined, FALSE))),
pick AS (SELECT * EXCEPT (rn), COUNT(*) OVER (PARTITION BY security_id ORDER BY k) AS upto
         FROM (SELECT obs.*, ROW_NUMBER() OVER (PARTITION BY security_id, k ORDER BY pref, symbol) AS rn FROM obs)
         WHERE rn = 1)"""


def _agg_cte(t: rr.Tables, run: str, forms: Sequence[str]) -> str:
    fl = ", ".join(f"DATE '{d}'" for d in forms if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d))
    return f"""{_picked_cte(t, run)},
form AS (SELECT cal.date AS f, cal.k AS kf FROM cal WHERE cal.date IN UNNEST([{fl}])),
win AS (SELECT form.f, form.kf, pick.security_id, pick.symbol, pick.date, pick.k, pick.close, pick.volume, pick.upto
        FROM form JOIN pick ON pick.k BETWEEN form.kf - {WINDOW - 1} AND form.kf),
agg AS (SELECT f, security_id, COUNT(*) AS n_valid, ARRAY_AGG(DISTINCT symbol ORDER BY symbol) AS codes,
               LOGICAL_OR(k = kf) AS bar_f, MAX(IF(k = kf, close, NULL)) AS close_f, MAX(IF(k = kf, upto, NULL)) AS upto_f,
               ARRAY_AGG(close * volume ORDER BY close * volume) AS dv, CAST(MIN(date) AS STRING) AS first_d
        FROM win GROUP BY f, security_id),
dec AS (SELECT agg.*, CASE WHEN NOT bar_f THEN 'no_bar' WHEN upto_f < {MIN_BARS} THEN 'history'
                           WHEN close_f < {float(MIN_PRICE)} THEN 'price' WHEN n_valid < {MIN_TRADED} THEN 'traded'
                           ELSE 'candidate' END AS reason FROM agg)"""


def sql_candidates(t: rr.Tables, run: str, forms: Sequence[str]) -> str:
    """Per formation, every security that passes every rule but the volume rank: its codes in the window, its valid
    count, its earliest valid observation in the window, its close on the formation date and its naive median
    (close x stored volume, the 32nd of 63 with zeros)."""
    return f"""WITH {_agg_cte(t, run, forms)}
SELECT CAST(f AS STRING) AS f, security_id, codes, n_valid, first_d, close_f, upto_f,
       IF({WINDOW} - n_valid >= {MEDIAN_AT}, 0.0, dv[OFFSET({MEDIAN_AT - 1} - ({WINDOW} - n_valid))]) AS naive
FROM dec WHERE reason = 'candidate' ORDER BY f, security_id"""


def sql_reason_counts(t: rr.Tables, run: str, forms: Sequence[str]) -> str:
    """Per formation, how many securities with a valid observation in the window each rule excluded."""
    return f"""WITH {_agg_cte(t, run, forms)}
SELECT CAST(f AS STRING) AS f, reason, COUNT(*) AS n FROM dec GROUP BY f, reason ORDER BY f, reason"""


def sql_windows(t: rr.Tables, run: str, wanted: Sequence[Tuple[str, str]]) -> str:
    """The daily valid observations of the (formation, security) windows that need them: a step or a change of code
    inside the window."""
    pairs = ", ".join(f"STRUCT(DATE '{f}' AS f, '{re.sub('[^A-Za-z0-9]', '', s)}' AS security_id)" for f, s in wanted)
    return f"""WITH {_picked_cte(t, run)},
want AS (SELECT * FROM UNNEST([{pairs}])),
form AS (SELECT want.f, want.security_id, cal.k AS kf FROM want JOIN cal ON cal.date = want.f)
SELECT CAST(form.f AS STRING) AS f, pick.security_id, pick.symbol, CAST(pick.date AS STRING) AS date, pick.close, pick.volume
FROM form JOIN pick ON pick.security_id = form.security_id AND pick.k BETWEEN form.kf - {WINDOW - 1} AND form.kf
ORDER BY f, security_id, date"""


# --------------------------------------------------------------------- the run
def bind_inputs(query: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
                present: Callable[[str], bool]) -> Tuple[rr.Tables, Dict[str, Any]]:
    at = str(ri._single(query(rr.sql_snapshot()), "the snapshot").get("at") or "")
    t = rr.Tables(project, dataset, at)
    for table in (ri.TABLE_RUNS, ri.TABLE_EPISODES, ri.REF_FETCHES, ri.SPLIT_EVENTS, REF_RAW):
        if not present(table):
            raise Stop(f"an input table is not there yet: {table}")
    run = ri._single(query(sql_identity_run(t)), "the identity publication")
    identity_run = _check_run_id(str(run.get("identity_run") or ""))
    ib = json.loads(run.get("bound") or "{}")
    list_id = str(run.get("list_id") or "")
    now = ri._single(query(ri.sql_accepted_digest(t, list_id)), "the accepted bar fetches")
    if (str(now.get("digest")), int(now.get("n") or 0)) != (str((ib.get("accepted_bars") or {}).get("digest")),
                                                            int((ib.get("accepted_bars") or {}).get("n") or -1)):
        raise Stop("the accepted bar fetches changed since the identity publication: nothing is decided")
    cal = ri._single(query(ri.sql_calendar_digest(t)), "the exchange calendar")
    icak = ib.get("calendar") or {}
    if (str(cal.get("fetch_id")), int(cal.get("n") or 0), str(cal.get("digest"))) != \
            (str(icak.get("fetch_id")), int(icak.get("n") or -1), str(icak.get("digest"))):
        raise Stop("the exchange calendar changed since the identity publication: nothing is decided")
    splits = ri._single(query(ri.sql_split_outcomes(t)), "the splits fetch outcomes")
    bound = {"snapshot_at": at, "list_id": list_id,
             "identity": {"run": identity_run, "decided_at": run.get("decided_at"), "report_sha256": run.get("report_sha256"),
                          "clear": run.get("clear") in (True, "true")},
             "accepted_bars": {"n": int(now.get("n") or 0), "digest": str(now.get("digest"))},
             "calendar": {"fetch_id": str(cal.get("fetch_id")), "n": int(cal.get("n") or 0), "digest": str(cal.get("digest"))},
             "split_outcomes": {"n": int(splits.get("n") or 0), "digest": str(splits.get("digest")),
                                "by_status": json.loads(splits.get("by_status") or "[]")}}
    return t, bound


def check_raw(events: Dict[str, List[Dict[str, Any]]], fetch_of: Dict[str, str],
              raw_rows: Sequence[Dict[str, Any]]) -> Set[str]:
    """The codes whose stored events equal their accepted raw answer exactly (every page, as given)."""
    pages: Dict[str, List[Dict[str, Any]]] = {}
    for r in raw_rows:
        pages.setdefault(str(r["fetch_id"]), []).append(r)
    good = set()
    for sym, fetch in fetch_of.items():
        got: Set[Tuple[str, str]] = set()
        ok = bool(pages.get(fetch))
        for p in sorted(pages.get(fetch, []), key=lambda r: int(r.get("page") or 0)):
            ev = raw_events(p.get("body_b64"))
            if ev is None:
                ok = False
                break
            got |= ev
        stored = {(str(e["date"])[:10], str(e.get("split"))) for e in events.get(sym, [])}
        if ok and got == stored:
            good.add(sym)
    return good


def decide(t: rr.Tables, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
           forms_override: Optional[Sequence[str]] = None) -> Dict[str, Any]:
    run = bound["identity"]["run"]
    eps = query(sql_episodes(t, run))
    tier_of: Dict[str, int] = {}
    quarantined: Set[str] = set()
    for e in eps:
        if e.get("role") in ("canonical", "sole") and e.get("tier") is not None:
            tier_of[str(e["security_id"])] = int(e["tier"])
        if e.get("status") == "quarantined":
            quarantined.add(str(e["security_id"]))
    cov_rows = query(sql_coverage(t))
    coverage = {str(r["symbol"]): ("complete" if r.get("complete") in (True, "true") else "unknown") for r in cov_rows}
    bars_day = {str(r["symbol"]): str(r["bars_day"]) for r in cov_rows}
    fetch_of = {str(r["symbol"]): str(r["split_fetch"]) for r in cov_rows if coverage[str(r["symbol"])] == "complete"}
    events: Dict[str, List[Dict[str, Any]]] = {}
    for e in query(sql_events(t)):
        events.setdefault(str(e["symbol"]), []).append(e)
    if any(s not in fetch_of for s in events):
        raise Stop("an event belongs to a code whose split list is not complete")
    with_events = sorted(events)
    # Codex P2 on #1299: the raw answer is checked for every complete code; a list that does not equal its raw
    # answer makes the code's coverage unknown - its stored event dates cannot bound what is missing.
    raw_good = check_raw(events, fetch_of, query(sql_raw(t))) if fetch_of else set()
    raw_mismatch = 0
    for sym in list(fetch_of):
        if sym not in raw_good:
            coverage[sym] = "unknown"
            del fetch_of[sym]
            raw_mismatch += 1
    rows: Dict[str, List[Dict[str, Any]]] = {}
    if with_events:
        for r in query(sql_event_rows(t)):
            rows.setdefault(str(r["symbol"]), []).append({"date": str(r["date"]), "close": ri._num(r.get("close")),
                                                         "adj_close": ri._num(r.get("adj_close")), "volume": ri._num(r.get("volume"))})
    sessions = [str(r["date"]) for r in query(ri.sql_sessions(t))]
    if len(sessions) != int(bound["calendar"]["n"]) or ri.sessions_digest(sessions) != bound["calendar"]["digest"]:
        raise Stop("the exchange calendar read is not the bound one")
    ri.check_calendar(sessions, None)
    plans: Dict[str, Dict[str, Any]] = {}
    split_rows: List[Dict[str, Any]] = []
    for sym, cov in coverage.items():
        evs = [dict(e, raw_ok=sym in raw_good) for e in events.get(sym, [])]
        confirmed = confirmed_dates(rows.get(sym, []), evs, sessions)
        plans[sym] = plan_code(evs, cov, bars_day[sym], confirmed)
        for e in evs:
            d = str(e["date"])[:10]
            r = parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
            split_rows.append({"symbol": sym, "date": d, "split": e.get("split"),
                               "ratio": f"{r.numerator}/{r.denominator}" if r is not None else None, "coverage": cov,
                               "treatment": plans[sym]["treatments"].get(d, "unreadable"), "price_match": d in confirmed,
                               "diagnostic": volume_diagnostic(rows.get(sym, []), d, r)})
    forms = list(forms_override) if forms_override is not None else formations(sessions)
    if not forms or any(f not in sessions for f in forms):
        raise Stop("the formation dates are not exchange sessions")
    pos = {d: i for i, d in enumerate(sessions)}
    start_of = {f: sessions[max(0, pos[f] - (WINDOW - 1))] for f in forms}
    cands: Dict[str, List[Dict[str, Any]]] = {f: [] for f in forms}
    reasons: Dict[str, Dict[str, int]] = {f: {} for f in forms}
    need: List[Tuple[str, str]] = []
    for i in range(0, len(forms), FORM_BATCH):
        batch = forms[i:i + FORM_BATCH]
        for r in query(sql_reason_counts(t, run, batch)):
            reasons[str(r["f"])][str(r["reason"])] = int(r["n"])
        for r in query(sql_candidates(t, run, batch)):
            f, sid = str(r["f"]), str(r["security_id"])
            codes = [str(c) for c in (r.get("codes") or [])]
            c = {"security_id": sid, "symbol": codes[0] if codes else "", "tier": tier_of.get(sid, 0),
                 "naive": float(r.get("naive") or 0.0), "n_valid": int(r["n_valid"]), "codes": codes}
            state = window_state(codes, plans, str(r.get("first_d") or start_of[f]), start_of[f], f)
            if sid in quarantined or state == "unresolved":
                c["median"] = None
            elif state == "constant":
                c["median"] = Fraction(c["naive"]) / factor_at(plans[codes[0]]["steps"], f)
            else:
                c["median"] = "detail"
                need.append((f, sid))
            cands[f].append(c)
    detail: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for i in range(0, len(need), DETAIL_BATCH):
        for r in query(sql_windows(t, run, need[i:i + DETAIL_BATCH])):
            detail.setdefault((str(r["f"]), str(r["security_id"])), []).append(r)
    for f in forms:
        for c in cands[f]:
            if c["median"] == "detail":
                obs = detail.get((f, c["security_id"]), [])
                if len(obs) != c["n_valid"] or any(str(o["date"]) < plans[str(o["symbol"])]["unresolved_before"] for o in obs):
                    c["median"] = None
                    continue
                vals = [as_traded(float(o["close"]), float(o["volume"]),
                                  factor_at(plans[str(o["symbol"])]["steps"], str(o["date"]))) for o in obs]
                c["median"] = median63(vals, len(obs))
    out_f = []
    for f in forms:
        for uni, tiers in UNIVERSES.items():
            d = decide_formation(cands[f], tiers)
            d["counts"]["excluded"] = {k: v for k, v in sorted(reasons[f].items()) if k != "candidate"}
            out_f.append({"formation_date": f, "universe": uni, **d})
    months = sorted({f[:7] for f in forms})
    return {"plans": plans, "split_rows": split_rows, "formations": out_f, "coverage": coverage,
            "quarantined": len(quarantined), "raw_mismatch": raw_mismatch,
            "range_ok": months == expected_months()}


def confirmed_dates(rows: Sequence[Dict[str, Any]], events: Sequence[Dict[str, Any]], sessions: Sequence[str]) -> Set[str]:
    """The dates of the events the close confirms: identity's rule (research_identity.match_events) - an event is
    matched by a jump whose implied factor close(prev)/close(d) x adj(d)/adj(prev) lies within 2% of new/old and whose
    exchange session lies within three sessions of the event's, one to one, nearest first. Here the matched events
    themselves are returned, not only their count."""
    evs = []
    for e in events:
        r = parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
        if r is not None:
            evs.append((str(e["date"])[:10], r))
    at = [ri._session_at(sessions, str(x["date"])) for x in rows]
    cand: List[Tuple[int, float, int, int]] = []
    for i in range(1, len(rows)):
        c0, c1 = rows[i - 1].get("close"), rows[i].get("close")
        a0, a1 = rows[i - 1].get("adj_close"), rows[i].get("adj_close")
        if not (c0 and c1 and a0 and a1 and c0 > 0 and c1 > 0 and a0 > 0 and a1 > 0) or at[i] is None:
            continue
        implied = (c0 / c1) * (a1 / a0)
        for j, (d, r) in enumerate(evs):
            k = ri._session_at(sessions, d)
            if k is None:
                continue
            dist = abs(at[i] - k)
            diff = abs(math.log(implied) - math.log(float(r)))
            if dist <= ri.LOCATE and diff <= ri.FACTOR_LN:
                cand.append((dist, diff, j, i))
    used_e: Set[int] = set()
    used_r: Set[int] = set()
    for dist, diff, j, i in sorted(cand):
        if j not in used_e and i not in used_r:
            used_e.add(j)
            used_r.add(i)
    return {evs[j][0] for j in used_e}


def window_state(codes: Sequence[str], plans: Dict[str, Dict[str, Any]], first_d: str, start: str, f: str) -> str:
    """unresolved: the window's earliest valid observation lies before its code's resolved sessions (one code), or a
    code of the window is unknown; constant: one code and no applied step inside the window (the median scales by
    one factor); detail: otherwise (each observation is checked against its own code)."""
    for c in codes:
        if c not in plans:
            return "unresolved"
    if len(codes) != 1:
        return "detail"
    p = plans[codes[0]]
    if first_d < p["unresolved_before"]:
        return "unresolved"
    if any(start < d <= f for d, _ in p["steps"]):
        return "detail"
    return "constant"


def make_report(res: Dict[str, Any], bound: Dict[str, Any]) -> Dict[str, Any]:
    """Counts only."""
    tr: Dict[str, int] = {}
    looks: Dict[str, int] = {}
    for s in res["split_rows"]:
        tr[s["treatment"]] = tr.get(s["treatment"], 0) + 1
        looks[s["diagnostic"]["looks"]] = looks.get(s["diagnostic"]["looks"], 0) + 1
    cov = {k: sum(1 for v in res["coverage"].values() if v == k) for k in ("complete", "unknown")}
    plans = res["plans"]
    forms = res["formations"]
    by_uni = {u: [x for x in forms if x["universe"] == u] for u in UNIVERSES}
    rep = {
        "identity_run": bound["identity"]["run"], "identity_clear": bound["identity"]["clear"],
        "codes": len(plans), "coverage": cov,
        "unresolved_codes": {"all_history": sum(1 for p in plans.values() if p["unresolved_before"] == UNRESOLVED_ALL),
                             "before_an_event": sum(1 for p in plans.values() if "" < p["unresolved_before"] < UNRESOLVED_ALL)},
        "events": {"total": len(res["split_rows"]), "treatment": dict(sorted(tr.items())),
                   "volume_diagnostic": dict(sorted(looks.items()))},
        "quarantined_securities": res["quarantined"],
        "formations": len({x["formation_date"] for x in forms}),
        "universes": {u: {"formations": len(xs), "clear": sum(1 for x in xs if x["clear"]),
                          "with_contenders": sum(1 for x in xs if x["contenders"]),
                          "members_mean": round(sum(x["counts"]["members"] for x in xs) / len(xs), 1) if xs else 0,
                          "naive_only_total": sum(x["counts"]["naive_only"] for x in xs),
                          "naive_only_max": max((x["counts"]["naive_only"] for x in xs), default=0)}
                      for u, xs in by_uni.items()},
    }
    rep["formation_range"] = {"complete": bool(res.get("range_ok")), "expected": len(expected_months())}
    rep["raw_mismatch_codes"] = int(res.get("raw_mismatch") or 0)
    rep["complete"] = (bool(res.get("range_ok")) and bool(forms) and len(forms) == len(UNIVERSES) * rep["formations"]
                       and all(x["counts"]["members"] == min(TOP, x["counts"]["resolved"]) for x in forms)
                       and all(s["treatment"] in ("applied", "future", "same_day", "unconfirmed", "unreadable")
                               for s in res["split_rows"]))
    rep["clear"] = bool(rep["identity_clear"]) and rep["complete"] and all(x["clear"] for x in forms)
    return rep


def summary(rep: Dict[str, Any]) -> List[str]:
    u = rep["universes"]
    return [f"{rep['codes']} codes; split lists complete {rep['coverage']['complete']}, unknown {rep['coverage']['unknown']}",
            f"unresolved codes: all history {rep['unresolved_codes']['all_history']}, "
            f"before an event {rep['unresolved_codes']['before_an_event']}",
            "events: " + ", ".join(f"{k} {v}" for k, v in rep["events"]["treatment"].items()),
            "volume diagnostic (not a classifier): " + ", ".join(f"{k} {v}" for k, v in rep["events"]["volume_diagnostic"].items()),
            *[f"{k}: {v['formations']} formations, clear {v['clear']}, with contenders {v['with_contenders']}, "
              f"mean members {v['members_mean']}, names the naive ranking would admit wrongly {v['naive_only_total']} "
              f"(max {v['naive_only_max']} in a month)" for k, v in u.items()],
            f"identity clear {rep['identity_clear']}; complete {rep['complete']}, clear {rep['clear']}"]


def safe_error(exc: BaseException) -> str:
    return ri.safe_error(exc) if not isinstance(exc, Stop) else f"Stop: {exc}"[:300]


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Dollar volume as traded and the monthly eligibility. Read only on the research tables.")
    ap.add_argument("--write", action="store_true", help="append the checks, the eligibility and the run row")
    ap.add_argument("--out", default="research_volume.json", help="where the report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_VOLUME is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        reg_sha = check_registry()
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        present = lambda table: cs.table_present(session, project, dataset, table)  # noqa: E731
        t, bound = bind_inputs(query, project, dataset, present)
        res = decide(t, bound, query)
        report = make_report(res, bound)
        decided = now_fn().astimezone(UTC)
        report.update({"decided_at": decided.strftime("%Y-%m-%dT%H:%M:%SZ"), "snapshot_at": bound["snapshot_at"],
                       "registry_sha256": reg_sha, "script_version": __version__})
        text = json.dumps(report, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(report):
            _out(line)
        if args.write:
            write(session, project, dataset, location, res, report, text, bound, decided)
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + safe_error(exc))
        _out("at " + rh.where(exc))
        return 1


def members_json(members: Sequence[Dict[str, Any]]) -> str:
    return json.dumps([[m["security_id"], m["symbol"], float(m["median"])] for m in members], separators=(",", ":"))


def write(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any], report: Dict[str, Any],
          text: str, bound: Dict[str, Any], decided: _dt.datetime) -> None:
    run = "rv-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = decided.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    run_id = rh._env("GITHUB_RUN_ID")
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    srows = [dict(s, volume_run=run, diagnostic=json.dumps(s["diagnostic"], sort_keys=True), decided_at=stamp)
             for s in res["split_rows"]]
    if srows:
        asd.load(session, project, dataset, location, TABLE_SPLITS, None, srows, run_id, schema=SCHEMA_SPLITS,
                 disposition="WRITE_APPEND")
    erows = []
    for x in res["formations"]:
        mj = members_json(x["members"])
        erows.append({"volume_run": run, "formation_date": x["formation_date"], "universe": x["universe"], "members": mj,
                      "members_sha256": sha_text(mj), "counts": json.dumps(x["counts"], sort_keys=True),
                      "clear": bool(x["clear"]), "decided_at": stamp})
    asd.load(session, project, dataset, location, TABLE_ELIG, None, erows, run_id, schema=SCHEMA_ELIG,
             disposition="WRITE_APPEND")
    row = {"volume_run": run, "decided_at": stamp, "snapshot_at": bound["snapshot_at"].replace(" ", "T").replace("+00", "Z"),
           "identity_run": bound["identity"]["run"], "bound": json.dumps(bound, sort_keys=True), "report": text,
           "report_sha256": sha_text(text), "complete": bool(report["complete"]), "clear": bool(report["clear"]),
           "registry_sha256": report["registry_sha256"], "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    _out(f"recorded run {run}: {len(srows)} split checks, {len(erows)} formation rows")


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
