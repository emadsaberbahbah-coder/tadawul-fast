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

THE INPUTS ARE BOUND (ChatGPT, 18 Dec 2026, item 1; review of c6ae8865, R2)
  * the registry: its SHA-256 is pinned (REGISTRY_SHA256), not matched by substrings;
  * the identity publication: the NEWEST complete research_identity_runs row - never an older clear run past a
    newer one that is not clear. Its stored report must hash to its report_sha256, its conventions must be the
    ones this script was built against (research_identity.CONFIG_SHA256), and its episode roster must reconcile with
    that report and with the server's count of the bound names list - or nothing is decided;
  * the accepted bar fetches and the exchange calendar: their digests at this snapshot must equal those the
    identity run bound, or nothing is decided;
  * the splits fetch outcomes: when they differ from those the identity run bound, the run is DIAGNOSTIC - it is
    decided and reported, but never clear (drift);
  * every code's latest finished splits fetch (research_reference's rule), its fetch receipt and the archived raw
    pages of the accepted ones.

THE RECONSTRUCTION (items 2 and 3, as amended; R3)
  coverage    a code's split list is complete only when its latest finished splits fetch is 'ok', was fetched at or
              after its accepted bars, and its receipt proves the stored list: exactly one accepted page per page
              index, the code, part 'splits' and HTTP 200 on every page, each page's length and SHA-256 as recorded,
              strict Base64 and strict JSON (no duplicate key, dates YYYY-MM-DD and nothing more), the fetch row's
              rows, pages, bytes and SHA-256 equal to the pages', no repeated event date in either list, and the
              stored list equal to the raw one. Anything else: unknown, every session unresolved.
  ratio       new/old as an exact fraction from the text the provider gave, equal to the stored numbers.
  class       split-like when the reduced ratio p/q has min(p, q) <= 10 (2/1, 3/2, 1/20, 11/10). The provider's split
              field also carries spin-offs as ratios (104/100, 1281/1000, 1253/1000): those go to 'review' - their
              volume treatment is not documented - and leave every session before them unresolved.
  chain       S(d) = the product of the ratios of the code's applied events dated after d and before the accepted bar
              fetch's UTC day. An event dated after that day is a future event: the stored volume cannot carry it,
              so it is left out. An event on that day is ambiguous: the sessions before it are unresolved.
  verified    (1.2.0: and only when its volume adjustment is verified too) the close confirms an event: identity's implied factor
              close(prev)/close(d) x adj(d)/adj(prev) within 2% of new/old, within three exchange sessions, one to one
              - and only when the evidence can tell the event from no adjustment (|ln factor| above the 2% band, a
              valid observation on each side of the event's session). The effective date stays the provider's.
  as traded   shares = volume / S(d); dollar volume = close x volume / S(d), in exact arithmetic from the shortest
              decimal text of each stored number (BigQuery: BIGNUMERIC from CAST(x AS STRING); here: repr), so that
              5.02 x 10,000,000 and 50.20 x 1,000,000 are the same 50,200,000 and a tie stays a tie (R4).
  windows     the median volume of the 10 valid sessions before and after each event, its log change against 0 and
              against ln(new/old) within ln(1.5): DIAGNOSTIC ONLY, never a classifier (ChatGPT item B).

ONE SECURITY A SESSION (item 4; R2, R4)
  The identity episodes decide, within their effective dates: a quarantined code is unresolved. Of a security's
  codes, the session's valid observation of the canonical (or sole) code is used, else that of a duplicate the
  identity run combined across a verified bridge. One code a session; volumes are never summed. Each session's code
  is its provenance (price and volume come from that code). A security is always labelled by its canonical (or sole)
  code - a code that only fills a gap never renames it.

ELIGIBILITY (item 5; registry 1.0.4, track_b)
  formations  the last stored SPY session of each month, December 2004 to October 2026 (263), each crossed with MAIN
              and WIDE exactly once. The calendar must hold the 252 sessions before the first formation and a session
              after October 2026 (the month is complete), or the run is not complete.
  universes   MAIN = tier 1, WIDE = tiers 1 and 2 (of the security's canonical or sole code). Exclusions are counted per
              universe. A security without a known tier stops the run.
  a name      needs a valid observation on the formation date, at least 253 valid observations up to it, a close as
              traded of 5.00 USD or more on it, a valid observation on at least 50 of the 63 sessions ending at it,
              and a rank among the 1,500 highest medians of its 63 daily dollar volumes (the 32nd of the 63 values in
              order, a session without a valid observation counting as 0). Ties: the higher median, then the code.
  unresolved  a name whose window touches an unresolved session has no liquidity figure: it is neither ranked nor
              given 0. If it otherwise qualifies it is a CONTENDER - it could displace a member - and the formation's
              membership is not clear while any contender remains (item 6).
  checks      the candidate rows must equal the independent count of candidates; a window's daily detail must hold
              exactly its valid sessions, each once, inside its 63 sessions, from the security's own codes.

WHAT IT WRITES (only with --write; append only; symbols never reach the log; R5)
  research_volume_splits      one row a split event checked: ratio, coverage, applied or why not, the price match
                              and the volume diagnostic.
  research_eligibility        one row a formation and universe: the members in rank order with their exact medians,
                              the counts, the contenders and the comparison with the naive close x volume ranking.
  research_volume_runs        one row a run, WRITTEN LAST, and only after the rows above were read back and found
                              complete and unchanged: the bound inputs, the report and its SHA-256, the digests of
                              the rows read back, completion and clearance. The run row is read back too.
Always: the report (counts only) as JSON at --out; 'recorded' says whether a verified publication exists.

SWITCH: repository Variable TFB_RESEARCH_VOLUME=off reads nothing (default on).

v1.2.2 (2026-12-22)  no change of any decision: the report carries episodes_sha256, the digest of the identity mappings
                     it was decided with (roles, status, intervals, tier, combination and bridge), so that a later change
                     of them is seen; decide() hands back what it read, for study X's reproduction (ChatGPT, on 9013ed23).
                     The bound inputs carry the SHA-256 of the identity publication's own bound text, which names its
                     reconciliation and notices (ChatGPT, on 986b85e3).
v1.2.1 (2026-12-22)  no change of any decision: the reading of the splits and of the candidates moves into
                     read_splits and read_candidates, which study X calls to reproduce this publication.
v1.2.0 (2026-12-22)  A CONFIRMED SPLIT IS NOT A CONFIRMED VOLUME ADJUSTMENT (ChatGPT, 22 Dec 2026, on 283980c2; before
                     the first run). The provider left the volume of many codes that were later delisted as traded, so
                     dividing by every split the close confirms multiplied a dead name's earlier dollar volume by ten
                     after an unadjusted 1 for 10 reverse split, and published it as resolved. An event is now applied
                     only when its own volume treatment is verified (config/research_volume_verified_v1.json, SHA-256
                     pinned, empty at 1.0.0); a confirmed event without that is 'unverified' and leaves the sessions
                     before it unresolved. Evidence for every event, published beside it and never used here: the
                     medians of the 40 valid observations before and from its date, their span, whether another event
                     falls inside it, and the log change. Who infers from it states its own thresholds
                     (research_exploratory). All 263 formations are read by one query of each kind instead of eleven: 3
                     scans of the bars a run, not 33.
v1.1.0 (2026-12-18)  THE DUPLICATE SCREEN (build 2; config/research_duplicates_v1.json 1.0.0, SHA-256 pinned,
                     ChatGPT's freeze of 18 Dec 2026, D1-D6, query sequence C). At each formation and separately for
                     MAIN and WIDE, among the candidates: the pairs with the same close and stored volume on the
                     formation date; both securities' picked observations over the 63 sessions joined by session
                     first; shared, equal (all of open, high, low, close and stored volume, exact FLOAT64), mismatching
                     and indeterminate (a value missing on either side, D1) sessions counted apart. A pair is an exact
                     duplicate candidate with no mismatch, the formation date shared and at least 37 shared sessions
                     (high priority from 50); with a missing value instead, an indeterminate candidate (review). Its
                     connected component - built in the universe only (D2) - is quarantined (treatment A): no liquidity
                     figure, never ranked, a contender, so the formation is not clear. Sensitivities B and C are counts
                     only and never clear anything (D5). Nothing after the formation date is read (D3); holdings are
                     untouched (D6). The picked observation now carries open, high and low.
v1.0.0 (2026-12-18)  new, built to ChatGPT's rulings of 18 Dec 2026 on Claude's step 4 design; Codex's two P2s on
                     0c4064fb and ChatGPT's review of c6ae8865 (R1-R5, 31 regressions) applied before the first merge.
"""
from __future__ import annotations

import argparse
import base64
import binascii
import datetime as _dt
import hashlib
import json
import math
import re
import sys
import uuid
from fractions import Fraction
from pathlib import Path
from typing import Any, Callable, Container, Dict, List, Optional, Sequence, Set, Tuple

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: the collector's tables
import research_identity as ri       # same folder: the identity publication and the split matching
import research_reconcile as rr      # same folder: the snapshot reader

__version__ = "1.2.2"

QUERY_LABEL = "research-volume"
UTC = _dt.timezone.utc
REGISTRY_PATH = Path(__file__).resolve().parents[1] / "config" / "research_registry_v1_0_4.json"
REGISTRY_SHA256 = "139aac70f12331101d959a74050469af4280cc3f5c4605d4a832a128c707de84"   # 1.0.4, literal (R2)
DUPLICATES_PATH = Path(__file__).resolve().parents[1] / "config" / "research_duplicates_v1.json"
DUPLICATES_SHA256 = "915d076d499e24bed3c83ad611e674fae5f268d00c79432451ec22b8ed089977"   # 1.0.0, frozen, literal
VERIFIED_PATH = Path(__file__).resolve().parents[1] / "config" / "research_volume_verified_v1.json"
VERIFIED_SHA256 = "3fa65e7c0228f38129566bc681601ab31b54bbec90805e5aa8420e99efc6ea39"   # 1.0.0, literal
DUP_MIN_SHARED = 37            # an exact duplicate candidate shares at least 37 of the 63 sessions
DUP_HIGH = 50                  # 50 to 63 shared: high priority; 37 to 49: review
FORM_BATCH = 264              # formations a candidates query: all 263 at once (1.2.0; each query scans the bars once, 4 to 7 GB)
DETAIL_BATCH = 1500           # windows a detail query
NEAR_DAYS = 40                # calendar days around an event read for its price check and diagnostic

TABLE_RUNS = "research_volume_runs"
TABLE_SPLITS = "research_volume_splits"
TABLE_ELIG = "research_eligibility"
TABLE_DUPS = "research_volume_dup_pairs"
REF_RAW = "research_reference_raw"

# the registry's numbers (track_b.eligible_at_formation; the file is pinned by its SHA-256)
WINDOW = 63
MEDIAN_AT = 32                 # the 32nd of 63 values in order
MIN_TRADED = 50
MIN_BARS = 253
MIN_PRICE = Fraction(5)
TOP = 1500
FIRST_FORMATION = "2004-12"
LAST_FORMATION = "2026-10"
UNIVERSES = {"MAIN": (1,), "WIDE": (1, 2)}
SPLIT_LIKE_MAX = 10            # min(p, q) of a reduced split-like ratio (R3: spin-offs in the split field go to review)
# the diagnostic windows (ChatGPT item B: never a classifier)
DIAG_SESSIONS = 10
DIAG_BAND = math.log(1.5)
EVIDENCE_SESSIONS = 40         # valid observations on each side of an event (1.2.0: published evidence, never used here)
UNRESOLVED_ALL = "9999-12-31"
TREATMENTS = ("applied", "unverified", "future", "same_day", "unconfirmed", "review", "unreadable")

_S, _I, _B, _F = "STRING", "INTEGER", "BOOLEAN", "FLOAT"
_f = rh._f
SCHEMA_SPLITS = [
    _f("volume_run", _S, "REQUIRED", "the run (research_volume_runs.volume_run)"),
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("date", "DATE", "REQUIRED", "the event's date as the provider gives it"),
    _f("split", _S, "NULLABLE", "the ratio as given"),
    _f("ratio", _S, "NULLABLE", "the exact ratio new/old, when it parses and agrees everywhere"),
    _f("coverage", _S, "REQUIRED", "complete or unknown: the code's split list"),
    _f("treatment", _S, "REQUIRED", "applied, unverified, future, same_day, unconfirmed, review or unreadable"),
    _f("price_match", _B, "NULLABLE", "the close confirms the event (identity's rule, distinguishable from none)"),
    _f("bars_day", "DATE", "NULLABLE", "the UTC day of the code's accepted bar fetch (the bar vintage)"),
    _f("diagnostic", _S, "REQUIRED", "the volume windows as JSON (diagnostic only)"),
    _f("evidence", _S, "REQUIRED", "the 40 valid observations before and from the event as JSON: counts, medians, span, "
       "isolation, log change (evidence, never used by this script)"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_ELIG = [
    _f("volume_run", _S, "REQUIRED", "the run (research_volume_runs.volume_run)"),
    _f("formation_date", "DATE", "REQUIRED", "the last stored SPY session of the month"),
    _f("universe", _S, "REQUIRED", "MAIN or WIDE"),
    _f("members", _S, "REQUIRED", "JSON: [security_id, code, exact median as a fraction 'n/d'] in rank order"),
    _f("members_sha256", _S, "REQUIRED", "SHA-256 of members as stored"),
    _f("counts", _S, "REQUIRED", "JSON: candidates, exclusions by reason, contenders, naive comparison"),
    _f("clear", _B, "REQUIRED", "no contender: unresolved volume cannot change this membership"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_DUPS = [
    _f("volume_run", _S, "REQUIRED", "the run (research_volume_runs.volume_run)"),
    _f("formation_date", "DATE", "REQUIRED", "the formation"),
    _f("universe", _S, "REQUIRED", "MAIN or WIDE"),
    _f("s1", _S, "REQUIRED", "the first security of the pair (s1 < s2) - private evidence"),
    _f("s2", _S, "REQUIRED", "the second security of the pair"),
    _f("shared", _I, "REQUIRED", "sessions on which both have a valid observation"),
    _f("equal", _I, "REQUIRED", "shared sessions equal in all five values"),
    _f("mismatch", _I, "REQUIRED", "shared sessions where a value both give differs"),
    _f("indeterminate", _I, "REQUIRED", "shared sessions with a value missing on either side and no mismatch"),
    _f("f_shared", _B, "REQUIRED", "the formation date is shared"),
    _f("classification", _S, "REQUIRED", "exact, indeterminate, mismatched or too_few_shared"),
    _f("priority", _S, "NULLABLE", "high or review (candidates only)"),
    _f("component", _S, "NULLABLE", "the component's first security (candidates only)"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_RUNS = [
    _f("volume_run", _S, "REQUIRED", "the run's id; its rows carry it"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
    _f("snapshot_at", "TIMESTAMP", "REQUIRED", "the instant every query read the archive at"),
    _f("identity_run", _S, "REQUIRED", "the identity publication bound"),
    _f("bound", _S, "REQUIRED", "the bound inputs as JSON"),
    _f("bound_sha256", _S, "REQUIRED", "SHA-256 of bound as stored"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    _f("splits_rows", _I, "REQUIRED", "research_volume_splits rows of this run, as read back"),
    _f("splits_sha256", _S, "REQUIRED", "digest of those rows as read back (rows_digest)"),
    _f("eligibility_rows", _I, "REQUIRED", "research_eligibility rows of this run, as read back"),
    _f("eligibility_sha256", _S, "REQUIRED", "digest of those rows as read back (rows_digest)"),
    _f("dup_pairs_rows", _I, "REQUIRED", "research_volume_dup_pairs rows of this run, as read back"),
    _f("dup_pairs_sha256", _S, "REQUIRED", "digest of those rows as read back (rows_digest)"),
    _f("complete", _B, "REQUIRED", "every formation and universe decided once, the calendar and inputs complete"),
    _f("clear", _B, "REQUIRED", "the identity run is clear, no input drift and no formation has a contender"),
    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1_0_4.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPECS = {
    TABLE_SPLITS: (SCHEMA_SPLITS, None, ["symbol"], "Research volume: every split event checked; append-only"),
    TABLE_ELIG: (SCHEMA_ELIG, None, ["universe"], "Research volume: the monthly eligibility of MAIN and WIDE; append-only"),
    TABLE_DUPS: (SCHEMA_DUPS, None, ["universe"], "Research volume: the duplicate screen's pairs (private evidence); append-only"),
    TABLE_RUNS: (SCHEMA_RUNS, None, ["identity_run"], "Research volume: one row a run, written last; append-only"),
}
# the fields a read-back digest covers (decided_at and volume_run are checked apart)
SPLIT_FIELDS = ("symbol", "date", "split", "ratio", "coverage", "treatment", "price_match", "bars_day", "diagnostic",
                "evidence")
ELIG_FIELDS = ("formation_date", "universe", "members", "members_sha256", "counts", "clear")
DUP_FIELDS = ("formation_date", "universe", "s1", "s2", "shared", "equal", "mismatch", "indeterminate", "f_shared",
              "classification", "priority", "component")


class Stop(RuntimeError):
    """A stop whose message this script wrote: never data from the archive."""


def _out(msg: str) -> None:
    print(f"[research_volume v{__version__}] {msg}", file=sys.stderr, flush=True)


def enabled() -> bool:
    return (rh._env("TFB_RESEARCH_VOLUME", "on") or "on").strip().lower() not in ("off", "0", "false", "no")


def sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def check_registry(path: Path = REGISTRY_PATH) -> str:
    """The registry is pinned by its SHA-256 (R2: a substring check would accept '1253 bars'); its rules are then
    read for the numbers this script applies, as a second guard."""
    raw = path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if sha != REGISTRY_SHA256:
        raise Stop("the registry is not the pinned research registry 1.0.4")
    reg = json.loads(raw.decode("utf-8"))
    rules = " | ".join(str(x) for x in ((reg.get("track_b") or {}).get("eligible_at_formation") or []))
    for need in ("253 bars", "5.00 USD", "50 of the 63 sessions", "1500 highest by median daily dollar volume"):
        if need not in rules:
            raise Stop("the registry's eligibility rule is not the one this script applies")
    unis = (reg.get("track_b") or {}).get("universes") or {}
    if "Tier 1" not in str(unis.get("MAIN")) or "Tiers 1 and 2" not in str(unis.get("WIDE")):
        raise Stop("the registry's universes are not the ones this script applies")
    return sha


def check_duplicates(path: Path = DUPLICATES_PATH) -> str:
    """The duplicate screen's conventions are frozen: the file must be the pinned 1.0.0, and its numbers the ones
    this script applies."""
    raw = path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if sha != DUPLICATES_SHA256:
        raise Stop("the duplicate conventions are not the frozen research_duplicates 1.0.0")
    scr = json.loads(raw.decode("utf-8")).get("screen") or {}
    if "at least 37 sessions are shared" not in str(scr.get("exact_duplicate_candidate")) \
            or "50 to 63" not in str((scr.get("priority") or {}).get("high")):
        raise Stop("the duplicate conventions' numbers are not the ones this script applies")
    return sha


# --------------------------------------------------------------------- exact numbers (R4)
_NUM = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


VERIFIED_KEYS = {"symbol", "date", "ratio", "bars_fetch", "split_fetch", "evidence"}


def load_verified(path: Path = VERIFIED_PATH) -> Tuple[List[Dict[str, str]], str]:
    """The events whose volume adjustment is verified, and the file's SHA-256 (1.2.0). An entry is bound to its ratio
    and to the two accepted fetches it was verified on (ChatGPT, 22 Dec 2026, on 00bdd8be)."""
    raw = path.read_bytes()
    sha = hashlib.sha256(raw).hexdigest()
    if sha != VERIFIED_SHA256:
        raise Stop("config/research_volume_verified_v1.json is not the file this script was built against")
    return read_verified(json.loads(raw)["events"]), sha


def read_verified(entries: Any) -> List[Dict[str, str]]:
    seen = set()
    for e in entries if isinstance(entries, list) else [None]:
        if not isinstance(e, dict) or set(e) != VERIFIED_KEYS or not all(isinstance(v, str) and v.strip() for v in e.values()) \
                or not _valid_date(e["date"]) or not re.fullmatch(r"[1-9]\d*/[1-9]\d*", e["ratio"]):
            raise Stop("a verified event needs its code, date, exact ratio, both fetches and its evidence")
        if (e["symbol"], e["date"]) in seen:
            raise Stop("an event is verified twice")
        seen.add((e["symbol"], e["date"]))
    return [dict(e) for e in entries]


def verified_dates(entries: Sequence[Dict[str, str]], events: Sequence[Dict[str, Any]], bars_fetch: str,
                   split_fetch: str) -> Set[str]:
    """The dates among one code's events that an entry verifies as they stand: the same exact ratio and both fetches."""
    ratio = {str(e["date"])[:10]: parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares")) for e in events}
    return {v["date"] for v in entries if v["bars_fetch"] == bars_fetch and v["split_fetch"] == split_fetch
            and ratio.get(v["date"]) is not None and ratio[v["date"]] == Fraction(v["ratio"])}


def stored_number(x: Any) -> Fraction:
    """A FLOAT64 as stored, exactly as its shortest decimal text: what BigQuery's CAST(x AS STRING) gives and what
    Python's repr gives. A REST cell may carry 17 digits ('50199999.999999993'): it is read as the float it names,
    then written shortest."""
    if isinstance(x, bool) or x is None:
        raise Stop("a stored number is missing")
    if isinstance(x, (int, Fraction)):
        return Fraction(x)
    if isinstance(x, str):
        if not _NUM.fullmatch(x.strip()):
            raise Stop("a stored number arrived in a form this script cannot read")
        x = float(x)
    v = float(x)
    if not math.isfinite(v):
        raise Stop("a stored number is not finite")
    return Fraction(repr(v))


def exact_decimal(x: Any) -> Fraction:
    """A decimal the query computed exactly (BIGNUMERIC as STRING): read as written."""
    if isinstance(x, Fraction):
        return x
    if isinstance(x, (int,)) and not isinstance(x, bool):
        return Fraction(x)
    s = str(x if x is not None else "").strip()
    if not _NUM.fullmatch(s):
        raise Stop("an exact figure arrived in a form this script cannot read")
    return Fraction(s)


def frac_text(x: Fraction) -> str:
    return f"{x.numerator}/{x.denominator}"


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


def split_like(r: Fraction) -> bool:
    """A reduced ratio p/q with min(p, q) <= 10: 2/1, 3/2, 1/20, 11/10. 26/25 (104/100) or 1281/1000 is not."""
    return min(r.numerator, r.denominator) <= SPLIT_LIKE_MAX


def _no_constant(name: str) -> Any:
    raise ValueError("a non-JSON constant: " + name)


def _no_duplicate_keys(pairs: Sequence[Tuple[str, Any]]) -> Dict[str, Any]:
    keys = [k for k, _ in pairs]
    if len(keys) != len(set(keys)):
        raise ValueError("a duplicate key")
    return dict(pairs)


def _valid_date(text: Any) -> bool:
    if not isinstance(text, str) or not _DATE.fullmatch(text):
        return False
    try:
        _dt.date.fromisoformat(text)
    except ValueError:
        return False
    return True


def strict_b64(text: Any) -> Optional[bytes]:
    try:
        return base64.b64decode(str(text if text is not None else ""), validate=True)
    except (binascii.Error, ValueError):
        return None


def parse_split_body(body: Optional[bytes]) -> Optional[List[Tuple[str, str]]]:
    """(date, split text) of a raw answer, in order; None unless it is a JSON list of objects with no duplicate key
    and no non-JSON constant (NaN, Infinity), each with a date YYYY-MM-DD (nothing more) and a split given as text."""
    if body is None:
        return None
    try:
        data = json.loads(body.decode("utf-8"), object_pairs_hook=_no_duplicate_keys, parse_constant=_no_constant)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, list):
        return None
    out: List[Tuple[str, str]] = []
    for e in data:
        if not isinstance(e, dict) or not _valid_date(e.get("date")) or not isinstance(e.get("split"), str):
            return None
        out.append((e["date"], e["split"]))
    return out


def raw_events(body_b64: Any) -> Optional[List[Tuple[str, str]]]:
    """The events of one archived page given as Base64 (strict)."""
    return parse_split_body(strict_b64(body_b64))


def _answer_sha(bodies: Sequence[bytes]) -> Optional[str]:
    """research_reference's answer_sha256: one page its SHA-256; several the SHA-256 of their SHA-256s, a line each."""
    if not bodies:
        return None
    if len(bodies) == 1:
        return hashlib.sha256(bodies[0]).hexdigest()
    return hashlib.sha256("".join(hashlib.sha256(b).hexdigest() + "\n" for b in bodies).encode("ascii")).hexdigest()


def _int(x: Any) -> Optional[int]:
    try:
        return int(str(x))
    except (TypeError, ValueError):
        return None


def receipt_ok(sym: str, pages: Sequence[Dict[str, Any]], stored: Sequence[Dict[str, Any]],
               receipt: Optional[Dict[str, Any]], need_receipt: bool) -> bool:
    """R3: the accepted pages of one splits fetch prove the stored list."""
    if not pages:
        return False
    idx = [_int(p.get("page")) for p in pages]
    if sorted(i for i in idx if i is not None) != list(range(len(pages))) or None in idx:
        return False                                            # a page twice, a gap, or a page without an index
    bodies: List[bytes] = []
    raw: List[Tuple[str, str]] = []
    for p in sorted(pages, key=lambda r: int(r["page"])):
        if str(p.get("part")) != "splits" or str(p.get("key")) != sym or _int(p.get("http")) != 200:
            return False
        body = strict_b64(p.get("body_b64"))
        if body is None or _int(p.get("body_bytes")) != len(body) \
                or str(p.get("body_sha256")) != hashlib.sha256(body).hexdigest():
            return False
        evs = parse_split_body(body)
        if evs is None:
            return False
        bodies.append(body)
        raw += evs
    mine: List[Tuple[str, str]] = []
    for e in stored:
        d = e.get("date")
        if not _valid_date(str(d) if d is not None else None):
            return False
        mine.append((str(d), str(e.get("split"))))
    if len({d for d, _ in raw}) != len(raw) or len({d for d, _ in mine}) != len(mine) or sorted(raw) != sorted(mine):
        return False
    if receipt is None:
        return not need_receipt
    return (str(receipt.get("status")) == "ok" and str(receipt.get("part")) == "splits" and str(receipt.get("key")) == sym
            and _int(receipt.get("http")) == 200 and _int(receipt.get("rows")) == len(mine)
            and _int(receipt.get("pages")) == len(bodies) and _int(receipt.get("answer_bytes")) == sum(len(b) for b in bodies)
            and str(receipt.get("answer_sha256")) == _answer_sha(bodies))


def check_raw(events: Dict[str, List[Dict[str, Any]]], fetch_of: Dict[str, str], raw_rows: Sequence[Dict[str, Any]],
              receipts: Optional[Dict[str, Dict[str, Any]]] = None) -> Set[str]:
    """The codes whose stored events their accepted raw pages (and, when given, their fetch receipts) prove exactly.
    Rejected and failed attempts may coexist with the accepted pages; they are not read."""
    pages: Dict[str, List[Dict[str, Any]]] = {}
    for r in raw_rows:
        if str(r.get("outcome", "accepted")) != "accepted":
            continue
        pages.setdefault(str(r.get("fetch_id")), []).append(r)
    good = set()
    for sym, fetch in fetch_of.items():
        try:
            ok = receipt_ok(sym, pages.get(fetch, []), events.get(sym, []),
                            (receipts or {}).get(fetch), receipts is not None)
        except (TypeError, ValueError, KeyError):
            ok = False
        if ok:
            good.add(sym)
    return good


def factor_at(steps: Sequence[Tuple[str, Fraction]], day: str) -> Fraction:
    """S(day): the product of the ratios of the applied events dated after day."""
    f = Fraction(1)
    for d, r in steps:
        if d > day:
            f *= r
    return f


def plan_code(events: Sequence[Dict[str, Any]], coverage: str, bars_day: str, confirmed: Set[str],
              verified: Container[str] = ()) -> Dict[str, Any]:
    """The reconstruction plan of one code. events: {date, split, new_shares, old_shares, raw_ok}; confirmed: the
    dates of the events the close confirms; verified: those of them whose volume adjustment is verified too (1.2.0). Returns {unresolved_before, steps, treatments}: every session before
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
        elif not split_like(r):
            treatments[d] = "review"                     # a spin-off or reorganisation in the split field (R3)
            before = max(before, d)
        elif d == bars_day:
            treatments[d] = "same_day"
            before = max(before, d)
        elif d not in confirmed:
            treatments[d] = "unconfirmed"
            before = max(before, d)
        elif d not in verified:
            treatments[d] = "unverified"                 # 1.2.0: the close shows the split, not what the volume holds
            before = max(before, d)
        else:
            treatments[d] = "applied"
            steps.append((d, r))
    return {"unresolved_before": before, "steps": steps, "treatments": treatments}


def as_traded(close: Any, volume: Any, factor: Fraction) -> Fraction:
    """close x volume / S, exactly, from the shortest decimal text of each stored number (R4)."""
    return stored_number(close) * stored_number(volume) / factor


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


def event_evidence(row: Dict[str, Any], day: str, others: Sequence[str]) -> Dict[str, Any]:
    """What the stored volume does around one event (1.2.0): the counts and exact medians of the EVIDENCE_SESSIONS valid
    observations before its date and from it, the dates they span, whether another event of the code (any class) falls
    inside that span, and the change of ln(median) when both sides are full. Evidence: this script decides nothing with
    it, because trading itself can change after a split."""
    n = [_int(row.get("n_before")) or 0, _int(row.get("n_after")) or 0]
    if not (0 <= n[0] <= EVIDENCE_SESSIONS and 0 <= n[1] <= EVIDENCE_SESSIONS):
        raise Stop("an event's evidence counts more observations than its windows hold")
    med: List[Optional[Fraction]] = []
    for side, k in (("before", 0), ("after", 1)):
        mid = [row.get(f"{side}_a"), row.get(f"{side}_b")]
        full = n[k] == EVIDENCE_SESSIONS
        if full != all(x is not None for x in mid):
            raise Stop("an event's evidence medians do not agree with its counts")
        med.append((stored_number(mid[0]) + stored_number(mid[1])) / 2 if full else None)
    span = [str(row["d0"])[:10] if row.get("d0") else None, str(row["d1"])[:10] if row.get("d1") else None]
    alone = bool(span[0] and span[1]) and not any(span[0] <= o <= span[1] for o in others if o != day)
    change = None
    if med[0] is not None and med[1] is not None:
        if med[0] <= 0 or med[1] <= 0:
            raise Stop("an event's evidence holds a volume that is not above zero")
        change = round(math.log(float(med[1])) - math.log(float(med[0])), 9)
    return {"n": n, "median": [frac_text(m) if m is not None else None for m in med], "span": span, "isolated": alone,
            "log_change": change}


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


def calendar_coverage(sessions: Sequence[str], forms: Sequence[str]) -> Dict[str, bool]:
    """R4: month labels alone prove neither a 253-session lookback nor a complete last month."""
    pos = {d: i for i, d in enumerate(sessions)}
    first = pos.get(forms[0]) if forms else None
    return {"months": sorted({f[:7] for f in forms}) == expected_months() and len(set(forms)) == len(forms),
            "lookback": first is not None and first >= MIN_BARS - 1,
            "last_month_closed": bool(forms) and bool(sessions) and sessions[-1][:7] > forms[-1][:7]}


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


def decide_formation(cands: Sequence[Dict[str, Any]], tiers: Sequence[int], top: int = TOP,
                     dup: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """One formation and universe. cands: securities that pass every rule but the volume rank, each {security_id,
    symbol (its canonical or sole code), tier, median (Fraction, or None when unresolved), naive (exact: close x
    stored volume)}. dup: the duplicate screen of this formation and universe (screen_pairs), or None.
    members: the resolved names ranked by their median as traded, at most `top`.
    contenders: unresolved names, and every name of a duplicate component (treatment A: no liquidity figure, never
    ranked); any of them could displace a member, so the membership is clear only without one.
    sensitivity (ChatGPT item 6): how many contenders the naive median would place at or above the cutoff - a guide
    to the size of the gap, never a bound.
    naive comparison (separate): the resolved names ranked by the naive median instead - how many names the naive
    ranking would admit that the as-traded ranking does not, and the reverse.
    duplicate sensitivities (D5, counts only, never membership, never clearance): B counts each component once by its
    alphabetically first canonical code; C ranks every name as is and counts the extra seats a component takes."""
    ids = [c["security_id"] for c in cands]
    if len(ids) != len(set(ids)):
        raise Stop("a security appears twice among one formation's candidates")
    dup = dup or {"components": [], "quarantined": set(), "counts": {}}
    held = set(dup["quarantined"])
    pool = [c for c in cands if int(c["tier"]) in tiers]
    resolved = [c for c in pool if c["median"] is not None and c["security_id"] not in held]
    contenders = [c for c in pool if c["median"] is None or c["security_id"] in held]
    members = rank(resolved)[:top]
    naive = rank([dict(c, naive_key=exact_decimal(c["naive"]) if not isinstance(c["naive"], float)
                       else stored_number(c["naive"])) for c in resolved], key="naive_key")[:top]
    got, naive_ids = {c["security_id"] for c in members}, {c["security_id"] for c in naive}
    full = len(members) == top
    cut = members[-1]["median"] if full else None
    naive_cut = naive[-1]["naive_key"] if len(naive) == top else None
    nk = lambda c: exact_decimal(c["naive"]) if not isinstance(c["naive"], float) else stored_number(c["naive"])  # noqa: E731
    above = sum(1 for c in contenders if not full or naive_cut is None or nk(c) >= naive_cut)
    by_id = {c["security_id"]: c for c in pool}
    dup_named = [by_id[x] for x in held if x in by_id]
    at_or_above = sum(1 for c in dup_named if c["median"] is not None and (cut is None or c["median"] >= cut))
    # B: each component once, by its alphabetically first canonical code, with that code's own median
    reps = []
    for comp in dup["components"]:
        named = sorted((by_id[x] for x in comp if x in by_id), key=lambda c: c["symbol"])
        if named and named[0]["median"] is not None:
            reps.append(named[0])
    b_ids = {c["security_id"] for c in rank(resolved + reps)[:top]}
    # C: every name as is
    c_sel = {c["security_id"] for c in rank([c for c in pool if c["median"] is not None])[:top]}
    extra = sum(max(0, len(set(comp) & c_sel) - 1) for comp in dup["components"])
    counts = {"candidates": len(pool), "resolved": len(resolved), "members": len(members),
              "contenders": len(contenders), "contenders_at_or_above_naive_cutoff": above,
              "cutoff_median": frac_text(cut) if cut is not None else None,
              "naive_only": len(naive_ids - got), "as_traded_only": len(got - naive_ids),
              "duplicates": dict(dup["counts"], quarantined=len(dup_named),
                                 could_displace=len(got - c_sel),           # members lost under C (V2)
                                 at_or_above_cutoff=at_or_above,
                                 sensitivity_b_changed_names=len(b_ids ^ got),   # a substitution counts two names
                                 sensitivity_c_extra_seats=extra)}
    return {"members": members, "contenders": len(contenders), "counts": counts, "clear": not contenders}


# --------------------------------------------------------------------- SQL (all at the snapshot)
def sql_identity_run(t: rr.Tables) -> str:
    """The newest complete identity publication (ChatGPT item 1: never an older clear one past a newer one)."""
    return (f"SELECT r.identity_run, r.list_id, r.bound, r.report, r.report_sha256, r.config_sha256, r.clear, "
            f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', r.decided_at, 'UTC') AS decided_at "
            f"FROM {t.ref(ri.TABLE_RUNS, 'r')} WHERE r.complete ORDER BY r.decided_at DESC, r.identity_run DESC LIMIT 1")


def _check_run_id(run: str) -> str:
    if not re.fullmatch(r"ri-\d{8}T\d{6}Z-[0-9a-f]{8}", run or ""):
        raise Stop("the identity run has an id this script cannot read")
    return run


def _check_list_id(list_id: str) -> str:
    if not rh._LIST_ID.fullmatch(list_id or ""):
        raise Stop("the names list has an id this script cannot read")
    return list_id


def sql_list_count(t: rr.Tables, list_id: str) -> str:
    """The server's count of the bound names list (R2: the episode roster reconciles with it)."""
    return (f"SELECT COUNT(DISTINCT ls.symbol) AS n FROM {t.ref(rh.TABLE_SYMBOLS, 'ls')} "
            f"WHERE ls.track = 'stock' AND ls.list_id = '{_check_list_id(list_id)}'")


def sql_episodes(t: rr.Tables, run: str, list_id: str) -> str:
    return (f"SELECT ep.security_id, ep.symbol, ep.role, ep.status, ep.combined, ls.tier, ep.bridge, "
            f"CAST(ep.valid_from AS STRING) AS valid_from, CAST(ep.valid_to AS STRING) AS valid_to "
            f"FROM {t.ref(ri.TABLE_EPISODES, 'ep')} LEFT JOIN {t.ref(rh.TABLE_SYMBOLS, 'ls')} "
            f"ON ls.symbol = ep.symbol AND ls.track = 'stock' AND ls.list_id = '{_check_list_id(list_id)}' "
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
cov AS (SELECT acc.symbol, FORMAT_DATE('%F', DATE(acc.f.fetched_at, 'UTC')) AS bars_day, acc.f.fetch_id AS bars_fetch,
               sp.f.fetch_id AS split_fetch,
               sp.f.status AS split_status,
               IFNULL(sp.f.status = 'ok' AND sp.f.fetched_at >= acc.f.fetched_at, FALSE) AS complete
        FROM acc LEFT JOIN sp USING (symbol)),
evs AS (SELECT ev.symbol, ev.date, ev.split, ev.new_shares, ev.old_shares, ev.fetch_id
        FROM {t.ref(ri.SPLIT_EVENTS, 'ev')} JOIN cov ON cov.symbol = ev.symbol AND cov.split_fetch = ev.fetch_id
        WHERE cov.complete)"""


def sql_coverage(t: rr.Tables) -> str:
    """Every code's coverage and, for a complete list, its fetch receipt (R3)."""
    return (f"WITH {_cov_cte(t)}\nSELECT cov.symbol, cov.bars_day, cov.bars_fetch, cov.split_fetch, cov.split_status, cov.complete, "
            f"rf.status AS r_status, rf.part AS r_part, rf.key AS r_key, rf.http AS r_http, rf.rows AS r_rows, "
            f"rf.pages AS r_pages, rf.answer_bytes AS r_bytes, rf.answer_sha256 AS r_sha "
            f"FROM cov LEFT JOIN {t.ref(ri.REF_FETCHES, 'rf')} ON cov.complete AND rf.fetch_id = cov.split_fetch "
            f"ORDER BY cov.symbol")


def sql_events(t: rr.Tables) -> str:
    return (f"WITH {_cov_cte(t)}\nSELECT symbol, CAST(date AS STRING) AS date, split, new_shares, old_shares, fetch_id "
            "FROM evs ORDER BY symbol, date")


def sql_raw(t: rr.Tables) -> str:
    """The accepted archived pages of every complete code's splits fetch, with their receipts - an empty list must
    be an empty raw answer too (Codex P2 on #1299)."""
    return (f"WITH {_cov_cte(t)}\nSELECT rw.fetch_id, rw.part, rw.key, rw.page, rw.attempt, rw.http, rw.outcome, "
            f"rw.body_b64, rw.body_bytes, rw.body_sha256 FROM {t.ref(REF_RAW, 'rw')} "
            "WHERE rw.outcome = 'accepted' AND rw.fetch_id IN (SELECT split_fetch FROM cov WHERE complete) "
            "ORDER BY rw.fetch_id, rw.page, rw.attempt")


def _session_cte(t: rr.Tables) -> str:
    """cal: the exchange sessions (SPY's stored bars of its accepted fetch)."""
    return (f"{ri._calendar_cte(t)}, cal AS (SELECT fb.date FROM {t.ref(rh.TABLE_FUND_BARS, 'fb')} "
            "JOIN a ON fb.fetch_id = a.fetch_id WHERE fb.symbol = 'SPY.US' AND fb.close > 0)")


def sql_event_rows(t: rr.Tables) -> str:
    """Valid observations within NEAR_DAYS of each accepted event (date, close, adjusted close, volume), each with
    its PRECEDING valid observation taken on the code's complete ordered series of the accepted fetch BEFORE the
    date filter (R3, review of 7e57754f: two disjoint slices must never make a jump), for the price check and the
    diagnostic. 1.2.0 (ChatGPT, on 00bdd8be): only exchange sessions enter that series, so that a stray Saturday bar
    never stands between the Friday and the Monday of a split."""
    return f"""WITH {_cov_cte(t)}, {_session_cte(t)},
ser AS (SELECT b.symbol, b.date, b.close, b.adj_close, b.volume,
               LAG(b.date) OVER w AS prev_date, LAG(b.close) OVER w AS prev_close, LAG(b.adj_close) OVER w AS prev_adj
        FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
        JOIN cal ON cal.date = b.date
        WHERE b.close > 0 AND b.volume > 0 AND b.symbol IN (SELECT symbol FROM evs)
        WINDOW w AS (PARTITION BY b.symbol, b.fetch_id ORDER BY b.date))
SELECT DISTINCT ser.symbol, CAST(ser.date AS STRING) AS date, ser.close, ser.adj_close, ser.volume,
       CAST(ser.prev_date AS STRING) AS prev_date, ser.prev_close, ser.prev_adj
FROM ser JOIN evs ON evs.symbol = ser.symbol AND ser.date BETWEEN DATE_SUB(evs.date, INTERVAL {NEAR_DAYS} DAY)
                                                            AND DATE_ADD(evs.date, INTERVAL {NEAR_DAYS} DAY)
ORDER BY symbol, date"""


def sql_event_evidence(t: rr.Tables) -> str:
    """Per accepted event, its EVIDENCE_SESSIONS valid observations before its date and from it, on the code's complete
    series of the accepted fetch and on exchange sessions only: the counts, the two middle volumes of each full side
    (their mean is the median of an even count) and the first and last date read. Every event has its row; one without
    a bar has zero counts."""
    k = EVIDENCE_SESSIONS
    def mid(side: str, o: int) -> str:
        return f"IF({side}.n = {k}, {side}.v[OFFSET({o})], NULL)"
    return f"""WITH {_cov_cte(t)}, {_session_cte(t)},
ser AS (SELECT b.symbol, b.date, b.volume, ROW_NUMBER() OVER (PARTITION BY b.symbol ORDER BY b.date) AS n
        FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
        JOIN cal ON cal.date = b.date
        WHERE b.close > 0 AND b.volume > 0 AND b.symbol IN (SELECT symbol FROM evs)),
ed AS (SELECT DISTINCT symbol, date FROM evs),
nth AS (SELECT ed.symbol, ed.date, COUNTIF(ser.date < ed.date) AS nb FROM ed LEFT JOIN ser ON ser.symbol = ed.symbol
        GROUP BY ed.symbol, ed.date),
w AS (SELECT nth.symbol, nth.date AS event, ser.date, ser.volume, ser.n <= nth.nb AS pre
      FROM nth LEFT JOIN ser ON ser.symbol = nth.symbol AND ser.n BETWEEN nth.nb - {k - 1} AND nth.nb + {k}),
g AS (SELECT symbol, event, MIN(date) AS d0, MAX(date) AS d1,
             STRUCT(COUNTIF(pre) AS n, ARRAY_AGG(IF(pre, volume, NULL) IGNORE NULLS ORDER BY volume) AS v) AS b4,
             STRUCT(COUNTIF(NOT pre) AS n, ARRAY_AGG(IF(pre, NULL, volume) IGNORE NULLS ORDER BY volume) AS v) AS af
      FROM w GROUP BY symbol, event)
SELECT symbol, CAST(event AS STRING) AS event, b4.n AS n_before, af.n AS n_after, CAST(d0 AS STRING) AS d0,
       CAST(d1 AS STRING) AS d1, {mid('b4', k // 2 - 1)} AS before_a, {mid('b4', k // 2)} AS before_b,
       {mid('af', k // 2 - 1)} AS after_a, {mid('af', k // 2)} AS after_b
FROM g ORDER BY symbol, event"""


def _exact_dv(close: str, volume: str) -> str:
    """close x volume, exact, from the shortest decimal text of each FLOAT64 (R4)."""
    return (f"CAST(CAST({close} AS STRING) AS BIGNUMERIC) * CAST(CAST({volume} AS STRING) AS BIGNUMERIC)")


def _picked_cte(t: rr.Tables, run: str, list_id: str) -> str:
    """One valid observation a security and session, inside the code's episode dates: the canonical or sole code's,
    else a combined duplicate's (the first by code). Volumes are never summed. A quarantined code stays in: its
    security is reported unresolved. stier: the tier of the security's canonical or sole code."""
    return f"""{ri._accepted_cte(t)}, {ri._calendar_cte(t)},
cal AS (SELECT fb.date, ROW_NUMBER() OVER (ORDER BY fb.date) AS k FROM {t.ref(rh.TABLE_FUND_BARS, 'fb')}
        JOIN a ON fb.fetch_id = a.fetch_id WHERE fb.symbol = 'SPY.US' AND fb.close > 0),
ep AS (SELECT security_id, symbol, role, status, combined, valid_from, valid_to FROM {t.ref(ri.TABLE_EPISODES, 'e')}
       WHERE e.identity_run = '{_check_run_id(run)}'),
stier AS (SELECT ep.security_id, ANY_VALUE(ls.tier) AS tier FROM ep JOIN {t.ref(rh.TABLE_SYMBOLS, 'ls')}
          ON ls.symbol = ep.symbol AND ls.track = 'stock' AND ls.list_id = '{_check_list_id(list_id)}'
          WHERE ep.role IN ('canonical', 'sole') GROUP BY ep.security_id),
obs AS (SELECT ep.security_id, b.symbol, b.date, cal.k, b.open, b.high, b.low, b.close, b.volume,
               CASE WHEN ep.role IN ('canonical', 'sole') THEN 0 ELSE 1 END AS pref
        FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
        JOIN ep ON ep.symbol = b.symbol JOIN cal ON cal.date = b.date
        WHERE b.close > 0 AND b.volume > 0
          AND b.date BETWEEN IFNULL(ep.valid_from, DATE '0001-01-01') AND IFNULL(ep.valid_to, DATE '9999-12-31')
          AND (ep.role IN ('canonical', 'sole') OR IFNULL(ep.combined, FALSE))),
pick AS (SELECT * EXCEPT (rn), COUNT(*) OVER (PARTITION BY security_id ORDER BY k) AS upto
         FROM (SELECT obs.*, ROW_NUMBER() OVER (PARTITION BY security_id, k ORDER BY pref, symbol) AS rn FROM obs)
         WHERE rn = 1)"""


def _agg_cte(t: rr.Tables, run: str, list_id: str, forms: Sequence[str]) -> str:
    fl = ", ".join(f"DATE '{d}'" for d in forms if re.fullmatch(r"\d{4}-\d{2}-\d{2}", d))
    return f"""{_picked_cte(t, run, list_id)},
form AS (SELECT cal.date AS f, cal.k AS kf FROM cal WHERE cal.date IN UNNEST([{fl}])),
win AS (SELECT form.f, form.kf, pick.security_id, pick.symbol, pick.date, pick.k, pick.close, pick.volume, pick.upto
        FROM form JOIN pick ON pick.k BETWEEN form.kf - {WINDOW - 1} AND form.kf),
agg AS (SELECT f, security_id, COUNT(*) AS n_valid, ARRAY_AGG(DISTINCT symbol ORDER BY symbol) AS codes,
               LOGICAL_OR(k = kf) AS bar_f, MAX(IF(k = kf, close, NULL)) AS close_f, MAX(IF(k = kf, upto, NULL)) AS upto_f,
               MAX(IF(k = kf, volume, NULL)) AS vol_f,
               ARRAY_AGG({_exact_dv('close', 'volume')} ORDER BY {_exact_dv('close', 'volume')}) AS dv,
               CAST(MIN(date) AS STRING) AS first_d
        FROM win GROUP BY f, security_id),
dec AS (SELECT agg.*, stier.tier, CASE WHEN NOT bar_f THEN 'no_bar' WHEN upto_f < {MIN_BARS} THEN 'history'
                           WHEN close_f < {float(MIN_PRICE)} THEN 'price' WHEN n_valid < {MIN_TRADED} THEN 'traded'
                           ELSE 'candidate' END AS reason FROM agg LEFT JOIN stier USING (security_id))"""


def sql_candidates(t: rr.Tables, run: str, list_id: str, forms: Sequence[str]) -> str:
    """Per formation, every security that passes every rule but the volume rank: its codes in the window (as JSON
    text - R1: a repeated field arrives nested), its tier, its valid count, its earliest valid observation in the
    window, its close on the formation date and its naive median as exact decimal text (close x stored volume, the
    32nd of 63 with zeros)."""
    return f"""WITH {_agg_cte(t, run, list_id, forms)}
SELECT CAST(f AS STRING) AS f, security_id, tier, TO_JSON_STRING(codes) AS codes, n_valid, first_d, close_f, upto_f,
       DENSE_RANK() OVER (PARTITION BY f ORDER BY close_f, vol_f) AS dgroup,
       CAST(IF({WINDOW} - n_valid >= {MEDIAN_AT}, BIGNUMERIC '0', dv[OFFSET({MEDIAN_AT - 1} - ({WINDOW} - n_valid))])
            AS STRING) AS naive
FROM dec WHERE reason = 'candidate' ORDER BY f, security_id"""


def sql_reason_counts(t: rr.Tables, run: str, list_id: str, forms: Sequence[str]) -> str:
    """Per formation and tier, how many securities with a valid observation in the window each rule excluded - and
    how many are candidates (the independent count the candidate rows must equal)."""
    return f"""WITH {_agg_cte(t, run, list_id, forms)}
SELECT CAST(f AS STRING) AS f, reason, tier, COUNT(*) AS n FROM dec GROUP BY f, reason, tier ORDER BY f, reason, tier"""


def sql_dup_pairs(t: rr.Tables, run: str, list_id: str, forms: Sequence[str]) -> str:
    """The duplicate screen (research_duplicates 1.0.0, query C): among each formation's candidates, the pairs with
    the same close and stored volume on the formation date (security_id_1 < security_id_2) - the shortlist; then both
    securities' picked observations over the 63 sessions, JOINED BY SESSION FIRST (a join on matching values would
    hide mismatches), counted apart: shared, equal in all five values, mismatching in a value both sides give, and
    indeterminate (a value missing on either side, nothing mismatching). Exact FLOAT64 equality, no tolerance."""
    def miss(c: str) -> str:
        return f"x.{c} IS NULL OR y.{c} IS NULL"

    def diff(c: str) -> str:
        return f"(x.{c} IS NOT NULL AND y.{c} IS NOT NULL AND x.{c} != y.{c})"
    cols = ("open", "high", "low", "close", "volume")
    return f"""WITH {_agg_cte(t, run, list_id, forms)},
cand AS (SELECT f, security_id, close_f, vol_f FROM dec WHERE reason = 'candidate'),
sl AS (SELECT a.f, a.security_id AS s1, b.security_id AS s2 FROM cand a JOIN cand b
       ON a.f = b.f AND a.close_f = b.close_f AND a.vol_f = b.vol_f AND a.security_id < b.security_id),
sw AS (SELECT sl.f, sl.s1, sl.s2, form.kf FROM sl JOIN form ON form.f = sl.f),
sh AS (SELECT sw.f, sw.s1, sw.s2, x.k, sw.kf, ({' OR '.join(miss(c) for c in cols)}) AS gap,
              ({' OR '.join(diff(c) for c in cols)}) AS diff
       FROM sw JOIN pick x ON x.security_id = sw.s1 AND x.k BETWEEN sw.kf - {WINDOW - 1} AND sw.kf
               JOIN pick y ON y.security_id = sw.s2 AND y.k = x.k)
SELECT CAST(f AS STRING) AS f, s1, s2, COUNT(*) AS shared, COUNTIF(NOT diff AND NOT gap) AS equal,
       COUNTIF(diff) AS mismatch, COUNTIF(NOT diff AND gap) AS indeterminate, LOGICAL_OR(k = kf) AS f_shared
FROM sh GROUP BY f, s1, s2 ORDER BY f, s1, s2"""


def screen_pairs(rows: Sequence[Dict[str, Any]], tier_of: Dict[str, int], tiers: Sequence[int]) -> Dict[str, Any]:
    """One formation and universe (D2: only pairs whose two securities are both in the universe). A pair is an exact
    duplicate candidate when it mismatches nowhere, shares the formation date and at least 37 sessions, and every
    shared session is equal; an indeterminate candidate when, the rest holding, a value is missing on a shared
    session (D1: review, clearance withheld). The candidates' connected components are quarantined (treatment A).
    evidence: every pair of the universe with its counts, classification, priority and component (private)."""
    pairs, evidence = [], []
    counts = {"shortlisted": 0, "mismatched": 0, "too_few_shared": 0, "exact": 0, "indeterminate": 0, "high": 0,
              "review": 0}
    for r in rows:
        s1, s2 = str(r["s1"]), str(r["s2"])
        if tier_of.get(s1) not in tiers or tier_of.get(s2) not in tiers:
            continue
        counts["shortlisted"] += 1
        shared, mism, ind = int(r["shared"]), int(r["mismatch"]), int(r["indeterminate"])
        ev = {"s1": s1, "s2": s2, "shared": shared, "equal": int(r["equal"]), "mismatch": mism, "indeterminate": ind,
              "f_shared": _affirmative(r.get("f_shared")), "priority": None, "component": None}
        evidence.append(ev)
        if mism:
            counts["mismatched"] += 1
            ev["classification"] = "mismatched"
            continue
        if shared < DUP_MIN_SHARED or not ev["f_shared"]:
            counts["too_few_shared"] += 1
            ev["classification"] = "too_few_shared"
            continue
        kind = "indeterminate" if ind else "exact"
        prio = "high" if shared >= DUP_HIGH else "review"
        counts[kind] += 1
        counts[prio] += 1
        ev.update(classification=kind, priority=prio)
        pairs.append((s1, s2, prio))
    parent: Dict[str, str] = {}

    def root(x: str) -> str:
        while parent.setdefault(x, x) != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for a, b, _ in pairs:
        ra, rb = root(a), root(b)
        if ra != rb:
            parent[max(ra, rb)] = min(ra, rb)
    comps: Dict[str, Set[str]] = {}
    for x in list(parent):
        comps.setdefault(root(x), set()).add(x)
    components = sorted((sorted(c) for c in comps.values()), key=lambda c: c[0])
    first = {x: c[0] for c in components for x in c}
    high_comps = {first[a] for a, _, prio in pairs if prio == "high"}
    for ev in evidence:
        if ev["priority"]:
            ev["component"] = first[ev["s1"]]
    counts["components"] = len(components)
    counts["components_high"] = len(high_comps)                  # a component's priority: its highest edge's
    counts["components_review"] = len(components) - len(high_comps)
    return {"components": components, "quarantined": set(first), "counts": counts, "evidence": evidence}


def _affirmative(v: Any) -> bool:
    return v is True or (isinstance(v, str) and v.lower() == "true")


def check_dup_rows(rows: Sequence[Dict[str, Any]], cands_of: Dict[str, Dict[str, Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
    """Query C's result, checked before any classification (review of 68a46f81, V1): every row is two candidates of
    its formation in the same server-side group of formation close and stored volume, once, ordered; the formation
    date is affirmatively shared (both have a formation bar); the counts are integers that add up; the shared count
    lies between n1 + n2 - 63 and min(n1, n2) with both n in [50, 63]; and each formation has exactly the sum of
    n(n-1)/2 over its groups - so a lost or invented pair stops the run before anything is written."""
    by: Dict[str, List[Dict[str, Any]]] = {f: [] for f in cands_of}
    seen = set()
    for r in rows:
        f, s1, s2 = str(r.get("f")), str(r.get("s1")), str(r.get("s2"))
        cs_ = cands_of.get(f)
        if cs_ is None or s1 not in cs_ or s2 not in cs_ or not s1 < s2:
            raise Stop("a duplicate-screen pair is not two of its formation's candidates")
        if (f, s1, s2) in seen:
            raise Stop("a duplicate-screen pair appears twice")
        seen.add((f, s1, s2))
        a, b = cs_[s1], cs_[s2]
        if a.get("dgroup") is None or a.get("dgroup") != b.get("dgroup"):
            raise Stop("a duplicate-screen pair is not two candidates of one close-and-volume group")
        if not _affirmative(r.get("f_shared")):
            raise Stop("a duplicate-screen pair does not affirm its shared formation date")
        raw = [r.get(k) for k in ("shared", "equal", "mismatch", "indeterminate")]
        if any(isinstance(v, bool) or not re.fullmatch(r"\d+", str(v)) for v in raw):
            raise Stop("a duplicate-screen pair's counts are not whole numbers")
        n = [int(str(v)) for v in raw]
        n1, n2 = int(a["n_valid"]), int(b["n_valid"])
        if n[0] != n[1] + n[2] + n[3] or not (MIN_TRADED <= n1 <= WINDOW and MIN_TRADED <= n2 <= WINDOW) \
                or not (n1 + n2 - WINDOW <= n[0] <= min(n1, n2)):
            raise Stop("a duplicate-screen pair's counts are impossible for its two windows")
        by[f].append(r)
    for f, cs_ in cands_of.items():
        sizes: Dict[Any, int] = {}
        for c in cs_.values():
            sizes[c.get("dgroup")] = sizes.get(c.get("dgroup"), 0) + 1
        if len(by[f]) != sum(k * (k - 1) // 2 for k in sizes.values()):
            raise Stop("the duplicate screen did not return every pair of its formation's shortlist")
    return by


def sql_windows(t: rr.Tables, run: str, list_id: str, wanted: Sequence[Tuple[str, str]]) -> str:
    """The daily valid observations of the (formation, security) windows that need them: a step or a change of code
    inside the window."""
    pairs = ", ".join(f"STRUCT(DATE '{f}' AS f, '{re.sub('[^A-Za-z0-9]', '', s)}' AS security_id)" for f, s in wanted)
    return f"""WITH {_picked_cte(t, run, list_id)},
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
    report_text = str(run.get("report") or "")
    if not report_text or sha_text(report_text) != str(run.get("report_sha256") or ""):
        raise Stop("the identity publication's report does not match its SHA-256")
    if str(run.get("config_sha256") or "") != ri.CONFIG_SHA256:
        raise Stop("the identity publication was made under conventions this script was not built against")
    try:
        ireport = json.loads(report_text)
        ib = json.loads(run.get("bound") or "{}")
    except ValueError:
        raise Stop("the identity publication's report or bound inputs cannot be read") from None
    if not ireport.get("complete"):
        raise Stop("the identity publication's report is not complete")
    rclear, column = ireport.get("clear"), run.get("clear") in (True, "true")
    quarantined_n = _int(((ireport.get("status") or {}).get("quarantined", 0)))
    if not isinstance(rclear, bool) or rclear != column or quarantined_n is None or rclear != (quarantined_n == 0):
        raise Stop("the identity publication's clearance disagrees with its report")
    list_id = _check_list_id(str(run.get("list_id") or ""))
    if str(ib.get("list_id") or "") != list_id:
        raise Stop("the identity publication's bound list is not its list")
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
    names = int(ri._single(query(sql_list_count(t, list_id)), "the names list").get("n") or 0)
    if names != int(ireport.get("names") or -1):
        raise Stop("the names list does not reconcile with the identity publication")
    outcomes = {"n": int(splits.get("n") or 0), "digest": str(splits.get("digest")),
                "by_status": json.loads(splits.get("by_status") or "[]")}
    iso = ib.get("split_outcomes") or {}
    drift = [] if (iso.get("n"), iso.get("digest")) == (outcomes["n"], outcomes["digest"]) else ["split_outcomes"]
    bound = {"snapshot_at": at, "list_id": list_id, "names": names,
             "identity": {"run": identity_run, "decided_at": run.get("decided_at"), "report_sha256": run.get("report_sha256"),
                          "bound_sha256": sha_text(str(run.get("bound"))), "config_sha256": ri.CONFIG_SHA256, "clear": rclear,
                          "report": {k: ireport.get(k) for k in ("names", "securities", "status", "linked", "clear")}},
             "accepted_bars": {"n": int(now.get("n") or 0), "digest": str(now.get("digest"))},
             "calendar": {"fetch_id": str(cal.get("fetch_id")), "n": int(cal.get("n") or 0), "digest": str(cal.get("digest"))},
             "split_outcomes": outcomes, "drift": drift}
    return t, bound


def check_episodes(eps: Sequence[Dict[str, Any]], bound: Dict[str, Any]) -> Tuple[Dict[str, int], Dict[str, str], Set[str],
                                                                               Dict[str, Set[str]]]:
    """R2: the roster must be the identity publication's, one valid mapping a code, one canonical or sole code a
    security with a known tier, combined histories only across a verified link. Returns tier, label (the canonical or
    sole code), the quarantined securities and the codes each security may draw on (its canonical or sole code and
    the duplicates combined across a verified bridge)."""
    if not eps:
        raise Stop("the identity publication has no episodes")
    syms = [str(e.get("symbol")) for e in eps]
    if len(syms) != len(set(syms)):
        raise Stop("a code has two episodes in one identity publication")
    rep = bound["identity"]["report"]
    if len(eps) != int(rep.get("names") or -1) or len(eps) != int(bound.get("names") or -2):
        raise Stop("the episodes do not reconcile with the identity report and the names list")
    if len({str(e["security_id"]) for e in eps}) != int(rep.get("securities") or -1):
        raise Stop("the securities do not reconcile with the identity report")
    status = rep.get("status") or {}
    for st, n in status.items():
        if sum(1 for e in eps if e.get("status") == st) != int(n):
            raise Stop("the episode statuses do not reconcile with the identity report")
    linked = rep.get("linked") or {}
    if sum(1 for e in eps if e.get("role") == "duplicate") != int(linked.get("duplicates", -1)) or \
            sum(1 for e in eps if e.get("role") == "duplicate" and e.get("combined") in (True, "true")) != int(linked.get("combined", -1)):
        raise Stop("the duplicates do not reconcile with the identity report")
    tier: Dict[str, int] = {}
    label: Dict[str, str] = {}
    quarantined: Set[str] = set()
    codes: Dict[str, Set[str]] = {}
    for e in eps:
        sid, role = str(e["security_id"]), str(e.get("role"))
        vf, vt = e.get("valid_from"), e.get("valid_to")
        if (vf is None) != (vt is None) or (vf is not None and (not _valid_date(str(vf)) or not _valid_date(str(vt))
                                                                or str(vf) > str(vt))):
            raise Stop("an episode has no valid effective interval")
        if role in ("canonical", "sole"):
            if sid in label:
                raise Stop("a security has two canonical or sole codes")
            t_ = _int(e.get("tier"))
            if t_ is None:
                raise Stop("a security's tier is not known")
            tier[sid], label[sid] = t_, str(e["symbol"])
            codes.setdefault(sid, set()).add(str(e["symbol"]))
        elif role == "duplicate":
            if str(e.get("status")) != "linked" and e.get("combined") in (True, "true"):
                raise Stop("a combined duplicate is not linked")
            if e.get("combined") in (True, "true"):
                codes.setdefault(sid, set()).add(str(e["symbol"]))
        else:
            raise Stop("an episode has a role this script cannot read")
        if e.get("status") == "quarantined":
            quarantined.add(sid)
    for e in eps:
        if str(e["security_id"]) not in label:
            raise Stop("a security has no canonical or sole code")
    return tier, label, quarantined, codes


def read_splits(t: rr.Tables, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
                verified: Sequence[Dict[str, str]] = ()) -> Dict[str, Any]:
    """Every code's split coverage, proved by its receipt and raw pages, its plan and its published split rows, with
    the bound exchange sessions. One reading for this script and for study X, which reproduces it (1.2.1)."""
    cov_rows = query(sql_coverage(t))
    coverage = {str(r["symbol"]): ("complete" if r.get("complete") in (True, "true") else "unknown") for r in cov_rows}
    if len(coverage) != len(cov_rows):
        raise Stop("a code has two coverage rows")
    bars_day = {str(r["symbol"]): str(r["bars_day"]) for r in cov_rows}
    bars_fetch = {str(r["symbol"]): str(r["bars_fetch"]) for r in cov_rows}
    fetch_of = {str(r["symbol"]): str(r["split_fetch"]) for r in cov_rows if coverage[str(r["symbol"])] == "complete"}
    receipts = {str(r["split_fetch"]): {"status": r.get("r_status"), "part": r.get("r_part"), "key": r.get("r_key"),
                                        "http": r.get("r_http"), "rows": r.get("r_rows"), "pages": r.get("r_pages"),
                                        "answer_bytes": r.get("r_bytes"), "answer_sha256": r.get("r_sha")}
                for r in cov_rows if coverage[str(r["symbol"])] == "complete"}
    events: Dict[str, List[Dict[str, Any]]] = {}
    for e in query(sql_events(t)):
        events.setdefault(str(e["symbol"]), []).append(e)
    if any(s not in fetch_of for s in events):
        raise Stop("an event belongs to a code whose split list is not complete")
    raw_rows = query(sql_raw(t)) if fetch_of else []
    # R3 (and Codex P2 on #1299): every complete code's list must be proved by its receipt and its accepted pages;
    # otherwise its coverage is unknown - its stored event dates cannot bound what is missing.
    raw_good = check_raw(events, fetch_of, raw_rows, receipts) if fetch_of else set()
    raw_mismatch = 0
    for sym in list(fetch_of):
        if sym not in raw_good:
            coverage[sym] = "unknown"
            del fetch_of[sym]
            raw_mismatch += 1
    raw_digest = sha_text("\n".join(sorted(f"{r.get('fetch_id')} {r.get('page')} {r.get('body_sha256')}"
                                           for r in raw_rows)))
    rows: Dict[str, List[Dict[str, Any]]] = {}
    if events:
        for r in query(sql_event_rows(t)):
            rows.setdefault(str(r["symbol"]), []).append({
                "date": str(r["date"]), "close": ri._num(r.get("close")), "adj_close": ri._num(r.get("adj_close")),
                "volume": ri._num(r.get("volume")), "prev_date": str(r["prev_date"]) if r.get("prev_date") else None,
                "prev_close": ri._num(r.get("prev_close")), "prev_adj": ri._num(r.get("prev_adj"))})
    seen: Dict[Tuple[str, str], Dict[str, Any]] = {}
    if events:
        for r in query(sql_event_evidence(t)):
            key = (str(r["symbol"]), str(r["event"])[:10])
            if key in seen:
                raise Stop("an event's evidence is read twice")
            seen[key] = r
    if set(seen) != {(sym, str(e["date"])[:10]) for sym, evs in events.items() for e in evs}:
        raise Stop("the evidence does not hold exactly the accepted events")          # a missing or a foreign key (1.2.0)
    sessions = [str(r["date"]) for r in query(ri.sql_sessions(t))]
    if len(sessions) != int(bound["calendar"]["n"]) or ri.sessions_digest(sessions) != bound["calendar"]["digest"]:
        raise Stop("the exchange calendar read is not the bound one")
    ri.check_calendar(sessions, None)
    # every code's coverage with its two fetches, an empty list apart from a missing one (ChatGPT, on 001286ed: X3)
    cov_digest = sha_text("\n".join(sorted(f"{s} {bars_fetch[s]} {bars_day[s]} {fetch_of.get(s, '-')} {coverage[s]} "
                                           f"{len(events.get(s, []))}" for s in coverage)))
    plans: Dict[str, Dict[str, Any]] = {}
    split_rows: List[Dict[str, Any]] = []
    for sym, cov in coverage.items():
        evs = [dict(e, raw_ok=sym in raw_good) for e in events.get(sym, [])]
        confirmed = confirmed_dates(rows.get(sym, []), evs, sessions)
        plans[sym] = plan_code(evs, cov, bars_day[sym], confirmed,
                               verified_dates([v for v in verified if v["symbol"] == sym], evs, bars_fetch[sym],
                                              fetch_of.get(sym, "")))
        days = [str(e["date"])[:10] for e in evs]
        for e in evs:
            d = str(e["date"])[:10]
            r = parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
            split_rows.append({"symbol": sym, "date": d, "split": e.get("split"),
                               "ratio": frac_text(r) if r is not None else None, "coverage": cov,
                               "treatment": plans[sym]["treatments"].get(d, "unreadable"), "price_match": d in confirmed,
                               "bars_day": bars_day[sym], "diagnostic": volume_diagnostic(rows.get(sym, []), d, r),
                               "evidence": event_evidence(seen[(sym, d)], d, days)})
    return {"coverage": coverage, "plans": plans, "split_rows": split_rows, "sessions": sessions,
            "raw_mismatch": raw_mismatch, "coverage_digest": cov_digest,
            "raw_receipts": {"n": len(raw_rows), "digest": raw_digest}}


def read_candidates(t: rr.Tables, run: str, list_id: str, query: Callable[[str], List[Dict[str, Any]]], forms: Sequence[str],
                    tier_of: Dict[str, int], label_of: Dict[str, str], codes_of: Dict[str, Set[str]]
                    ) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, Dict[Tuple[str, Any], int]],
                               Dict[str, List[Dict[str, Any]]]]:
    """The securities that meet every condition but the rank at each formation, checked against the identity mappings
    and the server's own count tier by tier; that count by reason; and the checked pairs of the duplicate screen."""
    cands: Dict[str, List[Dict[str, Any]]] = {f: [] for f in forms}
    reasons: Dict[str, Dict[Tuple[str, Any], int]] = {f: {} for f in forms}
    dup_rows: Dict[str, List[Dict[str, Any]]] = {}
    for i in range(0, len(forms), FORM_BATCH):
        batch = forms[i:i + FORM_BATCH]
        for r in query(sql_reason_counts(t, run, list_id, batch)):
            key = (str(r["reason"]), _int(r.get("tier")))
            reasons[str(r["f"])][key] = reasons[str(r["f"])].get(key, 0) + int(r["n"])
        got: Dict[str, Dict[Any, int]] = {f: {} for f in batch}
        for r in query(sql_candidates(t, run, list_id, batch)):
            f, sid = str(r["f"]), str(r["security_id"])
            if f not in got:
                raise Stop("a candidate row names a formation that was not asked")
            if sid not in tier_of:
                raise Stop("a candidate is absent from the identity mappings")
            if _int(r.get("tier")) != tier_of[sid]:
                raise Stop("a candidate's tier disagrees with its canonical code's")
            codes = read_codes(r.get("codes"))
            if not set(codes) <= codes_of[sid]:
                raise Stop("a candidate's codes are not its security's")
            got[f][tier_of[sid]] = got[f].get(tier_of[sid], 0) + 1
            c = {"security_id": sid, "symbol": label_of[sid], "tier": tier_of[sid],
                 "naive": exact_decimal(r.get("naive")), "n_valid": int(r["n_valid"]), "codes": codes,
                 "dgroup": _int(r.get("dgroup")), "upto": _int(r.get("upto_f")),
                 "first_d": str(r["first_d"])[:10] if r.get("first_d") else None}
            cands[f].append(c)
        for f in batch:
            want = {tr: n for (reason, tr), n in reasons[f].items() if reason == "candidate" and n}
            if {tr: n for tr, n in got[f].items() if n} != want:
                raise Stop("the candidate rows do not equal the independent count of candidates, tier by tier")
        dup_rows.update(check_dup_rows(query(sql_dup_pairs(t, run, list_id, batch)),
                                       {f: {c["security_id"]: c for c in cands[f]} for f in batch}))
    return cands, reasons, dup_rows


EPISODE_FIELDS = ("security_id", "symbol", "role", "status", "combined", "tier", "bridge", "valid_from", "valid_to")


def decide(t: rr.Tables, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
           forms_override: Optional[Sequence[str]] = None, verified: Sequence[Dict[str, str]] = ()) -> Dict[str, Any]:
    run, list_id = bound["identity"]["run"], bound["list_id"]
    eps = query(sql_episodes(t, run, list_id))
    tier_of, label_of, quarantined, codes_of = check_episodes(eps, bound)
    sp = read_splits(t, bound, query, verified)
    plans, sessions = sp["plans"], sp["sessions"]
    forms = list(forms_override) if forms_override is not None else formations(sessions)
    if not forms or any(f not in sessions for f in forms) or len(set(forms)) != len(forms):
        raise Stop("the formation dates are not distinct exchange sessions")
    pos = {d: i for i, d in enumerate(sessions)}
    start_of = {f: sessions[max(0, pos[f] - (WINDOW - 1))] for f in forms}
    cands, reasons, dup_rows = read_candidates(t, run, list_id, query, forms, tier_of, label_of, codes_of)
    need: List[Tuple[str, str]] = []
    for f in forms:
        for c in cands[f]:
            state = window_state(c["codes"], plans, c["first_d"] or start_of[f], start_of[f], f)
            if c["security_id"] in quarantined or state == "unresolved":
                c["median"] = None
            elif state == "constant":
                c["median"] = c["naive"] / factor_at(plans[c["codes"][0]]["steps"], f)
            else:
                c["median"] = "detail"
                need.append((f, c["security_id"]))
    detail: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
    for i in range(0, len(need), DETAIL_BATCH):
        for r in query(sql_windows(t, run, list_id, need[i:i + DETAIL_BATCH])):
            detail.setdefault((str(r["f"]), str(r["security_id"])), []).append(r)
    for f in forms:
        window = set(sessions[pos[start_of[f]]:pos[f] + 1])
        for c in cands[f]:
            if c["median"] == "detail":
                obs = detail.get((f, c["security_id"]), [])
                dates = [str(o["date"]) for o in obs]
                if len(obs) != c["n_valid"] or len(set(dates)) != len(dates) or not set(dates) <= window \
                        or any(str(o["symbol"]) not in c["codes"] for o in obs):
                    raise Stop("a window's daily detail does not match its candidate row")
                if any(str(o["date"]) < plans[str(o["symbol"])]["unresolved_before"] for o in obs):
                    c["median"] = None
                    continue
                vals = [as_traded(o["close"], o["volume"], factor_at(plans[str(o["symbol"])]["steps"], str(o["date"])))
                        for o in obs]
                c["median"] = median63(vals, len(obs))
    out_f = []
    for f in forms:
        for uni, tiers in UNIVERSES.items():
            scr = screen_pairs(dup_rows.get(f, []), tier_of, tiers)
            d = decide_formation(cands[f], tiers, dup=scr)
            d["dup_evidence"] = scr["evidence"]
            excl: Dict[str, int] = {}
            for (reason, tr), n in reasons[f].items():
                if reason != "candidate" and tr in tiers:
                    excl[reason] = excl.get(reason, 0) + n
            d["counts"]["excluded"] = dict(sorted(excl.items()))
            d["counts"]["tier_unknown"] = sum(n for (reason, tr), n in reasons[f].items() if tr is None)
            out_f.append({"formation_date": f, "universe": uni, **d})
    calendar = calendar_coverage(sessions, forms)
    return {"plans": plans, "split_rows": sp["split_rows"], "formations": out_f, "coverage": sp["coverage"],
            "quarantined": len(quarantined), "raw_mismatch": sp["raw_mismatch"], "forms": list(forms),
            "coverage_digest": sp["coverage_digest"], "raw_receipts": sp["raw_receipts"], "calendar": calendar,
            "episodes": eps, "episodes_digest": rows_digest(eps, EPISODE_FIELDS), "sessions": sessions,
            "candidates": cands, "dup_rows": dup_rows, "tier_of": tier_of, "quarantined_ids": quarantined,
            "range_ok": all(calendar.values())}


def read_codes(value: Any) -> List[str]:
    """R1: the window's codes as JSON text (TO_JSON_STRING), strictly: distinct non-empty strings."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            raise Stop("a candidate's codes cannot be read") from None
    if not isinstance(value, list) or not value or not all(isinstance(c, str) and c for c in value) \
            or len(set(value)) != len(value):
        raise Stop("a candidate's codes are not a list of distinct codes")
    return sorted(value)


def confirmed_dates(rows: Sequence[Dict[str, Any]], events: Sequence[Dict[str, Any]], sessions: Sequence[str]) -> Set[str]:
    """The dates of the events the close confirms: identity's rule (research_identity.match_events) - an event is
    matched by a jump whose implied factor close(prev)/close(d) x adj(d)/adj(prev) lies within 2% of new/old and whose
    exchange session lies within three sessions of the event's, one to one, nearest first. R3: only a jump that no
    adjustment cannot explain (|ln implied| above the 2% band) can confirm, and only an event with a valid observation
    before its session and one on or after it.
    Review of 7e57754f: each row's predecessor is its preceding valid observation on the code's COMPLETE series
    (prev_date, prev_close, prev_adj from the query); a list without those fields is taken as a complete series.
    Observations count only on actual exchange sessions of the bound calendar - a Saturday bar never provides the
    Monday side of a split. Only event dates roll forward to their session."""
    pos = {d: i for i, d in enumerate(sessions)}
    obs: List[Tuple[Optional[int], Any, Any, Optional[int], Any, Any]] = []
    for i, x in enumerate(rows):
        if "prev_date" in x:
            pd, pc, pa = x.get("prev_date"), x.get("prev_close"), x.get("prev_adj")
        elif i > 0:
            pd, pc, pa = rows[i - 1].get("date"), rows[i - 1].get("close"), rows[i - 1].get("adj_close")
        else:
            pd = pc = pa = None
        obs.append((pos.get(str(x["date"])), x.get("close"), x.get("adj_close"),
                    pos.get(str(pd)) if pd is not None else None, pc, pa))
    have = {k for k, *_ in obs if k is not None} | {pk for *_, pk, _pc, _pa in obs if pk is not None}
    evs = []
    for e in events:
        r = parse_ratio(e.get("split"), e.get("new_shares"), e.get("old_shares"))
        if r is None:
            continue
        k = ri._session_at(sessions, str(e["date"])[:10])
        if k is None or not any(x < k for x in have) or not any(x >= k for x in have):
            continue
        evs.append((str(e["date"])[:10], r, k))
    cand: List[Tuple[int, float, int, int]] = []
    for i, (k1, c1, a1, k0, c0, a0) in enumerate(obs):
        if k1 is None or k0 is None or k0 >= k1:
            continue
        if not (c0 and c1 and a0 and a1 and c0 > 0 and c1 > 0 and a0 > 0 and a1 > 0):
            continue
        implied = (c0 / c1) * (a1 / a0)
        if abs(math.log(implied)) <= ri.FACTOR_LN:
            continue                                        # indistinguishable from no adjustment
        for j, (d, r, k) in enumerate(evs):
            dist = abs(k1 - k)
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
    dates = list(res.get("forms") or sorted({x["formation_date"] for x in forms}))
    by_uni = {u: [x for x in forms if x["universe"] == u] for u in UNIVERSES}
    keys = [(x["formation_date"], x["universe"]) for x in forms]
    cross = len(keys) == len(set(keys)) and set(keys) == {(f, u) for f in dates for u in UNIVERSES}
    rep = {
        "identity_run": bound["identity"]["run"], "identity_clear": bound["identity"]["clear"],
        "drift": list(bound.get("drift") or []),
        "codes": len(plans), "coverage": cov,
        "unresolved_codes": {"all_history": sum(1 for p in plans.values() if p["unresolved_before"] == UNRESOLVED_ALL),
                             "before_an_event": sum(1 for p in plans.values() if "" < p["unresolved_before"] < UNRESOLVED_ALL)},
        "events": {"total": len(res["split_rows"]), "treatment": dict(sorted(tr.items())),
                   "volume_diagnostic": dict(sorted(looks.items())),
                   "evidence": {"full": sum(1 for s in res["split_rows"] if s["evidence"]["log_change"] is not None),
                                "isolated": sum(1 for s in res["split_rows"] if s["evidence"]["isolated"])}},
        "quarantined_securities": res["quarantined"],
        "raw_receipts": res.get("raw_receipts"), "coverage_sha256": res.get("coverage_digest"),
        "episodes_sha256": res.get("episodes_digest"),
        "formations": len(set(dates)),
        "universes": {u: {"formations": len(xs), "clear": sum(1 for x in xs if x["clear"]),
                          "with_contenders": sum(1 for x in xs if x["contenders"]),
                          "members_mean": round(sum(x["counts"]["members"] for x in xs) / len(xs), 1) if xs else 0,
                          "naive_only_total": sum(x["counts"]["naive_only"] for x in xs),
                          "naive_only_max": max((x["counts"]["naive_only"] for x in xs), default=0),
                          "duplicates": {k: sum(int((x["counts"].get("duplicates") or {}).get(k) or 0) for x in xs)
                                         for k in ("shortlisted", "mismatched", "too_few_shared", "exact",
                                                   "indeterminate", "high", "review", "components",
                                                   "components_high", "components_review", "quarantined",
                                                   "could_displace", "at_or_above_cutoff",
                                                   "sensitivity_b_changed_names", "sensitivity_c_extra_seats")},
                          "with_duplicates": sum(1 for x in xs if (x["counts"].get("duplicates") or {}).get("quarantined"))}
                      for u, xs in by_uni.items()},
    }
    rep["formation_range"] = {"complete": bool(res.get("range_ok")), "expected": len(expected_months()),
                              "calendar": res.get("calendar")}
    rep["raw_mismatch_codes"] = int(res.get("raw_mismatch") or 0)
    rep["cross_product"] = cross
    rep["complete"] = (bool(res.get("range_ok")) and bool(forms) and cross
                       and all(x["counts"]["members"] == min(TOP, x["counts"]["resolved"]) for x in forms)
                       and all(x["counts"].get("tier_unknown", 0) == 0 for x in forms)
                       and all(s["treatment"] in TREATMENTS for s in res["split_rows"]))
    rep["clear"] = (bool(rep["identity_clear"]) and rep["complete"] and not rep["drift"]
                    and all(x["clear"] for x in forms))
    return rep


def summary(rep: Dict[str, Any]) -> List[str]:
    u = rep["universes"]
    return [f"{rep['codes']} codes; split lists complete {rep['coverage']['complete']}, unknown {rep['coverage']['unknown']}"
            f" (receipts that failed {rep['raw_mismatch_codes']})",
            f"unresolved codes: all history {rep['unresolved_codes']['all_history']}, "
            f"before an event {rep['unresolved_codes']['before_an_event']}",
            "events: " + ", ".join(f"{k} {v}" for k, v in rep["events"]["treatment"].items()),
            "volume diagnostic (not a classifier): " + ", ".join(f"{k} {v}" for k, v in rep["events"]["volume_diagnostic"].items()),
            *[f"{k}: {v['formations']} formations, clear {v['clear']}, with contenders {v['with_contenders']}, "
              f"mean members {v['members_mean']}, names the naive ranking would admit wrongly {v['naive_only_total']} "
              f"(max {v['naive_only_max']} in a month)" for k, v in u.items()],
            f"calendar {rep['formation_range']['calendar']}; drift {rep['drift'] or 'none'}",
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
        dup_sha = check_duplicates()
        verified, verified_sha = load_verified()
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        present = lambda table: cs.table_present(session, project, dataset, table)  # noqa: E731
        t, bound = bind_inputs(query, project, dataset, present)
        res = decide(t, bound, query, verified=verified)
        report = make_report(res, bound)
        decided = now_fn().astimezone(UTC)
        report.update({"decided_at": decided.strftime("%Y-%m-%dT%H:%M:%SZ"), "snapshot_at": bound["snapshot_at"],
                       "registry_sha256": reg_sha, "duplicates_sha256": dup_sha, "verified_sha256": verified_sha,
                       "script_version": __version__})
        text = json.dumps(report, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(json.dumps(dict(report, recorded=False), sort_keys=True) + "\n", encoding="utf-8")
        for line in summary(report):
            _out(line)
        if args.write:
            run = write(session, project, dataset, location, res, report, text, bound, decided)
            Path(args.out).write_text(json.dumps(dict(report, recorded=True, volume_run=run), sort_keys=True) + "\n",
                                      encoding="utf-8")
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + safe_error(exc))
        _out("at " + rh.where(exc))
        return 1


def members_json(members: Sequence[Dict[str, Any]]) -> str:
    return json.dumps([[m["security_id"], m["symbol"], frac_text(m["median"])] for m in members], separators=(",", ":"))


def _norm(v: Any) -> str:
    """One field as a read-back digest sees it: the REST transport gives text for every type."""
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def rows_digest(rows: Sequence[Dict[str, Any]], fields: Sequence[str]) -> str:
    """Order-free digest of rows over the given fields."""
    lines = sorted(json.dumps([_norm(r.get(k)) for k in fields], separators=(",", ":")) for r in rows)
    return sha_text("\n".join(lines))


RUN_FIELDS = tuple(f["name"] for f in SCHEMA_RUNS if f["name"] != "volume_run")
_TIMESTAMPS = ("decided_at", "snapshot_at")


def sql_readback(project: str, dataset: str, table: str, run: str, fields: Sequence[str]) -> str:
    if not re.fullmatch(r"rv-\d{8}T\d{6}Z-[0-9a-f]{8}", run):
        raise Stop("the run id is not one this script makes")

    def col(k: str) -> str:
        if k in ("date", "bars_day", "formation_date"):
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in _TIMESTAMPS:
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    cols = ", ".join(col(k) for k in fields)
    return f"SELECT x.volume_run, {cols} FROM `{project}.{dataset}.{table}` AS x WHERE x.volume_run = '{run}'"


def verify_run_row(back: Sequence[Dict[str, Any]], row: Dict[str, Any]) -> None:
    """R5 (review of 7e57754f): the whole manifest read back - every field equal to the one written, and the bound
    and report bodies hashing to their columns - or the publication is not valid."""
    if len(back) != 1:
        raise Stop("the run row read back is not the one written: the publication is not valid")
    b = back[0]
    for k in ("volume_run",) + RUN_FIELDS:
        if _norm(b.get(k)) != _norm(row.get(k)):
            raise Stop("the run row read back is not the one written: the publication is not valid")
    if sha_text(str(b.get("bound"))) != str(b.get("bound_sha256")) or \
            sha_text(str(b.get("report"))) != str(b.get("report_sha256")):
        raise Stop("the run row read back does not hash to its own columns: the publication is not valid")


def split_payload(split_rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The split rows as they are stored (1.2.1: one form for the writer and for who reproduces the digest)."""
    return [dict(s, diagnostic=json.dumps(s["diagnostic"], sort_keys=True), evidence=json.dumps(s["evidence"], sort_keys=True))
            for s in split_rows]


def eligibility_payload(formations_: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The eligibility rows as they are stored."""
    out = []
    for x in formations_:
        mj = members_json(x["members"])
        out.append({"formation_date": x["formation_date"], "universe": x["universe"], "members": mj, "members_sha256": sha_text(mj),
                    "counts": json.dumps(x["counts"], sort_keys=True), "clear": bool(x["clear"])})
    return out


def pair_payload(formation: str, universe: str, evidence: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The duplicate screen's pairs of one formation and universe as they are stored."""
    return [dict(ev, formation_date=formation, universe=universe) for ev in evidence]


def write(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any], report: Dict[str, Any],
          text: str, bound: Dict[str, Any], decided: _dt.datetime) -> str:
    """R5: the split checks and the eligibility first; both read back and compared with what was decided; only then
    the run row with their digests - and the run row read back. Missing or changed rows leave no run row."""
    run = "rv-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = decided.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    run_id = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    srows = [dict(s, volume_run=run, decided_at=stamp) for s in split_payload(res["split_rows"])]
    if srows:
        asd.load(session, project, dataset, location, TABLE_SPLITS, None, srows, run_id, schema=SCHEMA_SPLITS,
                 disposition="WRITE_APPEND")
    erows = [dict(r, volume_run=run, decided_at=stamp) for r in eligibility_payload(res["formations"])]
    asd.load(session, project, dataset, location, TABLE_ELIG, None, erows, run_id, schema=SCHEMA_ELIG,
             disposition="WRITE_APPEND")
    drows = [dict(r, volume_run=run, decided_at=stamp) for x in res["formations"]
             for r in pair_payload(x["formation_date"], x["universe"], x.get("dup_evidence", []))]
    if drows:
        asd.load(session, project, dataset, location, TABLE_DUPS, None, drows, run_id, schema=SCHEMA_DUPS,
                 disposition="WRITE_APPEND")
    checked = {}
    for table, fields, mine in ((TABLE_SPLITS, SPLIT_FIELDS, srows), (TABLE_ELIG, ELIG_FIELDS, erows),
                                (TABLE_DUPS, DUP_FIELDS, drows)):
        back = rq(sql_readback(project, dataset, table, run, fields))
        if len(back) != len(mine) or any(str(b.get("volume_run")) != run for b in back) \
                or rows_digest(back, fields) != rows_digest(mine, fields):
            raise Stop(f"the rows written to {table} are not the rows decided: no run row is written")
        checked[table] = (len(back), rows_digest(back, fields))
    btext = json.dumps(bound, sort_keys=True)
    row = {"volume_run": run, "decided_at": stamp, "snapshot_at": bound["snapshot_at"].replace(" ", "T").replace("+00", "Z"),
           "identity_run": bound["identity"]["run"], "bound": btext, "bound_sha256": sha_text(btext), "report": text,
           "report_sha256": sha_text(text), "splits_rows": checked[TABLE_SPLITS][0],
           "splits_sha256": checked[TABLE_SPLITS][1], "eligibility_rows": checked[TABLE_ELIG][0],
           "eligibility_sha256": checked[TABLE_ELIG][1], "dup_pairs_rows": checked[TABLE_DUPS][0],
           "dup_pairs_sha256": checked[TABLE_DUPS][1], "complete": bool(report["complete"]),
           "clear": bool(report["clear"]), "registry_sha256": report["registry_sha256"], "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    verify_run_row(rq(sql_readback(project, dataset, TABLE_RUNS, run, RUN_FIELDS)), row)
    _out(f"recorded run {run}: {len(srows)} split checks, {len(erows)} formation rows, {len(drows)} duplicate-screen "
         "pairs, read back and verified")
    return run


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
