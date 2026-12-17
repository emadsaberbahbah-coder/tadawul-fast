#!/usr/bin/env python3
"""scripts/research_identity.py - step 3 of the research programme: which provider codes are one security.

WHY
The research registry (config/research_registry_v1.json 1.0.3, exits.not_an_exit) says two codes are one
security only on a verified ISIN match with a compatible share class, currency and effective dates, or on an
official corporate-action notice; matching closes are supporting evidence only; one security is counted
once. The reconciliation (research_reconcile.py) found 911 ISINs carried by more than one code. This script
applies the frozen conventions of config/research_identity_v1.json to every such pair, records every decision
with its evidence, and gives every name on the list an effective-dated episode of a security, so later steps
read one row per security per session. It measures no return and ranks nothing.

READ ONLY on the research tables, AT ONE INSTANT, as research_reconcile does: the first query takes a snapshot
time and every other query reads the tables as they were then.

THE INPUTS ARE BOUND (ChatGPT, 17 Dec 2026)
  * the reconcile publication: the latest research_reconciliations row at or before the snapshot, with no
    'integrity' block; its list_id is the list read here;
  * the accepted bar fetches (each list name's latest 'ok' fetch): their digest at this snapshot must equal
    their digest at the reconcile publication's snapshot - a clean earlier reconciliation cannot certify a
    changed input set; otherwise nothing is published (exit 1);
  * every splits fetch outcome at the snapshot (failed, unreadable and quarantined included), by digest and
    counts by status;
  * the prior identity assignments and the notices read, by digest and count;
  * this script's config and the registry, by SHA-256.

THE DECISIONS (config/research_identity_v1.json; ChatGPT's rulings Q1-Q7)
  attributes  a valid shared ISIN (ISO 6166 check digit), class evidence from the list names ('match' when
              both carry the same designation tokens, 'conflict' when they differ, 'unknown' when neither
              carries one - not evidence), equal currency and country.
  agreement   symmetric, |ln(close_a/close_b)| <= ln(1.005) on shared valid sessions (close and volume above
              zero): N >= 20, at least 99% over the last min(60, N) and at least 90% over all N.
  verdicts    linked (all of the above, class 'match'); review (the 90% band, or class 'unknown' with the
              rule met); insufficient (1-19 shared sessions); unproven (none); conflict (below 90%, class
              'conflict', unequal currency or country). Only 'linked' links.
  quarantine  both endpoints of every review, insufficient or conflict relation, spread through linked
              edges; a linked component holding a review or conflict pair is quarantined whole.
  canonical   within a linked component: corporate-action consistency (split evidence accepted, every
              accepted event matched by an implied factor close(d-1)/close(d) x adj(d)/adj(d-1) within 2%
              inside three sessions, no unexplained split-like jump), then the alphabetical code. Never still
              listed, never the longest history.
  bridge      linked histories are combined only across a verified adjustment bridge (constant ratio of
              adjusted closes on the shared sessions); otherwise the link stands and nothing is combined.
  volume      recorded as the provider's basis (split-adjusted as of the accepted fetch); its verification
              is step 4's. Diagnostics only here.

WHAT IT WRITES (only with --write; append only; BigQuery only - symbols and ISINs never reach the log)
  research_identity_links     one row a code pair inside an ISIN group: verdict, rule, evidence as JSON.
  research_security_episodes  one row a list name: security_id, valid_from, valid_to, role, status.
  research_identity_runs      one row a run, written last: the bound inputs, the report (counts only) with
                              its SHA-256, completion and clearance.
Always: the report (counts only) as JSON at --out for the run's artifact.

SWITCH: repository Variable TFB_RESEARCH_IDENTITY=off reads nothing (default on).

ENV: GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT, TFB_BQ_DATASET,
TFB_BQ_LOCATION, TFB_RESEARCH_IDENTITY, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.0 (2026-12-17)  new, built against the frozen conventions of config/research_identity_v1.json.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import math
import re
import sys
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import archive_market_series as ams  # same folder: the BigQuery session
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: the collector's tables
import research_reconcile as rr      # same folder: the snapshot reader and the split bounds

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "research_identity_v1.json"
REGISTRY_PATH = rr.REGISTRY_PATH
QUERY_LABEL = "research-identity"
UTC = _dt.timezone.utc

TABLE_RUNS = "research_identity_runs"
TABLE_LINKS = "research_identity_links"
TABLE_EPISODES = "research_security_episodes"
TABLE_NOTICES = "research_identity_notices"
REF_FETCHES = "research_reference_fetches"     # research_reference.py
SPLIT_EVENTS = "research_split_events"         # research_reference.py

VERDICTS = ("linked", "review", "insufficient", "unproven", "conflict")
UNRESOLVED = ("review", "insufficient", "conflict")
STATUSES = ("linked", "single", "quarantined")

# the frozen numbers (config/research_identity_v1.json; checked against the file at start)
AGREE_LN = math.log(1.005)
MIN_SHARED, WINDOW, RECENT_SHARE, ALL_SHARE = 20, 60, 0.99, 0.90
BRIDGE_SD = 0.001
FACTOR_LN = math.log(1.02)
LOCATE = 3

_S, _I, _B = "STRING", "INTEGER", "BOOLEAN"
_f = rh._f
SCHEMA_LINKS = [
    _f("identity_run", _S, "REQUIRED", "the run (research_identity_runs.identity_run)"),
    _f("isin", _S, "REQUIRED", "the ISIN the two codes share"),
    _f("symbol_a", _S, "REQUIRED", "the first code, alphabetically"),
    _f("symbol_b", _S, "REQUIRED", "the second code"),
    _f("verdict", _S, "REQUIRED", "linked, review, insufficient, unproven or conflict"),
    _f("rule", _S, "REQUIRED", "why, in the config's words"),
    _f("evidence", _S, "REQUIRED", "the evidence as JSON"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_EPISODES = [
    _f("identity_run", _S, "REQUIRED", "the run (research_identity_runs.identity_run)"),
    _f("security_id", _S, "REQUIRED", "the security: RS + 16 hex digits, assigned once"),
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("isin", _S, "NULLABLE", "the ISIN on the list"),
    _f("valid_from", "DATE", "NULLABLE", "the code's first valid observation in this security"),
    _f("valid_to", "DATE", "NULLABLE", "the code's last valid observation in this security"),
    _f("role", _S, "REQUIRED", "sole, canonical or duplicate"),
    _f("status", _S, "REQUIRED", "linked, single or quarantined"),
    _f("combined", _B, "NULLABLE", "for a duplicate: its sessions may fill the canonical code's gaps (a verified bridge)"),
    _f("bridge", "FLOAT", "NULLABLE", "for a combined duplicate: the median ratio of adjusted closes, canonical / duplicate"),
    _f("prior_security_id", _S, "NULLABLE", "the security_id this code had before, when the run changed it"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_RUNS = [
    _f("identity_run", _S, "REQUIRED", "the run's id; its links and episodes carry it"),
    _f("decided_at", "TIMESTAMP", "REQUIRED", "when the run decided (UTC)"),
    _f("snapshot_at", "TIMESTAMP", "REQUIRED", "the instant every query read the archive at"),
    _f("list_id", _S, "REQUIRED", "the names list"),
    _f("bound", _S, "REQUIRED", "the bound inputs as JSON: reconcile publication, digests, counts, SHA-256s"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    _f("complete", _B, "REQUIRED", "every ISIN pair has a verdict and every list name an episode"),
    _f("clear", _B, "REQUIRED", "no code is quarantined"),
    _f("config_sha256", _S, "REQUIRED", "SHA-256 of config/research_identity_v1.json"),
    _f("registry_sha256", _S, "REQUIRED", "SHA-256 of config/research_registry_v1.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPECS = {
    TABLE_LINKS: (SCHEMA_LINKS, None, ["isin"], "Research identity: one row a code pair inside an ISIN group; append-only"),
    TABLE_EPISODES: (SCHEMA_EPISODES, None, ["security_id", "symbol"],
                     "Research identity: effective-dated episodes of securities; append-only"),
    TABLE_RUNS: (SCHEMA_RUNS, None, ["list_id"], "Research identity: one row a run, written last; append-only"),
}


def _out(msg: str) -> None:
    print(f"[research_identity v{__version__}] {msg}", file=sys.stderr, flush=True)


def enabled() -> bool:
    return (rh._env("TFB_RESEARCH_IDENTITY", "on") or "on").strip().lower() not in ("off", "0", "false", "no")


def sha_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_config(path: Path = CONFIG_PATH) -> Tuple[Dict[str, Any], str]:
    raw = path.read_bytes()
    cfg = json.loads(raw.decode("utf-8"))
    check_config(cfg)
    return cfg, hashlib.sha256(raw).hexdigest()


def check_config(cfg: Dict[str, Any]) -> None:
    """The numbers this script applies are the frozen file's; a file that says otherwise stops the run."""
    ev = cfg.get("evidence") or {}
    ag = ev.get("agreement") or {}
    if "ln(1.005)" not in str(ag.get("measure")) or "N >= 20" not in str(ag.get("rule")) \
            or "99% agreement over the last min(60, N)" not in str(ag.get("rule")) \
            or "90% over all N" not in str(ag.get("rule")):
        raise RuntimeError("the config's agreement rule is not the one this script applies")
    if "0.001" not in str((ev.get("adjustment_bridge") or {}).get("rule")):
        raise RuntimeError("the config's adjustment bridge is not the one this script applies")
    sm = ev.get("split_match") or {}
    if float(sm.get("factor_tolerance", -1)) != 0.02 or int(sm.get("locate_sessions", -1)) != LOCATE:
        raise RuntimeError("the config's split matching is not the one this script applies")
    auth = (cfg.get("authority") or {}).get("registry") or {}
    if auth.get("sha256") != rr.sha_file(REGISTRY_PATH):
        raise RuntimeError("the registry is not the one the config names")


# --------------------------------------------------------------------- attributes
_ISIN = re.compile(r"[A-Z]{2}[A-Z0-9]{9}[0-9]")


def isin_valid(isin: Any) -> bool:
    """ISO 6166: letters become 10..35, then the Luhn check over the digits."""
    s = str(isin or "").strip().upper()
    if not _ISIN.fullmatch(s):
        return False
    digits = "".join(str(int(ch, 36)) for ch in s[:-1])
    total = 0
    for i, ch in enumerate(reversed(digits)):
        d = int(ch)
        if i % 2 == 0:
            d *= 2
            d = d - 9 if d > 9 else d
        total += d
    return (10 - total % 10) % 10 == int(s[-1])


_TOKEN = re.compile(r"\b(CLASS [A-Z]|SERIES [A-Z]|PREFERRED|PFD|PREF|WARRANTS?|WTS?|UNITS?|RIGHTS?|RT|DEPOSITARY|ADR|ADS|"
                    r"NOTES?|BOND|DEBENTURE|ETN)\b")
_NORMAL = {"PFD": "PREFERRED", "PREF": "PREFERRED", "WT": "WARRANT", "WTS": "WARRANT", "WARRANTS": "WARRANT",
           "UNITS": "UNIT", "RIGHTS": "RIGHT", "RT": "RIGHT", "ADR": "DEPOSITARY", "ADS": "DEPOSITARY",
           "NOTES": "NOTE", "DEBENTURE": "BOND"}


def class_tokens(name: Any) -> Set[str]:
    return {_NORMAL.get(t, t) for t in _TOKEN.findall(str(name or "").upper())}


def class_status(name_a: Any, name_b: Any) -> str:
    a, b = class_tokens(name_a), class_tokens(name_b)
    if not a and not b:
        return "unknown"
    return "match" if a == b else "conflict"


def _norm(v: Any) -> str:
    return str(v or "").strip().upper()


def attributes(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
    cur = bool(_norm(a.get("currency"))) and _norm(a.get("currency")) == _norm(b.get("currency"))
    cty = bool(_norm(a.get("country"))) and _norm(a.get("country")) == _norm(b.get("country"))
    return {"isin_valid": isin_valid(a.get("isin")) and _norm(a.get("isin")) == _norm(b.get("isin")),
            "class": class_status(a.get("name"), b.get("name")), "currency_equal": cur, "country_equal": cty}


# --------------------------------------------------------------------- one pair
def agreement(ev: Dict[str, Any]) -> str:
    """'none', 'insufficient', 'met', 'review_band' or 'below' from the shared-session counts."""
    n = int(ev.get("n") or 0)
    if n == 0:
        return "none"
    if n < MIN_SHARED:
        return "insufficient"
    agree, recent, nw = int(ev.get("agree") or 0), int(ev.get("agree_recent") or 0), min(WINDOW, n)
    if agree < ALL_SHARE * n:
        return "below"
    return "met" if recent >= RECENT_SHARE * nw else "review_band"


def verdict(attrs: Dict[str, Any], ev: Dict[str, Any]) -> Tuple[str, str]:
    """(verdict, rule) of one pair, by the frozen conventions. Official notices: none are held in v1.0.0."""
    ag = agreement(ev)
    if not attrs["currency_equal"] or not attrs["country_equal"]:
        return ("conflict", "unequal currency or country") if ag != "none" else ("unproven", "no shared valid session")
    if attrs["class"] == "conflict":
        return ("conflict", "class conflict") if ag != "none" else ("unproven", "no shared valid session")
    if ag == "none":
        return "unproven", "no shared valid session"
    if ag == "insufficient":
        return "insufficient", "1 to 19 shared valid sessions"
    if ag == "below":
        return "conflict", "below 90% agreement over all shared sessions"
    if ag == "review_band":
        return "review", "the 90% band: below 99% over the recent window"
    if not attrs["isin_valid"]:
        return "review", "the ISIN fails its check digit"
    if attrs["class"] == "unknown":
        return "review", "class unknown: no designation on either name"
    return "linked", "valid ISIN, class match, currency and country equal, agreement met"


def bridge(ev: Dict[str, Any]) -> Optional[float]:
    """The verified adjustment bridge - the median of adj_close(b) / adj_close(a) on the shared sessions when
    that ratio is constant (sd of its log <= 0.001, none missing, N >= 20) - or None. episodes() turns it into
    canonical / duplicate."""
    sd, med, missing = ev.get("sd_adj"), ev.get("median_adj"), int(ev.get("adj_missing") or 0)
    if sd is None or med is None or missing or int(ev.get("n") or 0) < MIN_SHARED:
        return None
    return float(med) if float(sd) <= BRIDGE_SD else None


# --------------------------------------------------------------------- the graph
class Union:
    def __init__(self) -> None:
        self.up: Dict[str, str] = {}

    def find(self, x: str) -> str:
        self.up.setdefault(x, x)
        while self.up[x] != x:
            self.up[x] = self.up[self.up[x]]
            x = self.up[x]
        return x

    def join(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.up[max(ra, rb)] = min(ra, rb)


def resolve(codes: Iterable[str], pairs: Sequence[Dict[str, Any]]) -> Tuple[Dict[str, str], Dict[str, str]]:
    """(status by code, component root by code). Q1/Q7 (ChatGPT, 17 Dec): the endpoints of every unresolved
    overlapping relation are quarantined; quarantine spreads through linked edges; a linked component holding
    an unresolved pair is quarantined whole. 'unproven' quarantines nothing."""
    u = Union()
    codes = sorted(set(codes))
    for c in codes:
        u.find(c)
    for p in pairs:
        if p["verdict"] == "linked":
            u.join(p["symbol_a"], p["symbol_b"])
    bad_roots = set()
    for p in pairs:
        if p["verdict"] in UNRESOLVED:
            bad_roots.add(u.find(p["symbol_a"]))
            bad_roots.add(u.find(p["symbol_b"]))
    size: Dict[str, int] = {}
    for c in codes:
        size[u.find(c)] = size.get(u.find(c), 0) + 1
    status, root = {}, {}
    for c in codes:
        r = u.find(c)
        root[c] = r
        status[c] = "quarantined" if r in bad_roots else ("linked" if size[r] > 1 else "single")
    return status, root


# --------------------------------------------------------------------- canonical and corporate actions
def consistency(member: Dict[str, Any]) -> bool:
    """Split evidence accepted, every accepted event matched, no unexplained split-like jump."""
    return (member.get("split_evidence") == "accepted" and int(member.get("events") or 0) == int(member.get("matched") or 0)
            and int(member.get("unexplained") or 0) == 0)


def canonical(members: Sequence[Dict[str, Any]]) -> str:
    """Corporate-action consistency first, then the alphabetical code. Never still listed, never longest."""
    return sorted(members, key=lambda m: (not consistency(m), m["symbol"]))[0]["symbol"]


def match_events(rows: Sequence[Dict[str, Any]], events: Sequence[Dict[str, Any]],
                 up: float = rr.SPLIT_UP, down: float = rr.SPLIT_DOWN, still: float = rr.ADJ_STILL) -> Tuple[int, int, int]:
    """(events, matched, unexplained jumps) of one code. rows: its valid observations in date order with
    close and adj_close; events: its accepted split events {date, new_shares, old_shares}. An event matches
    when, within LOCATE sessions of its date, the implied factor close(d-1)/close(d) x adj(d)/adj(d-1) is
    within 2% of new/old. A split-like jump (close ratio beyond the reconcile bounds, adjusted close still)
    with no event within LOCATE sessions is unexplained. The window only locates; it moves no date."""
    dates = [r["date"] for r in rows]
    implied: List[Optional[float]] = [None]
    jump: List[bool] = [False]
    for i in range(1, len(rows)):
        c0, c1, a0, a1 = (rows[i - 1].get("close"), rows[i].get("close"), rows[i - 1].get("adj_close"), rows[i].get("adj_close"))
        if c0 and c1 and a0 and a1 and c0 > 0 and c1 > 0 and a0 > 0 and a1 > 0:
            implied.append((c0 / c1) * (a1 / a0))
            r = c1 / c0
            jump.append((r > up or r < down) and abs(a1 / a0 - 1.0) < still)
        else:
            implied.append(None)
            jump.append(False)

    def at(day: str) -> int:
        lo, hi = 0, len(dates)
        while lo < hi:
            mid = (lo + hi) // 2
            if dates[mid] < day:
                lo = mid + 1
            else:
                hi = mid
        return lo
    matched, near = 0, set()
    for ev in events:
        k = at(str(ev["date"]))
        factor = float(ev["new_shares"]) / float(ev["old_shares"])
        window = range(max(1, k - LOCATE), min(len(rows), k + LOCATE + 1))
        near.update(window)
        if any(implied[i] is not None and abs(math.log(implied[i]) - math.log(factor)) <= FACTOR_LN for i in window):
            matched += 1
    unexplained = sum(1 for i, j in enumerate(jump) if j and i not in near)
    return len(events), matched, unexplained


# --------------------------------------------------------------------- ids and episodes
def security_id(isin: Any, code: str, first: Any) -> str:
    anchor = f"{_norm(isin) or '-'}|{code}|{first or '-'}"
    return "RS" + hashlib.sha256(anchor.encode("utf-8")).hexdigest()[:16]


def episodes(names: Sequence[Dict[str, Any]], pairs: Sequence[Dict[str, Any]], prior: Dict[str, str]) -> List[Dict[str, Any]]:
    """One episode a list name. names: {symbol, isin, first, last, split_evidence, events, matched, unexplained}.
    A linked component is one security: its id is the anchor member's prior id if it has one, else any member's
    prior id (alphabetical), else new from its anchor (the earliest first valid session, then the code)."""
    by = {n["symbol"]: n for n in names}
    status, root = resolve(by.keys(), pairs)
    comp: Dict[str, List[str]] = {}
    for s, r in root.items():
        comp.setdefault(r, []).append(s)
    bridges: Dict[Tuple[str, str], Optional[float]] = {}
    for p in pairs:
        if p["verdict"] == "linked":
            bridges[(p["symbol_a"], p["symbol_b"])] = p.get("bridge")
    holders: Dict[str, Set[str]] = {}
    for s, pid in prior.items():
        if s in by:
            holders.setdefault(pid, set()).add(s)
    out = []
    for r, members in sorted(comp.items()):
        members.sort()
        st = status[members[0]]
        linked = st == "linked"
        anchor = sorted(members, key=lambda s: (by[s].get("first") or "9999-99-99", s))[0]
        canon = canonical([by[s] for s in members]) if linked else None
        # Codex, 17 Dec: a prior id is kept only by a component that holds every code now carrying it; when a
        # linked identity splits (a quarantine, a conflict), each code gets its own id and records the old one.
        if linked:
            keep = [prior[s] for s in [anchor] + members if s in prior and holders[prior[s]] <= set(members)]
            sid = keep[0] if keep else security_id(by[anchor].get("isin"), anchor, by[anchor].get("first"))
        for s in members:
            n = by[s]
            if linked:
                this = sid
            elif s in prior and holders[prior[s]] == {s}:
                this = prior[s]
            else:
                this = security_id(n.get("isin"), s, n.get("first"))
            role = "sole" if not linked else ("canonical" if s == canon else "duplicate")
            b = None
            if role == "duplicate":
                key = (min(s, canon), max(s, canon))
                b = bridges.get(key)
                if b is not None and key[1] == s:              # stored as adj_b / adj_a; kept as canonical / duplicate
                    b = 1.0 / b
            out.append({"security_id": this, "symbol": s, "isin": n.get("isin"), "valid_from": n.get("first"),
                        "valid_to": n.get("last"), "role": role, "status": st,
                        "combined": (b is not None) if role == "duplicate" else None, "bridge": b,
                        "prior_security_id": prior[s] if s in prior and prior[s] != this else None})
    return out


# --------------------------------------------------------------------- SQL (all at the snapshot)
def _list_cte(t: rr.Tables, list_id: str) -> str:
    return rr._lst(t, list_id, "ls.symbol, ls.isin, ls.name, ls.sec_type, ls.currency, ls.country, ls.delisted, ls.tier")


def _accepted_cte(t: rr.Tables) -> str:
    return (f"acc AS (SELECT fe.symbol, ARRAY_AGG(STRUCT(fe.fetch_id, fe.fetched_at) ORDER BY fe.fetched_at DESC, "
            f"fe.fetch_id DESC LIMIT 1)[OFFSET(0)] AS f FROM {t.ref(rh.TABLE_FETCHES, 'fe')} "
            "WHERE fe.track = 'stock' AND fe.status = 'ok' GROUP BY fe.symbol)")


def sql_reconcile(t: rr.Tables) -> str:
    return (f"SELECT CAST(rc.reconciled_at AS STRING) AS reconciled_at, "
            f"FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E6S+00', rc.snapshot_at, 'UTC') AS snapshot_at, rc.list_id, rc.blocks, "
            f"rc.report_sha256 FROM {t.ref(rr.TABLE_RECON, 'rc')} ORDER BY rc.snapshot_at DESC LIMIT 1")


def sql_accepted_digest(t: rr.Tables, list_id: str) -> str:
    return f"""WITH {_list_cte(t, list_id)}, {_accepted_cte(t)}
SELECT COUNT(*) AS n, TO_HEX(SHA256(IFNULL(STRING_AGG(CONCAT(acc.symbol, ' ', acc.f.fetch_id), '\\n'
       ORDER BY acc.symbol), ''))) AS digest
FROM acc JOIN lst USING (symbol)"""


def sql_split_outcomes(t: rr.Tables) -> str:
    return f"""SELECT COUNT(*) AS n, TO_HEX(SHA256(IFNULL(STRING_AGG(CONCAT(sf.key, ' ', sf.fetch_id, ' ', sf.status, ' ',
       FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', sf.fetched_at, 'UTC')), '\\n' ORDER BY sf.key, sf.fetched_at, sf.fetch_id), '')))
       AS digest, TO_JSON_STRING(ARRAY(SELECT AS STRUCT s, COUNT(*) AS c FROM UNNEST(ARRAY_AGG(sf.status)) s GROUP BY s
       ORDER BY s)) AS by_status
FROM {t.ref(REF_FETCHES, 'sf')} WHERE sf.part = 'splits'"""


def _published_episodes(t: rr.Tables) -> str:
    """Episodes of PUBLISHED runs only: a run's row in research_identity_runs is written last and certifies its
    inputs, so episodes appended by a run that never wrote its row are not prior assignments (Codex, 17 Dec)."""
    return (f"pub AS (SELECT ep.symbol, ep.security_id, ep.identity_run, ru.decided_at FROM {t.ref(TABLE_EPISODES, 'ep')} "
            f"JOIN {t.ref(TABLE_RUNS, 'ru')} ON ru.identity_run = ep.identity_run)")


def sql_prior(t: rr.Tables) -> str:
    return f"""WITH {_published_episodes(t)}
SELECT symbol, ARRAY_AGG(security_id ORDER BY decided_at DESC, identity_run DESC LIMIT 1)[OFFSET(0)] AS security_id
FROM pub GROUP BY symbol ORDER BY symbol"""


def sql_prior_digest(t: rr.Tables) -> str:
    return f"""WITH {_published_episodes(t)}
SELECT COUNT(*) AS n, TO_HEX(SHA256(IFNULL(STRING_AGG(CONCAT(symbol, ' ', security_id, ' ', identity_run), '\\n'
       ORDER BY symbol, identity_run, security_id), ''))) AS digest FROM pub"""


def sql_digest_of(t: rr.Tables, table: str, cols: str) -> str:
    return (f"SELECT COUNT(*) AS n, TO_HEX(SHA256(IFNULL(STRING_AGG(TO_JSON_STRING(STRUCT({cols})), '\\n' "
            f"ORDER BY TO_JSON_STRING(STRUCT({cols}))), ''))) AS digest FROM {t.ref(table, 'x')}")


def sql_names(t: rr.Tables, list_id: str) -> str:
    """Every list name with its first and last valid observation and its accepted fetch time."""
    return f"""WITH {_list_cte(t, list_id)}, {_accepted_cte(t)},
v AS (SELECT b.symbol, MIN(b.date) AS first, MAX(b.date) AS last, COUNT(*) AS valid,
             SUM(b.close * b.volume) AS stored_dollar_volume
      FROM {t.ref(rh.TABLE_STOCK_BARS, 'b')} JOIN acc ON acc.symbol = b.symbol AND acc.f.fetch_id = b.fetch_id
      WHERE b.close > 0 AND b.volume > 0 GROUP BY b.symbol)
SELECT lst.symbol, lst.isin, lst.name, lst.sec_type, lst.currency, lst.country, lst.delisted,
       CAST(v.first AS STRING) AS first, CAST(v.last AS STRING) AS last, IFNULL(v.valid, 0) AS valid,
       IFNULL(v.stored_dollar_volume, 0) AS stored_dollar_volume,
       FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', acc.f.fetched_at, 'UTC') AS bars_at
FROM lst LEFT JOIN acc USING (symbol) LEFT JOIN v USING (symbol) ORDER BY lst.symbol"""


def _group_cte(t: rr.Tables, list_id: str) -> str:
    return f"""{_list_cte(t, list_id)}, {_accepted_cte(t)},
gl AS (SELECT symbol, UPPER(TRIM(isin)) AS isin FROM lst WHERE isin IS NOT NULL AND TRIM(isin) != ''),
g AS (SELECT isin FROM gl GROUP BY isin HAVING COUNT(*) > 1),
b AS (SELECT gl.isin, x.symbol, x.date, x.close, x.adj_close, x.volume
      FROM {t.ref(rh.TABLE_STOCK_BARS, 'x')} JOIN acc ON acc.symbol = x.symbol AND acc.f.fetch_id = x.fetch_id
      JOIN gl ON gl.symbol = x.symbol JOIN g ON g.isin = gl.isin WHERE x.close > 0 AND x.volume > 0)"""


def sql_pairs(t: rr.Tables, list_id: str) -> str:
    """Every code pair inside an ISIN group, with the shared-session evidence (none when they share nothing)."""
    return f"""WITH {_group_cte(t, list_id)},
pr AS (SELECT a.isin, a.symbol AS symbol_a, c.symbol AS symbol_b FROM gl a JOIN gl c ON a.isin = c.isin AND a.symbol < c.symbol
       JOIN g ON g.isin = a.isin),
sh AS (SELECT x.isin, x.symbol AS symbol_a, y.symbol AS symbol_b,
              ABS(LN(x.close / y.close)) <= LN(1.005) AS ag, LN(x.close / y.close) AS lr,
              IF(x.adj_close > 0 AND y.adj_close > 0, LN(y.adj_close / x.adj_close), NULL) AS la,
              ABS(LN(x.volume / y.volume)) <= LN(1.01) AS vag,
              ROW_NUMBER() OVER (PARTITION BY x.isin, x.symbol, y.symbol ORDER BY x.date DESC) AS rn
       FROM b x JOIN b y ON y.isin = x.isin AND x.symbol < y.symbol AND y.date = x.date),
ov AS (SELECT isin, symbol_a, symbol_b, COUNT(*) AS n, COUNTIF(ag) AS agree, COUNTIF(ag AND rn <= {WINDOW}) AS agree_recent,
              APPROX_QUANTILES(lr, 2)[OFFSET(1)] AS median_log_ratio, STDDEV(lr) AS sd_log_ratio,
              EXP(APPROX_QUANTILES(la, 2 IGNORE NULLS)[SAFE_OFFSET(1)]) AS median_adj, STDDEV(la) AS sd_adj,
              COUNTIF(la IS NULL) AS adj_missing, COUNTIF(vag) AS volume_agree
       FROM sh GROUP BY 1, 2, 3)
SELECT pr.isin, pr.symbol_a, pr.symbol_b, IFNULL(ov.n, 0) AS n, IFNULL(ov.agree, 0) AS agree,
       IFNULL(ov.agree_recent, 0) AS agree_recent, ov.median_log_ratio, ov.sd_log_ratio, ov.median_adj, ov.sd_adj,
       IFNULL(ov.adj_missing, 0) AS adj_missing, IFNULL(ov.volume_agree, 0) AS volume_agree
FROM pr LEFT JOIN ov USING (isin, symbol_a, symbol_b) ORDER BY pr.isin, pr.symbol_a, pr.symbol_b"""


def sql_split_evidence(t: rr.Tables, list_id: str) -> str:
    """Per ISIN-group member: the latest finished splits fetch and whether it is accepted (ok, made at or after
    the accepted bars fetch)."""
    return f"""WITH {_group_cte(t, list_id)},
sp AS (SELECT sf.key AS symbol, ARRAY_AGG(STRUCT(sf.fetch_id, sf.status, sf.fetched_at) ORDER BY sf.fetched_at DESC,
              sf.fetch_id DESC LIMIT 1)[OFFSET(0)] AS f
       FROM {t.ref(REF_FETCHES, 'sf')} WHERE sf.part = 'splits' AND sf.status IN ('ok', 'no_data', 'quarantined')
       GROUP BY sf.key)
SELECT gl.symbol, sp.f.fetch_id AS split_fetch, sp.f.status AS split_status,
       sp.f.status = 'ok' AND sp.f.fetched_at >= acc.f.fetched_at AS accepted
FROM gl JOIN g USING (isin) LEFT JOIN acc USING (symbol) LEFT JOIN sp USING (symbol) ORDER BY gl.symbol"""


def sql_events(t: rr.Tables, symbols_with: str) -> str:
    return (f"SELECT ev.symbol, CAST(ev.date AS STRING) AS date, ev.new_shares, ev.old_shares, ev.fetch_id "
            f"FROM {t.ref(SPLIT_EVENTS, 'ev')} WHERE ev.fetch_id IN (SELECT fetch_id FROM UNNEST([{symbols_with}]) AS fetch_id) "
            "ORDER BY ev.symbol, ev.date")


def sql_member_rows(t: rr.Tables, list_id: str) -> str:
    """Valid observations of ISIN-group members (date, close, adjusted close), for the split matching."""
    return f"""WITH {_group_cte(t, list_id)}
SELECT symbol, CAST(date AS STRING) AS date, close, adj_close FROM b ORDER BY symbol, date"""


# --------------------------------------------------------------------- the run
def _num(v: Any) -> Optional[float]:
    if v is None or v == "":
        return None
    f = float(v)
    return f if math.isfinite(f) else None


def _single(rows: List[Dict[str, Any]], what: str) -> Dict[str, Any]:
    if len(rows) != 1:
        raise RuntimeError(f"the archive did not answer one row for {what}")
    return rows[0]


def bind_inputs(query: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str,
                present: Callable[[str], bool]) -> Tuple[rr.Tables, Dict[str, Any]]:
    at = str(_single(query(rr.sql_snapshot()), "the snapshot").get("at") or "")
    t = rr.Tables(project, dataset, at)
    for table in (rr.TABLE_RECON, REF_FETCHES, SPLIT_EVENTS):
        if not present(table):
            raise RuntimeError(f"an input table is not there yet: {table}")
    rec = _single(query(sql_reconcile(t)), "the reconcile publication")
    blocks = [b for b in str(rec.get("blocks") or "").split(",") if b]
    if "integrity" in blocks:
        raise RuntimeError("the latest reconcile publication has integrity issues")
    list_id = str(rec.get("list_id") or "")
    now = _single(query(sql_accepted_digest(t, list_id)), "the accepted bar fetches")
    then_t = rr.Tables(project, dataset, str(rec.get("snapshot_at") or ""))
    then = _single(query(sql_accepted_digest(then_t, list_id)), "the accepted bar fetches at the reconciliation")
    if (str(now.get("digest")), int(now.get("n") or 0)) != (str(then.get("digest")), int(then.get("n") or 0)):
        raise RuntimeError("the accepted bar fetches changed since the reconciliation: nothing is certified")
    splits = _single(query(sql_split_outcomes(t)), "the splits fetch outcomes")
    prior_d = (_single(query(sql_prior_digest(t)), "prior episodes")
               if present(TABLE_EPISODES) and present(TABLE_RUNS) else {"n": 0, "digest": sha_text("")})
    notices_d = (_single(query(sql_digest_of(t, TABLE_NOTICES, "x.*")), "notices")
                 if present(TABLE_NOTICES) else {"n": 0, "digest": sha_text("")})
    bound = {
        "snapshot_at": at, "list_id": list_id,
        "reconcile": {"reconciled_at": rec.get("reconciled_at"), "snapshot_at": rec.get("snapshot_at"),
                      "report_sha256": rec.get("report_sha256"), "blocks": blocks},
        "accepted_bars": {"n": int(now.get("n") or 0), "digest": str(now.get("digest"))},
        "split_outcomes": {"n": int(splits.get("n") or 0), "digest": str(splits.get("digest")),
                           "by_status": json.loads(splits.get("by_status") or "[]")},
        "prior_assignments": {"n": int(prior_d.get("n") or 0), "digest": str(prior_d.get("digest"))},
        "notices": {"n": int(notices_d.get("n") or 0), "digest": str(notices_d.get("digest"))},
    }
    return t, bound


def decide(t: rr.Tables, bound: Dict[str, Any], query: Callable[[str], List[Dict[str, Any]]],
           prior_rows: Sequence[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], Dict[str, Any]]:
    list_id = bound["list_id"]
    names = query(sql_names(t, list_id))
    by = {str(n["symbol"]): dict(n, symbol=str(n["symbol"])) for n in names}
    if len(by) != len(names):
        raise RuntimeError("the names list holds a code twice")
    pairs_ev = query(sql_pairs(t, list_id))
    ev_rows = query(sql_split_evidence(t, list_id))
    fetches = sorted({str(r["split_fetch"]) for r in ev_rows if r.get("accepted") in (True, "true")})
    events: Dict[str, List[Dict[str, Any]]] = {}
    if fetches:
        quoted = ", ".join("'" + f.replace("'", "") + "'" for f in fetches)
        for e in query(sql_events(t, quoted)):
            events.setdefault(str(e["symbol"]), []).append(e)
    rows: Dict[str, List[Dict[str, Any]]] = {}
    for r in query(sql_member_rows(t, list_id)):
        rows.setdefault(str(r["symbol"]), []).append({"date": r["date"], "close": _num(r.get("close")),
                                                      "adj_close": _num(r.get("adj_close"))})
    for r in ev_rows:
        s = str(r["symbol"])
        m = by[s]
        m["split_evidence"] = "accepted" if r.get("accepted") in (True, "true") else "unknown"
        m["split_status"] = r.get("split_status")
        if m["split_evidence"] == "accepted":
            m["events"], m["matched"], m["unexplained"] = match_events(rows.get(s, []), events.get(s, []))
    pairs = []
    for p in pairs_ev:
        a, b = by[str(p["symbol_a"])], by[str(p["symbol_b"])]
        ev = {k: p.get(k) for k in ("n", "agree", "agree_recent", "median_log_ratio", "sd_log_ratio", "median_adj",
                                     "sd_adj", "adj_missing", "volume_agree")}
        attrs = attributes(a, b)
        v, rule = verdict(attrs, ev)
        evidence = {"attributes": attrs, "shared": ev, "agreement": agreement(ev),
                    "spans": {"a": [a.get("first"), a.get("last")], "b": [b.get("first"), b.get("last")]},
                    "split_evidence": {"a": a.get("split_evidence"), "b": b.get("split_evidence")},
                    "volume_basis": {"a": f"provider, split-adjusted as of {a.get('bars_at')}",
                                     "b": f"provider, split-adjusted as of {b.get('bars_at')}"}}
        pairs.append({"isin": _norm(p["isin"]), "symbol_a": a["symbol"], "symbol_b": b["symbol"], "verdict": v,
                      "rule": rule, "bridge": bridge(ev) if v == "linked" else None, "evidence": evidence})
    prior = {str(r["symbol"]): str(r["security_id"]) for r in prior_rows}
    eps = episodes(list(by.values()), pairs, prior)
    report = make_report(by, pairs, eps)
    return pairs, eps, report


def make_report(by: Dict[str, Dict[str, Any]], pairs: Sequence[Dict[str, Any]],
                eps: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Counts only."""
    count = lambda it: sum(1 for _ in it)  # noqa: E731
    quarantined = [e for e in eps if e["status"] == "quarantined"]
    q_syms = {e["symbol"] for e in quarantined}
    review_syms = {s for p in pairs if p["verdict"] in ("review", "insufficient") for s in (p["symbol_a"], p["symbol_b"])}
    total_dv = sum(float(by[s].get("stored_dollar_volume") or 0) for s in by)
    q_dv = sum(float(by[s].get("stored_dollar_volume") or 0) for s in q_syms)
    rep = {
        "names": len(by), "securities": len({e["security_id"] for e in eps}),
        "isin_groups": len({p["isin"] for p in pairs}), "pairs": len(pairs),
        "verdicts": {v: count(p for p in pairs if p["verdict"] == v) for v in VERDICTS},
        "class": {c: count(p for p in pairs if p["evidence"]["attributes"]["class"] == c) for c in ("match", "unknown", "conflict")},
        "status": {s: count(e for e in eps if e["status"] == s) for s in STATUSES},
        "linked": {"components": len({e["security_id"] for e in eps if e["status"] == "linked"}),
                   "duplicates": count(e for e in eps if e["role"] == "duplicate"),
                   "combined": count(e for e in eps if e["role"] == "duplicate" and e["combined"])},
        "quarantine_impact": {"names": len(q_syms), "names_in_review": len(q_syms & review_syms),
                              "valid_sessions": sum(int(by[s].get("valid") or 0) for s in q_syms),
                              "stored_dollar_volume_share": round(q_dv / total_dv, 6) if total_dv else 0.0},
        "split_evidence": {k: count(s for s in by.values() if s.get("split_evidence") == k) for k in ("accepted", "unknown")},
        "remapped": count(e for e in eps if e.get("prior_security_id")),
    }
    rep["complete"] = (len(eps) == len(by) and all(p["verdict"] in VERDICTS for p in pairs))
    rep["clear"] = rep["status"]["quarantined"] == 0
    return rep


def check_report(rep: Dict[str, Any], pairs: Sequence[Dict[str, Any]], eps: Sequence[Dict[str, Any]]) -> None:
    """The parts must agree, or nothing is published."""
    if sum(rep["verdicts"].values()) != len(pairs) or sum(rep["class"].values()) != len(pairs):
        raise RuntimeError("the verdicts do not add up to the pairs")
    if sum(rep["status"].values()) != rep["names"] or len(eps) != rep["names"]:
        raise RuntimeError("the episodes do not add up to the names")
    if len({e["symbol"] for e in eps}) != len(eps):
        raise RuntimeError("a name has two episodes")
    by_sec: Dict[str, Set[str]] = {}
    for e in eps:
        by_sec.setdefault(e["security_id"], set()).add(e["status"])
    if any(len(v) != 1 for v in by_sec.values()):
        raise RuntimeError("a security mixes statuses")
    if any(e["status"] == "quarantined" and e["role"] != "sole" for e in eps):
        raise RuntimeError("a quarantined code is part of a combined security")
    codes: Dict[str, int] = {}
    for e in eps:
        codes[e["security_id"]] = codes.get(e["security_id"], 0) + 1
    if any(e["role"] == "sole" and codes[e["security_id"]] != 1 for e in eps):
        raise RuntimeError("a security of one code is shared by another code")


_SYMBOL = re.compile(r"[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b")


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Decide which research codes are one security. Read only on the research tables.")
    ap.add_argument("--write", action="store_true", help="append the decisions, episodes and the run row")
    ap.add_argument("--out", default="research_identity.json", help="where the report is written")
    ap.add_argument("--config", default=str(CONFIG_PATH))
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_IDENTITY is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        cfg, cfg_sha = load_config(Path(args.config))
        session = session if session is not None else ams.make_session()
        query = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
        present = lambda table: cs.table_present(session, project, dataset, table)  # noqa: E731
        t, bound = bind_inputs(query, project, dataset, present)
        prior_rows = query(sql_prior(t)) if present(TABLE_EPISODES) and present(TABLE_RUNS) else []
        pairs, eps, report = decide(t, bound, query, prior_rows)
        check_report(report, pairs, eps)
        decided = now_fn().astimezone(UTC)
        report.update({"decided_at": decided.strftime("%Y-%m-%dT%H:%M:%SZ"), "snapshot_at": bound["snapshot_at"],
                       "config_sha256": cfg_sha, "registry_sha256": rr.sha_file(REGISTRY_PATH),
                       "script_version": __version__})
        text = json.dumps(report, sort_keys=True, separators=(",", ":"))
        Path(args.out).write_text(text + "\n", encoding="utf-8")
        for line in summary(report):
            _out(line)
        if args.write:
            write(session, project, dataset, location, pairs, eps, report, text, bound, decided, cfg_sha)
        else:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", f"{type(exc).__name__}: {exc}")[:300])
        _out("at " + rh.where(exc))
        return 1


def summary(rep: Dict[str, Any]) -> List[str]:
    v, s, q = rep["verdicts"], rep["status"], rep["quarantine_impact"]
    return [f"{rep['names']} names, {rep['securities']} securities; {rep['isin_groups']} ISIN groups, {rep['pairs']} pairs",
            "verdicts: " + ", ".join(f"{k} {v[k]}" for k in VERDICTS),
            "class: " + ", ".join(f"{k} {rep['class'][k]}" for k in ("match", "unknown", "conflict")),
            f"codes: linked {s['linked']}, single {s['single']}, quarantined {s['quarantined']} "
            f"({q['names_in_review']} of them in review; {q['valid_sessions']} valid sessions; "
            f"{q['stored_dollar_volume_share']:.4%} of stored close x volume)",
            f"linked components {rep['linked']['components']}, duplicates {rep['linked']['duplicates']} "
            f"({rep['linked']['combined']} across a verified bridge)",
            f"complete {rep['complete']}, clear {rep['clear']}"]


def write(session: Any, project: str, dataset: str, location: str, pairs: Sequence[Dict[str, Any]],
          eps: Sequence[Dict[str, Any]], report: Dict[str, Any], text: str, bound: Dict[str, Any],
          decided: _dt.datetime, cfg_sha: str) -> None:
    run = "ri-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = decided.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    run_id = rh._env("GITHUB_RUN_ID")
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    link_rows = [{"identity_run": run, "isin": p["isin"], "symbol_a": p["symbol_a"], "symbol_b": p["symbol_b"],
                  "verdict": p["verdict"], "rule": p["rule"], "evidence": json.dumps(p["evidence"], sort_keys=True),
                  "decided_at": stamp} for p in pairs]
    ep_rows = [dict(e, identity_run=run, decided_at=stamp) for e in eps]
    if link_rows:
        asd.load(session, project, dataset, location, TABLE_LINKS, None, link_rows, run_id, schema=SCHEMA_LINKS,
                 disposition="WRITE_APPEND")
    asd.load(session, project, dataset, location, TABLE_EPISODES, None, ep_rows, run_id, schema=SCHEMA_EPISODES,
             disposition="WRITE_APPEND")
    row = {"identity_run": run, "decided_at": stamp, "snapshot_at": bound["snapshot_at"].replace(" ", "T").replace("+00", "Z"),
           "list_id": bound["list_id"], "bound": json.dumps(bound, sort_keys=True), "report": text,
           "report_sha256": sha_text(text), "complete": bool(report["complete"]), "clear": bool(report["clear"]),
           "config_sha256": cfg_sha, "registry_sha256": report["registry_sha256"], "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    _out(f"recorded run {run}: {len(link_rows)} pair rows, {len(ep_rows)} episodes")


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
