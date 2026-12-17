#!/usr/bin/env python3
"""scripts/score_v6_shadow.py - the score v6 shadow protocol: the calculation.

VERSION 1.0.1 (2026-12-17)

WHY: config/score_v6_shadow_protocol_v1.json 1.0.2 (frozen 17 Dec 2026) fixes
the rules of a paper comparison of one target-free score (v6) with the live
score (v5). This file is those rules as code, and nothing else: which names
are in, what the seven inputs are, how a name is ranked among its peers, the
score, the two books and the whole-share sizes of a first formation.

It is PURE. One capture goes in and one result comes out: no network, no
clock, no storage, no environment switch. A collector will hand it records and
store what it returns; an engine will turn the books into returns. Neither is
here. Nothing on the live system reads this file.

A RECORD is one security at one formation close, as plain values:
  id, issuer_number, capture_id, request_failed
  sec_type, country, currency, exchange, primary_ticker, delisted
  sector, industry
  close            the traded close of the formation day (None: no traded bar)
  market_cap, dollar_volume_63 (median close x volume of the last 63 sessions)
  px_d, px_d21, px_d252, px_high_252   the registry's adjusted return prices. The
                   collector leaves px_d252 empty without 253 session dates through
                   d, and px_high_252 without the 252 from d-251 through d
  roa, operating_margin, roe, book_value_ps, eps_ttm, revenue_ttm
  eps_now, eps_90, eps_analysts, fiscal_end, last_split_date
  v5_overall       the pinned baseline's monthly overall score of the same cut
  target           carried only so a check can prove it is never read

THE THREE CHECKS that come before any outcome is read are functions here:
  check_removal              removing an input never leaves a name scored
  check_target_independence  changing only analyst targets changes nothing
  check_same_capture         the result was computed from these records, of one capture

Functions: 27. Paper research only; not a forecast and not advice to trade.

1.0.1: the protocol is 1.0.2 (it adopts research registry 1.0.3: a price is a valid observation, a close
and a volume above zero). The collector reads prices that way; nothing in this file's rules changes, only
the bytes of the protocol it accepts.
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

__version__ = "1.0.1"

_ROOT = Path(__file__).resolve().parents[1]
PROTOCOL_PATH = _ROOT / "config" / "score_v6_shadow_protocol_v1.json"
PROTOCOL_SHA256 = "30846f37fa845d45f857595b4be0201cce0104236d3b269a0ee9b2d9fb398221"

INPUTS: Tuple[str, ...] = ("T1", "T2", "Q1", "Q2", "R1", "V1", "V2")
FAMILIES: Dict[str, Tuple[str, ...]] = {
    "trend": ("T1", "T2"), "quality": ("Q1", "Q2"), "revisions": ("R1",), "value": ("V1", "V2"),
}
BROAD_INPUTS: Tuple[str, ...] = ("T1", "T2", "R1")       # ranked across the whole universe
PEER_INPUTS: Tuple[str, ...] = ("Q1", "Q2", "V1", "V2")  # ranked inside the industry, the sector or the banks


# --------------------------------------------------------------------- basics
def num(v: Any) -> Optional[float]:
    """A finite number, else None. A text, a bool, NaN and infinity are not numbers here."""
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    f = float(v)
    return f if math.isfinite(f) else None


def _finite(obj: Any) -> Any:
    """The same value with every NaN and infinity written as a named text, so that it has one
    byte form. A record may carry one: num() reads it as a missing input, and the digest of the
    records must still exist."""
    if isinstance(obj, float) and not math.isfinite(obj):
        return "float:nan" if math.isnan(obj) else ("float:inf" if obj > 0 else "float:-inf")
    if isinstance(obj, dict):
        return {k: _finite(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_finite(v) for v in obj]
    return obj


def flag(v: Any) -> bool:
    """True for a true flag in any of the forms a capture may write it: True, 1, "true", "1", "yes"."""
    return v is True or (not isinstance(v, bool) and str(v).strip().lower() in ("true", "1", "yes"))


def day_of(v: Any) -> Optional[str]:
    """An ISO day (YYYY-MM-DD) from a date or a date-time text, else None."""
    try:
        return _dt.date.fromisoformat(str(v).strip()[:10]).isoformat()
    except ValueError:
        return None


def issuer_key(v: Any) -> Optional[str]:
    """One form for an issuer number, so that two classes of an issuer meet: text, without leading zeros."""
    text = str(v).strip() if v is not None and not isinstance(v, bool) else ""
    if text.endswith(".0") and text[:-2].isdigit():
        text = text[:-2]                                  # a number that was read as a float
    return (text.lstrip("0") or "0") if text else None


def canonical(obj: Any) -> bytes:
    """One byte string for one value: sorted keys, no spaces, floats as Python writes them."""
    return json.dumps(_finite(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


def digest(obj: Any) -> str:
    return hashlib.sha256(canonical(obj)).hexdigest()


def load_protocol(path: Path = PROTOCOL_PATH) -> Dict[str, Any]:
    """The frozen protocol, refused unless its bytes are the frozen ones. Every rule this file
    applies is read from it; no other protocol is opened."""
    raw = Path(path).read_bytes()
    found = hashlib.sha256(raw).hexdigest()
    if found != PROTOCOL_SHA256:
        raise ValueError("score v6 protocol: the file is not the frozen one (sha256 %s)" % found)
    proto = json.loads(raw.decode("utf-8"))
    proto["_sha256"] = found
    return proto


def records_digest(records: Sequence[Dict[str, Any]]) -> str:
    """One digest of a capture's records that does not depend on their order."""
    return digest(sorted(digest(r) for r in records))


def percentiles(values: Dict[str, float]) -> Dict[str, float]:
    """(average ascending rank - 0.5) / count. Ties share the average rank; the highest value ranks highest."""
    items = sorted(values.items(), key=lambda kv: (kv[1], kv[0]))
    n, out, i = len(items), {}, 0
    while i < n:
        j = i
        while j + 1 < n and items[j + 1][1] == items[i][1]:
            j += 1
        avg = (i + 1 + j + 1) / 2.0
        for k in range(i, j + 1):
            out[items[k][0]] = (avg - 0.5) / n
        i = j + 1
    return out


# ------------------------------------------------------------------- universe
def is_bank(r: Dict[str, Any], proto: Dict[str, Any]) -> bool:
    return (r.get("industry") or "") in proto["peers"]["banks"]["industries"]


def eligibility_fail(r: Dict[str, Any], proto: Dict[str, Any]) -> Optional[str]:
    """The first rule of the universe the security fails, else None. A failed request is named first:
    it is not a missing input and is never counted as one."""
    uni = proto["universe"]
    if flag(r.get("request_failed")):
        return "request_failed"
    if r.get("sec_type") != uni["security_type"]:
        return "security_type"
    if r.get("country") != uni["issuer_country"]:
        return "country"
    if r.get("currency") != uni["currency"]:
        return "currency"
    if (r.get("exchange") or "").upper() not in [str(x).upper() for x in uni["exchanges"]]:
        return "exchange"
    if flag(r.get("delisted")):
        return "delisted"
    primary = (r.get("primary_ticker") or "").upper()
    if primary and not primary.endswith(".US"):
        return "not_primary_ticker"
    if issuer_key(r.get("issuer_number")) is None:
        return "issuer_unverified"
    if not r.get("sector") or not r.get("industry"):
        return "classification"
    ex = uni["excluded_industries"]
    if str(r["industry"]).startswith("REIT - "):
        return "reit"
    if r["industry"] in ex["other"]:
        return "industry_excluded"
    close = num(r.get("close"))
    if close is None or close <= 0:
        return "no_traded_close"
    if close < float(uni["price_min_usd"]):
        return "price_floor"
    cap = num(r.get("market_cap"))
    if cap is None or cap < float(uni["market_value_min_usd"]):
        return "size"
    return None


def one_class_per_issuer(rows: Sequence[Dict[str, Any]]) -> None:
    """Among the names still passing, one class an issuer: the highest median dollar volume of
    63 sessions, then the identifier. The others are marked share_class. Every name that reaches
    this point carries an issuer number: one without is refused before (issuer_unverified)."""
    by_issuer: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        if r["fail"] is None:
            by_issuer.setdefault(issuer_key(r["issuer_number"]), []).append(r)
    for group in by_issuer.values():
        group.sort(key=lambda r: (-(num(r.get("dollar_volume_63")) or 0.0), r["id"]))
        for r in group[1:]:
            r["fail"] = "share_class"


# --------------------------------------------------------------------- inputs
def revision(r: Dict[str, Any], proto: Dict[str, Any], capture_day: str) -> Tuple[Optional[float], Optional[str]]:
    """R1 under the protocol's revision rules: the record must be for a fiscal period still open,
    neither endpoint may be an unverified zero, three analysts or more, no recent split."""
    rules = proto["score"]["families"]["revisions"]["rules"]
    now, old, fiscal_end = num(r.get("eps_now")), num(r.get("eps_90")), day_of(r.get("fiscal_end"))
    if now is None or old is None or fiscal_end is None:
        return None, "eps_missing"                        # a fiscal period that cannot be read is no record
    if fiscal_end <= capture_day:
        return None, "eps_stale"
    if now == 0 or old == 0:
        return None, "eps_zero_unverified"
    analysts = num(r.get("eps_analysts"))
    if analysts is None or analysts < float(rules["min_analysts"]):
        return None, "eps_analysts"
    split = r.get("last_split_date")
    if split:
        split_day = day_of(split)
        if split_day is None:
            return None, "split_date_unreadable"          # a split that cannot be dated is not shown to be old
        age = (_dt.date.fromisoformat(capture_day) - _dt.date.fromisoformat(split_day)).days
        if age <= int(rules["split_lookback_days"]):
            return None, "split_recent"
    return (now - old) / float(r["close"]), None


def raw_inputs(r: Dict[str, Any], proto: Dict[str, Any], capture_day: str) -> Tuple[Dict[str, Optional[float]], Dict[str, str]]:
    """The seven inputs of an eligible name and, for each one it lacks, why. A negative value is a value."""
    close = float(r["close"])
    vals: Dict[str, Optional[float]] = {k: None for k in INPUTS}
    why: Dict[str, str] = {}
    p0, p21, p252, hi = (num(r.get(k)) for k in ("px_d", "px_d21", "px_d252", "px_high_252"))
    if p21 is not None and p252 is not None and p21 > 0 and p252 > 0:
        vals["T1"] = p21 / p252 - 1.0
    else:
        why["T1"] = "trend_history"
    if p0 is not None and hi is not None and p0 > 0 and hi > 0:
        vals["T2"] = p0 / hi
    else:
        why["T2"] = "trend_history"
    roa, book = num(r.get("roa")), num(r.get("book_value_ps"))
    if roa is not None:
        vals["Q1"] = roa
    else:
        why["Q1"] = "roa_missing"
    if is_bank(r, proto):
        roe = num(r.get("roe"))
        if roe is None:
            why["Q2"] = "roe_missing"
        elif book is None:
            why["Q2"] = "book_missing"
        elif book <= 0:
            why["Q2"] = "book_equity_not_positive"
        else:
            vals["Q2"] = roe
    else:
        margin, revenue = num(r.get("operating_margin")), num(r.get("revenue_ttm"))
        if margin is None:
            why["Q2"] = "operating_margin_missing"
        elif revenue is None or revenue <= 0:
            why["Q2"] = "operating_margin_undefined"      # no revenue: the provider's zero is not an observation
        else:
            vals["Q2"] = margin
    rev, rev_why = revision(r, proto, capture_day)
    if rev_why:
        why["R1"] = rev_why
    else:
        vals["R1"] = rev
    eps = num(r.get("eps_ttm"))
    if eps is not None:
        vals["V1"] = eps / close
    else:
        why["V1"] = "eps_ttm_missing"
    if book is None:
        why["V2"] = "book_missing"
    elif book <= 0:
        why["V2"] = "book_equity_not_positive"
    else:
        vals["V2"] = book / close
    return vals, why


# ---------------------------------------------------------------------- peers
def assign_peers(names: Dict[str, Dict[str, Any]], proto: Dict[str, Any]) -> Dict[str, Dict[str, List[str]]]:
    """For every input, the peer groups and their members, formed from the names that carry the
    input before anything is ranked. Each name's own group for the input is written on the name
    (None: no group of the required size). A sector group holds every name of the sector that
    carries the input, banks left out; banks are one group of their own."""
    need = int(proto["peers"]["min_names"])
    peer_map: Dict[str, Dict[str, List[str]]] = {}
    for key in INPUTS:
        carrying = sorted(i for i, n in names.items() if n["inputs"][key] is not None)
        groups: Dict[str, List[str]] = {}
        if key in BROAD_INPUTS:
            groups["ALL"] = carrying
            for i in carrying:
                names[i]["peer"][key] = "ALL"
        else:
            banks = [i for i in carrying if names[i]["bank"]]
            others = [i for i in carrying if not names[i]["bank"]]
            by_industry: Dict[str, List[str]] = {}
            by_sector: Dict[str, List[str]] = {}
            for i in others:
                by_industry.setdefault(names[i]["industry"], []).append(i)
                by_sector.setdefault(names[i]["sector"], []).append(i)
            if len(banks) >= need:
                groups["BANKS"] = banks
            for i in banks:
                names[i]["peer"][key] = "BANKS" if len(banks) >= need else None
            for i in others:
                ind, sec = names[i]["industry"], names[i]["sector"]
                if len(by_industry[ind]) >= need:
                    label = "IND:" + ind
                    groups.setdefault(label, by_industry[ind])
                elif len(by_sector[sec]) >= need:
                    label = "SEC:" + sec
                    groups.setdefault(label, by_sector[sec])
                else:
                    label = None
                names[i]["peer"][key] = label
        peer_map[key] = {g: list(m) for g, m in sorted(groups.items())}
    return peer_map


# ---------------------------------------------------------------------- score
def score(records: Sequence[Dict[str, Any]], proto: Dict[str, Any], formation_day: str,
          capture_day: Optional[str] = None) -> Dict[str, Any]:
    """Universe, inputs, peers, percentiles and the score of every record of one capture."""
    capture_day = capture_day or formation_day
    if day_of(formation_day) != formation_day or day_of(capture_day) != capture_day:
        raise ValueError("score v6: the formation day and the capture day are ISO days (YYYY-MM-DD)")
    rows = [dict(r) for r in records]
    ids = [r.get("id") for r in rows]
    if any(not i for i in ids) or len(set(ids)) != len(ids):
        raise ValueError("score v6: every record needs its own id")
    captures = sorted({str(r.get("capture_id") or "") for r in rows})
    for r in rows:
        r["fail"] = eligibility_fail(r, proto)
    one_class_per_issuer(rows)

    names: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        entry: Dict[str, Any] = {
            "status": "excluded" if r["fail"] else "eligible", "reason": r["fail"],
            "sector": r.get("sector"), "industry": r.get("industry"), "bank": False,
            "market_cap": num(r.get("market_cap")), "close": num(r.get("close")),
            "v5_overall": num(r.get("v5_overall")),
            "inputs": {k: None for k in INPUTS}, "missing": {}, "peer": {k: None for k in INPUTS},
            "percentiles": {k: None for k in INPUTS}, "families": {}, "score": None,
        }
        if r["fail"] is None:
            entry["bank"] = is_bank(r, proto)
            entry["inputs"], entry["missing"] = raw_inputs(r, proto, capture_day)
        names[r["id"]] = entry

    eligible = {i: n for i, n in names.items() if n["status"] == "eligible"}
    peer_map = assign_peers(eligible, proto)
    for key in INPUTS:
        for group, members in peer_map[key].items():
            table = percentiles({i: eligible[i]["inputs"][key] for i in members})
            for i in members:
                if eligible[i]["peer"][key] == group:
                    eligible[i]["percentiles"][key] = table[i]
        for i, n in eligible.items():
            if n["inputs"][key] is not None and n["peer"][key] is None:
                n["missing"][key] = "no_peers"

    for n in eligible.values():
        if all(n["percentiles"][k] is not None for k in INPUTS):
            n["families"] = {f: sum(n["percentiles"][k] for k in ks) / len(ks) for f, ks in FAMILIES.items()}
            n["score"] = sum(n["families"].values()) / len(FAMILIES)
            n["status"] = "scored"
        else:
            n["status"] = "not_scored"
            n["reason"] = next(n["missing"][k] for k in INPUTS if k in n["missing"])

    pool = sorted(i for i, n in names.items() if n["status"] == "scored" and n["v5_overall"] is not None)
    reasons: Dict[str, int] = {}
    for n in names.values():
        if n["status"] != "scored":
            reasons[n["reason"]] = reasons.get(n["reason"], 0) + 1
    usage: Dict[str, Dict[str, int]] = {}
    zeros: Dict[str, int] = {}
    for key in INPUTS:
        paths = {"all": 0, "industry": 0, "sector": 0, "banks": 0, "none": 0}
        for n in eligible.values():
            if n["inputs"][key] is None:
                continue
            label = n["peer"][key]
            paths["none" if label is None else "all" if label == "ALL" else "banks" if label == "BANKS"
                  else "industry" if label.startswith("IND:") else "sector"] += 1
        usage[key] = paths
        zeros[key] = sum(1 for n in eligible.values() if n["inputs"][key] == 0)
    need, warn = int(proto["coverage"]["min_issuers"]), int(proto["coverage"]["warning_issuers"])
    return {
        "scorer_version": __version__,
        "protocol_version": proto["version"], "protocol_sha256": proto["_sha256"],
        "formation_day": formation_day, "capture_day": capture_day,
        "capture_id": captures[0] if len(captures) == 1 and captures[0] else None,
        "records_digest": records_digest(records),
        "names": names, "peer_map": peer_map, "pool": pool,
        "counts": {
            "records": len(rows), "eligible": len(eligible),
            "scored": sum(1 for n in names.values() if n["status"] == "scored"),
            "pool": len(pool), "not_in_by_reason": dict(sorted(reasons.items())),
            "peer_paths": usage, "exact_zeros": zeros,
        },
        "coverage_ok": len(pool) >= need,
        "coverage_warning": need <= len(pool) < warn,
    }


# ---------------------------------------------------------------------- books
def ordered(result: Dict[str, Any], by: str) -> List[str]:
    """The pool in buying order: the full-precision score, highest first; then the higher market
    value; then the identifier. by is 'score' for the v6 book and 'v5_overall' for the v5 book."""
    names = result["names"]
    return sorted(result["pool"], key=lambda i: (-names[i][by], -(names[i]["market_cap"] or 0.0), i))


def build_book(result: Dict[str, Any], proto: Dict[str, Any], by: str,
               locked: Iterable[Dict[str, Any]] = ()) -> Dict[str, Any]:
    """Thirty slots filled from the top of the order. A name that would break the sector or the
    industry cap is passed over; a locked holding keeps its slot and counts toward the caps; a
    slot nobody can take stays in bills."""
    book = proto["books"]
    slots, cap_sec, cap_ind = int(book["slots"]), int(book["caps"]["names_per_sector"]), int(book["caps"]["names_per_industry"])
    names = result["names"]
    sec: Dict[str, int] = {}
    ind: Dict[str, int] = {}
    held: List[str] = []
    for h in locked:
        held.append(h["id"])
        sec[h["sector"]] = sec.get(h["sector"], 0) + 1
        ind[h["industry"]] = ind.get(h["industry"], 0) + 1
    chosen: List[str] = []
    passed: List[Dict[str, str]] = []
    for i in ordered(result, by):
        if len(held) + len(chosen) >= slots:
            break
        if i in held:
            continue
        s, d = names[i]["sector"], names[i]["industry"]
        if sec.get(s, 0) >= cap_sec:
            passed.append({"id": i, "reason": "sector_cap"})
            continue
        if ind.get(d, 0) >= cap_ind:
            passed.append({"id": i, "reason": "industry_cap"})
            continue
        chosen.append(i)
        sec[s] = sec.get(s, 0) + 1
        ind[d] = ind.get(d, 0) + 1
    return {"by": by, "locked": held, "names": chosen, "passed_over": passed,
            "slots_in_bills": slots - len(held) - len(chosen)}


# ---------------------------------------------------------------------- sizes
def order_cost(shares: int, dollars: float, proto: Dict[str, Any], stress: bool = False) -> float:
    """The cost of one filled net order: commission with its minimum and its tax, and the
    allowance for spread and slippage. Stress doubles the whole expression once. No shares, no cost."""
    if shares == 0:
        return 0.0
    c = proto["costs"]
    cost = (1.0 + float(c["vat"])) * max(float(c["commission_min_usd"]), float(c["commission_usd_per_share"]) * shares) \
        + float(c["friction_per_traded_dollar"]) * dollars
    return 2.0 * cost if stress else cost


def slot_shares(budget: float, price: float, proto: Dict[str, Any], stress: bool = False) -> int:
    """The most whole shares a slot can buy at the formation price with the order's own cost
    kept back. Zero when not even one share and its cost fit."""
    if price <= 0 or budget <= 0:
        return 0
    n = int(budget // price)
    while n > 0 and n * price + order_cost(n, n * price, proto, stress) > budget:
        n -= 1
    return n


def first_sizes(result: Dict[str, Any], book: Dict[str, Any], proto: Dict[str, Any], wealth: float,
                stress: bool = False) -> Dict[str, int]:
    """The requested whole shares of a first formation: one thirtieth of the wealth a slot."""
    budget = wealth / int(proto["books"]["slots"])
    return {i: slot_shares(budget, result["names"][i]["close"], proto, stress) for i in book["names"]}


# ----------------------------------------------------------------- the checks
def v6_view(result: Dict[str, Any], proto: Dict[str, Any]) -> Dict[str, Any]:
    """Everything v6 decides, and nothing v5 does: who is in, the scores, the order, the book and
    its sizes at both capital levels."""
    names = result["names"]
    book = build_book(result, proto, "score")
    return {
        "status": {i: [n["status"], n["reason"]] for i, n in sorted(names.items())},
        "scores": {i: n["score"] for i, n in sorted(names.items())},
        "order": ordered(result, "score"),
        "book": book["names"], "passed_over": book["passed_over"],
        "sizes": {str(int(w)): first_sizes(result, book, proto, float(w)) for w in
                  (proto["capital"]["primary_usd"], proto["capital"]["diagnostic_usd"])},
    }


_REMOVALS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("T1", ("px_d21",)), ("T1", ("px_d252",)), ("T2", ("px_d",)), ("T2", ("px_high_252",)),
    ("Q1", ("roa",)), ("Q2", ("operating_margin", "roe")), ("R1", ("eps_now",)), ("R1", ("eps_90",)),
    ("V1", ("eps_ttm",)), ("V2", ("book_value_ps",)),
)


def check_removal(records: Sequence[Dict[str, Any]], proto: Dict[str, Any], formation_day: str,
                  capture_day: Optional[str] = None, only: Optional[Sequence[str]] = None) -> List[str]:
    """Check 1. Take one declared input away from one scored name and score the capture again,
    to the same capture day: the name must no longer be scored, so it can hold no rank and no
    slot. Returns what broke."""
    base = score(records, proto, formation_day, capture_day)
    targets = [i for i in (only if only is not None else base["pool"]) if base["names"][i]["status"] == "scored"]
    broken: List[str] = []
    for i in targets:
        for key, fields in _REMOVALS:
            trial = [dict(r, **{f: None for f in fields}) if r["id"] == i else r for r in records]
            after = score(trial, proto, formation_day, capture_day)
            n = after["names"][i]
            if n["status"] == "scored" or i in after["pool"] or i in build_book(after, proto, "score")["names"]:
                broken.append("%s without %s is still scored" % (i, "/".join(fields)))
    return broken


def check_target_independence(records: Sequence[Dict[str, Any]], proto: Dict[str, Any], formation_day: str,
                              capture_day: Optional[str] = None) -> List[str]:
    """Check 2. Change only the analyst targets - halved, doubled, reversed across names, removed -
    and everything v6 decides must stay exactly as it was, to the same capture day. Returns what moved."""
    base = digest(v6_view(score(records, proto, formation_day, capture_day), proto))
    targets = [r.get("target") for r in records]
    trials = {
        "halved": [None if t is None else t * 0.5 for t in targets],
        "doubled": [None if t is None else t * 2.0 for t in targets],
        "reversed": list(reversed(targets)),
        "removed": [None for _ in targets],
    }
    moved: List[str] = []
    for label, new in trials.items():
        trial = [dict(r, target=t) for r, t in zip(records, new)]
        if digest(v6_view(score(trial, proto, formation_day, capture_day), proto)) != base:
            moved.append("targets %s: the v6 view changed" % label)
    return moved


def check_same_capture(records: Sequence[Dict[str, Any]], result: Dict[str, Any], proto: Dict[str, Any],
                       formation_day: str, capture_day: Optional[str] = None) -> List[str]:
    """Check 3. Both scores of every pooled name come from one capture, and the result in hand
    was computed from exactly these records, for these days, under this protocol: one capture id
    on every record, the same id and the same digest of the records on the result, the same
    formation day, capture day and protocol hash, and no name pooled with only one of the two
    scores. Records that were altered or exchanged fail; the same records in another order pass."""
    out: List[str] = []
    for label, have, want in (("protocol", result.get("protocol_sha256"), proto["_sha256"]),
                              ("formation day", result.get("formation_day"), formation_day),
                              ("capture day", result.get("capture_day"), capture_day or formation_day)):
        if have != want:
            out.append("the result's %s is %s, not %s" % (label, have, want))
    ids = {r.get("capture_id") for r in records}
    if len(ids) != 1 or None in ids or "" in ids:
        out.append("records carry %d capture ids" % len(ids))
    elif result.get("capture_id") != next(iter(ids)):
        out.append("the result is of capture %s, the records of %s" % (result.get("capture_id"), next(iter(ids))))
    if result.get("records_digest") != records_digest(records):
        out.append("the result was not computed from these records")
    for i in result["pool"]:
        n = result["names"][i]
        if n["score"] is None or n["v5_overall"] is None:
            out.append("%s is pooled without both scores" % i)
    return out


def seal(records: Sequence[Dict[str, Any]], proto: Dict[str, Any], formation_day: str,
         capture_day: Optional[str] = None) -> Dict[str, Any]:
    """One formation, whole: the result, both books, the sizes of a first formation at the primary
    capital and one digest over all of it."""
    result = score(records, proto, formation_day, capture_day)
    books = {"v6": build_book(result, proto, "score"), "v5": build_book(result, proto, "v5_overall")}
    wealth = float(proto["capital"]["primary_usd"])
    out = dict(result, books=books, first_sizes={k: first_sizes(result, b, proto, wealth) for k, b in books.items()})
    out["digest"] = digest(out)
    return out
