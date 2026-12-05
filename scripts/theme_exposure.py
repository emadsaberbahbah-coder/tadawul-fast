#!/usr/bin/env python3
"""
scripts/theme_exposure.py - TFB theme map: the names IBKR's investment themes tie to AI and to the data centres
built for it, and how much of the holdings and of the day's plan sits in them
================================================================================
VERSION 1.0.0 (2026-12-05) - NEW MODULE

WHY (owner, 5 Dec 2026 16:28 Riyadh: two videos to review "and if can take any benfit from that"; the second, on
global debt and the race to build AI, asks what becomes of the data centres and the spending on them if the demand
falls short). TFB limits holdings by sector and never by theme: a chip maker, a data-centre landlord and a maker of
power equipment sit in three sectors and ride one theme. The review's second addition, observe only: a line that
says how much of the holdings and of the day's plan sits on it.

WHAT. data/theme_ai_data_centres.json (schema tfb.theme-map/v1) lists every US-listed name of eight IBKR investment
themes as the IBKR stock screener listed them on 5 Dec 2026, in two groups:
  ai          Artificial Intelligence, AI Chips, AI Infrastructure, Accelerated Computing, AI Inference
  build_out   Data Centers, Data Center Power, Data Center Cooling
load() checks the file (the schema, a date, each theme's count against the screener's, upper-case tickers, no theme
twice, every group's themes present) and builds the two sets. groups_of() names the groups of a TFB symbol: a
US-listed one (.US, or no suffix) matches its ticker with any '-' removed (BELF-B -> BELFB) and the file's aliases
(GOOG -> GOOGL); any other listing matches nothing - the themes are read on US listings only.
exposure() counts the holdings, today's buys and the ready list in each group and in either, and values the
holdings in SAR (USD at the 3.75 peg, SAR as it is; another currency is counted but not valued, and said).

LIMIT. core/risk_limits.py DEFAULT_LIMITS['max_theme_weight_pct'] (30) is the project's theme limit; this module
reads it and applies nothing. The line is for information; the owner decides.

REFRESH. The themes change slowly; the line names the file's date and says 'refresh due' after STALE_DAYS days. A
refresh is a new read of the same eight themes, every matched name, reviewed in a pull request.

PURITY: stdlib only; reads one file of the repository; no network, no environment, no workbook.
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import datetime as _dt
import json
import re
from pathlib import Path
from typing import Any, Dict, FrozenSet, NamedTuple, Optional, Sequence, Tuple

__version__ = "1.0.0"

SCHEMA = "tfb.theme-map/v1"
THEME_FILE = Path(__file__).resolve().parent.parent / "data" / "theme_ai_data_centres.json"
GROUPS = ("ai", "build_out")
SAR_PER_USD = 3.75                                      # the riyal's peg
STALE_DAYS = 120
_TICKER = re.compile(r"[A-Z][A-Z0-9]{0,9}")
_US_SUFFIX = re.compile(r"\.US$")


class ThemeMap(NamedTuple):
    as_of: _dt.date
    source: str
    labels: Dict[str, str]                              # group -> label
    themes: Dict[str, Tuple[str, ...]]                  # group -> its theme names
    members: Dict[str, FrozenSet[str]]                  # group -> tickers
    aliases: Dict[str, str]


def load(path: Path = THEME_FILE) -> ThemeMap:
    """The theme map, checked. Raises ValueError on any break of the file's rules."""
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if raw.get("schema") != SCHEMA:
        raise ValueError("schema is %r, not %r" % (raw.get("schema"), SCHEMA))
    try:
        as_of = _dt.date.fromisoformat(str(raw.get("as_of")))
    except ValueError as e:
        raise ValueError("as_of is not a date: %r" % raw.get("as_of")) from e
    by_theme: Dict[str, FrozenSet[str]] = {}
    for t in raw.get("themes") or []:
        name, syms = str(t.get("name") or ""), list(t.get("symbols") or [])
        if not name or name in by_theme:
            raise ValueError("a theme without a name, or listed twice: %r" % name)
        bad = [s for s in syms if not isinstance(s, str) or not _TICKER.fullmatch(s)]
        if bad:
            raise ValueError("%s: not a ticker: %r" % (name, bad[:3]))
        if len(set(syms)) != len(syms) or len(syms) != t.get("matched"):
            raise ValueError("%s: %d names (%d distinct) against %r matched by the screener"
                             % (name, len(syms), len(set(syms)), t.get("matched")))
        by_theme[name] = frozenset(syms)
    groups = raw.get("groups") or {}
    if tuple(groups) != GROUPS:
        raise ValueError("groups must be %s, in that order: %r" % (GROUPS, tuple(groups)))
    labels, themes, members = {}, {}, {}
    for g in GROUPS:
        names = tuple(groups[g].get("themes") or ())
        missing = [n for n in names if n not in by_theme]
        if not names or missing:
            raise ValueError("group %s: no theme, or themes not in the file: %r" % (g, missing))
        labels[g] = str(groups[g].get("label") or g)
        themes[g] = names
        members[g] = frozenset().union(*(by_theme[n] for n in names))
    if set(by_theme) != {n for g in GROUPS for n in themes[g]}:
        raise ValueError("a theme in no group: %r" % sorted(set(by_theme) - {n for g in GROUPS for n in themes[g]}))
    aliases = {str(k).upper(): str(v).upper() for k, v in (raw.get("aliases") or {}).items()}
    return ThemeMap(as_of, str(raw.get("source") or ""), labels, themes, members, aliases)


def ticker(symbol: Any) -> Optional[str]:
    """The US ticker of a TFB symbol ('NVDA.US' -> 'NVDA', 'BELF-B.US' -> 'BELFB'), None for any other listing."""
    s = _US_SUFFIX.sub("", str(symbol or "").strip().upper()).replace("-", "")
    return s if _TICKER.fullmatch(s) else None          # another market's listing keeps its dot: no ticker


def groups_of(symbol: Any, tm: ThemeMap) -> Tuple[str, ...]:
    t = ticker(symbol)
    if t is None:
        return ()
    t = tm.aliases.get(t, t)
    return tuple(g for g in GROUPS if t in tm.members[g])


def value_sar(value: Any, currency: Any) -> Optional[float]:
    """A holding's value in SAR: USD at the peg, SAR as it is; None for another currency or no value."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if v != v or v < 0:                                 # NaN or a negative value: not valued
        return None
    ccy = str(currency or "").strip().upper()
    if ccy == "USD":
        return v * SAR_PER_USD
    if ccy == "SAR":
        return v
    return None


def theme_limit_pct() -> float:
    """The project's theme limit (core/risk_limits.py); read, never applied here."""
    from core.risk_limits import DEFAULT_LIMITS  # noqa: PLC0415 - stdlib-only module
    return float(DEFAULT_LIMITS["max_theme_weight_pct"])


def stale(tm: ThemeMap, today: _dt.date) -> bool:
    return (today - tm.as_of).days > STALE_DAYS


def exposure(tm: ThemeMap, holdings: Sequence[Tuple[str, Any, Any]], buys: Sequence[str],
             ready: Sequence[Tuple[str, bool]]) -> Dict[str, Any]:
    """holdings: (symbol, value, currency), one per holding; buys: today's BUY symbols; ready: (symbol, in READY 1-3)
    for every qualified name. Per group and for 'either': the names held, their value in SAR and share of the valued
    holdings, the buys, the READY names and every qualified name in it."""
    seen, held = set(), []
    for sym, val, ccy in holdings:
        key = str(sym or "").strip().upper()
        if key and key not in seen:
            seen.add(key)
            held.append((key, value_sar(val, ccy)))
    total = sum(v for _, v in held if v is not None)
    unvalued = [s for s, v in held if v is None]
    buy_syms = sorted({str(s).strip().upper() for s in buys if str(s or "").strip()})
    ready_rows, seen_ready = [], set()
    for sym, top in ready:
        key = str(sym or "").strip().upper()
        if key and key not in seen_ready:
            seen_ready.add(key)
            ready_rows.append((key, bool(top)))

    def part(pick) -> Dict[str, Any]:
        h = [(s, v) for s, v in held if pick(s)]
        val = sum(v for _, v in h if v is not None)
        return {"held": [s for s, _ in h], "held_value": val,
                "share_pct": (val / total * 100.0) if total > 0 else None,
                "buys": [s for s in buy_syms if pick(s)],
                "ready_top": [s for s, top in ready_rows if top and pick(s)],
                "ready_all": [s for s, _ in ready_rows if pick(s)]}

    out: Dict[str, Any] = {g: part(lambda s, g=g: g in groups_of(s, tm)) for g in GROUPS}
    out["either"] = part(lambda s: bool(groups_of(s, tm)))
    out.update({"holdings_n": len(held), "valued_n": len(held) - len(unvalued), "unvalued": unvalued,
                "total_value": total, "buys_n": len(buy_syms), "ready_top_n": sum(1 for _, t in ready_rows if t),
                "ready_n": len(ready_rows)})
    return out


def names_in(tm: ThemeMap, group: str) -> int:
    if group == "either":
        return len(tm.members["ai"] | tm.members["build_out"])
    return len(tm.members[group])


def summary(ex: Dict[str, Any]) -> str:
    """Counts only - for the public run log (no symbol, no value)."""
    e = ex["either"]
    return ("AI AND DATA CENTRES: holdings %d of %d (AI %d, build-out %d) | today's buys %d of %d | READY %d of %d | "
            "every qualified name %d of %d"
            % (len(e["held"]), ex["holdings_n"], len(ex["ai"]["held"]), len(ex["build_out"]["held"]), len(e["buys"]),
               ex["buys_n"], len(e["ready_top"]), ex["ready_top_n"], len(e["ready_all"]), ex["ready_n"]))
