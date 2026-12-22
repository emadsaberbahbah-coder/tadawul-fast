#!/usr/bin/env python3
"""scripts/research_rules_identity.py - study Y, stage 0: which issuer a listed name was, and since when a filing was known.

VERSION 1.0.0 (2026-12-22)

R4 and R5 of config/research_published_rules_coverage_v1.json (frozen on 22 Dec 2026), as pure functions: no file, no table, no
network, no return. scripts/research_sec_sets.py has fetched what they read.

R5, SINCE WHEN. From the first session that opens on a day later than both the acceptance day (New York) and the official filing
day. The time that the bulk filing history prints ends in Z, and part of the older ones are New York's all the same. Both
readings are kept: `sure` when they give one session, else the later one stands until the filing's own header has settled it
(ChatGPT, 22 Dec 2026). Such a filing is counted, and never decides which of two amendments is the later one.

R4, WHO. Two different original Forms 3, 4 or 5 of different filing days that name one issuer number and the symbol, both known by
the formation and filed within the security's episode, the later one at most 400 days before the formation, prove the issuer.
Another issuer number on a form with that symbol within the same 400 days makes it a conflict. An amended form takes the place of
what its original said, from its own availability on: its original is the one form of the date it names, of the same issuer, kind
and reporting owner. Where there is none the amended form says nothing; where there are several, none of them does from then on.
Nothing that is filed or known later touches an earlier formation.
"""
from __future__ import annotations

import bisect
import datetime as _dt
import re
from typing import Any, Dict, FrozenSet, List, NamedTuple, Optional, Sequence, Set, Tuple
from zoneinfo import ZoneInfo

__version__ = "1.0.0"

Date = _dt.date
UTC, NEW_YORK = _dt.timezone.utc, ZoneInfo("America/New_York")
RECENT = 400                                                                  # days
LEGAL = ("INCORPORATED", "INC", "CORPORATION", "CORP", "COMPANY", "CO", "LIMITED", "LTD", "PUBLIC LIMITED COMPANY", "PLC", "LIMITED LIABILITY COMPANY", "LLC",
         "LIMITED PARTNERSHIP", "LP", "L P", "SOCIETE ANONYME", "SA", "S A", "NAAMLOZE VENNOOTSCHAP", "NV", "N V", "HOLDINGS", "HOLDING", "HLDGS")


def symbol_of(text: Any) -> str:
    """Capitals without spaces; a class mark after a point, hyphen, slash or space becomes one hyphen and its letter."""
    s = re.sub(r"\s+", " ", str(text or "").strip().upper())
    m = re.fullmatch(r"([A-Z0-9]+) ?[.\-/ ] ?([A-Z])", s)
    return f"{m.group(1)}-{m.group(2)}" if m else s.replace(" ", "")


def code_of(code: str) -> str:
    """The symbol in the provider's code. It writes .US behind it, and _OLD when another company has the symbol now."""
    return symbol_of(re.sub(r"_OLD\d*$", "", re.sub(r"\.US$", "", code.strip().upper())))


def name_of(text: Any) -> str:
    """Capitals without punctuation and without the legal form at the end."""
    s = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9 ]+", " ", re.sub(r"['.]", "", str(text or "").upper()))).strip()
    while True:
        tail = next((w for w in LEGAL if s.endswith(" " + w)), None)
        if tail is None:
            return s
        s = s[: -len(tail) - 1].strip()


# --------------------------------------------------------------------- R5
class Known(NamedTuple):
    """From which session a filing was known: `at` the later of the two readings of its clock, `early` the other one."""
    at: Optional[Date]
    early: Optional[Date]

    @property
    def sure(self) -> bool:
        return self.at == self.early


def known_from(filed: Date, accepted: str, sessions: Sequence[Date]) -> Known:
    """None: no session after it yet. A time with a Z is read as New York's and as UTC; one without is New York's."""
    m = re.fullmatch(r"(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d)(?:\.\d+)?(Z?)", accepted.strip())
    if not m:
        raise ValueError("an acceptance time that cannot be read")
    as_printed = _dt.datetime.fromisoformat(f"{m.group(1)} {m.group(2)}")
    days = [as_printed.date()]
    if m.group(3):
        days.append(as_printed.replace(tzinfo=UTC).astimezone(NEW_YORK).date())

    def after(day: Date) -> Optional[Date]:
        n = bisect.bisect_right(sessions, day)
        return sessions[n] if n < len(sessions) else None
    got = [after(max(filed, d)) for d in days]
    return Known(got[0], got[-1])


# --------------------------------------------------------------------- R4
class Form(NamedTuple):
    """One Form 3, 4 or 5 as filed. owners: numbers, and as text what was filed where a number could not be read."""
    adsh: str
    form: str
    filed: Date
    original: Optional[Date]
    cik: int
    symbol: str
    owners: FrozenSet[Any]
    known: Optional[Known]                                                    # None: no acceptance time on file; it is no evidence


class Says(NamedTuple):
    """What an original form says from a session on: an issuer number and a symbol, or nothing any more (symbol None)."""
    since: Date
    symbol: Optional[str]


class Original(NamedTuple):
    adsh: str
    filed: Date
    cik: int
    says: Tuple[Says, ...]                                                    # in time order

    def on(self, day: Date) -> Optional[str]:
        got = None
        for s in self.says:
            if s.since <= day:
                got = s.symbol
        return got


def _same_owner(a: Form, b: Form) -> bool:
    """One reporting owner in both. An owner whose number cannot be read might be any: the two cannot be told apart then."""
    return bool(a.owners & b.owners) or any(isinstance(o, str) for o in a.owners | b.owners) or not a.owners or not b.owners


def originals(forms: Sequence[Form], late: bool = True) -> Tuple[List[Original], Dict[str, int]]:
    """The original forms with what they say over time, and counts. late=True takes the later reading of an unsure clock."""
    counts = {"originals": 0, "amended": 0, "amended_applied": 0, "amended_without_an_original": 0, "amended_with_several": 0, "amended_in_no_order": 0,
              "without_a_time": 0, "clock_not_sure": 0}
    first = {f.adsh: f for f in forms if "/" not in f.form}
    if len({f.adsh for f in forms}) != len(forms):
        raise ValueError("a form twice")
    at = lambda f: (f.known.at if late else f.known.early) if f.known else None  # noqa: E731
    by: Dict[Tuple[int, str, Date], List[Form]] = {}
    says: Dict[str, List[Says]] = {}
    for f in first.values():
        counts["originals"] += 1
        counts["without_a_time"] += f.known is None
        counts["clock_not_sure"] += bool(f.known and not f.known.sure)
        by.setdefault((f.cik, f.form, f.filed), []).append(f)
        says[f.adsh] = [Says(at(f), f.symbol or None)] if at(f) else []
    news: Dict[str, List[Tuple[Form, Date]]] = {}
    for f in forms:
        if "/" not in f.form:
            continue
        counts["amended"] += 1
        since = at(f)
        if since is None:
            counts["without_a_time"] += f.known is None
            continue
        counts["clock_not_sure"] += not f.known.sure
        found = [o for o in by.get((f.cik, f.form.split("/")[0], f.original), ()) if _same_owner(f, o)] if f.original else []
        if not found:
            counts["amended_without_an_original"] += 1
        elif len(found) > 1:
            counts["amended_with_several"] += 1
            for o in found:
                says[o.adsh].append(Says(since, None))
        else:
            news.setdefault(found[0].adsh, []).append((f, since))
    for adsh, amended in news.items():
        amended.sort(key=lambda x: (x[1], x[0].filed, x[0].adsh))
        for n, (f, since) in enumerate(amended):
            # of two that are known from one session, or whose clocks are not sure, nothing says which is the later one
            rival = any(g.symbol != f.symbol and (s == since or not (f.known.sure and g.known.sure) and g.known.early <= f.known.at and f.known.early <= g.known.at)
                        for m, (g, s) in enumerate(amended) if m != n)
            counts["amended_in_no_order"] += rival
            counts["amended_applied"] += not rival
            says[adsh].append(Says(since, None if rival else f.symbol or None))
    out = []
    for adsh, f in first.items():
        void = min((s.since for s in says[adsh] if s.symbol is None), default=None)
        kept = sorted({s for s in says[adsh] if void is None or s.since < void}, key=lambda s: (s.since, s.symbol or ""))
        out.append(Original(adsh, f.filed, f.cik, tuple(kept + ([Says(void, None)] if void else []))))
    return sorted(out, key=lambda o: (o.filed, o.adsh)), counts


class Verdict(NamedTuple):
    word: str                                                                 # proven | conflict | unverified
    cik: Optional[int]
    forms: int                                                                # original forms that name it, within the limits


class Forms:
    """The original forms by every symbol that one of them has ever said."""

    def __init__(self, got: Sequence[Original]) -> None:
        self.by: Dict[str, List[Original]] = {}
        for o in got:
            for symbol in {s.symbol for s in o.says if s.symbol}:
                self.by.setdefault(symbol, []).append(o)
        self.filed = {k: [o.filed for o in v] for k, v in self.by.items()}

    def verdict(self, symbol: str, start: Date, formation: Date) -> Verdict:
        """Of a security that has had this symbol since `start`, at the close of the formation day."""
        rows = self.by.get(symbol, [])
        oldest = formation - _dt.timedelta(days=RECENT)
        days = self.filed.get(symbol, [])
        named = [o for o in rows[bisect.bisect_left(days, min(start, oldest)): bisect.bisect_right(days, formation)] if o.on(formation) == symbol]
        recent: Set[int] = {o.cik for o in named if o.filed >= oldest}
        if not recent:
            return Verdict("unverified", None, 0)
        if len(recent) > 1:
            return Verdict("conflict", None, len(named))
        (cik,) = recent
        mine = [o for o in named if o.cik == cik and o.filed >= start]
        good = len({o.filed for o in mine}) > 1 and mine[-1].filed >= oldest
        return Verdict("proven" if good else "unverified", cik if good else None, len(mine))
