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
An owner whose number cannot be read may be any owner: that takes a form's word away and never gives it one. An original without an
acceptance time is no evidence, whatever amends it. Of several amended forms the one accepted last counts; where the clocks do not
say which one that is and they differ, the original has no word. Nothing that is filed or known later touches an earlier formation.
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
LONGEST_FIRST = sorted(LEGAL, key=lambda w: (-len(w), w))


def symbol_of(text: Any) -> str:
    """Capitals without spaces; a class mark after a point, hyphen, slash or space becomes one hyphen and its letter."""
    s = re.sub(r"\s+", " ", str(text or "").strip().upper())
    m = re.fullmatch(r"([A-Z0-9]+) ?[.\-/ ] ?([A-Z])", s)
    return f"{m.group(1)}-{m.group(2)}" if m else s.replace(" ", "")


def code_of(code: str) -> str:
    """The symbol in the provider's code. It writes .US behind it, and _OLD when another company has the symbol now."""
    return symbol_of(re.sub(r"_OLD\d*$", "", re.sub(r"\.US$", "", code.strip().upper())))


def symbol_since(bars: Dict[str, Tuple[Date, Date]]) -> Dict[str, Optional[Date]]:
    """Code -> (first bar, last bar) in; code -> the first day on which its symbol was its own out, None when it never was for certain.
    The provider keeps the whole history of a renamed company under its present symbol, also the years in which another company had
    that symbol; the other one's code has _OLD behind it. A symbol has one holder at a time: it is the present company's from the
    day after the last bar of the one before it. Forms of the years before that name the other company, and prove nothing here."""
    by: Dict[str, List[str]] = {}
    for code in bars:
        by.setdefault(code_of(code), []).append(code)
    out: Dict[str, Optional[Date]] = {}
    for symbol, codes in by.items():
        now = [c for c in codes if symbol_of(re.sub(r"\.US$", "", c.strip().upper())) == symbol]
        order = sorted((c for c in codes if c not in now), key=lambda c: (bars[c][1], c)) + now
        before: Optional[Date] = None
        for code in order:
            first, last = bars[code]
            clear = len(now) < 2 and (before is None or before < last)
            out[code] = (max(first, before + _dt.timedelta(days=1)) if before else first) if clear else None
            before = max(before, last) if before else last
    return out


def name_of(text: Any) -> str:
    """Capitals without punctuation and without the legal form at the end, the longest one that fits first."""
    s = re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9 ]+", " ", re.sub(r"['.]", "", str(text or "").upper()))).strip()
    while True:
        tail = next((w for w in LONGEST_FIRST if s.endswith(" " + w)), None)
        if tail is None:
            return s
        s = s[: -len(tail) - 1].strip()


# --------------------------------------------------------------------- R5
Clock = _dt.datetime


class Known(NamedTuple):
    """From which session a filing was known: `at` the later of the two readings of its clock, `early` the other one; and the two
    moments themselves, between which it was accepted."""
    at: Optional[Date]
    early: Optional[Date]
    first: Clock
    last: Clock

    @property
    def sure(self) -> bool:
        return self.at == self.early


def known_from(filed: Date, accepted: str, sessions: Sequence[Date]) -> Known:
    """None: no session after it yet. A time with a Z is read as New York's and as UTC; one without is New York's."""
    m = re.fullmatch(r"(\d{4}-\d\d-\d\d)[T ](\d\d:\d\d:\d\d)(?:\.(\d{1,6})\d*)?(Z?)", accepted.strip())
    if not m:
        raise ValueError("an acceptance time that cannot be read")
    as_printed = _dt.datetime.fromisoformat(f"{m.group(1)} {m.group(2)}.{(m.group(3) or '').ljust(6, '0')}")
    clocks = [as_printed.replace(tzinfo=NEW_YORK)]
    if m.group(4):
        clocks.append(as_printed.replace(tzinfo=UTC).astimezone(NEW_YORK))

    def after(day: Date) -> Optional[Date]:
        n = bisect.bisect_right(sessions, day)
        return sessions[n] if n < len(sessions) else None
    got = [after(max(filed, c.date())) for c in clocks]                        # New York's own time is the later one of the two
    return Known(got[0], got[-1], clocks[-1].astimezone(UTC), clocks[0].astimezone(UTC))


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
    """What an original form says from a session on: a symbol, or nothing any more (None)."""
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


def _one_owner(a: Form, b: Form) -> bool:
    """A reporting owner whose number stands on both."""
    return any(isinstance(o, int) for o in a.owners & b.owners)


def _maybe_one_owner(a: Form, b: Form) -> bool:
    """That, or one that cannot be read might be. Enough to take a form's word away, never to give it one."""
    return _one_owner(a, b) or not a.owners or not b.owners or any(not isinstance(o, int) for o in a.owners | b.owners)


def _last_word(amended: Sequence[Form]) -> Tuple[Optional[str], bool]:
    """The symbol of the amended form accepted last, and whether there is one answer. Those that may have been the last are the
    ones that no other is certainly later than; they have to say the same."""
    last = {f.symbol or None for f in amended if not any(g.known.first > f.known.last for g in amended)}
    return (last.pop(), True) if len(last) == 1 else (None, False)


def originals(forms: Sequence[Form], late: bool = True) -> Tuple[List[Original], Dict[str, int]]:
    """The original forms with what they say session by session, each from what was known by then, and counts. late=True takes the
    later reading of an unsure clock."""
    if len({f.adsh for f in forms}) != len(forms):
        raise ValueError("a form twice")
    at = lambda f: (f.known.at if late else f.known.early) if f.known else None  # noqa: E731
    counts = dict.fromkeys(("originals", "amended", "amended_applied", "amended_without_an_original", "amended_with_several", "amended_owner_not_known", "in_no_order",
                            "without_a_time", "clock_not_sure"), 0)
    Pair = Tuple[List[Form], List[Form]]
    groups: Dict[Tuple[int, str, Optional[Date]], Pair] = {}
    for f in forms:
        amended = "/" in f.form
        counts["amended" if amended else "originals"] += 1
        counts["without_a_time"] += f.known is None
        counts["clock_not_sure"] += bool(f.known and not f.known.sure)
        groups.setdefault((f.cik, f.form.split("/")[0], f.original if amended else f.filed), ([], []))[amended].append(f)
    out = []
    for (_cik, _kind, day), (first, amended) in groups.items():
        amended = [f for f in amended if at(f)]
        if not first or day is None:
            counts["amended_without_an_original"] += len(amended)
            continue
        def matches(f: Form, day: Optional[Date]) -> Tuple[List[Form], bool]:
            """The originals known by a day that an amended form may mean, and whether it is certainly the one. An original without a time
            on file is no evidence, and all the same one of those that may be meant; one whose first session is not in the calendar yet
            is not known yet."""
            may = [o for o in first if (day is None or o.known is None or at(o) and at(o) <= day) and _maybe_one_owner(f, o)]
            return may, len(may) == 1 and _one_owner(f, may[0])
        for f in amended:
            may, sure = matches(f, None)
            counts["amended_applied" if sure else "amended_without_an_original" if not may else "amended_owner_not_known" if len(may) == 1 else "amended_with_several"] += 1
        for o in first:
            says: List[Says] = []
            for since in sorted({at(o)} | {d for f in first + amended for d in [at(f)] if d and d > at(o)}) if at(o) else ():
                found = [(f, *matches(f, since)) for f in amended if at(f) <= since]
                mine = [(f, sure) for f, may, sure in found if o in may]
                word, order = _last_word([f for f, _sure in mine]) if mine else (o.symbol or None, True)
                if not all(sure for _f, sure in mine):
                    word, order = None, True
                if not says or says[-1].symbol != word:
                    says.append(Says(since, word))
            counts["in_no_order"] += bool(says) and not order
            out.append(Original(o.adsh, o.filed, o.cik, tuple(says)))
    return sorted(out, key=lambda o: (o.filed, o.adsh)), counts


class Verdict(NamedTuple):
    word: str                                                                 # proven | conflict | unverified
    cik: Optional[int]
    forms: int                                                                # original forms that name it, within the limits
    before: bool = False                                                      # a conflict only with who had the symbol before the episode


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
            return Verdict("conflict", None, len(named), len({o.cik for o in named if o.filed >= max(oldest, start)}) < 2)
        (cik,) = recent
        mine = [o for o in named if o.cik == cik and o.filed >= start]
        good = len({o.filed for o in mine}) > 1 and mine[-1].filed >= oldest
        return Verdict("proven" if good else "unverified", cik if good else None, len(mine))
