#!/usr/bin/env python3
"""scripts/research_rules_load.py - study Y, stage 0: from the rows of the SEC tables to the filings and forms that the rules are judged on.

VERSION 1.0.0 (2026-12-22)

Pure functions: rows in, objects out, counts beside them. No table, no network, no price, no return. What a row says is taken as
scripts/research_sec_sets.py has stored it. What cannot be used is counted by its cause and never repaired:

  - a filing whose first session is not in the calendar yet, or without a balance sheet date
  - a line of a statement that only heads others (abstract by the SEC's own list of tags): it has no value and is no line of the sum
  - a dividend a share in a unit other than USD/shares: counted by unit, and not read (ChatGPT, 22 Dec 2026)
  - a Form 3, 4 or 5 without an acceptance time in the filing histories: kept, and no evidence
"""
from __future__ import annotations

import datetime as _dt
import json
from decimal import Decimal
from typing import Any, Collection, Dict, Iterable, List, NamedTuple, Optional, Sequence, Tuple

import research_rules_facts as rf
import research_rules_identity as rid

__version__ = "1.0.0"

Date = _dt.date


class Stop(RuntimeError):
    pass


def day(text: Any) -> Date:
    return _dt.date.fromisoformat(str(text)[:10])


def number(v: Any) -> Optional[Decimal]:
    return None if v is None else Decimal(str(v))


def add(counts: Dict[str, int], key: str, n: int = 1) -> None:
    counts[key] = counts.get(key, 0) + n


def headings(tag_rows: Iterable[Dict[str, Any]]) -> Collection[Tuple[str, str]]:
    """(tag, taxonomy) of the tags that carry no value."""
    return {(r["tag"], r["version"]) for r in tag_rows if str(r["abstract"] or "") == "1"}


def statement(row: Dict[str, Any], heads: Collection[Tuple[str, str]], counts: Dict[str, int]) -> rf.Statement:
    """One statement as printed. The tables keep how many lines and values each has: another number stops the study."""
    lines, facts = json.loads(row["lines"]), json.loads(row["facts"])
    if len(lines) != int(row["lines_n"]) or len(facts) != int(row["facts_n"]):
        raise Stop("a statement with another number of lines or values than it was stored with")
    kept = [ln for ln in lines if (ln[1], row["adsh"] if ln[2] == "own" else ln[2]) not in heads]
    add(counts, "lines", len(lines))
    add(counts, "lines_that_head_others", len(lines) - len(kept))
    return rf.Statement(row["stmt"], int(row["report"]), tuple(rf.Line(int(ln[0]), ln[1], ln[2], bool(ln[4])) for ln in kept),
                        tuple(rf.Fact(f[0], f[1], f[2], int(f[3]), f[4], f[5], number(f[6])) for f in facts))


def filings(filing_rows: Iterable[Dict[str, Any]], fact_rows: Iterable[Dict[str, Any]], line_rows: Iterable[Dict[str, Any]], heads: Collection[Tuple[str, str]],
            sessions: Sequence[Date]) -> Tuple[Dict[int, List[rf.Filing]], Dict[str, int]]:
    """Issuer number -> its 10-K and 10-Q filings with everything they state."""
    counts: Dict[str, int] = {}
    facts: Dict[str, List[rf.Fact]] = {}
    for r in fact_rows:
        if r["tag"] in rf.PER_SHARE.values():
            add(counts, f"dividends_a_share_in_{r['uom']}")
        facts.setdefault(r["adsh"], []).append(rf.Fact(r["tag"], r["version"], r["ddate"], int(r["qtrs"]), r["uom"], r["segments"], number(r["value"])))
    printed: Dict[str, List[rf.Statement]] = {}
    for r in line_rows:
        printed.setdefault(r["adsh"], []).append(statement(r, heads, counts))
    out: Dict[int, List[rf.Filing]] = {}
    seen = set()
    for r in filing_rows:
        adsh, form = r["adsh"], str(r["form"])
        if adsh in seen:
            raise Stop("a filing twice")
        seen.add(adsh)
        if form.split("/")[0] not in rf.ANNUAL + rf.QUARTERLY:
            continue
        add(counts, "reports")
        known = rid.known_from(day(r["filed"]), str(r["accepted"]), sessions)
        if not known.sure:
            raise Stop("a clock of the financial statement sets that ends in Z")
        if known.at is None or not r["period"]:
            add(counts, "reports_not_known_yet" if known.at is None else "reports_without_a_date")
            continue
        add(counts, "reports_of_several_registrants", int(int(r["nciks"] or 1) > 1))
        out.setdefault(int(r["cik"]), []).append(rf.Filing(
            adsh, form, str(r["period"]), str(r["accepted"]), known.at, None if r["sic"] is None else int(r["sic"]), tuple(facts.get(adsh, ())),
            tuple(sorted(printed.get(adsh, ()), key=lambda s: s.report))))
    if set(facts) - seen or set(printed) - seen:
        raise Stop("a value or a statement of a filing that is not there")
    return out, counts


def forms(symbol_rows: Iterable[Dict[str, Any]], accepted: Dict[str, Tuple[str, str, str]], sessions: Sequence[Date]) -> Tuple[List[rid.Form], Dict[str, int]]:
    """The Forms 3, 4 and 5. accepted: accession -> (form, filing day, acceptance time) in the filing histories."""
    counts: Dict[str, int] = {}
    out: List[rid.Form] = []
    for r in symbol_rows:
        adsh, form, filed = r["adsh"], str(r["form"]), day(r["filed"])
        add(counts, "forms")
        there, known = accepted.get(adsh), None
        if there is None:
            add(counts, "forms_without_a_time")
        elif (there[0], day(there[1])) != (form, filed):                      # the two sources do not mean the same filing
            add(counts, "forms_that_the_history_has_otherwise")
        else:
            known = rid.known_from(filed, there[2], sessions)
        owners = json.loads(r["owners"])                                      # numbers, and as text what could not be read as one
        out.append(rid.Form(adsh, form, filed, day(r["original"]) if r["original"] else None, int(r["cik"]), rid.symbol_of(r["symbol"]),
                            frozenset(owners), known))
    return out, counts


class Security(NamedTuple):
    """One security of study X's list: its code, the first and the last bar of it, and the provider's splits."""
    sid: str
    code: str
    first: Date
    last: Date
    splits: Tuple[rf.Split, ...]


def securities(rows: Iterable[Dict[str, Any]], split_rows: Iterable[Dict[str, Any]]) -> Dict[str, Security]:
    """sid -> the security. A split's ratio is new shares for one old, as an exact fraction 'n/d'."""
    splits: Dict[str, List[rf.Split]] = {}
    for r in split_rows:
        n, d = str(r["ratio"]).split("/")
        if int(n) <= 0 or int(d) <= 0:
            raise Stop("a split without a ratio")
        splits.setdefault(r["symbol"], []).append(rf.Split(day(r["date"]), Decimal(int(n)) / Decimal(int(d))))
    out: Dict[str, Security] = {}
    for r in rows:
        if r["security_id"] in out:
            raise Stop("a security twice")
        out[r["security_id"]] = Security(r["security_id"], r["symbol"], day(r["first"]), day(r["last"]), tuple(sorted(splits.get(r["symbol"], ()))))
    return out
