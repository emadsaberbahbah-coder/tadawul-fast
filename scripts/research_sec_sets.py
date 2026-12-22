#!/usr/bin/env python3
"""scripts/research_sec_sets.py - what US companies reported, as filed, for the return-free coverage audit of study Y.

VERSION 1.2.0 (2026-12-23)

1.2.0  FROM THE SECOND DRY RUN (run 51156933522 of 22 Dec 2026, on 1.1.0): all 71 quarters of the statements and all 72 of the forms
       were read; the bulk file of filing histories was refused whole, because 43 histories were out of step with themselves. The
       SEC rebuilds that file every night. ChatGPT's ruling of 22 Dec 2026: a filer whose history is out of step in one of the
       three ways that were seen (a part that is missing or not named; a part with another number of filings than the history
       says; an accession twice) is left out as a filer, counted by its cause and written to research_sec_histories; at most
       one filer in 5,000 of all that the file has; anything else that is wrong with a history still refuses the file. Every
       named issuer gets one of four words there: absent, quarantined, whole_without_a_form, whole_with_forms, and the four
       add up. The log says how many forms 3, 4 and 5 belong to issuers without a usable history, prints its counts also when
       the file is refused, the 8-K apart from the 8-K/A, those without items and without a day of report, and calls a scan
       that was cut short partial. A value has at most 24 digits before the point (NUMERIC(28,4)). Parser 3.

WHY
Owner, 22 Dec 2026 10:20 Riyadh: focus on choosing the right opportunity by the rules of proven investors. Six published
rules need what a company had reported by a past date. config/research_published_rules_coverage_v1.json (study Y, stage 0)
registers how that is measured before anything is counted. This script only fetches; it judges nothing.

WHAT IT READS (sec.gov, public, one file at a time)
  fsds     the Financial Statement Data Sets, one ZIP a quarter: sub.txt, tag.txt, pre.txt, num.txt. The SEC documents 2009 Q1 as
           column headings without a row; it is read as that and recorded.
  form345  the Insider Transactions Data Sets, one ZIP a quarter: SUBMISSION, REPORTINGOWNER and the two tables of securities
           without derivatives
  submissions  the bulk file of every filer's filing history, once, after all quarters of the other two are recorded: the
           acceptance time of the forms that an issuer is proven by, its covers, and the forms that begin and end a listing. Its
           present names, symbols and codes are not read.
The access rules are the SEC's: the declared contact of TFB_SEC_USER_AGENT, a pause between requests, and a stop at the
first refusal. A file counts only when its length is the one the server named, no member is there twice, every member passes
its own checksum and the tables have the documented columns.

WHAT IT KEEPS (private tables, append only)
  research_sec_files     one row a file, written last: address, day, size, SHA-256, every member with its size and checksum, their
                         header lines and row counts, and the load whose rows belong to it. Rows of a load without this row are
                         never read. Before a recorded file is relied on, its registry, its parser and its rows are counted again.
  research_sec_filings   every row of sub, the fields that the registry uses
  research_sec_facts     the rows of num for the registry's tags, of the consolidated company; for a share count also those of
                         a class of stock, of a part of equity, or of both
  research_sec_lines     the balance sheet and the cash flow statement of each filing, and the statement of equity of an annual one,
                         as printed, line by line with its sign; and beside them every value of their tags with its whole key:
                         taxonomy, date, quarters, unit, segment. No value is chosen here. Of the statement of equity: the share
                         counts and the registry's tags, whole and by component.
  research_sec_tags      what the SEC says of each tag kept above: standard or the filer's own, point in time or duration, debit or
                         credit
  research_sec_symbols   issuer number, symbol, filing day, owners and security titles of each Form 3, 4 and 5; what cannot be read is
                         kept as filed and counted
  research_sec_accessions  form, filing day, acceptance time as printed, file number and first document by accession: of the issuers
                         that the two sets name, and of every other filer with a report or a listing form (named_by "history").
                         1.1.0: also what the history says an 8-K is about (its items; 2.02 is the release of results) and the day
                         it reports, for the study of results that comes later: this file is read once, and changes every night.
                         Study Y does not use the two, and a history without them is as good as before
WHAT THE FILES HAVE THAT THEIR DOCUMENTATION DOES NOT (1.1.0, from the run without recording of 22 December 2026)
  a field with a tab in it, in quotation marks (names of loans in the segments of num); one key of num with two values; lines and
  values of a filing that sub does not have. Each is taken as the paragraphs at its place say, counted by file, and shown in the log.

A quarter that is already there is not fetched again; --again fetches it and says whether the bytes are the same. The bulk file
changes every night: the one that was recorded first stays the one that counts, bound to the quarters and the issuers it was
read for. A file that does not pass is left out and named, and the run goes on to the next; it then ends with 1.

ACCEPTANCE TIME. The bulk file's times end in Z, and some of the older ones are New York's all the same. They are kept as
printed. The audit settles what depends on it by the filing's own header, and never here.

The log holds counts, quarters and digests only: no company, no symbol, no value.
GATE: TFB_PUBLISHED_RULES_COVERAGE must be on (the owner's repository Variable; off by default). Nothing live reads any of this.

CLI: [--sets fsds,form345,submissions] [--from 2009q1] [--to 2026q3] [--limit N] [--again] [--write]
Exit: 0 done or off, 1 stopped or a file is missing, 2 configuration missing.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import io
import json
import os
import re
import resource
import tempfile
import time
import traceback
import unicodedata
import urllib.error
import urllib.request
import uuid
import zipfile
import zlib
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Collection, Dict, Iterator, List, Optional, Sequence, Set, Tuple

import archive_market_series as ams   # noqa: E402  same folder: the BigQuery session
import archive_symbol_deep as asd     # noqa: E402  same folder: tables and loads

__version__ = "1.2.0"
PARSER = "3"                              # what is kept, and how; another one needs new loads

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "config" / "research_published_rules_coverage_v1.json"
UTC = _dt.timezone.utc
PAUSE = 1.0                               # seconds between two requests; the SEC allows ten requests a second
LONGEST = 1800                            # seconds that one file may take
BATCH, HEAVY = 50_000, 24_000_000        # rows, or about that many characters, of one load
ONCE = "once"                             # the quarter of the bulk file: there is one
FIRST = {"fsds": "2009q1", "form345": "2008q4", "submissions": ONCE}
LAST = "2026q3"
NO_ROWS = {("fsds", "2009q1")}            # the SEC's documentation: column headings only
FAMILY = ("10-K", "10-K405", "10-KT", "10-Q", "10-QT", "10-K/A", "10-KT/A", "10-Q/A", "10-QT/A")
ANNUAL = {f for f in FAMILY if f.startswith("10-K")}
STOCK_AXES = re.compile(r"^(?:(?:Statement)?(?:ClassOfStock|EquityComponents)=[^;]+(?:;|$))+$")      # a class of stock, a part of equity, or both

_S, _I = "STRING", "INTEGER"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_LOAD = [_f("load_id", _S, "REQUIRED", "the load; its row in research_sec_files makes it count"), _f("quarter", _S, "REQUIRED", "the file's quarter, 2012q1")]
TABLES: Dict[str, Tuple[List[Dict[str, str]], Optional[str], List[str], str]] = {
    "research_sec_files": ([
        _f("set_name", _S, "REQUIRED", "fsds, form345 or submissions"), *_LOAD, _f("url", _S, "REQUIRED", "the address"),
        _f("retrieved_at", "TIMESTAMP", "REQUIRED", "when the file had arrived (UTC)"), _f("bytes_n", _I, "REQUIRED", "its size"),
        _f("sha256", _S, "REQUIRED", "its SHA-256"), _f("members", _S, "REQUIRED", "JSON: member -> size, checksum, header line, rows read"),
        _f("kept", _S, "REQUIRED", "JSON: table -> rows loaded"), _f("registry_sha256", _S, "REQUIRED", "the registry whose tags and words were kept"),
        _f("script_version", _S, "REQUIRED", "version of this script"), _f("parser_version", _S, "REQUIRED", "what is kept, and how"), _f("run_id", _S, "NULLABLE", "the workflow run"),
    ], None, ["set_name", "quarter"], "Study Y: one row a file of the SEC, written after its rows (research_sec_sets.py); append-only"),
    "research_sec_filings": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("cik", _I, "REQUIRED", "the issuer's number"), _f("name", _S, "NULLABLE", "the filer's name"),
        _f("former", _S, "NULLABLE", "its former name"), _f("changed", _S, "NULLABLE", "the day the name changed"), _f("sic", _I, "NULLABLE", "industry code at the filing"),
        _f("form", _S, "REQUIRED", "the form"), _f("period", _S, "NULLABLE", "balance sheet date, rounded to a month end"), _f("fy", _S, "NULLABLE", "fiscal year"),
        _f("fp", _S, "NULLABLE", "fiscal period"), _f("fye", _S, "NULLABLE", "fiscal year end, mmdd"), _f("filed", "DATE", "REQUIRED", "official filing date"),
        _f("accepted", _S, "REQUIRED", "acceptance time, New York, as printed"), _f("instance", _S, "NULLABLE", "the instance file"),
        _f("nciks", _I, "NULLABLE", "registrants in the filing"),
    ], None, ["cik", "adsh"], "Study Y: the filings of the Financial Statement Data Sets; append-only"),
    "research_sec_facts": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("tag", _S, "REQUIRED", "the tag"), _f("version", _S, "REQUIRED", "its taxonomy"),
        _f("ddate", _S, "REQUIRED", "end of the period, rounded to a month end"), _f("qtrs", _I, "REQUIRED", "quarters covered; 0 is a point in time"),
        _f("uom", _S, "REQUIRED", "the unit"), _f("segments", _S, "NULLABLE", "the class of stock or the part of equity, for a share count"),
        _f("value", "NUMERIC", "NULLABLE", "as filed"),
    ], None, ["adsh", "tag"], "Study Y: the registry's items as filed; append-only"),
    "research_sec_lines": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("stmt", _S, "REQUIRED", "BS, CF or, of an annual report, EQ"),
        _f("report", _I, "REQUIRED", "the report's place in the filing"), _f("lines_n", _I, "REQUIRED", "lines it shows"),
        _f("lines", _S, "REQUIRED", "JSON, a list a line: [place, tag, taxonomy or 'own', printed label, 1 when in brackets, 1 when the label turns the sign]"),
        _f("facts_n", _I, "REQUIRED", "values of these tags"),
        _f("facts", _S, "REQUIRED", "JSON, a list a value: [tag, taxonomy or 'own', ddate, quarters, unit, segments or null, value or null]"),
    ], None, ["adsh"], "Study Y: what the balance sheet, the cash flow statement and the statement of equity show; append-only"),
    "research_sec_tags": ([
        *_LOAD, _f("tag", _S, "REQUIRED", "the tag"), _f("version", _S, "REQUIRED", "its taxonomy, or the accession of the filing that made it"),
        _f("custom", _S, "NULLABLE", "1: the filer's own"), _f("abstract", _S, "NULLABLE", "1: no value"), _f("datatype", _S, "NULLABLE", "monetary, shares, ..."),
        _f("iord", _S, "NULLABLE", "I point in time, D duration"), _f("crdr", _S, "NULLABLE", "C credit, D debit"), _f("tlabel", _S, "NULLABLE", "its standard label"),
    ], None, ["tag"], "Study Y: what the SEC says of each tag that is kept; append-only"),
    "research_sec_symbols": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("filed", "DATE", "REQUIRED", "filing day"), _f("form", _S, "REQUIRED", "3, 4 or 5, with /A"),
        _f("cik", _I, "REQUIRED", "the issuer's number"), _f("name", _S, "NULLABLE", "the issuer's name"), _f("symbol", _S, "NULLABLE", "its symbol as filed"),
        _f("original", "DATE", "NULLABLE", "for an amended form: the filing day of its original"), _f("original_as_filed", _S, "NULLABLE", "the same as filed"),
        _f("owners", _S, "REQUIRED", "JSON: the numbers of the reporting owners; one that is no number as filed"), _f("owners_unclear", _I, "REQUIRED", "how many are none"),
        _f("titles", _S, "REQUIRED", "JSON: the titles of the securities without derivatives"),
    ], None, ["cik", "symbol"], "Study Y: who an issuer said it was, by symbol and day; append-only"),
    "research_sec_accessions": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("cik", _I, "REQUIRED", "the issuer's number"), _f("form", _S, "REQUIRED", "the form"),
        _f("filed", "DATE", "REQUIRED", "official filing date"), _f("accepted", _S, "REQUIRED", "acceptance time as printed"),
        _f("file_number", _S, "NULLABLE", "the SEC's number of the registration"), _f("document", _S, "NULLABLE", "the first document"),
        _f("items", _S, "NULLABLE", "of an 8-K: its items as the history prints them, a comma between them; NULL when it does not say"),
        _f("report_date", _S, "NULLABLE", "the day of report as the history prints it; NULL when it does not say"),
        _f("named_by", _S, "REQUIRED", "sets: the issuer is in one of the two sets; history: only its filing history names it"),
    ], None, ["cik", "form"], "Study Y: when a form was accepted, and the forms that begin and end a listing; append-only"),
    "research_sec_histories": ([
        *_LOAD, _f("cik", _I, "REQUIRED", "the filer's number"),
        _f("status", _S, "REQUIRED", "absent: the file has no history of it; quarantined: its history is out of step with itself and none of its rows is kept; "
                                     "whole_without_a_form; whole_with_forms: a kept form since the first day"),
        _f("cause", _S, "NULLABLE", "of a quarantined history: which of the three ways"),
        _f("named_by", _S, "REQUIRED", "sets: the issuer is in one of the two sets; history: a quarantined filer that the sets do not name"),
    ], None, ["cik"], "Study Y: what the bulk file's history of each named issuer was worth in this load, and every filer that was left out; append-only"),
}
FSDS_SCHEMA = {                                        # the documentation of the Financial Statement Data Sets, December 2024
    "sub.txt": ("adsh cik name sic countryba stprba cityba zipba bas1 bas2 baph countryma stprma cityma zipma mas1 mas2 countryinc stprinc ein former changed afs wksi "
                "fye form period fy fp filed accepted prevrpt detail instance nciks aciks").split(),
    "tag.txt": "tag version custom abstract datatype iord crdr tlabel doc".split(),
    "pre.txt": "adsh report line stmt inpth rfile tag version plabel negating".split(),
    "num.txt": "adsh tag version ddate qtrs uom segments coreg value footnote".split(),
}
FORM_SCHEMA = ("ACCESSION_NUMBER FILING_DATE PERIOD_OF_REPORT DATE_OF_ORIG_SUB NO_SECURITIES_OWNED NOT_SUBJECT_SEC16 FORM3_HOLDINGS_REPORTED FORM4_TRANS_REPORTED "
               "DOCUMENT_TYPE ISSUERCIK ISSUERNAME ISSUERTRADINGSYMBOL REMARKS").split()
WORDS = {"name", "former", "plabel", "tlabel", "ISSUERNAME", "ISSUERTRADINGSYMBOL", "SECURITY_TITLE", "RPTOWNERCIK", "DATE_OF_ORIG_SUB"}      # as people wrote them
OF_SET = {"fsds": ("research_sec_filings", "research_sec_facts", "research_sec_lines", "research_sec_tags"), "form345": ("research_sec_symbols",),
          "submissions": ("research_sec_accessions", "research_sec_histories")}
NEEDED = {
    "sub.txt": ("adsh", "cik", "name", "sic", "former", "changed", "fye", "form", "period", "fy", "fp", "filed", "accepted", "instance", "nciks"),
    "tag.txt": ("tag", "version", "custom", "abstract", "datatype", "iord", "crdr", "tlabel"),
    "pre.txt": ("adsh", "report", "line", "stmt", "inpth", "tag", "version", "plabel", "negating"),
    "num.txt": ("adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value"),
    "SUBMISSION.tsv": ("ACCESSION_NUMBER", "FILING_DATE", "DATE_OF_ORIG_SUB", "DOCUMENT_TYPE", "ISSUERCIK", "ISSUERNAME", "ISSUERTRADINGSYMBOL"),
    "REPORTINGOWNER.tsv": ("ACCESSION_NUMBER", "RPTOWNERCIK"),
    "NONDERIV_TRANS.tsv": ("ACCESSION_NUMBER", "SECURITY_TITLE"),
    "NONDERIV_HOLDING.tsv": ("ACCESSION_NUMBER", "SECURITY_TITLE"),
}
MEMBERS = {"fsds": ("sub.txt", "tag.txt", "pre.txt", "num.txt"), "form345": ("SUBMISSION.tsv", "REPORTINGOWNER.tsv", "NONDERIV_TRANS.tsv", "NONDERIV_HOLDING.tsv")}
BULK = "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip"
SINCE = "2008-10-01"
_A = lambda *forms: {f + tail for f in forms for tail in ("", "/A")}  # noqa: E731
LISTING = _A("25", "25-NSE", "8-A12B", "8-K12B")
REPORTS = set(FAMILY) | _A("20-F", "40-F", "8-K")                         # each has a cover
KEPT_FORMS = _A("3", "4", "5", "15-12B", "15-12G", "15-15D", "8-A12G", "8-K12G3") | LISTING | REPORTS


class Stop(RuntimeError):
    pass


class Refused(Stop):
    """The SEC said no: nothing else is asked in this run."""


def _out(msg: str) -> None:
    print(f"[research_sec_sets v{__version__}] {msg}", flush=True)


def enabled() -> bool:
    return (os.environ.get("TFB_PUBLISHED_RULES_COVERAGE") or "off").strip().lower() in ("on", "1", "true", "yes")


def load_registry(path: Path = REGISTRY) -> Tuple[Dict[str, Any], str]:
    raw = path.read_bytes()
    return json.loads(raw.decode("utf-8")), hashlib.sha256(raw).hexdigest()


def tags_of(reg: Dict[str, Any]) -> Tuple[Set[str], Set[str]]:
    """(every tag that an item, its other way or its parts name; those that count shares). A tag is a word of capitals and
    small letters without a space, as the taxonomy writes them; 'dei:' is only where it lives."""
    found: Set[str] = set()
    shares: Set[str] = set()
    for name, item in reg["R6_facts"]["items"].items():
        text = " ".join([*item["tags"], str(item.get("else") or "")])
        mine = {t for t in re.findall(r"\b(?:dei:)?([A-Z][A-Za-z]{3,})\b", text) if t in item["tags"] or "dei:" + t in item["tags"] or re.search(r"[a-z][A-Z]", t)}
        found |= mine
        if name in ("shares", "shares_cover", "treasury_shares"):
            shares |= mine
    return found, shares


# --------------------------------------------------------------------- quarters
def quarters(first: str, last: str) -> List[str]:
    for q in (first, last):
        if not re.fullmatch(r"20\d\dq[1-4]", q):
            raise Stop("a quarter is written 2012q1")
    y, n = int(first[:4]), int(first[5])
    out = []
    while f"{y}q{n}" <= last:
        out.append(f"{y}q{n}")
        y, n = (y + 1, 1) if n == 4 else (y, n + 1)
    return out


def addresses(kind: str, quarter: str) -> List[str]:
    """Where the file is. The SEC moved the later files of one set to another folder and left the earlier ones."""
    if kind == "submissions":
        return [BULK]
    if kind == "fsds":
        return [f"https://www.sec.gov/files/dera/data/financial-statement-data-sets/{quarter}.zip"]
    return [f"https://www.sec.gov/files/{folder}/data/insider-transactions-data-sets/{quarter}_form345.zip"
            for folder in ("structureddata", "datastandardsinnovation")]


# --------------------------------------------------------------------- one file
def fetch(url: str, ua: str, opener: Callable[..., Any], into: Any, clock: Callable[[], float] = time.monotonic) -> Optional[Dict[str, Any]]:
    """{bytes_n, sha256} of the file written to `into`, or None when there is no such address (404). Whole or nothing: the
    server must name the length, and exactly that many bytes must come."""
    req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept-Encoding": "identity"})
    began, digest, n = clock(), hashlib.sha256(), 0
    try:
        with opener(req, 120) as resp:
            if getattr(resp, "status", None) != 200:
                raise Refused(f"the SEC answered with status {getattr(resp, 'status', None)}")
            heads = {k.lower(): str(v).strip() for k, v in (getattr(resp, "headers", None) or {}).items()}
            if heads.get("content-encoding", "identity") != "identity" or "content-range" in heads or not heads.get("content-length", "").isdigit():
                raise Stop("a file came without its plain length")
            while True:
                part = resp.read(1 << 20)
                if not part:
                    break
                n += len(part)
                digest.update(part)
                into.write(part)
                if clock() - began > LONGEST:
                    raise Stop("a file took too long")
            if n != int(heads["content-length"]):
                raise Stop("a file came short")
    except urllib.error.HTTPError as exc:
        code = exc.code
        exc.close()
        if code == 404:
            return None
        raise Refused(f"the SEC answered with status {code}") from None
    except urllib.error.URLError:
        raise Stop("the SEC was not reached") from None
    into.flush()
    return {"bytes_n": n, "sha256": digest.hexdigest()}


def inventory(z: zipfile.ZipFile, kind: str) -> Dict[str, Any]:
    """Every member with its size and checksum, by its bare name. The needed ones must be there, and none twice."""
    out: Dict[str, Any] = {}
    for i in z.infolist():
        name = i.filename.rsplit("/", 1)[-1]
        if not name:
            continue
        if name.lower() in {n.lower() for n in out}:
            raise Stop(f"the file has {name} twice")
        out[name] = {"size": i.file_size, "crc": i.CRC}
    for name in MEMBERS[kind]:
        if name not in out:
            raise Stop(f"the file has no {name}")
    return out


def proven(z: zipfile.ZipFile, seen: Dict[str, Any]) -> None:
    """The members that no table was read from: to their ends all the same, which proves their checksums."""
    for i in z.infolist():
        if "header" not in seen.get(i.filename.rsplit("/", 1)[-1], {"header": 1}):
            with z.open(i) as f:
                while f.read(1 << 20):
                    pass


def table(z: zipfile.ZipFile, member: str, seen: Dict[str, Any]) -> Iterator[Dict[str, str]]:
    """The rows of one tab-delimited member, as the registry's columns by name. Its header and number of rows go to `seen`.
    Reading to the end also proves the member's checksum. A row with another number of fields stops the file, but for one of num that has
    a field with a tab in quotation marks (1.1.0): see quoted()."""
    info = next(i for i in z.infolist() if i.filename.rsplit("/", 1)[-1] == member)
    with io.TextIOWrapper(z.open(info), encoding="utf-8", errors="strict", newline="\n") as f:
        head = f.readline().rstrip("\r\n").lstrip("\ufeff")
        names = head.split("\t")
        if member == "SUBMISSION.tsv":
            plain = ["FORM3_HOLDINGS_REPORTED" if n == "FORM3_HOLDING_REPORTED" else n for n in names]           # the SEC's documentation writes it so
            if plain not in (FORM_SCHEMA, FORM_SCHEMA + ["AFF10B5ONE"]):
                raise Stop("SUBMISSION.tsv has neither of the two registered schemas: " + ", ".join(sorted(set(plain) ^ set(FORM_SCHEMA)))[:120])
        elif member in FSDS_SCHEMA and names != FSDS_SCHEMA[member]:
            raise Stop(f"{member} has not its documented columns: " + ", ".join(sorted(set(names) ^ set(FSDS_SCHEMA[member])))[:120])
        where = {}
        for c in NEEDED[member]:
            if names.count(c) != 1:
                raise Stop(f"{member} has no column {c}, or two")
            where[c] = names.index(c)
        note = seen[member]
        note.update(header=head, rows=0)
        for line in f:
            line = line.rstrip("\r\n")
            if member == "num.txt" and '"' in line:
                cells = quoted(line)
                note["rows_with_a_quoted_field"] = note.get("rows_with_a_quoted_field", 0) + 1
            else:
                cells = line.split("\t")
            if len(cells) != len(names):
                raise Stop(f"a row of {member} has {len(cells)} fields, not {len(names)}")
            note["rows"] += 1
            row = {c: cells[i] for c, i in where.items()}
            for c, v in row.items():
                if c not in WORDS and v != v.strip():
                    raise Stop(f"{member} has a {c} with a space around it")
            if not ACCESSION.fullmatch(row.get("adsh", row.get("ACCESSION_NUMBER", "0000000000-00-000000"))):
                raise Stop(f"{member} has an accession number that is none")
            yield row


def quoted(line: str) -> List[str]:
    """A row of num that has a field in quotation marks. The SEC's writer puts them round a field that had a tab or a quotation mark in it, and
    doubles the marks inside. Read on sec.gov on 22 December 2026, in 23 quarters: 97,066 rows with a mark, 329 of them with a tab inside, and
    each can be read so. The row is taken only when it can be read in this one way to its end: ten fields, each of them whole
    in marks or without any, and those before the footnote of their documented form, but for `segments` and `coreg`, which are names.
    Everything else stops the file: a tab without the marks, two rows in one line, one row in two."""
    m = QUOTED.fullmatch(line)
    cells = [c[1:-1].replace('""', '"') if c[:1] == '"' else c for c in m.groups()] if m else []
    if not cells or not all(f.fullmatch(c) for f, c in zip(NUM_FORM, cells)):
        raise Stop("a row of num.txt with quotation marks that cannot be read as documented")
    return cells


def is_one(word: str, words: Collection[str], what: str) -> bool:
    """Whether a form or a statement is one of those that are kept. The same word in another spelling is not passed over."""
    if word in words:
        return True
    if word.strip().upper() in words:
        raise Stop(f"a {what} that is written another way")
    return False


def _int(v: str) -> Optional[int]:
    return int(v) if re.fullmatch(r"[0-9]{1,15}", v or "") else None


ACCESSION = re.compile(r"[0-9]{10}-[0-9]{2}-[0-9]{6}")
MOST_LOST = 200                                                             # one filing in so many may be missing from sub.txt
A_SHARE = ("CommonStockDividendsPerShareDeclared", "CommonStockDividendsPerShareCashPaid")                    # nobody documents their unit: counted in the log
VALUE = re.compile(r"-?[0-9]{1,24}(?:\.[0-9]{1,4})?")                        # as the SEC documents it, NUMERIC(28,4): 24 digits before the point, four after
OUT_OF_STEP = ("without one of its parts, or with another", "a part with another number of filings than it says", "an accession twice")       # a filer is left out for these, and for nothing else
HISTORY = re.compile(r"CIK([0-9]{10})(?:-submissions-[0-9]{3})?\.json")      # a member of the bulk file that is a filing history, or a part of one: this spelling and no other


def like_a_history(name: str) -> bool:
    """A member that may be a history or a part under another spelling: 'cik...', ' CIK...', digits of another script, or any other JSON
    file. It is not passed over as something else, because it may be the part that a history lacks (ChatGPT, on 3685c838)."""
    plain = unicodedata.normalize("NFKC", name).strip().casefold()
    return plain.startswith("cik") or plain.endswith(".json")
MOST_BROKEN = 5000                                                          # one filer in so many, of all that the bulk file has, may be left out
NUM_FORM = tuple(re.compile(p, re.S) for p in (ACCESSION.pattern, r"[A-Za-z][A-Za-z0-9_.\-]*", r"\S+", r"[0-9]{8}", r"[0-9]{1,8}", r"\S+", r".*", r".*",
                                               f"(?:{VALUE.pattern})?"))     # the columns of num before the footnote
QUOTED = re.compile("\t".join([r'("(?:[^"]|"")*"|[^"\t]*)'] * 10))          # ten fields, each of them whole in quotation marks or without any


def _count(v: str) -> int:
    n = _int(v)
    if n is None:
        raise Stop("a place or a number of quarters that is no whole number")
    return n


def _exact(v: Any) -> int:
    """A whole number as JSON gives it, or its digits in quotes; nothing that would have to be rounded."""
    if type(v) is int and v >= 0:
        return v
    if isinstance(v, str) and _int(v) is not None:
        return int(v)
    raise Stop("a number that is not whole")


def _day(v: str) -> str:
    """20120229, or 29-FEB-2012, as 2012-02-29. Another text stops."""
    try:
        if re.fullmatch(r"\d{8}", v):
            return _dt.datetime.strptime(v, "%Y%m%d").date().isoformat()
        return _dt.datetime.strptime(v.title(), "%d-%b-%Y").date().isoformat()
    except ValueError:
        raise Stop("a day that cannot be read") from None


def _json(v: Any) -> str:
    return json.dumps(v, ensure_ascii=False, separators=(",", ":"))


def read_fsds(z: zipfile.ZipFile, tags: Set[str], shares: Set[str], seen: Dict[str, Any]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """(table, row) of one quarter: every filing; the facts, statements and tags of the forms of the registry."""
    form: Dict[str, str] = {}
    known: Set[str] = set()
    for r in table(z, "sub.txt", seen):
        if r["adsh"] in known or not _int(r["cik"]):
            raise Stop("a filing twice, or without an issuer")
        known.add(r["adsh"])
        if is_one(r["form"], FAMILY, "form"):
            form[r["adsh"]] = r["form"]
        yield "research_sec_filings", {
            "adsh": r["adsh"], "cik": _int(r["cik"]), "name": r["name"] or None, "former": r["former"] or None, "changed": r["changed"] or None,
            "sic": _int(r["sic"]), "form": r["form"], "period": r["period"] or None, "fy": r["fy"] or None, "fp": r["fp"] or None, "fye": r["fye"] or None,
            "filed": _day(r["filed"]), "accepted": r["accepted"], "instance": r["instance"] or None, "nciks": _int(r["nciks"])}
    own = lambda version, adsh: "own" if version == adsh else version  # noqa: E731
    printed: Dict[Tuple[str, str, int], List[List[Any]]] = {}
    places: Set[Tuple[str, int, int]] = set()                               # the documented key of pre: one row a place, whatever its statement
    wanted: Dict[Tuple[str, str, str], bool] = {}                           # shown by a filing: True when only by its statement of equity
    lost: Dict[str, Dict[str, int]] = {"pre.txt": {}, "num.txt": {}}        # filings with lines or values that sub.txt does not have: nobody says whose they are
    for r in table(z, "pre.txt", seen):
        adsh, stmt = r["adsh"], r["stmt"]
        report, at = _count(r["report"]), _count(r["line"])
        place = (adsh, report, at)
        if place in places:
            raise Stop("a line twice in one report")
        places.add(place)
        if adsh not in known:
            lost["pre.txt"][adsh] = lost["pre.txt"].get(adsh, 0) + 1
            continue
        if is_one(stmt, ("BS", "CF", "EQ"), "statement") and adsh in form and (stmt != "EQ" or form[adsh] in ANNUAL):
            printed.setdefault((adsh, stmt, report), []).append(
                [at, r["tag"], own(r["version"], adsh), r["plabel"], int(r["inpth"] == "1"), int(r["negating"] == "1")])
            key = (adsh, r["tag"], r["version"])
            wanted[key] = stmt == "EQ" and wanted.get(key, True)
    del places
    values: Dict[Tuple[str, str, str], List[List[Any]]] = {}
    keys: Dict[Tuple[Any, ...], Set[Any]] = {}
    twice, units = {"values_twice_the_same": 0, "values_twice_and_different": 0}, {}
    for r in table(z, "num.txt", seen):
        adsh, tag, version, segments, qtrs, value = r["adsh"], r["tag"], r["version"], r["segments"], _count(r["qtrs"]), r["value"] or None
        if value is not None and not VALUE.fullmatch(value):
            raise Stop("a value that is no number as documented")
        if adsh not in known:
            lost["num.txt"][adsh] = lost["num.txt"].get(adsh, 0) + 1
            continue
        if adsh not in form or r["coreg"]:
            continue
        item = tag in tags and (not segments or tag in shares and STOCK_AXES.match(segments))
        equity = form[adsh] in ANNUAL and (r["uom"] == "shares" or tag in tags) and (not segments or STOCK_AXES.match(segments))
        only = wanted.get((adsh, tag, version))
        shown = only is not None and (equity or not segments and not only)
        if not item and not shown:
            continue
        if tag in A_SHARE and not segments:
            units[r["uom"]] = units.get(r["uom"], 0) + 1                    # as filed: for the private table, not for the log
        key = (adsh, tag, version, r["ddate"], qtrs, r["uom"], segments)
        before = keys.setdefault(key, set())
        said = None if value is None else Decimal(value)
        if before:                                                            # 1.1.0: the same number once more is one; another one is kept beside it, and is ambiguous
            twice["values_twice_the_same" if said in before else "values_twice_and_different"] += 1
            if said in before:
                continue
        before.add(said)
        if shown:
            values.setdefault((adsh, tag, own(version, adsh)), []).append([tag, own(version, adsh), r["ddate"], qtrs, r["uom"], segments or None, value])
        if item:
            yield "research_sec_facts", {"adsh": adsh, "tag": tag, "version": version, "ddate": r["ddate"], "qtrs": qtrs, "uom": r["uom"], "segments": segments or None, "value": value}
    del keys
    for (adsh, stmt, report), lines in sorted(printed.items()):
        lines.sort()
        facts = sorted((v for t, w in {(ln[1], ln[2]) for ln in lines} for v in values.get((adsh, t, w), ()) if stmt == "EQ" and (v[4] == "shares" or t in tags) or stmt != "EQ" and not v[5]),
                       key=lambda v: [str(q) for q in v])
        yield "research_sec_lines", {"adsh": adsh, "stmt": stmt, "report": report, "lines_n": len(lines), "lines": _json(lines), "facts_n": len(facts), "facts": _json(facts)}
    used, told = {(t, v) for _a, t, v in wanted}, set()
    for r in table(z, "tag.txt", seen):
        key2 = (r["tag"], r["version"])
        if key2 in used or r["tag"] in tags:
            if key2 in told:
                raise Stop("a tag twice")
            told.add(key2)
            yield "research_sec_tags", {**{k: r[k] or None for k in ("custom", "abstract", "datatype", "iord", "crdr", "tlabel")}, "tag": r["tag"], "version": r["version"]}
    seen["tag.txt"]["not_described"] = len(used - told)
    seen["num.txt"].update(twice, dividends_a_share=dict(sorted(units.items())))
    seen["sub.txt"]["filings_it_does_not_have"] = {a: [lost[m].get(a, 0) for m in ("pre.txt", "num.txt")] for a in sorted({*lost["pre.txt"], *lost["num.txt"]})}
    missing = len(seen["sub.txt"]["filings_it_does_not_have"])
    if MOST_LOST * missing > len(known):
        raise Stop(f"lines and values of {missing} filings that sub.txt does not have, beside {len(known)} that it has")


def read_form345(z: zipfile.ZipFile, seen: Dict[str, Any]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    titles: Dict[str, Set[str]] = {}
    owners: Dict[str, Set[Any]] = {}
    for r in table(z, "REPORTINGOWNER.tsv", seen):                          # an owner whose number cannot be read is an owner all the same
        n = _int(r["RPTOWNERCIK"].strip())
        owners.setdefault(r["ACCESSION_NUMBER"], set()).add(n if n else r["RPTOWNERCIK"])
    for member in MEMBERS["form345"][2:]:
        for r in table(z, member, seen):
            titles.setdefault(r["ACCESSION_NUMBER"], set())
            if r["SECURITY_TITLE"].strip():
                titles[r["ACCESSION_NUMBER"]].add(r["SECURITY_TITLE"].strip())
    known: Set[str] = set()
    for r in table(z, "SUBMISSION.tsv", seen):
        adsh, was = r["ACCESSION_NUMBER"], r["DATE_OF_ORIG_SUB"].strip()
        if adsh in known or not _int(r["ISSUERCIK"]) or r["DOCUMENT_TYPE"] not in ("3", "4", "5", "3/A", "4/A", "5/A"):
            raise Stop("a form twice, none of the forms 3, 4 and 5, or without an issuer")
        known.add(adsh)
        try:
            original = _day(was) if was else None
        except Stop:
            original = None
        mine = owners.get(adsh, set())
        unclear = sorted(o for o in mine if isinstance(o, str))
        yield "research_sec_symbols", {
            "adsh": adsh, "filed": _day(r["FILING_DATE"]), "form": r["DOCUMENT_TYPE"], "cik": _int(r["ISSUERCIK"]), "name": r["ISSUERNAME"] or None,
            "symbol": r["ISSUERTRADINGSYMBOL"].strip() or None, "original": original, "original_as_filed": was or None,
            "owners": _json([*sorted(o for o in mine if isinstance(o, int)), *unclear]), "owners_unclear": len(unclear), "titles": _json(sorted(titles.get(adsh, ())))}
    seen["SUBMISSION.tsv"]["without_an_owner"] = len(known - set(owners))
    if (set(owners) | set(titles)) - known:
        raise Stop("an owner or a security of a form that SUBMISSION.tsv does not have")


def _once(raw: bytes) -> Any:
    """A history as JSON in which no key is there twice: of two values under one key nobody knows which one counts."""
    def pairs(items: List[Tuple[str, Any]]) -> Dict[str, Any]:
        if len({k for k, _v in items}) != len(items):
            raise Stop("a key twice")
        return dict(items)
    return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs)


def status_line(cik: int, status: str, cause: Optional[str], named_by: str) -> str:
    return f"{cik} {status} {cause or ''} {named_by}"


def bulk_said(note: Dict[str, Any]) -> str:
    """The counts of the bulk file for the log, also of a file that is refused. No filer is named."""
    left = " (" + "; ".join(f"{k} {v}" for k, v in sorted(note["quarantined_by_cause"].items())) + ")" if note["quarantined_by_cause"] else ""
    keys = ("issuers_asked", "issuers_absent", "issuers_quarantined", "issuers_without_a_form", "issuers_with_a_form", "others_kept", "eight_k", "eight_k_a", "eight_k_results",
            "eight_k_without_items", "eight_k_without_report_date", "forms345_without_a_history", "their_amendments")
    return f", filers {note['filers']}, quarantined {note['quarantined']}{left}" + "".join(f", {k} {note[k]}" for k in keys) + f", scan {note['scan']}"


def read_submissions(z: zipfile.ZipFile, issuers: Set[int], seen: Dict[str, Any], forms: Optional[Dict[int, List[int]]] = None) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """The kept forms since SINCE of the named issuers, and of every other filer that has a report or a listing form. Every
    history is read, also one that is then left out: its own number, lists of one length, every part it names with as many
    filings as it says, no accession twice. A filer whose history is out of step with itself in one of the three ways of
    OUT_OF_STEP is left out whole: no row of it is kept, it is counted by the first of them, after every part that is there
    was checked, and it gets a row in research_sec_histories. Anything else that is wrong with a history, and more than one
    filer in MOST_BROKEN left out, and the file is not used. forms: issuer -> forms 3, 4 and 5 and their amendments in the
    quarterly sets, for the count of those whose issuer has no usable history."""
    files: Dict[int, List[str]] = {}
    digest, names = hashlib.sha256(), set()
    note = seen["submissions"]
    note.update(members=0, other_members=0, filers=0, quarantined=0, quarantined_by_cause={},
                issuers_asked=len(issuers), issuers_absent=0, issuers_quarantined=0, issuers_without_a_form=0, issuers_with_a_form=0, others_kept=0, rows=0,
                eight_k=0, eight_k_a=0, eight_k_results=0, eight_k_without_items=0, eight_k_without_report_date=0, forms345_without_a_history=0, their_amendments=0, scan="partial")
    wrong: Dict[str, int] = {}
    said_of: List[str] = []                                                    # what research_sec_histories gets, line by line, for its digest
    need = ("accessionNumber", "filingDate", "acceptanceDateTime", "form", "fileNumber", "primaryDocument")

    def without(cik: int) -> None:
        """The forms 3, 4 and 5 of an issuer that has no usable history: nothing says when they were accepted."""
        n, amended = (forms or {}).get(cik, (0, 0))
        note["forms345_without_a_history"] += n
        note["their_amendments"] += amended

    def told(lists: Dict[str, Any], name_: str, n: int) -> List[Optional[str]]:
        """A column that nothing depends on: each cell as printed, or nothing where it is no text; nothing at all when the list is not there or
        has another length, because then nobody knows which cell is whose."""
        col = lists.get(name_)
        return [v if type(v) is str else None for v in col] if type(col) is list and len(col) == n else [None] * n
    def word(cik: int, status: str, cause: Optional[str], named_by: str) -> Tuple[str, Dict[str, Any]]:
        said_of.append(status_line(cik, status, cause, named_by))
        return "research_sec_histories", {"cik": cik, "status": status, "cause": cause, "named_by": named_by}
    try:
        for i in sorted(z.infolist(), key=lambda q: q.filename):               # what the file has, before anything is read from it
            name = i.filename.rsplit("/", 1)[-1]
            if name in names:
                raise Stop("the file has a member twice")
            names.add(name)
            digest.update(f"{name} {i.file_size} {i.CRC}\n".encode())
            m = HISTORY.fullmatch(name)
            if m:
                files.setdefault(int(m.group(1)), []).append(i.filename)
            elif like_a_history(name):
                raise Stop("a filing history under a name of another kind")     # nobody knows whose part it is
            else:
                note["other_members"] += 1
                z.read(i)
            note["members"] = len(names)
        absent = issuers - set(files)
        note.update(inventory_sha256=digest.hexdigest(), filers=len(files), issuers_absent=len(absent))
        for cik in sorted(files):
            body = {n.rsplit("/", 1)[-1]: z.read(n) for n in files[cik]}
            rows: List[Tuple[str, ...]] = []
            cause: Optional[str] = None
            try:
                first = _once(body.pop(f"CIK{cik:010d}.json"))
                if _exact(first["cik"]) != cik:
                    raise Stop("under another filer's number")
                parts = first["filings"]["files"]
                if type(parts) is not list:
                    raise Stop("lists that are none")
                own = re.compile(rf"CIK{cik:010d}-submissions-[0-9]{{3}}\.json")
                if any(type(x) is not dict or type(x.get("name")) is not str or not own.fullmatch(x["name"]) for x in parts):
                    raise Stop("a part under a name that is not its filer's")   # no name, a number, or another filer's: not one of the three ways
                said = {x["name"]: _exact(x["filingCount"]) for x in parts}
                if len(said) != len(parts):
                    raise Stop("a part named twice")
                if set(said) != set(body):
                    cause = OUT_OF_STEP[0]
                for name, lists in [("", first["filings"]["recent"]), *((n, _once(b)) for n, b in sorted(body.items()))]:      # every part that is there
                    cols = [lists[c] for c in need]
                    if any(type(c) is not list for c in cols) or any(v is not None and type(v) is not str for c in cols for v in c):
                        raise Stop("lists that are none")
                    if len({len(c) for c in cols}) != 1:
                        raise Stop("lists of different length")
                    if name in said and len(cols[0]) != said[name]:
                        cause = cause or OUT_OF_STEP[1]
                    rows += zip(*cols, told(lists, "items", len(cols[0])), told(lists, "reportDate", len(cols[0])))
                if len({r[0] for r in rows}) != len(rows):
                    cause = cause or OUT_OF_STEP[2]
                days = [_dt.date.fromisoformat(r[1]).isoformat() for r in rows]
                if not all(ACCESSION.fullmatch(r[0] or "") and r[3] and r[3] == r[3].strip() for r in rows):
                    raise Stop("a filing without its accession or its form")
                if any(is_one(r[3], KEPT_FORMS, "form") and not str(r[2] or "").strip() for r, d in zip(rows, days) if d >= SINCE):
                    raise Stop("a kept form without an acceptance time")
            except Stop as why:
                wrong[str(why)] = wrong.get(str(why), 0) + 1
                continue
            except (KeyError, TypeError, ValueError):
                wrong["not readable"] = wrong.get("not readable", 0) + 1
                continue
            mine = cik in issuers
            if cause:                                                           # the filer is left out, and it is said that it was
                note["quarantined"] += 1
                note["quarantined_by_cause"][cause] = note["quarantined_by_cause"].get(cause, 0) + 1
                note["issuers_quarantined"] += int(mine)
                without(cik)                                                    # only an issuer of the sets has forms in them
                yield word(cik, "quarantined", cause, "sets" if mine else "history")
                continue
            note["rows"] += len(rows)
            has = any(r[3] in KEPT_FORMS and d >= SINCE for r, d in zip(rows, days))
            if mine:
                note["issuers_with_a_form" if has else "issuers_without_a_form"] += 1
                yield word(cik, "whole_with_forms" if has else "whole_without_a_form", None, "sets")
            if not mine and not any(r[3] in LISTING | REPORTS and d >= SINCE for r, d in zip(rows, days)):
                continue
            note["others_kept"] += int(not mine)
            for (adsh, _filed, accepted, form, number, document, items, reported), day in zip(rows, days):
                if form in KEPT_FORMS and day >= SINCE:
                    if form in ("8-K", "8-K/A"):
                        note["eight_k" if form == "8-K" else "eight_k_a"] += 1
                        note["eight_k_results"] += int("2.02" in re.split(r"[,;\s]+", items or ""))
                        note["eight_k_without_items"] += int(not items)
                        note["eight_k_without_report_date"] += int(not reported)
                    yield "research_sec_accessions", {"adsh": adsh, "cik": cik, "form": form, "filed": day, "accepted": accepted, "file_number": number or None,
                                                      "document": document or None, "items": items or None, "report_date": reported or None,
                                                      "named_by": "sets" if mine else "history"}
        for cik in sorted(absent):
            without(cik)
            yield word(cik, "absent", None, "sets")
    except (zipfile.BadZipFile, zlib.error, EOFError, OSError) as exc:          # cut short: what was counted so far is said as that
        raise Stop(f"the scan of the filing histories was cut short ({type(exc).__name__})" + bulk_said(note)) from None
    except Stop as why:                                                         # the file itself is not what it should be: the counts so far, as partial
        raise Stop(str(why) + bulk_said(note)) from None
    note["scan"], note["histories_sha256"] = "whole", _sha(said_of)
    if wrong:
        raise Stop("filing histories that cannot be read: " + "; ".join(f"{k} {v}" for k, v in sorted(wrong.items())) + bulk_said(note))
    if note["issuers_asked"] != note["issuers_absent"] + note["issuers_quarantined"] + note["issuers_without_a_form"] + note["issuers_with_a_form"]:
        raise Stop("the four counts of the named issuers do not add up" + bulk_said(note))
    if note["quarantined"] * MOST_BROKEN > note["filers"]:
        raise Stop(f"more than one filer in {MOST_BROKEN} has a history that is out of step with itself" + bulk_said(note))


# --------------------------------------------------------------------- the run
class Store:
    """The private tables, and the only way this script writes."""

    def __init__(self, session: Any, project: str, dataset: str, location: str, write: bool, run_id: str) -> None:
        self.session, self.project, self.dataset, self.location, self.write, self.run_id = session, project, dataset, location, write, run_id

    def ensure(self) -> None:
        for name, spec in TABLES.items():
            asd.ensure_table(self.session, self.project, self.dataset, name, spec=spec)

    def _query(self, sql: str) -> List[Dict[str, Any]]:
        import capture_safety as cs
        return cs.query_all(self.session, self.project, self.location, sql, label="research-sec-sets")

    def known(self, reg_sha: str) -> Dict[Tuple[str, str], Dict[str, Any]]:
        """(set, quarter) -> its recorded file. Each must be there once, one of the registered 143 or the bulk file, of this registry
        and this parser, with a load of its own that is named after it, and with as many rows in the tables of its set, and of
        that quarter, as it says. An answer other than yes or no to "is the table there" stops the run."""
        import capture_safety as cs
        if not cs.table_present(self.session, self.project, self.dataset, "research_sec_files"):
            return {}
        where = f"`{self.project}.{self.dataset}."
        out: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for r in self._query(f"SELECT set_name, quarter, load_id, sha256, members, kept, registry_sha256, parser_version FROM {where}research_sec_files`"):
            key = (str(r["set_name"]), str(r["quarter"]))
            if key in out:
                raise Stop(f"{key[0]} {key[1]} is recorded twice: reconcile it")
            if r["registry_sha256"] != reg_sha or r["parser_version"] != PARSER:
                raise Stop(f"{key[0]} {key[1]} was recorded with another registry or parser")
            load, kept = str(r["load_id"]), json.loads(r["kept"])
            if key not in {*whole(), ("submissions", ONCE)}:
                raise Stop(f"{key[0]} {key[1]} is recorded and is no file of the registry")
            if not re.fullmatch(re.escape(f"{key[0]}-{key[1]}-{str(r['sha256'])[:12]}-") + "[0-9a-f]{8}", load) or load in {str(q["load_id"]) for q in out.values()} \
                    or not set(kept) <= set(OF_SET[key[0]]) or not kept and key not in NO_ROWS:
                raise Stop(f"{key[0]} {key[1]}: the record is not that of its own load")
            out[key] = r
        there: Dict[str, Dict[str, int]] = {}
        if out:
            parts = [f"SELECT '{t}' AS t, load_id, quarter, CAST(COUNT(*) AS STRING) AS n FROM {where}{t}` GROUP BY load_id, quarter" for t in TABLES if t != "research_sec_files"]
            for r in self._query(" UNION ALL ".join(parts)):
                there.setdefault(str(r["load_id"]), {})[f"{r['t']} {r['quarter']}"] = int(r["n"])
        for (kind, q), r in out.items():
            if there.get(str(r["load_id"]), {}) != {f"{t} {q}": n for t, n in json.loads(r["kept"]).items()}:
                raise Stop(f"{kind} {q}: the rows that are there are not those that were recorded")
        return out

    def issuers(self, loads: Sequence[str]) -> Set[int]:
        """The issuers of the rows of these loads of the two quarterly sets, and of no other."""
        if not loads or not all(re.fullmatch(r"[0-9a-z-]+", v) for v in loads):
            raise Stop("a load whose name is not plain")
        where, those = f"`{self.project}.{self.dataset}.", ", ".join(f"'{v}'" for v in sorted(loads))
        return {int(r["cik"]) for r in self._query(f"""SELECT DISTINCT CAST(cik AS STRING) AS cik FROM (
  SELECT cik, load_id FROM {where}research_sec_filings` UNION ALL SELECT cik, load_id FROM {where}research_sec_symbols`)
WHERE load_id IN ({those})""")}

    def forms(self, loads: Sequence[str]) -> Dict[int, List[int]]:
        """Issuer -> its forms 3, 4 and 5 and their amendments, in the rows of these loads of the forms' set."""
        if not loads or not all(re.fullmatch(r"[0-9a-z-]+", v) for v in loads):
            raise Stop("a load whose name is not plain")
        where, those = f"`{self.project}.{self.dataset}.", ", ".join(f"'{v}'" for v in sorted(loads))
        return {int(r["cik"]): [int(r["forms"]), int(r["amendments"])] for r in self._query(f"""SELECT CAST(cik AS STRING) AS cik,
  CAST(COUNTIF(form NOT LIKE '%/A') AS STRING) AS forms, CAST(COUNTIF(form LIKE '%/A') AS STRING) AS amendments
FROM {where}research_sec_symbols` WHERE load_id IN ({those}) GROUP BY cik""")}

    def statuses(self, load: str) -> List[Tuple[int, str, Optional[str], str]]:
        """What research_sec_histories holds for one load of the bulk file."""
        if not re.fullmatch(r"[0-9a-z-]+", load):
            raise Stop("a load whose name is not plain")
        return [(int(r["cik"]), str(r["status"]), None if r["cause"] is None else str(r["cause"]), str(r["named_by"])) for r in self._query(
            f"SELECT CAST(cik AS STRING) AS cik, status, cause, named_by FROM `{self.project}.{self.dataset}.research_sec_histories` WHERE load_id = '{load}'")]

    def load(self, name: str, rows: List[Dict[str, Any]]) -> None:
        """The same checks with and without writing: every field is known, the required ones are there, each of its type."""
        fields = {f["name"]: f for f in TABLES[name][0]}
        kinds = {_I: lambda v: type(v) is int, "DATE": lambda v: bool(re.fullmatch(r"\d{4}-\d\d-\d\d", v)), "NUMERIC": lambda v: bool(re.fullmatch(r"-?\d{1,29}(?:\.\d{1,9})?", v))}
        for r in rows:
            for key, v in r.items():
                if key not in fields:
                    raise Stop(f"{name} has no field {key}")
                if v is not None and not kinds.get(fields[key]["type"], lambda q: isinstance(q, str))(v):
                    raise Stop(f"{name}: a {key} that is no {fields[key]['type']}")
            for key, f in fields.items():
                if f["mode"] == "REQUIRED" and (r.get(key) is None or r[key] == "" and key != "uom"):
                    raise Stop(f"{name}: a row without its {key}")
        if not self.write or not rows:
            return
        n = asd.load(self.session, self.project, self.dataset, self.location, name, None, rows, self.run_id,
                     schema=TABLES[name][0], disposition="WRITE_APPEND")
        if n != len(rows):
            raise Stop(f"{name}: {len(rows)} rows were sent and {n} arrived")


def whole() -> List[Tuple[str, str]]:
    """Every quarterly file that the bulk file is read after: 143."""
    return [(kind, q) for kind in ("fsds", "form345") for q in quarters(FIRST[kind], LAST)]


def _sha(lines: Sequence[str]) -> str:
    return hashlib.sha256("\n".join(sorted(lines)).encode()).hexdigest()


def quarterly(done: Dict[Tuple[str, str], str]) -> str:
    """The digest of the quarterly files that a bulk file was read for."""
    return _sha([f"{kind} {q} {done[kind, q]}" for kind, q in whole()])


class Run:
    """What this run knows: the files that are recorded or were read whole just now, and their issuers."""

    def __init__(self, store: Store, reg_sha: str) -> None:
        self.recorded = store.known(reg_sha)
        self.done: Dict[Tuple[str, str], str] = {key: str(r["sha256"]) for key, r in self.recorded.items() if key[0] != "submissions"}
        self.loads: Dict[Tuple[str, str], str] = {key: str(r["load_id"]) for key, r in self.recorded.items() if key[0] != "submissions"}
        self.store, self.found = store, set()                              # found: the issuers of the files that were read and not written
        self.read_forms: Dict[int, List[int]] = {}                         # and their forms 3, 4 and 5, with the amendments

    def issuers(self) -> Set[int]:
        """Of the 143 quarterly files: from the recorded rows, and in a run that writes nothing from what it has read itself."""
        return self.found | (self.store.issuers(list(self.loads.values())) if self.loads else set())

    def forms(self) -> Dict[int, List[int]]:
        """Issuer -> forms 3, 4 and 5 and amendments of the 72 quarterly files of the forms, the same two ways."""
        those = [v for (kind, _q), v in self.loads.items() if kind == "form345"]
        out = {cik: list(n) for cik, n in (self.store.forms(those) if those else {}).items()}
        for cik, (n, amended) in self.read_forms.items():
            mine = out.setdefault(cik, [0, 0])
            mine[0], mine[1] = mine[0] + n, mine[1] + amended
        return out


def one_file(store: Store, reg: Dict[str, Any], reg_sha: str, kind: str, quarter: str, run: Run, ua: str,
             opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime], sleep: Callable[[float], None]) -> str:
    """One quarter of one set, or the bulk file: fetched whole, read whole, loaded, and only then recorded."""
    known = run.recorded.get((kind, quarter))
    seen: Dict[str, Any] = {}
    issuers: Set[int] = set()
    if kind == "submissions":
        issuers = run.issuers()
        seen["submissions"] = {"issuers_sha256": _sha([str(c) for c in issuers]), "quarterly_sha256": quarterly(run.done)}
    with tempfile.TemporaryFile() as f:
        got, url = None, ""
        for url in addresses(kind, quarter):
            sleep(PAUSE)
            f.seek(0)
            f.truncate()
            got = fetch(url, ua, opener, f)
            if got:
                break
        if not got:
            raise Stop("not there")
        at = now_fn().astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if known is not None:
            if known["sha256"] != got["sha256"]:
                raise Stop(f"another file than the one recorded: SHA-256 {got['sha256']}, was {known['sha256']}")
            return "the same bytes as recorded"
        f.seek(0)
        kept: Dict[str, int] = {}
        found: Set[int] = set()
        load_id = f"{kind}-{quarter}-{got['sha256'][:12]}-{uuid.uuid4().hex[:8]}"
        pending: Dict[str, List[Dict[str, Any]]] = {}
        heavy: Dict[str, int] = {}
        with zipfile.ZipFile(f) as z:
            if kind != "submissions":
                seen.update(inventory(z, kind))
            rows = read_fsds(z, *tags_of(reg), seen) if kind == "fsds" else read_form345(z, seen) if kind == "form345" else read_submissions(z, issuers, seen, run.forms())
            filed: Dict[int, List[int]] = {}
            for name, row in rows:
                batch = pending.setdefault(name, [])
                batch.append({"load_id": load_id, "quarter": quarter, **row})
                kept[name] = kept.get(name, 0) + 1
                heavy[name] = heavy.get(name, 0) + 200 + sum(len(v) for v in row.values() if isinstance(v, str))
                if name in ("research_sec_filings", "research_sec_symbols"):
                    found.add(row["cik"])
                if name == "research_sec_symbols":
                    filed.setdefault(row["cik"], [0, 0])[row["form"].endswith("/A")] += 1
                if len(batch) >= BATCH or heavy[name] >= HEAVY:
                    store.load(name, batch)
                    pending[name], heavy[name] = [], 0
            if kind != "submissions":
                proven(z, seen)
        empty = [m for m in MEMBERS.get(kind, ("submissions",)) if not seen[m]["rows"]]
        if empty and (kind, quarter) not in NO_ROWS or (kind, quarter) in NO_ROWS and len(empty) != len(MEMBERS[kind]):
            raise Stop(("a member without rows" if empty else "rows where the SEC documents none") + (bulk_said(seen["submissions"]) if kind == "submissions" else ""))
        if kind == "submissions" and not (seen["submissions"]["issuers_with_a_form"] and kept.get("research_sec_accessions")):
            raise Stop("no form of an issuer that the quarterly sets name" + bulk_said(seen["submissions"]))
        for name, batch in pending.items():
            store.load(name, batch)
    store.load("research_sec_files", [{
        "set_name": kind, "load_id": load_id, "quarter": quarter, "url": url, "retrieved_at": at, "bytes_n": got["bytes_n"], "sha256": got["sha256"],
        "members": json.dumps(seen, sort_keys=True), "kept": json.dumps(kept, sort_keys=True), "registry_sha256": reg_sha, "script_version": __version__,
        "parser_version": PARSER, "run_id": store.run_id or None}])
    if kind != "submissions":
        run.done[kind, quarter] = got["sha256"]
        if store.write:
            run.loads[kind, quarter] = load_id
        else:
            run.found |= found
            for cik, (n, amended) in filed.items():
                mine = run.read_forms.setdefault(cik, [0, 0])
                mine[0], mine[1] = mine[0] + n, mine[1] + amended
    said = bulk_said(seen["submissions"]) if kind == "submissions" else ""
    if kind == "fsds":
        without = seen["sub.txt"].get("filings_it_does_not_have", {})
        odd = {**{k: seen["num.txt"].get(k, 0) for k in ("rows_with_a_quoted_field", "values_twice_the_same", "values_twice_and_different")},
               "filings_it_does_not_have": len(without), "their_lines": sum(n for n, _v in without.values()), "their_values": sum(v for _n, v in without.values())}
        said = "".join(f", {k} {v}" for k, v in odd.items() if v)
        money: Dict[str, int] = {}
        for unit, n in seen["num.txt"].get("dividends_a_share", {}).items():       # a unit may be a company's own word, and names nobody here: R1
            kind_of = unit if unit in ("USD", "USD/shares") else "another unit" if unit else "no unit"
            money[kind_of] = money.get(kind_of, 0) + n
        said += "".join(f", dividends_a_share in {u} {n}" for u, n in sorted(money.items()))
    return (", ".join(f"{k.replace('research_sec_', '')} {v}" for k, v in sorted(kept.items())) or "no rows, as documented") + said + \
        f"; {got['bytes_n']} bytes, SHA-256 {got['sha256'][:16]}"


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Optional[Callable[..., Any]] = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC), sleep: Callable[[float], None] = time.sleep) -> int:
    ap = argparse.ArgumentParser(description="What US companies reported, as filed. Data only.")
    ap.add_argument("--sets", default="fsds,form345,submissions")
    ap.add_argument("--from", dest="first", default="")
    ap.add_argument("--to", dest="last", default=LAST)
    ap.add_argument("--limit", type=int, default=0, help="at most this many files in this run")
    ap.add_argument("--again", action="store_true", help="fetch recorded files again and compare their bytes")
    ap.add_argument("--write", action="store_true", help="load into BigQuery (append only)")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_PUBLISHED_RULES_COVERAGE is not on: nothing was read")
        return 0
    ua = (os.environ.get("TFB_SEC_USER_AGENT") or "").strip()
    if "@" not in ua:
        _out("TFB_SEC_USER_AGENT must declare a contact (name and e-mail) before the SEC is read")
        return 2
    where = lambda exc: " < ".join(f"{Path(q.filename).name}:{q.lineno}" for q in reversed(traceback.extract_tb(exc.__traceback__)[-3:]))  # noqa: E731
    try:
        asked_for = [k.strip() for k in args.sets.split(",") if k.strip()]
        if not asked_for or any(k not in FIRST for k in asked_for) or args.limit < 0:
            raise Stop("--sets takes fsds, form345 and submissions, --limit a count")
        if args.last > LAST:
            raise Stop(f"the registry ends with {LAST}")
        reg, reg_sha = load_registry()
        store = Store(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                      os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"), args.write, os.environ.get("GITHUB_RUN_ID", ""))
        if args.write:
            store.ensure()
        began = time.monotonic()
        run, asked, wrong = Run(store, reg_sha), 0, []
        opener = opener or (lambda req, timeout: urllib.request.urlopen(req, timeout=timeout))  # noqa: S310 - https addresses of this file only
        todo = [(kind, q) for kind in FIRST if kind in asked_for                                 # the bulk file last, whatever the order asked
                for q in ([ONCE] if kind == "submissions" else quarters(max(args.first or FIRST[kind], FIRST[kind]), args.last))]
        for kind, q in todo:
            have = run.recorded.get((kind, q))
            if kind == "submissions":
                missing = sum(key not in run.done for key in whole())
                if missing or wrong:
                    wrong.append(f"the bulk file waits for {missing} of {len(whole())} quarterly files" if missing else "the bulk file waits until every quarterly file passes")
                    continue
                if have is not None:
                    told = json.loads(have["members"])["submissions"]
                    if told["quarterly_sha256"] != quarterly(run.done) or told["issuers_sha256"] != _sha([str(c) for c in run.issuers()]):
                        raise Stop("the recorded bulk file was read for other quarterly files or other issuers")
                    words = store.statuses(str(have["load_id"]))                 # each issuer once, the named ones all and no other, and every word as it was written
                    if len({w[0] for w in words}) != len(words) or {w[0] for w in words if w[3] == "sets"} != run.issuers() or _sha([status_line(*w) for w in words]) != told.get("histories_sha256"):
                        raise Stop("the recorded words on the issuers' histories are not those of the bulk file's load")
            if have is not None and (not args.again or kind == "submissions"):
                continue
            if args.limit and asked >= args.limit:
                _out(f"the limit of {args.limit} files is reached; the next run goes on")
                break
            asked, at = asked + 1, time.monotonic()
            try:
                word = one_file(store, reg, reg_sha, kind, q, run, ua, opener, now_fn, sleep)
            except Refused:
                raise
            except (Stop, zipfile.BadZipFile, zlib.error, EOFError, ValueError) as exc:             # this file is not used; the next one may be
                word = str(exc) if isinstance(exc, Stop) else f"{type(exc).__name__}, its text is not printed, at {where(exc)}"
                wrong.append(f"{kind} {q}: {word}")
                _out(f"{kind} {q}: NOT USED: {word}"[:400 if kind != "submissions" else 1200])
                continue
            _out(f"{kind} {q}: {word}; {time.monotonic() - at:.0f} s" + ("" if args.write or have is not None else " (nothing written)"))
        _out(f"{asked} files asked in {(time.monotonic() - began) / 60:.0f} minutes, at most {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.0f} MB of memory, {len(wrong)} not used" + ("".join("; " + w for w in wrong))[:3000])
        return 1 if wrong else 0
    except Exception as exc:  # noqa: BLE001 - the public log carries no value of a file
        _out(f"stopped: {type(exc).__name__}: {str(exc) if isinstance(exc, Stop) else 'its text is not printed'}"[:300] + " at " + where(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
