#!/usr/bin/env python3
"""scripts/research_sec_sets.py - what US companies reported, as filed, for the return-free coverage audit of study Y.

VERSION 1.0.0 (2026-12-22)

WHY
Owner, 22 Dec 2026 10:20 Riyadh: focus on choosing the right opportunity by the rules of proven investors. Six published
rules need what a company had reported by a past date. config/research_published_rules_coverage_v1.json (study Y, stage 0)
registers how that is measured before anything is counted. This script only fetches; it judges nothing.

WHAT IT READS (sec.gov, public, one file at a time)
  fsds     the Financial Statement Data Sets, one ZIP a quarter: sub.txt, num.txt, pre.txt
  form345  the Insider Transactions Data Sets, one ZIP a quarter: SUBMISSION, REPORTINGOWNER and the two tables of securities
           without derivatives
  submissions  the bulk file of every filer's filing history, once, after the other two: the acceptance time of the forms that
           an issuer is proven by, and the forms that begin and end a listing. Its present names, symbols and codes are not read.
The access rules are the SEC's: the declared contact of TFB_SEC_USER_AGENT, a pause between requests, and a stop at the
first refusal. A file counts only when its length is the one the server named and every member passes its own checksum.

WHAT IT KEEPS (private tables, append only)
  research_sec_files     one row a file, written last: address, day, size, SHA-256, members, their header lines and row counts,
                         and the load whose rows belong to it. Rows of a load without this row are never read.
  research_sec_filings   every row of sub, the fields that the registry uses
  research_sec_facts     the rows of num for the registry's tags, of the consolidated company; for a share count also those of
                         a class of stock
  research_sec_lines     the balance sheet and the cash flow statement of each filing as printed, line by line, with the values of
                         the filing's own period (what a zero by reconciliation rests on)
  research_sec_symbols   issuer number, symbol, filing day, owners and security titles of each Form 3, 4 and 5
  research_sec_accessions  form, filing day and acceptance time by accession, of the issuers that the two sets name
A quarter that is already there is not fetched again; --again fetches it and says whether the bytes are the same. The bulk file
changes every night: the one that was recorded first stays the one that counts.

The log holds counts, quarters and digests only: no company, no symbol, no value.
GATE: TFB_PUBLISHED_RULES_COVERAGE must be on (the owner's repository Variable; off by default). Nothing live reads any of this.

CLI: [--sets fsds,form345,submissions] [--from 2009q1] [--to 2026q3] [--limit N] [--again] [--write]
Exit: 0 done or off, 1 stopped, 2 configuration missing.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import time
import traceback
import urllib.error
import urllib.request
import uuid
import zipfile
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple

import archive_market_series as ams   # noqa: E402  same folder: the BigQuery session
import archive_symbol_deep as asd     # noqa: E402  same folder: tables and loads

__version__ = "1.0.0"

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "config" / "research_published_rules_coverage_v1.json"
UTC = _dt.timezone.utc
PAUSE = 1.0                               # seconds between two requests; the SEC allows ten requests a second
LONGEST = 1800                            # seconds that one file may take
BATCH = 50_000                            # rows of one load
ONCE = "once"                             # the quarter of the bulk file: there is one
FIRST = {"fsds": "2009q1", "form345": "2008q4", "submissions": ONCE}
FAMILY = ("10-K", "10-K405", "10-KT", "10-Q", "10-QT", "10-K/A", "10-KT/A", "10-Q/A", "10-QT/A")
STATEMENTS = ("BS", "CF")
CLASS_AXIS = re.compile(r"^(?:ClassOfStock|StatementClassOfStock|StatementEquityComponents)=[^;]+;?$")

_S, _I = "STRING", "INTEGER"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_LOAD = [_f("load_id", _S, "REQUIRED", "the load; its row in research_sec_files makes it count"), _f("quarter", _S, "REQUIRED", "the file's quarter, 2012q1")]
TABLES: Dict[str, Tuple[List[Dict[str, str]], Optional[str], List[str], str]] = {
    "research_sec_files": ([
        _f("set_name", _S, "REQUIRED", "fsds or form345"), *_LOAD, _f("url", _S, "REQUIRED", "the address"),
        _f("retrieved_at", "TIMESTAMP", "REQUIRED", "when the file had arrived (UTC)"), _f("bytes_n", _I, "REQUIRED", "its size"),
        _f("sha256", _S, "REQUIRED", "its SHA-256"), _f("members", _S, "REQUIRED", "JSON: member -> size, header line, rows read"),
        _f("kept", _S, "REQUIRED", "JSON: table -> rows loaded"), _f("registry_sha256", _S, "REQUIRED", "the registry whose tags and words were kept"),
        _f("script_version", _S, "REQUIRED", "version of this script"), _f("run_id", _S, "NULLABLE", "the workflow run"),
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
        _f("uom", _S, "REQUIRED", "the unit"), _f("segments", _S, "NULLABLE", "the class of stock, for a share count"),
        _f("value", "NUMERIC", "NULLABLE", "as filed"),
    ], None, ["adsh", "tag"], "Study Y: the registry's items as filed; append-only"),
    "research_sec_lines": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("stmt", _S, "REQUIRED", "BS or CF"), _f("report", _I, "REQUIRED", "the report's place in the filing"),
        _f("lines_n", _I, "REQUIRED", "lines it shows"),
        _f("lines", _S, "REQUIRED", "JSON, a list a line: [place, tag, 1 when the tag is the filer's own, printed label, 1 when in brackets, value or null]"),
    ], None, ["adsh"], "Study Y: what the balance sheet and the cash flow statement show; append-only"),
    "research_sec_symbols": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("filed", "DATE", "REQUIRED", "filing day"), _f("form", _S, "REQUIRED", "3, 4 or 5, with /A"),
        _f("cik", _I, "REQUIRED", "the issuer's number"), _f("name", _S, "NULLABLE", "the issuer's name"), _f("symbol", _S, "NULLABLE", "its symbol as filed"),
        _f("original", "DATE", "NULLABLE", "for an amended form: the filing day of its original"), _f("owners", _S, "REQUIRED", "JSON: the numbers of the reporting owners"),
        _f("titles", _S, "REQUIRED", "JSON: the titles of the securities without derivatives"),
    ], None, ["cik", "symbol"], "Study Y: who an issuer said it was, by symbol and day; append-only"),
    "research_sec_accessions": ([
        *_LOAD, _f("adsh", _S, "REQUIRED", "accession number"), _f("cik", _I, "REQUIRED", "the issuer's number"), _f("form", _S, "REQUIRED", "the form"),
        _f("filed", "DATE", "REQUIRED", "official filing date"), _f("accepted", _S, "REQUIRED", "acceptance time as printed"),
        _f("file_number", _S, "NULLABLE", "the SEC's number of the registration"), _f("document", _S, "NULLABLE", "the first document"),
    ], None, ["cik", "form"], "Study Y: when a form was accepted, and the forms that begin and end a listing; append-only"),
}
NEEDED = {
    "sub.txt": ("adsh", "cik", "name", "sic", "former", "changed", "fye", "form", "period", "fy", "fp", "filed", "accepted", "instance", "nciks"),
    "num.txt": ("adsh", "tag", "version", "ddate", "qtrs", "uom", "segments", "coreg", "value"),
    "pre.txt": ("adsh", "report", "line", "stmt", "inpth", "tag", "version", "plabel"),
    "SUBMISSION.tsv": ("ACCESSION_NUMBER", "FILING_DATE", "DATE_OF_ORIG_SUB", "DOCUMENT_TYPE", "ISSUERCIK", "ISSUERNAME", "ISSUERTRADINGSYMBOL"),
    "REPORTINGOWNER.tsv": ("ACCESSION_NUMBER", "RPTOWNERCIK"),
    "NONDERIV_TRANS.tsv": ("ACCESSION_NUMBER", "SECURITY_TITLE"),
    "NONDERIV_HOLDING.tsv": ("ACCESSION_NUMBER", "SECURITY_TITLE"),
}
MEMBERS = {"fsds": ("sub.txt", "num.txt", "pre.txt"), "form345": ("SUBMISSION.tsv", "REPORTINGOWNER.tsv", "NONDERIV_TRANS.tsv", "NONDERIV_HOLDING.tsv")}
BULK = "https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip"
SINCE = "2008-10-01"
_A = lambda *forms: {f + tail for f in forms for tail in ("", "/A")}  # noqa: E731
KEPT_FORMS = _A("3", "4", "5") | _A("25", "25-NSE", "15-12B", "15-12G", "15-15D") | _A("8-A12B", "8-A12G", "8-K12B", "8-K12G3") | _A("20-F", "40-F") | set(FAMILY)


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


def table(z: zipfile.ZipFile, member: str, seen: Dict[str, Any]) -> Iterator[Dict[str, str]]:
    """The rows of one tab-delimited member, as the registry's columns by name. Its size, header and number of rows go to
    `seen`. Reading to the end also proves the member's checksum. A row with another number of fields stops the file."""
    info = next((i for i in z.infolist() if i.filename.rsplit("/", 1)[-1].lower() == member.lower()), None)
    if info is None:
        raise Stop(f"the file has no {member}")
    with io.TextIOWrapper(z.open(info), encoding="utf-8", errors="strict", newline="\n") as f:
        head = f.readline().rstrip("\r\n").lstrip("\ufeff")
        names = head.split("\t")
        where = {}
        for c in NEEDED[member]:
            if names.count(c) != 1:
                raise Stop(f"{member} has no column {c}, or two")
            where[c] = names.index(c)
        if member == "SUBMISSION.tsv" and len(names) != (14 if "AFF10B5ONE" in names else 13):
            raise Stop("SUBMISSION.tsv has neither of the two registered schemas")
        note = seen[member] = {"size": info.file_size, "header": head, "rows": 0}
        for line in f:
            cells = line.rstrip("\r\n").split("\t")
            if len(cells) != len(names):
                raise Stop(f"a row of {member} has {len(cells)} fields, not {len(names)}")
            note["rows"] += 1
            yield {c: cells[i] for c, i in where.items()}


def _int(v: str) -> Optional[int]:
    return int(v) if re.fullmatch(r"\d{1,15}", v or "") else None


def _day(v: str) -> str:
    """20120229, or 29-FEB-2012, as 2012-02-29. Another text stops."""
    if re.fullmatch(r"\d{8}", v):
        return _dt.datetime.strptime(v, "%Y%m%d").date().isoformat()
    return _dt.datetime.strptime(v.title(), "%d-%b-%Y").date().isoformat()


def read_fsds(z: zipfile.ZipFile, tags: Set[str], shares: Set[str], seen: Dict[str, Any]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """(table, row) of one quarter: every filing; the facts and the two statements of the forms of the registry."""
    period: Dict[str, str] = {}
    known: Set[str] = set()
    for r in table(z, "sub.txt", seen):
        if r["adsh"] in known or _int(r["cik"]) is None:
            raise Stop("a filing twice, or without an issuer")
        known.add(r["adsh"])
        if r["form"] in FAMILY:
            period[r["adsh"]] = r["period"]
        yield "research_sec_filings", {
            "adsh": r["adsh"], "cik": _int(r["cik"]), "name": r["name"] or None, "former": r["former"] or None, "changed": r["changed"] or None,
            "sic": _int(r["sic"]), "form": r["form"], "period": r["period"] or None, "fy": r["fy"] or None, "fp": r["fp"] or None, "fye": r["fye"] or None,
            "filed": _day(r["filed"]), "accepted": r["accepted"], "instance": r["instance"] or None, "nciks": _int(r["nciks"])}
    printed: Dict[Tuple[str, str, int], List[List[Any]]] = {}
    wanted: Set[Tuple[str, str, str]] = set()
    for r in table(z, "pre.txt", seen):
        if r["stmt"] in STATEMENTS and r["adsh"] in period:
            printed.setdefault((r["adsh"], r["stmt"], int(r["report"])), []).append(
                [int(r["line"]), r["tag"], int(r["version"] == r["adsh"]), r["plabel"], int(r["inpth"] == "1"), r["version"]])
            wanted.add((r["adsh"], r["tag"], r["version"]))
    at: Dict[Tuple[str, str, str], Tuple[int, str]] = {}                    # the value of the filing's own period, the longest duration
    for r in table(z, "num.txt", seen):
        if r["adsh"] not in period or r["coreg"]:
            continue
        key, qtrs = (r["adsh"], r["tag"], r["version"]), int(r["qtrs"])
        if not r["segments"] and r["ddate"] == period[r["adsh"]] and key in wanted and r["value"] and qtrs <= 4 and qtrs >= at.get(key, (-1, ""))[0]:
            at[key] = (qtrs, r["value"])
        if r["tag"] in tags and (not r["segments"] or r["tag"] in shares and CLASS_AXIS.match(r["segments"])):
            yield "research_sec_facts", {"adsh": r["adsh"], "tag": r["tag"], "version": r["version"], "ddate": r["ddate"], "qtrs": qtrs, "uom": r["uom"],
                                         "segments": r["segments"] or None, "value": r["value"] or None}
    for (adsh, stmt, report), rows in sorted(printed.items()):
        lines = [[n, tag, own, label, brackets, at.get((adsh, tag, version), (0, None))[1]] for n, tag, own, label, brackets, version in sorted(rows)]
        yield "research_sec_lines", {"adsh": adsh, "stmt": stmt, "report": report, "lines_n": len(lines),
                                     "lines": json.dumps(lines, ensure_ascii=False, separators=(",", ":"))}


def read_form345(z: zipfile.ZipFile, seen: Dict[str, Any]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    titles: Dict[str, Set[str]] = {}
    owners: Dict[str, Set[int]] = {}
    for r in table(z, "REPORTINGOWNER.tsv", seen):
        if _int(r["RPTOWNERCIK"]) is not None:
            owners.setdefault(r["ACCESSION_NUMBER"], set()).add(int(r["RPTOWNERCIK"]))
    for member in MEMBERS["form345"][2:]:
        for r in table(z, member, seen):
            if r["SECURITY_TITLE"].strip():
                titles.setdefault(r["ACCESSION_NUMBER"], set()).add(r["SECURITY_TITLE"].strip())
    known: Set[str] = set()
    for r in table(z, "SUBMISSION.tsv", seen):
        if r["ACCESSION_NUMBER"] in known or _int(r["ISSUERCIK"]) is None:
            raise Stop("a form twice, or without an issuer")
        known.add(r["ACCESSION_NUMBER"])
        yield "research_sec_symbols", {
            "adsh": r["ACCESSION_NUMBER"], "filed": _day(r["FILING_DATE"]), "form": r["DOCUMENT_TYPE"], "cik": _int(r["ISSUERCIK"]), "name": r["ISSUERNAME"] or None,
            "symbol": r["ISSUERTRADINGSYMBOL"].strip() or None, "original": _day(r["DATE_OF_ORIG_SUB"]) if r["DATE_OF_ORIG_SUB"].strip() else None,
            "owners": json.dumps(sorted(owners.get(r["ACCESSION_NUMBER"], ()))),
            "titles": json.dumps(sorted(titles.get(r["ACCESSION_NUMBER"], ())), ensure_ascii=False, separators=(",", ":"))}


def read_submissions(z: zipfile.ZipFile, issuers: Set[int], seen: Dict[str, Any]) -> Iterator[Tuple[str, Dict[str, Any]]]:
    """The kept forms of the named issuers since SINCE. Of an issuer's own file only its lists of filings are read."""
    parts: Dict[int, List[str]] = {}
    for name in z.namelist():
        m = re.fullmatch(r"CIK(\d{10})(?:-submissions-\d{3})?\.json", name.rsplit("/", 1)[-1])
        if m and int(m.group(1)) in issuers:
            parts.setdefault(int(m.group(1)), []).append(name)
    note = seen["submissions"] = {"issuers_asked": len(issuers), "issuers_found": len(parts), "rows": 0}
    need = ("accessionNumber", "filingDate", "acceptanceDateTime", "form", "fileNumber", "primaryDocument")
    for cik in sorted(parts):
        known: Set[str] = set()
        named: Set[str] = set()
        for name in sorted(parts[cik]):
            body = json.loads(z.read(name).decode("utf-8"))
            lists = body
            if "-submissions-" not in name:
                if int(body["cik"]) != cik:
                    raise Stop("a filing history under another filer's number")
                lists, named = body["filings"]["recent"], {str(x["name"]) for x in body["filings"].get("files") or []}
            cols = [lists[c] for c in need]
            if len({len(c) for c in cols}) != 1:
                raise Stop("a filing history whose lists differ in length")
            for adsh, filed, accepted, form, number, document in zip(*cols):
                note["rows"] += 1
                if form not in KEPT_FORMS or filed < SINCE:
                    continue
                if adsh in known:
                    raise Stop("an accession twice in one filing history")
                known.add(adsh)
                yield "research_sec_accessions", {"adsh": adsh, "cik": cik, "form": form, "filed": _dt.date.fromisoformat(filed).isoformat(), "accepted": accepted,
                                                  "file_number": number or None, "document": document or None}
        if named != {n.rsplit("/", 1)[-1] for n in parts[cik] if "-submissions-" in n}:
            raise Stop("a filing history without one of its parts")


# --------------------------------------------------------------------- the run
class Store:
    """The private tables, and the only way this script writes."""

    def __init__(self, session: Any, project: str, dataset: str, location: str, write: bool, run_id: str) -> None:
        self.session, self.project, self.dataset, self.location, self.write, self.run_id = session, project, dataset, location, write, run_id

    def ensure(self) -> None:
        for name, spec in TABLES.items():
            asd.ensure_table(self.session, self.project, self.dataset, name, spec=spec)

    def known(self) -> Dict[Tuple[str, str], str]:
        """(set, quarter) -> the SHA-256 of the file whose rows are there. Two different files of one quarter stop."""
        if not asd.table_exists(self.session, self.project, self.dataset, "research_sec_files"):
            return {}
        import capture_safety as cs
        out: Dict[Tuple[str, str], str] = {}
        for r in cs.query_all(self.session, self.project, self.location,
                              f"SELECT set_name, quarter, sha256 FROM `{self.project}.{self.dataset}.research_sec_files`", label="research-sec-sets"):
            key = (str(r["set_name"]), str(r["quarter"]))
            if out.setdefault(key, str(r["sha256"])) != str(r["sha256"]):
                raise Stop(f"two files of {key[0]} {key[1]} are recorded: reconcile them")
        return out

    def issuers(self) -> Set[int]:
        """The issuers of the recorded files of the two quarterly sets."""
        import capture_safety as cs
        where = f"`{self.project}.{self.dataset}."
        return {int(r["cik"]) for r in cs.query_all(self.session, self.project, self.location, f"""SELECT DISTINCT CAST(cik AS STRING) AS cik FROM (
  SELECT cik, load_id FROM {where}research_sec_filings` UNION ALL SELECT cik, load_id FROM {where}research_sec_symbols`)
WHERE load_id IN (SELECT load_id FROM {where}research_sec_files`)""", label="research-sec-sets")}

    def load(self, name: str, rows: List[Dict[str, Any]]) -> None:
        if not self.write or not rows:
            return
        n = asd.load(self.session, self.project, self.dataset, self.location, name, None, rows, self.run_id,
                     schema=TABLES[name][0], disposition="WRITE_APPEND")
        if n != len(rows):
            raise Stop(f"{name}: {len(rows)} rows were sent and {n} arrived")


def one_file(store: Store, reg: Dict[str, Any], reg_sha: str, kind: str, quarter: str, known: Optional[str], ua: str,
             opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime], sleep: Callable[[float], None]) -> str:
    """One quarter of one set: fetched whole, read whole, loaded, and only then recorded."""
    issuers = store.issuers() if kind == "submissions" else set()
    if kind == "submissions" and not issuers:
        raise Stop("the bulk file is read after the quarterly sets: no issuer is known yet")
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
            return "not there"
        at = now_fn().astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        if known is not None:
            if known != got["sha256"]:
                raise Stop(f"{kind} {quarter} is another file than the one recorded: SHA-256 {got['sha256']}, was {known}")
            return "the same bytes as recorded"
        f.seek(0)
        seen: Dict[str, Any] = {}
        kept: Dict[str, int] = {}
        load_id = f"{kind}-{quarter}-{got['sha256'][:12]}-{uuid.uuid4().hex[:8]}"
        pending: Dict[str, List[Dict[str, Any]]] = {}
        with zipfile.ZipFile(f) as z:
            rows = read_fsds(z, *tags_of(reg), seen) if kind == "fsds" else read_form345(z, seen) if kind == "form345" else read_submissions(z, issuers, seen)
            for name, row in rows:
                batch = pending.setdefault(name, [])
                batch.append({"load_id": load_id, "quarter": quarter, **row})
                kept[name] = kept.get(name, 0) + 1
                if len(batch) >= BATCH:
                    store.load(name, batch)
                    pending[name] = []
        for name, batch in pending.items():
            store.load(name, batch)
        if not all(seen.get(m, {}).get("rows") for m in MEMBERS.get(kind, ("submissions",))):
            raise Stop(f"{kind} {quarter}: a member without rows")
    store.load("research_sec_files", [{
        "set_name": kind, "load_id": load_id, "quarter": quarter, "url": url, "retrieved_at": at, "bytes_n": got["bytes_n"], "sha256": got["sha256"],
        "members": json.dumps(seen, sort_keys=True), "kept": json.dumps(kept, sort_keys=True), "registry_sha256": reg_sha, "script_version": __version__,
        "run_id": store.run_id or None}])
    return ", ".join(f"{k.replace('research_sec_', '')} {v}" for k, v in sorted(kept.items())) + f"; {got['bytes_n']} bytes, SHA-256 {got['sha256'][:16]}"


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Optional[Callable[..., Any]] = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC), sleep: Callable[[float], None] = time.sleep) -> int:
    ap = argparse.ArgumentParser(description="What US companies reported, as filed. Data only.")
    ap.add_argument("--sets", default="fsds,form345,submissions")
    ap.add_argument("--from", dest="first", default="")
    ap.add_argument("--to", dest="last", default="2026q3")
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
    try:
        kinds = [k.strip() for k in args.sets.split(",") if k.strip()]
        if not kinds or any(k not in FIRST for k in kinds) or args.limit < 0:
            raise Stop("--sets takes fsds, form345 and submissions, --limit a count")
        reg, reg_sha = load_registry()
        store = Store(session if session is not None else ams.make_session(), os.environ.get("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                      os.environ.get("TFB_BQ_DATASET", "tfb_archive"), os.environ.get("TFB_BQ_LOCATION", "US"), args.write, os.environ.get("GITHUB_RUN_ID", ""))
        if args.write:
            store.ensure()
        known, asked, absent = store.known(), 0, []
        opener = opener or (lambda req, timeout: urllib.request.urlopen(req, timeout=timeout))  # noqa: S310 - https addresses of this file only
        for kind in kinds:
            for q in [ONCE] if kind == "submissions" else quarters(max(args.first or FIRST[kind], FIRST[kind]), args.last):
                have = known.get((kind, q))
                if have is not None and (not args.again or kind == "submissions"):
                    continue
                if args.limit and asked >= args.limit:
                    _out(f"the limit of {args.limit} files is reached; the next run goes on")
                    return 0
                asked += 1
                word = one_file(store, reg, reg_sha, kind, q, have, ua, opener, now_fn, sleep)
                absent += [f"{kind} {q}"] if word == "not there" else []
                _out(f"{kind} {q}: {word}" + ("" if args.write or have is not None or word == "not there" else " (nothing written)"))
        _out(f"{asked} files asked" + (f"; not there: {', '.join(absent)}" if absent else ""))
        return 1 if absent else 0
    except Exception as exc:  # noqa: BLE001 - the public log carries no value of a file
        frames = traceback.extract_tb(exc.__traceback__)[-3:]
        text = str(exc) if isinstance(exc, Stop) else "its text is not printed"
        _out(f"stopped: {type(exc).__name__}: {text}"[:300] + " at " + " < ".join(f"{Path(x.filename).name}:{x.lineno}" for x in reversed(frames)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
