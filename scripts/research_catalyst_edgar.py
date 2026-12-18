#!/usr/bin/env python3
# scripts/research_catalyst_edgar.py
"""
================================================================================
TFB Research Catalyst EDGAR - v1.0.0 (catalyst path 1: the official-event collector)
================================================================================
WHY: config/research_catalysts_v1.json 1.0.0 (frozen; SHA-256 pinned below), path 1: the official filings behind
  the large moves - takeover agreements, earnings, activist stakes, tender offers - collected for every filer, every
  business day, from EDGAR itself. Design E1-E9 as ruled by ChatGPT on 18 Dec 2026 (APPROVED WITH AMENDMENTS).
WHAT, for each business day not yet final:
  E1  the daily master index (daily-index/YYYY/QTRn/master.YYYYMMDD.idx) kept as it arrived: bytes (gzip, base64),
      SHA-256, rows, and whether it parses whole and names the day. INDEX completeness is kept apart from COLLECTION
      completeness, and the day is reconciled against the quarter's full index (full-index/YYYY/QTRn/master.gz) once
      that index covers it: accessions of the frozen forms missing from the daily index are collected too.
  E2  every filer, for the frozen forms (FORMS below); identity is linked later with its mapping version.
  E3  one request per accession: the complete submission (<accession>.txt). Its <DOCUMENT> blocks ARE the inventory
      (never index.json alone) and must number exactly PUBLIC-DOCUMENT-COUNT. Kept: the primary document and every
      substantive exhibit (EX-*, image-based exhibits included); listed only: EX-101.* (XBRL technical files),
      GRAPHIC and other technical files. A kept document over 25 MB is listed as over_cap and leaves the filing
      incomplete - never truncated. Hashes fit the format: visible text for HTML and text, the raw block otherwise;
      empty visible text never collapses two revisions (the raw block is used).
  E4  the submission's own header confirms accession, the index's CIK, form, filing date (the index's day) and a
      14-digit acceptance time; FILER, FILED BY and SUBJECT COMPANY are recorded apart, several parties allowed.
  E5  every <ITEMS> value is kept; items 1.01, 2.01, 2.02, 5.02, 7.01, 8.01 and 9.01 are flagged.
  E6  accepted_at (EDGAR acceptance, Eastern to UTC), published_at (FILING-DATE), first_seen_at (the index's
      retrieval), verified_at, decided_at - kept apart. publicly_available_at stays NULL (Q3).
  E7  append-only: a filing revision is stored once (its id hashes the header and the inventory), and every failed
      attempt is kept as its own row. The run row is written last, after every table is read back.
  E8  SEC fair access: one request at a time, 0.2 s apart (5 a second, shared with every SEC collector through the
      workflow concurrency group), with the declared contact from TFB_SEC_USER_AGENT - without it nothing is read.
  E9  not here: litigation releases, issuer releases outside 8-K / 6-K exhibits, text extraction, links to
      triggers, anything that ranks or measures a return. December's backfill is dispatch only and never part of C6.
DATA ONLY. Logs are counts only.
ENV: TFB_SEC_USER_AGENT, GOOGLE_SHEETS_CREDENTIALS, TFB_BQ_PROJECT, TFB_BQ_DATASET, TFB_BQ_LOCATION,
  TFB_RESEARCH_EDGAR (on by default; off = nothing is read).
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import gzip
import json
import re
import sys
import time
import urllib.request
import uuid
import zlib
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_consensus as rc      # same folder: digests and the stamp
import research_history as rh        # same folder: env helpers
import research_notices as rn        # same folder: visible text (canonical content)

__version__ = "1.0.0"
PARSER_VERSION = "edgar-parser-1.0.0"
CANON = "canon-1"
ROOT = Path(__file__).resolve().parents[1]
CONVENTIONS_PATH = ROOT / "config" / "research_catalysts_v1.json"
CONVENTIONS_SHA256 = "2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733"
UTC = _dt.timezone.utc
EDGAR_TZ = ZoneInfo("America/New_York")
SEC = "https://www.sec.gov"
DAILY_URL = SEC + "/Archives/edgar/daily-index/{y}/QTR{q}/master.{d}.idx"
FULL_URL = SEC + "/Archives/edgar/full-index/{y}/QTR{q}/master.gz"
SUB_URL = SEC + "/Archives/edgar/data/{cik}/{acc}/{accession}.txt"
QUERY_LABEL = "research-edgar"
PAUSE = 0.2                       # 5 requests a second (E8)
ATTEMPTS = 2
MAX_WIRE = 150_000_000            # bytes on the wire
MAX_BODY = 400_000_000            # bytes after decompression
MAX_DOC = 25_000_000              # a kept document over this is over_cap (E3)
DEFAULT_DAYS = 10                 # scheduled runs look back this many weekdays
FORMS = frozenset({
    "8-K", "8-K/A", "6-K", "6-K/A", "SC 13D", "SC 13D/A", "SCHEDULE 13D", "SCHEDULE 13D/A", "SC TO-T", "SC TO-T/A",
    "SC 14D9", "SC 14D9/A", "DEFM14A", "PREM14A", "S-4", "S-4/A", "425"})
PRIORITY_ITEMS = ("1.01", "2.01", "2.02", "5.02", "7.01", "8.01", "9.01")
PARTY_TAGS = ("FILER", "FILED-BY", "SUBJECT-COMPANY")
_RUN = re.compile(r"ce-\d{8}T\d{6}Z-[0-9a-f]{8}")
_ACC = re.compile(r"[0-9]{10}-[0-9]{2}-[0-9]{6}")
_FILE = re.compile(r"edgar/data/([0-9]{1,10})/([0-9]{10}-[0-9]{2}-[0-9]{6})\.txt")
_TAG = re.compile(r"^<([A-Z][A-Z0-9-]*)>([^\r\n<]*)$", re.M)
_MONTHS = {m: i for i, m in enumerate(("January", "February", "March", "April", "May", "June", "July", "August",
                                       "September", "October", "November", "December"), 1)}
_MONTHS.update({m[:3]: i for m, i in list(_MONTHS.items())})

TABLE_DAYS, TABLE_FILINGS = "research_catalyst_index_days", "research_catalyst_filings"
TABLE_DOCS, TABLE_RUNS = "research_catalyst_documents", "research_catalyst_runs"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T, _B, _D = "STRING", "INTEGER", "TIMESTAMP", "BOOLEAN", "DATE"
_RUNF = _f("edgar_run", _S, "REQUIRED", "the run (research_catalyst_runs.edgar_run)")
_DEC = _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)")
SCHEMAS: Dict[str, List[Dict[str, str]]] = {
    TABLE_DAYS: [_RUNF, _f("index_date", _D, "REQUIRED", "the business day"),
                 _f("url", _S, "REQUIRED", "the daily index's address"), _f("http", _I, "NULLABLE", "HTTP status"),
                 _f("outcome", _S, "REQUIRED", "accepted, absent or why not"),
                 _f("retrieved_at", _T, "REQUIRED", "when the read returned"),
                 _f("body_sha256", _S, "NULLABLE", "SHA-256 of the index as decoded"),
                 _f("body_bytes", _I, "NULLABLE", "its length"),
                 _f("body_gz_b64", _S, "NULLABLE", "the index, gzip then base64"),
                 _f("last_data_received", _D, "NULLABLE", "the index's own Last Data Received date"),
                 _f("index_rows", _I, "NULLABLE", "index rows"), _f("selected", _I, "NULLABLE", "accessions of the forms"),
                 _f("index_complete", _B, "REQUIRED", "parsed whole and names the day"),
                 _f("reconciled", _B, "REQUIRED", "checked against the quarter's full index"),
                 _f("full_last_data", _D, "NULLABLE", "the full index's Last Data Received date"),
                 _f("full_sha256", _S, "NULLABLE", "SHA-256 of the full index as decoded"),
                 _f("missing_in_daily", _I, "NULLABLE", "accessions of the forms in the full index only"),
                 _f("extra_in_daily", _I, "NULLABLE", "accessions of the forms in the daily index only"),
                 _f("collection_complete", _B, "REQUIRED", "every selected accession has a complete stored revision"),
                 _f("final", _B, "REQUIRED", "index complete, reconciled with no difference, collection complete"),
                 _DEC],
    TABLE_FILINGS: [_RUNF, _f("accession", _S, "REQUIRED", "accession number"),
                    _f("revision_id", _S, "NULLABLE", "SHA-256 of the header and the inventory (complete reads)"),
                    _f("index_date", _D, "REQUIRED", "the day it was listed"),
                    _f("index_form", _S, "REQUIRED", "the form as indexed"),
                    _f("index_ciks", _S, "REQUIRED", "JSON: the CIKs the index lists it under"),
                    _f("source", _S, "REQUIRED", "daily | full (found only by reconciliation)"),
                    _f("status", _S, "REQUIRED", "complete | incomplete | failed"),
                    _f("reason", _S, "NULLABLE", "why not complete"), _f("http", _I, "NULLABLE", "HTTP status"),
                    _f("attempts", _I, "REQUIRED", "requests made"),
                    _f("attempt_log", _S, "REQUIRED", "JSON: every attempt's status and retrieval time"),
                    _f("form", _S, "NULLABLE", "TYPE in the header"),
                    _f("parties", _S, "NULLABLE", "JSON: [{role, cik, name}] from FILER, FILED-BY, SUBJECT-COMPANY"),
                    _f("items", _S, "NULLABLE", "JSON: every ITEMS value"),
                    _f("priority_items", _S, "NULLABLE", "JSON: the flagged items present"),
                    _f("period", _S, "NULLABLE", "PERIOD as given"),
                    _f("published_at", _D, "NULLABLE", "FILING-DATE"),
                    _f("filing_date_change", _S, "NULLABLE", "DATE-OF-FILING-DATE-CHANGE as given"),
                    _f("acceptance_raw", _S, "NULLABLE", "ACCEPTANCE-DATETIME as given (Eastern)"),
                    _f("accepted_at", _T, "NULLABLE", "acceptance in UTC"),
                    _f("publicly_available_at", _T, "NULLABLE", "NULL in 1.0.0 (Q3)"),
                    _f("first_seen_at", _T, "REQUIRED", "the listing index's retrieval"),
                    _f("retrieved_at", _T, "REQUIRED", "the submission's retrieval"),
                    _f("verified_at", _T, "NULLABLE", "when the header checks passed"),
                    _f("public_document_count", _I, "NULLABLE", "PUBLIC-DOCUMENT-COUNT"),
                    _f("documents", _I, "NULLABLE", "<DOCUMENT> blocks"),
                    _f("kept", _I, "NULLABLE", "documents kept"), _f("listed_only", _I, "NULLABLE", "inventoried only"),
                    _f("over_cap", _I, "NULLABLE", "kept-class documents over the cap"),
                    _f("submission_sha256", _S, "NULLABLE", "SHA-256 of the submission as decoded"),
                    _f("submission_bytes", _I, "NULLABLE", "its length"),
                    _f("header_gz_b64", _S, "NULLABLE", "the SEC-HEADER block, gzip then base64"),
                    _f("parser_version", _S, "REQUIRED", "parser"), _DEC],
    TABLE_DOCS: [_RUNF, _f("accession", _S, "REQUIRED", "accession"), _f("revision_id", _S, "REQUIRED", "filing revision"),
                 _f("sequence", _S, "NULLABLE", "SEQUENCE"), _f("filename", _S, "NULLABLE", "FILENAME"),
                 _f("doc_type", _S, "NULLABLE", "TYPE"), _f("description", _S, "NULLABLE", "DESCRIPTION"),
                 _f("disposition", _S, "REQUIRED", "kept | listed | over_cap"),
                 _f("encoding", _S, "REQUIRED", "text | uuencoded"),
                 _f("raw_bytes", _I, "REQUIRED", "length of the <TEXT> block"),
                 _f("raw_sha256", _S, "REQUIRED", "SHA-256 of the <TEXT> block"),
                 _f("content_sha256", _S, "REQUIRED", "visible text (HTML, text) or the raw block"),
                 _f("body_gz_b64", _S, "NULLABLE", "the <TEXT> block, gzip then base64 (kept only)"),
                 _f("body_sha256", _S, "NULLABLE", "SHA-256 of body_gz_b64 as stored (kept only)"), _DEC],
    TABLE_RUNS: [_RUNF, _DEC, _f("days", _S, "REQUIRED", "JSON: the days asked"),
                 _f("report", _S, "REQUIRED", "JSON: counts"), _f("report_sha256", _S, "REQUIRED", "SHA-256 of report"),
                 _f("digests", _S, "REQUIRED", "JSON: rows and digest of every other table, as read back"),
                 _f("conventions_sha256", _S, "REQUIRED", "SHA-256 of research_catalysts_v1.json"),
                 _f("script_version", _S, "REQUIRED", "version"), _f("code_commit", _S, "NULLABLE", "commit"),
                 _f("run_id", _S, "NULLABLE", "workflow run"),
                 _f("manifest_sha256", _S, "REQUIRED", "SHA-256 of every other field of this row, edgar_run included")],
}
PARTITION = {TABLE_DAYS: "index_date", TABLE_FILINGS: "index_date", TABLE_DOCS: None, TABLE_RUNS: None}
CLUSTER = {TABLE_DAYS: ["index_date"], TABLE_FILINGS: ["accession"], TABLE_DOCS: ["accession"], TABLE_RUNS: None}
FIELDS = {t: tuple(f["name"] for f in s if f["name"] != "edgar_run") for t, s in SCHEMAS.items()}
TIMESTAMPS = ("decided_at", "retrieved_at", "first_seen_at", "verified_at", "accepted_at", "publicly_available_at")
DATES = ("index_date", "last_data_received", "full_last_data", "published_at")
ORDER = (TABLE_DAYS, TABLE_FILINGS, TABLE_DOCS)
DOC_META = tuple(k for k in FIELDS[TABLE_DOCS] if k != "body_gz_b64")      # body bound through body_sha256
MANIFEST_FIELDS = ("edgar_run",) + tuple(k for k in FIELDS[TABLE_RUNS] if k != "manifest_sha256")


def manifest_sha(row: Dict[str, Any]) -> str:
    return rc.sha_text(json.dumps([rc._norm(row.get(k)) for k in MANIFEST_FIELDS], separators=(",", ":")))


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-edgar] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_EDGAR", "on").lower() not in ("off", "0", "false", "no")


def check_conventions(path: Path = CONVENTIONS_PATH) -> None:
    try:
        got = rc.sha_bytes(path.read_bytes())
    except OSError:
        raise Stop("the catalyst conventions are missing") from None
    if got != CONVENTIONS_SHA256:
        raise Stop("the catalyst conventions are not the frozen 1.0.0")


def user_agent() -> str:
    ua = (rh._env("TFB_SEC_USER_AGENT") or "").strip()
    if not re.search(r"\S+@\S+\.\S+", ua) or len(ua) > 200 or any(c in ua for c in "\r\n"):
        raise Stop("TFB_SEC_USER_AGENT must declare a contact (name and e-mail) before the SEC is read")
    return ua


def _gz64(b: bytes) -> str:
    return base64.b64encode(gzip.compress(b, mtime=0)).decode("ascii")


# --------------------------------------------------------------------------- fetching
def fetch(url: str, ua: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """One GET, accepted only when its completeness is proven: either (identity) exactly one Content-Length equal to
    the bytes read and no Transfer-Encoding, or (Content-Encoding gzip) one gzip member that decodes to its end - its
    CRC-32 and length trailer checked - with nothing after it, and a Content-Length, if given, equal to the bytes
    read. No Content-Range; nothing raised anywhere. {http, body (decoded), ok, retrieved_at}."""
    req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept-Encoding": "gzip"})
    http, body, ok, at = None, b"", False, None
    try:
        with opener(req, 120) as resp:
            http = getattr(resp, "status", None)
            fields = [(k.lower(), str(v).strip()) for k, v in (getattr(resp, "headers", None) or {}).items()]
            lengths = [v for k, v in fields if k == "content-length"]
            codings = [v.lower() for k, v in fields if k == "transfer-encoding"]
            encodings = [v.lower() for k, v in fields if k == "content-encoding"]
            partial = any(k == "content-range" for k, _ in fields)
            try:
                raw = resp.read(MAX_WIRE + 1)
            except IncompleteRead:
                raw, partial = b"", True
            at = rc._stamp(now_fn())
            if http == 200 and not partial and len(raw) <= MAX_WIRE:
                if not encodings:
                    ok, body = lengths == [str(len(raw))] and not codings, raw
                elif encodings == ["gzip"] and (not lengths or lengths == [str(len(raw))]):
                    d = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    out = d.decompress(raw, MAX_BODY + 1)
                    ok = d.eof and not d.unused_data and not d.unconsumed_tail and len(out) <= MAX_BODY
                    body = out
    except Exception:  # noqa: BLE001 - the status only
        ok = False
    return {"http": http, "body": body if ok else b"", "ok": ok, "retrieved_at": at or rc._stamp(now_fn())}


# --------------------------------------------------------------------------- indexes
def gunzip(raw: bytes) -> Optional[bytes]:
    """One whole gzip member and nothing after it, or None."""
    try:
        d = zlib.decompressobj(16 + zlib.MAX_WBITS)
        out = d.decompress(raw, MAX_BODY + 1)
    except zlib.error:
        return None
    return out if d.eof and not d.unused_data and not d.unconsumed_tail and len(out) <= MAX_BODY else None


def quarter(day: _dt.date) -> int:
    return (day.month - 1) // 3 + 1


def _ldr(text: str) -> Optional[str]:
    m = re.search(r"^Last Data Received:\s+([A-Z][a-z]{2,8}) ([0-9]{1,2}), ([0-9]{4})\s*$", text, re.M)
    if not m or m.group(1) not in _MONTHS:
        return None
    try:
        return _dt.date(int(m.group(3)), _MONTHS[m.group(1)], int(m.group(2))).isoformat()
    except ValueError:
        return None


def parse_index(body: bytes, day: Optional[_dt.date]) -> Dict[str, Any]:
    """A master index read whole: {rows: [(cik, name, form, date, accession)], last_data, complete, why}. Complete
    only when the column line and the rule follow the header, every row after them has five fields, a numeric CIK,
    an 8-digit date (the day itself for a daily index) and a file name that names its own CIK and an accession."""
    try:
        text = body.decode("latin-1")
    except Exception:  # noqa: BLE001
        return {"rows": [], "last_data": None, "complete": False, "why": "not text"}
    lines = text.splitlines()
    try:
        at = lines.index("CIK|Company Name|Form Type|Date Filed|Filename")
    except ValueError:
        try:
            at = lines.index("CIK|Company Name|Form Type|Date Filed|File Name")
        except ValueError:
            return {"rows": [], "last_data": _ldr(text), "complete": False, "why": "no column line"}
    if at + 1 >= len(lines) or not re.fullmatch(r"-{20,}", lines[at + 1].strip()):
        return {"rows": [], "last_data": _ldr(text), "complete": False, "why": "no rule under the column line"}
    rows, why = [], None
    want = day.strftime("%Y%m%d") if day else None
    for line in lines[at + 2:]:
        if not line.strip():
            continue
        p = line.split("|")
        m = _FILE.fullmatch(p[4]) if len(p) == 5 else None
        date = p[3].replace("-", "") if len(p) == 5 and re.fullmatch(r"[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}", p[3]) \
            else ""
        if not m or not p[0].isdigit() or not date or m.group(1) != p[0] or (want and date != want):
            why = "a row that is not an index row"
            break
        rows.append((p[0], p[1], p[2], date, m.group(2)))
    last = _ldr(text)
    complete = why is None and bool(rows) and (day is None or last == day.isoformat())
    if why is None and not complete:
        why = "the index does not name its day" if rows else "an empty index"
    return {"rows": rows, "last_data": last, "complete": complete, "why": why}


def selected(rows: Sequence[Tuple[str, str, str, str, str]]) -> Dict[str, Dict[str, Any]]:
    """accession -> {form, ciks, date} for the frozen forms; an accession listed under several CIKs once."""
    out: Dict[str, Dict[str, Any]] = {}
    for cik, _name, form, date, acc in rows:
        if form not in FORMS:
            continue
        e = out.setdefault(acc, {"form": form, "ciks": set(), "date": date})
        e["ciks"].add(cik)
        if e["form"] != form:
            e["form"] = min(e["form"], form)
    return out


# --------------------------------------------------------------------------- submissions
def _tags(block: str) -> Dict[str, List[str]]:
    out: Dict[str, List[str]] = {}
    for m in _TAG.finditer(block):
        out.setdefault(m.group(1), []).append(m.group(2).strip())
    return out


def _kept_class(doc_type: str, form: str, seq: str) -> bool:
    t = doc_type.upper()
    if t.startswith("EX-101") or t in ("GRAPHIC", "XML", "ZIP", "JSON", "EXCEL", "PDF") and seq != "1":
        return False
    return t.startswith("EX-") or t == form.upper() or seq == "1"


def parse_submission(body: bytes) -> Dict[str, Any]:
    """The complete submission read: {header, fields, parties, documents} or {why}. Nothing is taken from the
    documents' own text."""
    text = body.decode("latin-1")
    s = text.strip()
    if not (s.startswith("<SEC-DOCUMENT>") and s.endswith("</SEC-DOCUMENT>")):
        return {"why": "not a whole EDGAR submission"}
    h = re.search(r"<SEC-HEADER>.*?</SEC-HEADER>", text, re.S)
    if not h or text.count("<SEC-HEADER>") != 1:
        return {"why": "no single SEC header"}
    header = h.group(0)
    parties = []
    for m in re.finditer(r"<(" + "|".join(PARTY_TAGS) + r")>(.*?)</\1>", header, re.S):
        t = _tags(m.group(2))
        for cik, name in zip(t.get("CIK", []), t.get("CONFORMED-NAME", [])):
            parties.append({"role": m.group(1), "cik": cik.lstrip("0") or "0", "name": name})
    top = re.sub(r"<(" + "|".join(PARTY_TAGS) + r"|REPORTING-OWNER|ISSUER)>.*?</\1>", "", header, flags=re.S)
    fields = _tags(top)
    docs = []
    for m in re.finditer(r"<DOCUMENT>\n?(.*?)</DOCUMENT>", text, re.S):
        blk = m.group(1)
        t = blk.find("<TEXT>")
        e = blk.rfind("</TEXT>")
        if t < 0 or e < t:
            return {"why": "a document without its text"}
        meta = _tags(blk[:t])
        one = {k: (meta[k][0] if len(meta.get(k, [])) == 1 else None) for k in ("TYPE", "SEQUENCE", "FILENAME",
                                                                               "DESCRIPTION")}
        if not one["TYPE"]:
            return {"why": "a document without one TYPE"}
        raw = blk[t + len("<TEXT>"):e].encode("latin-1")
        docs.append(dict(one, raw=raw))
    if text.count("<DOCUMENT>") != len(docs):
        return {"why": "a document block is not whole"}
    return {"header": header, "fields": fields, "parties": parties, "documents": docs}


def content_sha(filename: Optional[str], raw: bytes) -> Tuple[str, str]:
    """(encoding, content SHA): visible text for HTML and text, the raw block otherwise - and the raw block whenever
    the visible text is empty, so two different files never share one content hash."""
    uu = raw.lstrip()[:6] == b"begin " or raw.lstrip()[:6] == b"<PDF>\n"
    name = (filename or "").lower()
    if not uu and name.endswith((".htm", ".html", ".txt", ".xml")):
        visible = rn.plain_text(raw.decode("latin-1"))[0]
        if visible.strip():
            return "text", rc.sha_text(CANON + "|" + " ".join(visible.split()))
    return ("uuencoded" if uu else "text"), rc.sha_text("raw|" + rc.sha_bytes(raw))


def verify(acc: str, entry: Dict[str, Any], sub: Dict[str, Any]) -> Optional[str]:
    """E4: the submission's own header confirms the listing."""
    f = sub["fields"]
    one = lambda k: f[k][0] if len(f.get(k, [])) == 1 else None  # noqa: E731
    if one("ACCESSION-NUMBER") != acc:
        return "the header names another accession"
    if one("TYPE") != entry["form"]:
        return "the header names another form"
    if one("FILING-DATE") != entry["date"]:
        return "the header names another filing date"
    if not re.fullmatch(r"[0-9]{14}", one("ACCEPTANCE-DATETIME") or ""):
        return "the header gives no acceptance time"
    ciks = {p["cik"] for p in sub["parties"]}
    if not entry["ciks"] <= ciks:
        return "the header does not name every CIK the index lists"
    count = one("PUBLIC-DOCUMENT-COUNT")
    if not (count or "").isdigit() or int(count) != len(sub["documents"]):
        return "the documents do not number PUBLIC-DOCUMENT-COUNT"
    return None


def filing_rows(acc: str, entry: Dict[str, Any], got: Dict[str, Any], log: List[Dict[str, Any]], first_seen: str,
                now_fn: Callable[[], _dt.datetime]) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """The filing row and its document rows (complete or incomplete), or a failed row and no documents."""
    base = {"accession": acc, "revision_id": None, "index_date": _iso(entry["date"]), "index_form": entry["form"],
            "index_ciks": json.dumps(sorted(entry["ciks"], key=int)), "source": entry.get("source", "daily"),
            "status": "failed", "reason": None, "http": got["http"], "attempts": len(log),
            "attempt_log": json.dumps(log, separators=(",", ":")), "form": None,
            "parties": None, "items": None, "priority_items": None, "period": None, "published_at": None,
            "filing_date_change": None, "acceptance_raw": None, "accepted_at": None, "publicly_available_at": None,
            "first_seen_at": first_seen, "retrieved_at": got["retrieved_at"], "verified_at": None,
            "public_document_count": None, "documents": None, "kept": None, "listed_only": None, "over_cap": None,
            "submission_sha256": None, "submission_bytes": None, "header_gz_b64": None,
            "parser_version": PARSER_VERSION}
    if not got["ok"]:
        return dict(base, reason="not a complete HTTP 200"), []
    sub = parse_submission(got["body"])
    why = sub.get("why") or verify(acc, entry, sub)
    if why:
        return dict(base, reason=why, submission_sha256=rc.sha_bytes(got["body"]),
                    submission_bytes=len(got["body"])), []
    f = sub["fields"]
    form = f["TYPE"][0]
    docs, inventory, over = [], [], 0
    for d in sub["documents"]:
        enc, csha = content_sha(d["FILENAME"], d["raw"])
        keep = _kept_class(d["TYPE"], form, d["SEQUENCE"] or "")
        disp = "listed" if not keep else ("over_cap" if len(d["raw"]) > MAX_DOC else "kept")
        over += disp == "over_cap"
        docs.append({"accession": acc, "sequence": d["SEQUENCE"], "filename": d["FILENAME"], "doc_type": d["TYPE"],
                     "description": d["DESCRIPTION"], "disposition": disp, "encoding": enc, "raw_bytes": len(d["raw"]),
                     "raw_sha256": rc.sha_bytes(d["raw"]), "content_sha256": csha,
                     "body_gz_b64": _gz64(d["raw"]) if disp == "kept" else None})
        docs[-1]["body_sha256"] = rc.sha_text(docs[-1]["body_gz_b64"]) if docs[-1]["body_gz_b64"] else None
        inventory.append([d["SEQUENCE"], d["FILENAME"], d["TYPE"], disp, csha])
    header = sub["header"]
    revision = rc.sha_text(json.dumps([" ".join(header.split()), inventory], separators=(",", ":")))
    for d in docs:
        d["revision_id"] = revision
    raw_acc = f["ACCEPTANCE-DATETIME"][0]
    accepted = _dt.datetime.strptime(raw_acc, "%Y%m%d%H%M%S").replace(tzinfo=EDGAR_TZ).astimezone(UTC)
    items = f.get("ITEMS", [])
    row = dict(base, revision_id=revision, status="incomplete" if over else "complete",
               reason=f"{over} kept-class document(s) over the cap" if over else None, form=form,
               parties=json.dumps(sub["parties"], separators=(",", ":")), items=json.dumps(items),
               priority_items=json.dumps([i for i in PRIORITY_ITEMS if i in items]),
               period=(f.get("PERIOD") or [None])[0], published_at=_iso(f["FILING-DATE"][0]),
               filing_date_change=(f.get("DATE-OF-FILING-DATE-CHANGE") or [None])[0], acceptance_raw=raw_acc,
               accepted_at=rc._stamp(accepted), verified_at=rc._stamp(now_fn()),
               public_document_count=int(f["PUBLIC-DOCUMENT-COUNT"][0]), documents=len(docs),
               kept=sum(d["disposition"] == "kept" for d in docs),
               listed_only=sum(d["disposition"] == "listed" for d in docs), over_cap=over,
               submission_sha256=rc.sha_bytes(got["body"]), submission_bytes=len(got["body"]), header_gz_b64=_gz64(
                   header.encode("latin-1")))
    return row, docs


def _iso(yyyymmdd: str) -> str:
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


# --------------------------------------------------------------------------- the run
def weekdays(end: _dt.date, n: int) -> List[_dt.date]:
    out, d = [], end
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d -= _dt.timedelta(days=1)
    return sorted(out)


def sql_state(project: str, dataset: str, first: str, last: str) -> str:
    """Final days and complete filings of runs that have a run row, each with its run (verified before it is
    trusted)."""
    for d in (first, last):
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", d):
            raise Stop("a read this script does not make")
    t = lambda n: f"`{project}.{dataset}.{n}`"  # noqa: E731
    return (f"SELECT 'day' AS kind, CAST(x.index_date AS STRING) AS k, x.edgar_run AS run "
            f"FROM {t(TABLE_DAYS)} AS x JOIN {t(TABLE_RUNS)} AS r USING (edgar_run) "
            f"WHERE x.index_date BETWEEN DATE '{first}' AND DATE '{last}' AND x.final UNION ALL "
            f"SELECT 'filing', x.accession, x.edgar_run "
            f"FROM {t(TABLE_FILINGS)} AS x JOIN {t(TABLE_RUNS)} AS r USING (edgar_run) "
            f"WHERE x.index_date BETWEEN DATE '{first}' AND DATE '{last}' AND x.status = 'complete'")


def verify_run(rq: Callable[[str], List[Dict[str, Any]]], project: str, dataset: str, run: str) -> bool:
    """A run is trusted only with ONE run row whose manifest and report hashes match, this version's pin, and digests
    equal to its tables as read back now (documents through their metadata, the body bound by body_sha256). A read
    that FAILS is raised: an outage is not damage."""
    if not _RUN.fullmatch(run or ""):
        return False
    man = rq(sql_readback(project, dataset, TABLE_RUNS, run))
    tables = {}
    if len(man) == 1:
        tables = {t: rq(sql_readback(project, dataset, t, run, DOC_META if t == TABLE_DOCS else None)) for t in ORDER}
    try:
        if len(man) != 1:
            return False
        m = man[0]
        if manifest_sha(m) != str(m.get("manifest_sha256")) or str(m.get("conventions_sha256")) != CONVENTIONS_SHA256:
            return False
        if rc.sha_text(str(m.get("report"))) != str(m.get("report_sha256")):
            return False
        digests = json.loads(str(m.get("digests")))
        for t in ORDER:
            fields = DOC_META if t == TABLE_DOCS else FIELDS[t]
            d = digests.get("documents_meta" if t == TABLE_DOCS else t) or {}
            if str(d.get("rows")) != str(len(tables[t])) or d.get("sha256") != rc.rows_digest(tables[t], fields):
                return False
        return True
    except (Stop, ValueError, TypeError, KeyError, AttributeError):
        return False


def sql_readback(project: str, dataset: str, table: str, run: str, fields: Optional[Sequence[str]] = None) -> str:
    if not _RUN.fullmatch(run or "") or table not in SCHEMAS:
        raise Stop("a read this script does not make")

    def col(k: str) -> str:
        if k in DATES:
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in TIMESTAMPS:
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    return (f"SELECT x.edgar_run, {', '.join(col(k) for k in (fields or FIELDS[table]))} "
            f"FROM `{project}.{dataset}.{table}` AS x WHERE x.edgar_run = '{run}'")


def run(session: Any, project: str, dataset: str, location: str, ua: str, days: Sequence[_dt.date], *,
        opener: Callable[..., Any], sleep: Callable[[float], None], now_fn: Callable[[], _dt.datetime],
        write: bool, max_filings: Optional[int] = None) -> Dict[str, Any]:
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    started = now_fn().astimezone(UTC)
    final_days, stored = set(), set()
    if write:                                       # the first run creates the tables before it reads them
        for table in ORDER + (TABLE_RUNS,):
            asd.ensure_table(session, project, dataset, table, spec=_spec(table))
    if write and days:
        state = rq(sql_state(project, dataset, days[0].isoformat(), days[-1].isoformat()))
        trusted: Dict[str, bool] = {}
        for r in state:
            run_ = str(r.get("run"))
            if run_ not in trusted:
                try:
                    trusted[run_] = verify_run(rq, project, dataset, run_)
                except Stop:
                    raise
                except Exception as exc:  # noqa: BLE001 - an unreadable archive is not damage: stop, publish nothing
                    raise Stop("the committed state cannot be read, so it is not verified: nothing is published") \
                        from exc
            if not trusted[run_]:
                continue                            # an unverified run proves nothing: the work is done again
            if r["kind"] == "day":
                final_days.add(str(r["k"]))
            elif r["kind"] == "filing":
                stored.add(str(r["k"]))
    calls = [0]

    def get(url: str) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
        got, log = {"ok": False, "http": None, "body": b"", "retrieved_at": rc._stamp(now_fn())}, []
        for n in range(1, ATTEMPTS + 1):
            got = fetch(url, ua, opener, now_fn)
            calls[0] += 1
            log.append({"attempt": n, "http": got["http"], "ok": got["ok"], "retrieved_at": got["retrieved_at"]})
            sleep(PAUSE)
            if got["ok"] or got["http"] == 404:
                break
        return got, log

    full_cache: Dict[Tuple[int, int], Dict[str, Any]] = {}

    def full_index(day: _dt.date) -> Dict[str, Any]:
        key = (day.year, quarter(day))
        if key not in full_cache:
            got, _ = get(FULL_URL.format(y=day.year, q=quarter(day)))
            body = gunzip(got["body"]) if got["ok"] else None          # master.gz is itself a gzip file
            parsed = parse_index(body, None) if body is not None else {"rows": [], "complete": False,
                                                                        "last_data": None, "why": "not read"}
            full_cache[key] = dict(parsed, sha=rc.sha_bytes(body) if body is not None else None)
        return full_cache[key]

    day_rows, filing_rows_, doc_rows = [], [], []
    budget = max_filings
    for day in days:
        if day.isoformat() in final_days:
            continue
        url = DAILY_URL.format(y=day.year, q=quarter(day), d=day.strftime("%Y%m%d"))
        got, _ = get(url)
        idx = parse_index(got["body"], day) if got["ok"] else {"rows": [], "complete": False, "last_data": None,
                                                               "why": "absent" if got["http"] == 404 else
                                                               "not a complete HTTP 200"}
        sel = selected(idx["rows"]) if idx["complete"] else {}
        for e in sel.values():
            e["source"] = "daily"
        full = full_index(day)
        reconciled, missing, extra = False, None, None
        if full.get("complete") and full.get("last_data") and full["last_data"] >= day.isoformat():
            fsel = selected([r for r in full["rows"] if r[3] == day.strftime("%Y%m%d")])
            missing, extra = sorted(set(fsel) - set(sel)), sorted(set(sel) - set(fsel))
            reconciled = idx["complete"]
            for acc in missing:
                sel[acc] = dict(fsel[acc], source="full")
            missing, extra = len(missing), len(extra)
        done = True
        for acc in sorted(sel):
            if acc in stored:
                continue
            if budget is not None and budget <= 0:
                done = False
                continue
            e = sel[acc]
            cik = sorted(e["ciks"], key=int)[0]
            g, log = get(SUB_URL.format(cik=cik, acc=acc.replace("-", ""), accession=acc))
            frow, docs = filing_rows(acc, e, g, log, got["retrieved_at"], now_fn)
            filing_rows_.append(frow)
            doc_rows.extend(docs)
            if budget is not None:
                budget -= 1
            if frow["status"] == "complete":
                stored.add(acc)
            else:
                done = False
        collected = idx["complete"] and done
        day_rows.append({"index_date": day.isoformat(), "url": url, "http": got["http"],
                         "outcome": "accepted" if idx["complete"] else (idx.get("why") or "not complete"),
                         "retrieved_at": got["retrieved_at"],
                         "body_sha256": rc.sha_bytes(got["body"]) if got["ok"] else None,
                         "body_bytes": len(got["body"]) if got["ok"] else None,
                         "body_gz_b64": _gz64(got["body"]) if got["ok"] else None,
                         "last_data_received": idx.get("last_data"), "index_rows": len(idx["rows"]) if got["ok"] else None,
                         "selected": len(sel) if idx["complete"] else None, "index_complete": idx["complete"],
                         "reconciled": reconciled, "full_last_data": full.get("last_data"),
                         "full_sha256": full.get("sha"), "missing_in_daily": missing, "extra_in_daily": extra,
                         "collection_complete": collected,
                         "final": bool(idx["complete"] and reconciled and not missing and not extra and collected)})
    decided = now_fn().astimezone(UTC)                     # after the evidence
    stamp = rc._stamp(decided)
    report = {"days": len(day_rows), "final": sum(r["final"] for r in day_rows),
              "index_complete": sum(r["index_complete"] for r in day_rows),
              "filings": {s: sum(f["status"] == s for f in filing_rows_) for s in ("complete", "incomplete", "failed")},
              "documents": {s: sum(d["disposition"] == s for d in doc_rows) for s in ("kept", "listed", "over_cap")},
              "requests": calls[0], "script_version": __version__}
    rows = {TABLE_DAYS: [dict(r, decided_at=stamp) for r in day_rows],
            TABLE_FILINGS: [dict(r, decided_at=stamp) for r in filing_rows_],
            TABLE_DOCS: [dict(r, decided_at=stamp) for r in doc_rows]}
    out = {"report": report, "rows": rows, "days": [d.isoformat() for d in days], "decided": decided, "stamp": stamp,
           "started": started}
    if write:
        out["edgar_run"] = publish(session, project, dataset, location, out)
    return out


def _spec(table: str) -> Tuple[List[Dict[str, str]], Optional[str], List[str], str]:
    return SCHEMAS[table], PARTITION[table], CLUSTER[table] or [], f"Research catalyst EDGAR: {table}; append-only"


def publish(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any]) -> str:
    stamp = res["stamp"]
    run_id_ = "ce-" + res["started"].strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    gh_run = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    kept = {t: [dict(r, edgar_run=run_id_) for r in res["rows"][t]] for t in ORDER}
    for t in ORDER:
        if kept[t]:
            asd.load(session, project, dataset, location, t, None, kept[t], gh_run, schema=SCHEMAS[t],
                     disposition="WRITE_APPEND")
    digests = {}
    for t in ORDER:
        back = rq(sql_readback(project, dataset, t, run_id_))
        if len(back) != len(kept[t]) or any(b.get("edgar_run") != run_id_ for b in back) \
                or rc.rows_digest(back, FIELDS[t]) != rc.rows_digest(kept[t], FIELDS[t]):
            raise Stop(f"the rows written to {t} are not the rows kept: no run row is written")
        digests[t] = {"rows": len(back), "sha256": rc.rows_digest(back, FIELDS[t])}
        if t == TABLE_DOCS:
            digests["documents_meta"] = {"rows": len(back), "sha256": rc.rows_digest(back, DOC_META)}
    text = json.dumps(res["report"], sort_keys=True, separators=(",", ":"))
    row = {"edgar_run": run_id_, "decided_at": stamp, "days": json.dumps(res["days"]), "report": text,
           "report_sha256": rc.sha_text(text), "digests": json.dumps(digests, sort_keys=True, separators=(",", ":")),
           "conventions_sha256": CONVENTIONS_SHA256, "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": gh_run or None}
    row["manifest_sha256"] = manifest_sha(row)
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], gh_run, schema=SCHEMAS[TABLE_RUNS],
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run_id_))
    if len(back) != 1 or any(k not in back[0] for k in FIELDS[TABLE_RUNS]) \
            or any(rc._norm(back[0][k]) != rc._norm(row.get(k)) for k in FIELDS[TABLE_RUNS]):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run_id_}: " + ", ".join(f"{t.replace('research_catalyst_', '')} {digests[t]['rows']}"
                                                  for t in ORDER))
    return run_id_


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Callable[..., Any] = None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="EDGAR's filings of the frozen forms, every filer. Decides nothing.")
    ap.add_argument("--write", action="store_true", help="append the tables, the run row last")
    ap.add_argument("--since", default=None, help="first day (YYYY-MM-DD; dispatch backfill)")
    ap.add_argument("--days", type=int, default=DEFAULT_DAYS, help="weekdays back from yesterday (New York)")
    ap.add_argument("--max-filings", type=int, default=None, help="read at most this many submissions")
    ap.add_argument("--out", default="research_catalyst_edgar.json", help="where the counts-only report goes")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_EDGAR is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        check_conventions()
        ua = user_agent()
        end = now_fn().astimezone(EDGAR_TZ).date() - _dt.timedelta(days=1)
        if args.since:
            try:
                start = _dt.date.fromisoformat(args.since)
            except ValueError:
                raise Stop("--since must be YYYY-MM-DD") from None
            if not _dt.date(2026, 1, 1) <= start <= end or (end - start).days > 120:
                raise Stop("--since must be within 120 days before yesterday")
            days = [start + _dt.timedelta(days=i) for i in range((end - start).days + 1)]
            days = [d for d in days if d.weekday() < 5]
        else:
            if not 1 <= args.days <= 30:
                raise Stop("--days must be 1 to 30")
            days = weekdays(end, args.days)
        if args.max_filings is not None and not 1 <= args.max_filings <= 100000:
            raise Stop("--max-filings must be a positive number")
        res = run(session if session is not None else ams.make_session(), project, dataset, location, ua, days,
                  opener=opener or ams._default_opener, sleep=sleep, now_fn=now_fn, write=args.write,
                  max_filings=args.max_filings)
        Path(args.out).write_text(json.dumps(dict(res["report"], recorded=bool(res.get("edgar_run")),
                                                  edgar_run=res.get("edgar_run")), sort_keys=True) + "\n",
                                  encoding="utf-8")
        r = res["report"]
        _out(f"days {r['days']} (final {r['final']}, index complete {r['index_complete']}), filings {r['filings']}, "
             f"documents {r['documents']}, requests {r['requests']}")
        if not args.write:
            _out("not recorded (no --write)")
        return 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries a name or the contact
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
