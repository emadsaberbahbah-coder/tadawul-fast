#!/usr/bin/env python3
"""scripts/research_reference.py - the bill series and the split events beside the research history.

WHY
The research registry (config/research_registry_v1.json) needs two things the bars do not carry. Its cash
rule is the US Treasury 4-week bill's coupon-equivalent yield, the last quote on or before each formation
date, and before_the_run says the bill series is archived with its source and date. Its dollar volume is
price as traded times shares as traded; the provider reports volume adjusted for later splits (not on every
split - the reconciliation found one where it was not), so the documented split events are needed
(ChatGPT, 17 Dec 2026: documented split events are the primary source, jumps in the close only a
cross-check, and the provider's values are kept as given, apart from any derived factor).

WHAT IT COLLECTS (config/research_reference_v1.json)
  bills    the daily bill rates of every tenor the source gives, a calendar year a request, from
           bills.from_year to this year, from two sources:
             treasury  the US Treasury's own Daily Treasury Bill Rates feed (home.treasury.gov):
                       the primary source (ChatGPT, 17 Dec 2026). The registered cash series is its
                       INDEX_DATE and ROUND_B1_YIELD_4WK_2 (the daily coupon equivalent), never the
                       CS_4WK_YIELD_AVG average.
             provider  the market-data provider's US Treasury bill-rates endpoint: a separate delivery
                       channel of the same official data, a cross-check
           The comparison of every formation-date quote, and what happens to a difference above one
           basis point, is the acceptance record's work.
  splits   the provider's split events for every stock whose bars count (its latest 'ok' fetch in
           research_fetches), one request a name, the ratio kept as the text given.

DATA ONLY. Nothing here ranks a name, measures a return, computes a factor or tests a rule, and nothing
live reads these tables.

WHAT IT WRITES (only with --write; every load is an append)
  research_reference_raw      every attempt of every page exactly as it arrived: the original bytes
                              (base64), their SHA-256 and size, the HTTP status, the page and attempt
                              numbers and the address asked (never the key) - a failed or refused
                              attempt included
  research_bill_rates         one row a source, date and tenor of an accepted answer
  research_split_events       one row a split event of an accepted answer
  research_reference_fetches  one row a request, written last so that it makes its rows count: part,
                              key, status, rows kept, rows found malformed, first and last date, pages,
                              the address and the answer's SHA-256 (one page: that page's SHA-256;
                              several: the SHA-256 of their SHA-256s in page order, one a line)
No code path truncates, replaces or deletes these tables.

HOW A READER USES IT
Bills: a year's rows are the rows whose fetch_id is that year's latest fetch with status 'ok' - the rule of
research_history. Splits: a name's events are those of its latest FINISHED splits fetch ('ok', 'no_data' or
'quarantined') only when that fetch is 'ok'. If the latest finished fetch is quarantined or no_data, the name
has no accepted events: a reader never falls back to an older 'ok' fetch (ChatGPT, 17 Dec 2026).

WHAT IS ACCEPTED (ChatGPT, 17 Dec 2026)
  bills    an answer is 'ok' only when every day it holds is in the year asked, the days and tenors are
           unique, every rate is a number or absent, at least one 4-week coupon equivalent is usable,
           and - for the Treasury - each entry has an explicit INDEX_DATE agreeing with its QUOTE_DATE
           where one is given. Anything else is 'unreadable', stores no rate and is read again: an
           unknown layout never becomes a rate.
  splits   an empty list is 'ok' with no event; the provider's 404 is 'no_data'; an answer that is not a
           list is 'unreadable' and read again; a list with a malformed event or two events on one day
           is 'quarantined': kept raw, no event stored, listed for review and not read again.
The bytes are decoded as strict UTF-8: an answer that is not is 'unreadable', never repaired.

RESUMES
  bills    a year is done for a source once it has an 'ok' fetch made more than complete_after_days
           after the year ended; until then (this year included) every run reads it again.
  splits   a name is done once it has an 'ok', 'no_data' or 'quarantined' splits fetch made after its
           latest 'ok' bars fetch, so every split that could have adjusted its stored bars has been asked
           for. A final sweep (--part splits --final) runs on 1 Jan 2027, after the bars collector's last
           December run, and fails if any name is still left without a finished splits fetch.
THE BUDGET COUNTS REQUESTS. The provider's day is checked for the requests the run plans (two pages a
provider bill year, one request a split name); every attempt to the provider, a retry included, then uses one of them. When they
are used the provider's live budget is asked again for a few more (refill_requests, at most refill_checks times a run), so a
year of three pages is read whole; the run stops when the day has no room. The Treasury's feed is not the provider's and is
not counted.

PAGES. The provider pages by offset. A page's links.next is never read as a yes or no and never followed: it must be the
bill-rates address of the year asked with a whole-number page[offset] equal to where the rows given end, and the next request
is rebuilt against the trusted address with that offset. meta.total must be the same whole number on every page and equal
the rows given. The Treasury's feed must hold exactly one properties block in every entry, each entry in the year asked.
A run also stops when its minutes are used or when requests keep failing.

THE LOG prints counts and years only - never a symbol.

SWITCH: repository Variable TFB_RESEARCH_REFERENCE=off reads and writes nothing (default on). Without
--write it reads a handful of keys and loads nothing.

ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT,
TFB_BQ_DATASET, TFB_BQ_LOCATION, TFB_RESEARCH_REFERENCE, TFB_RESEARCH_EODHD_SHARE,
TFB_RESEARCH_REFERENCE_MINUTES, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.1 (2026-12-18)  require a complete HTTP 200 before parsing a page. Log the actual status and
                     preserve partial bytes in refused attempts. A partial [] cannot certify zero events.
v1.0.0 (2026-12-17)  new. Before its first merge, ChatGPT's four corrections: year and layout checks
                     with the verified Treasury element names; split conflicts and malformed answers
                     quarantined; every page and attempt kept as original bytes; every provider attempt
                     counted against the day's budget, and a final split sweep on 1 Jan 2027.
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import hashlib
from http.client import IncompleteRead
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import archive_market_series as ams  # same folder: the BigQuery session and the opener
import archive_symbol_deep as asd    # same folder: table, load and provider helpers
import capture_safety as cs          # same folder: a query read in full, the outage-proof table check
import research_history as rh        # same folder: the bars' tables and small helpers

__version__ = "1.0.1"

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "config" / "research_reference_v1.json"
TABLE_BILLS = "research_bill_rates"
TABLE_SPLITS = "research_split_events"
TABLE_FETCHES = "research_reference_fetches"
TABLE_RAW = "research_reference_raw"
QUERY_LABEL = "research-reference"
TREASURY_URL = "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/pages/xml"
UA = "TFB-research-reference/1.0"
UTC = _dt.timezone.utc
PARTS = ("bills_provider", "bills_treasury", "splits")
SPLITS_DONE = ("ok", "no_data", "quarantined")
PROVIDER_PAGES = 2                      # a year holds about 1,500 rows; a page holds 1,000
CASH_TENOR = "4WK"

_S, _I, _F = "STRING", "INTEGER", "FLOAT"
_f = rh._f
SCHEMA_BILLS = [
    _f("source", _S, "REQUIRED", "treasury or provider"),
    _f("date", "DATE", "REQUIRED", "the day the rate is for (the Treasury's INDEX_DATE)"),
    _f("tenor", _S, "REQUIRED", "the bill's term as 4WK, 13WK and so on"),
    _f("discount", _F, "NULLABLE", "the bank discount rate of the day, percent, as given"),
    _f("coupon", _F, "NULLABLE", "the coupon-equivalent (investment) yield of the day, percent, as given"),
    _f("avg_discount", _F, "NULLABLE", "the source's average discount rate where it gives one"),
    _f("avg_coupon", _F, "NULLABLE", "the source's average coupon equivalent where it gives one"),
    _f("maturity_date", "DATE", "NULLABLE", "the maturity of the bill quoted"),
    _f("cusip", _S, "NULLABLE", "the CUSIP of the bill quoted"),
    _f("fetch_id", _S, "REQUIRED", "the request this row came from (research_reference_fetches)"),
]
SCHEMA_SPLITS = [
    _f("symbol", _S, "REQUIRED", "the provider's code with .US"),
    _f("date", "DATE", "REQUIRED", "the date the provider gives for the split"),
    _f("split", _S, "REQUIRED", "the ratio as the provider gives it: new shares / old shares"),
    _f("new_shares", _F, "REQUIRED", "the number before the slash"),
    _f("old_shares", _F, "REQUIRED", "the number after the slash"),
    _f("fetch_id", _S, "REQUIRED", "the request this row came from (research_reference_fetches)"),
]
SCHEMA_FETCHES = [
    _f("fetch_id", _S, "REQUIRED", "identity of the request; the rows it kept carry it"),
    _f("part", _S, "REQUIRED", "bills_provider, bills_treasury or splits"),
    _f("key", _S, "REQUIRED", "the year for bills, the provider's code with .US for splits"),
    _f("status", _S, "REQUIRED", "ok, no_data, failed, unreadable or quarantined"),
    _f("http", _I, "NULLABLE", "the last HTTP status"),
    _f("tries", _I, "NULLABLE", "attempts made, every page"),
    _f("rows", _I, "REQUIRED", "rows kept"),
    _f("bad_rows", _I, "REQUIRED", "problems found in the answer (an answer with any keeps no row)"),
    _f("first_date", "DATE", "NULLABLE", "the first date kept"),
    _f("last_date", "DATE", "NULLABLE", "the last date kept"),
    _f("pages", _I, "REQUIRED", "pages accepted"),
    _f("answer_bytes", _I, "NULLABLE", "size of the accepted pages as they arrived"),
    _f("answer_sha256", _S, "NULLABLE", "one page: its SHA-256; several: SHA-256 of their SHA-256s, a line each"),
    _f("source_url", _S, "REQUIRED", "the address asked, without the key"),
    _f("fetched_at", "TIMESTAMP", "REQUIRED", "when the answer arrived (UTC)"),
    _f("config_sha256", _S, "REQUIRED", "SHA-256 of the config file"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SCHEMA_RAW = [
    _f("fetch_id", _S, "REQUIRED", "the request (research_reference_fetches)"),
    _f("part", _S, "REQUIRED", "bills_provider, bills_treasury or splits"),
    _f("key", _S, "REQUIRED", "the year for bills, the provider's code with .US for splits"),
    _f("page", _I, "REQUIRED", "the page of the request, from 0"),
    _f("attempt", _I, "REQUIRED", "the attempt of that page, from 1"),
    _f("source_url", _S, "REQUIRED", "the address asked, without the key"),
    _f("http", _I, "NULLABLE", "the HTTP status of the attempt"),
    _f("outcome", _S, "REQUIRED", "accepted, rejected or error"),
    _f("body_b64", _S, "REQUIRED", "the bytes that arrived, base64; empty when none did"),
    _f("body_bytes", _I, "REQUIRED", "how many bytes arrived"),
    _f("body_sha256", _S, "REQUIRED", "SHA-256 of the bytes that arrived"),
    _f("received_at", "TIMESTAMP", "REQUIRED", "when the attempt ended (UTC)"),
]
TABLES = {
    TABLE_RAW: (SCHEMA_RAW, None, ["part", "key"],
                "Research reference: every attempt of every page as it arrived, original bytes and hash; "
                "append-only"),
    TABLE_BILLS: (SCHEMA_BILLS, None, ["source", "tenor", "date"],
                  "Research reference: daily US Treasury bill rates, the Treasury's feed (primary) and the "
                  "provider's (cross-check) (research_reference.py). A year's rows are those of its latest 'ok' "
                  "fetch; append-only"),
    TABLE_SPLITS: (SCHEMA_SPLITS, None, ["symbol", "date"],
                   "Research reference: the provider's split events as given (research_reference.py). "
                   "A symbol's rows are those of its latest 'ok' fetch; append-only"),
    TABLE_FETCHES: (SCHEMA_FETCHES, None, ["part", "key"],
                    "Research reference: one row a request, written after its rows; append-only"),
}


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[research_reference v{__version__}] {msg}\n")


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_REFERENCE", "on").lower() not in ("off", "0", "false", "no")


def load_config(path: Path = CONFIG_PATH) -> Tuple[Dict[str, Any], str]:
    data = path.read_bytes()
    return json.loads(data.decode("utf-8")), hashlib.sha256(data).hexdigest()


def _stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?Z?)?")


def _day(v: Any) -> Optional[str]:
    """A date as YYYY-MM-DD from a date, or from a date with a time of day (the Treasury's 2024-01-02T00:00:00)."""
    s = v.strip() if isinstance(v, str) else ""
    return rh.day_of(s[:10]) if _STAMP.fullmatch(s) else None


def _rate(v: Any) -> Tuple[bool, Optional[float]]:
    """(well formed, value): absent or empty is well formed and None; a number is itself; anything else is not."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return True, None
    if isinstance(v, bool):
        return False, None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return False, None
    return (f == f and abs(f) < 1e6), (f if f == f and abs(f) < 1e6 else None)


# --------------------------------------------------------------------- the sources
class LiveSource:
    """Both sources. Every request comes back as {status, pages, attempts, http, tries, url}: the accepted
    pages as the bytes that arrived, and every attempt of every page with its bytes. The key never comes back.
    `gate`, when set, is asked before every attempt to the provider; no means the day's budget is used."""

    def __init__(self, token: str, cfg: Dict[str, Any],
                 opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep,
                 now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> None:
        cap = cfg.get("capture") or {}
        self.token, self.opener, self.sleep, self.now_fn = token, opener, sleep, now_fn
        self.attempts = max(1, int(cap.get("attempts") or 3))
        self.max_bytes = int(cap.get("max_answer_bytes") or 20_000_000)
        self.gate: Optional[Callable[[], bool]] = None

    def _page(self, url: str, public: str, timeout: float, accept: str, check: Callable[[str], bool], page: int,
              gated: bool) -> Dict[str, Any]:
        status, body, http = "failed", b"", None
        attempts: List[Dict[str, Any]] = []
        for attempt in range(1, self.attempts + 1):
            if gated and self.gate is not None and not self.gate():
                # the day's budget is used: no request is made. After a real attempt the answer stands as it is
                # and the caller stops; before any, nothing happened and nothing is recorded.
                if attempts:
                    return {"status": status, "body": b"", "http": http, "attempts": attempts, "budget_used": True}
                return {"status": "deferred", "body": b"", "http": http, "attempts": [], "budget_used": True}
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
            raw, outcome, http = b"", "error", None
            try:
                with self.opener(req, timeout) as resp:
                    http = getattr(resp, "status", None)
                    if http is None and callable(getattr(resp, "getcode", None)):
                        http = resp.getcode()
                    headers = getattr(resp, "headers", None) or {}
                    # HTTPMessage.items() also exposes duplicate length headers.
                    fields = [(k.lower(), str(v).strip()) for k, v in headers.items()]
                    lengths = [v for k, v in fields if k == "content-length"]
                    partial = any(k == "content-range" for k, _ in fields)
                    try:
                        raw = resp.read(self.max_bytes + 1)
                    except IncompleteRead as exc:
                        raw, partial = exc.partial, True
                if (http != 200 or partial or len(raw) > self.max_bytes
                        or (lengths and lengths != [str(len(raw))])):
                    status, outcome = "unreadable", "rejected"
                else:
                    try:
                        text = raw.decode("utf-8")
                        good = check(text)
                    except UnicodeDecodeError:
                        good = False
                    status, outcome = ("ok", "accepted") if good else ("unreadable", "rejected")
            except Exception as exc:  # noqa: BLE001 - the error text can carry the request; only its code is kept
                http = getattr(exc, "code", None)
                status = "no_data" if http == 404 else "failed"
                try:
                    raw = exc.read(self.max_bytes) if hasattr(exc, "read") else b""
                except Exception:  # noqa: BLE001
                    raw = b""
                raw = raw if isinstance(raw, bytes) else b""
            attempts.append({"page": page, "attempt": attempt, "http": http, "outcome": outcome, "body": raw,
                             "url": public, "received_at": _stamp(self.now_fn())})
            if status in ("ok", "no_data"):
                body = raw
                break
            if attempt < self.attempts:
                self.sleep(20.0 * attempt if http == 429 else 1.5 * attempt)
        return {"status": status, "body": body, "http": http, "attempts": attempts}

    @staticmethod
    def _is_json(text: str) -> bool:
        try:
            json.loads(text)
            return True
        except ValueError:
            return False

    def provider_bills(self, year: int, offset: int, limit: int, page: int = 0) -> Dict[str, Any]:
        args = {"filter[year]": str(year), "page[limit]": str(limit), "page[offset]": str(offset), "fmt": "json"}
        public = f"{asd.EODHD_API}/ust/bill-rates?{urllib.parse.urlencode(args)}"
        q = urllib.parse.urlencode(dict(args, api_token=self.token))
        return dict(self._page(f"{asd.EODHD_API}/ust/bill-rates?{q}", public, 90, "application/json", self._is_json,
                               page, True), url=public)

    def treasury_bills(self, year: int) -> Dict[str, Any]:
        q = urllib.parse.urlencode({"data": "daily_treasury_bill_rates", "field_tdr_date_value": str(year)})
        url = f"{TREASURY_URL}?{q}"
        return dict(self._page(url, url, 120, "application/xml, text/xml", lambda t: t.lstrip().startswith("<"), 0,
                               False), url=url)

    def splits(self, code: str, start: str) -> Dict[str, Any]:
        path = f"{asd.EODHD_API}/splits/{urllib.parse.quote(code + '.US', safe='')}"
        public = f"{path}?{urllib.parse.urlencode({'from': start, 'fmt': 'json'})}"
        q = urllib.parse.urlencode({"from": start, "api_token": self.token, "fmt": "json"})
        return dict(self._page(f"{path}?{q}", public, 60, "application/json", self._is_json, 0, True), url=public)


# --------------------------------------------------------------------- parsing
_TENOR = re.compile(r"\d{1,2}WK")
_RATIO = re.compile(r"\s*([0-9]+(?:\.[0-9]+)?)\s*/\s*([0-9]+(?:\.[0-9]+)?)\s*")


def _finish_bills(rows: List[Dict[str, Any]], problems: List[str], year: int) -> Tuple[List[Dict[str, Any]], List[str]]:
    seen = set()
    for r in rows:
        if r["date"][:4] != str(year):
            problems.append("a day outside the year asked")
        if (r["date"], r["tenor"]) in seen:
            problems.append("a day and tenor given twice")
        seen.add((r["date"], r["tenor"]))
    if not any(r["tenor"] == CASH_TENOR and r["coupon"] is not None for r in rows):
        problems.append("no usable 4-week coupon equivalent")
    return sorted(rows, key=lambda r: (r["date"], r["tenor"])), problems


_BILLS_PATH = "/api/ust/bill-rates"
_WHOLE = re.compile(r"(?:0|[1-9][0-9]{0,8})")


def next_offset(links: Any, year: int) -> Tuple[Optional[int], Optional[str]]:
    """(the offset the provider's next page starts at, or None when the answer says it is complete; a problem).
    ChatGPT, 17 Dec: `next` is never read as a yes or no - it must be the bill-rates address of this year with a
    whole-number page[offset]; the request is rebuilt against the trusted address, never followed."""
    if not isinstance(links, dict) or "next" not in links:
        return None, "the answer's links are malformed"
    nxt = links["next"]
    if nxt is None:
        return None, None
    if not isinstance(nxt, str) or not nxt.strip():
        return None, "the next link is malformed"
    try:
        u = urllib.parse.urlsplit(nxt.strip())
        q = urllib.parse.parse_qs(u.query, keep_blank_values=True, strict_parsing=bool(u.query))
    except ValueError:
        return None, "the next link is malformed"
    if u.scheme not in ("", "https") or u.netloc not in ("", "eodhd.com") or not u.path.endswith(_BILLS_PATH):
        return None, "the next link is not the bill-rates address"
    off, lim, yr = q.get("page[offset]"), q.get("page[limit]"), q.get("filter[year]")
    if not off or len(off) != 1 or not _WHOLE.fullmatch(off[0]):
        return None, "the next link has no whole-number offset"
    if lim is not None and (len(lim) != 1 or not _WHOLE.fullmatch(lim[0]) or int(lim[0]) == 0):
        return None, "the next link's limit is malformed"
    if yr is not None and yr != [str(year)]:
        return None, "the next link asks for another year"
    return int(off[0]), None


def stated_total(meta: Any) -> Tuple[Optional[int], Optional[str]]:
    """(the total a page states, a problem): a whole number of zero or more - never a fraction or a boolean."""
    if not isinstance(meta, dict) or "total" not in meta:
        return None, "a page states no total"
    t = meta["total"]
    if not isinstance(t, int) or isinstance(t, bool) or t < 0:
        return None, "the stated total is not a whole number"
    return t, None


def parse_provider_bills(pages: Sequence[str], year: int) -> Tuple[List[Dict[str, Any]], List[str]]:
    """(rows, problems) of the provider's answer pages for `year`. Any problem means no row is kept.
    ValueError when a page is not the expected object."""
    items: List[Any] = []
    totals: List[int] = []
    problems: List[str] = []
    for i, text in enumerate(pages):
        payload = json.loads(text)
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("the bill-rates answer is not an object with a data list")
        t, bad = stated_total(payload.get("meta"))
        if bad:
            problems.append(bad)
        else:
            totals.append(t)
        off, bad = next_offset(payload.get("links"), year)
        items.extend(payload["data"])
        if bad:
            problems.append(bad)
        elif (i < len(pages) - 1) != (off is not None):
            problems.append("the pages' next links do not match the pages given")
        elif off is not None and (off != len(items) or not payload["data"]):
            problems.append("a next link's offset is not where the rows given end")   # ChatGPT: offset 1 after 1,000
    if len(set(totals)) > 1:
        problems.append("the pages state different totals")
    total = totals[-1] if totals and len(totals) == len(pages) else None
    if total is not None and total != len(items):
        problems.append(f"the answer states {total} rows and gives {len(items)}")
    rows = []
    for it in items:
        if not isinstance(it, dict):
            problems.append("a row that is not an object")
            continue
        day, tenor = _day(it.get("date")), str(it.get("tenor") or "").strip().upper()
        checks = {k: _rate(it.get(k)) for k in ("discount", "coupon", "avg_discount", "avg_coupon")}
        if day is None or not _TENOR.fullmatch(tenor) or not all(ok for ok, _ in checks.values()):
            problems.append("a malformed row")
            continue
        rows.append({"date": day, "tenor": tenor, "discount": checks["discount"][1], "coupon": checks["coupon"][1],
                     "avg_discount": checks["avg_discount"][1], "avg_coupon": checks["avg_coupon"][1],
                     "maturity_date": _day(it.get("maturity_date")), "cusip": rh.text_of(it.get("cusip"), 20)})
    return _finish_bills(rows, problems, year)


# The Treasury feed's elements inside m:properties, as ChatGPT read them on the live feed (17 Dec 2026, entry of
# 2 Jan 2003): INDEX_DATE, QUOTE_DATE, ROUND_B1_CLOSE_4WK_2 (discount), ROUND_B1_YIELD_4WK_2 (coupon equivalent),
# MATURITY_DATE_4WK, CUSIP_4WK, CS_4WK_CLOSE_AVG and CS_4WK_YIELD_AVG (the averages), one set a tenor.
_T_FIELDS = (
    (re.compile(r"ROUND_B1_CLOSE_(\d{1,2})WK_2"), "discount"),
    (re.compile(r"ROUND_B1_YIELD_(\d{1,2})WK_2"), "coupon"),
    (re.compile(r"CS_(\d{1,2})WK_CLOSE_AVG"), "avg_discount"),
    (re.compile(r"CS_(\d{1,2})WK_YIELD_AVG"), "avg_coupon"),
    (re.compile(r"MATURITY_DATE_(\d{1,2})WK"), "maturity_date"),
    (re.compile(r"CUSIP_(\d{1,2})WK"), "cusip"),
)
_RATES = ("discount", "coupon", "avg_discount", "avg_coupon")
_ATOM = "{http://www.w3.org/2005/Atom}"


def parse_treasury_bills(text: str, year: int) -> Tuple[List[Dict[str, Any]], List[str]]:
    """(rows, problems) of the Treasury's XML feed for `year`: one row a day and issued tenor. Any problem means
    no row is kept. ValueError when the answer is not XML, declares a document type, or holds no entry."""
    if "<!DOCTYPE" in text[:4000].upper() or "<!ENTITY" in text.upper():
        raise ValueError("the Treasury answer declares a document type")
    root = ET.fromstring(text)
    rows: List[Dict[str, Any]] = []
    problems: List[str] = []
    entries = [e for e in root.iter() if str(e.tag) == _ATOM + "entry"]
    blocks = [p for p in root.iter() if str(p.tag).endswith("}properties")]
    held = 0
    for ent in entries:
        mine = [p for p in ent.iter() if str(p.tag).endswith("}properties")]
        held += len(mine)
        if len(mine) != 1:
            problems.append("an entry without exactly one properties block")   # ChatGPT, 17 Dec: an empty entry
            continue
        props = mine[0]
        names = [str(c.tag).split("}")[-1] for c in props]
        fields = {n: (c.text or "").strip() for n, c in zip(names, props)}
        recognised = [n for n in names if n in ("INDEX_DATE", "QUOTE_DATE") or any(rx.fullmatch(n) for rx, _ in _T_FIELDS)]
        if len(recognised) != len(set(recognised)):
            problems.append("an entry that gives one element twice")       # ChatGPT: 1.18 and 9.99 for one yield
            continue
        day = _day(fields.get("INDEX_DATE"))
        if day is None:
            problems.append("an entry without a readable INDEX_DATE")
            continue
        if fields.get("QUOTE_DATE") and _day(fields["QUOTE_DATE"]) != day:
            problems.append("an entry whose QUOTE_DATE differs from its INDEX_DATE")
            continue
        if day[:4] != str(year):            # checked before empty tenors are passed over (a 2025 entry of nulls)
            problems.append("an entry outside the year asked")
            continue
        per: Dict[str, Dict[str, str]] = {}
        for name, value in fields.items():
            for rx, key in _T_FIELDS:
                m = rx.fullmatch(name)
                if m:
                    per.setdefault(m.group(1) + "WK", {})[key] = value
        for tenor, vals in sorted(per.items()):
            checks = {k: _rate(vals.get(k)) for k in _RATES}
            if not all(ok for ok, _ in checks.values()):
                problems.append("a rate that is not a number")
                continue
            if checks["discount"][1] is None and checks["coupon"][1] is None:
                continue                    # the tenor was not issued that day: not a row, not a fault
            rows.append({"date": day, "tenor": tenor, **{k: checks[k][1] for k in _RATES},
                         "maturity_date": _day(vals.get("maturity_date")),
                         "cusip": rh.text_of(vals.get("cusip"), 20) if vals.get("cusip") else None})
    if not entries:
        raise ValueError("the Treasury answer holds no entry")
    if held != len(blocks):
        problems.append("a properties block outside an entry")
    return _finish_bills(rows, problems, year)


def parse_splits(text: str) -> Tuple[List[Dict[str, Any]], List[str]]:
    """(events by date, problems). ValueError when the answer is not a list. A malformed event or two events on
    one day is a problem: the answer is quarantined and keeps no event."""
    payload = json.loads(text)
    if not isinstance(payload, list):
        raise ValueError("the splits answer is not a list")
    kept: Dict[str, Dict[str, Any]] = {}
    problems: List[str] = []
    for it in payload:
        day = _day(it.get("date")) if isinstance(it, dict) else None
        ratio = str(it.get("split") or "") if isinstance(it, dict) else ""
        m = _RATIO.fullmatch(ratio)
        new, old = (float(m.group(1)), float(m.group(2))) if m else (0.0, 0.0)
        if day is None or new <= 0 or old <= 0:
            problems.append("a malformed event")
            continue
        if day in kept:
            problems.append("two events on one day")
            continue
        kept[day] = {"date": day, "split": ratio.strip()[:40], "new_shares": new, "old_shares": old}
    return [kept[d] for d in sorted(kept)], problems


# --------------------------------------------------------------------- BigQuery
class Archive:
    def __init__(self, session: Any, project: str, dataset: str, location: str):
        rh._ident(project, dataset)
        self.session, self.project, self.dataset, self.location = session, project, dataset, location

    def q(self, sql: str) -> List[Dict[str, Any]]:
        return cs.query_all(self.session, self.project, self.location, sql, label=QUERY_LABEL)

    def t(self, name: str) -> str:
        return f"`{self.project}.{self.dataset}.{name}`"

    def present(self, table: str) -> bool:
        return cs.table_present(self.session, self.project, self.dataset, table)

    def ensure(self) -> None:
        for table, spec in TABLES.items():
            asd.ensure_table(self.session, self.project, self.dataset, table, spec=spec)

    def append(self, table: str, rows: List[Dict[str, Any]], run_id: str) -> int:
        return asd.load(self.session, self.project, self.dataset, self.location, table, None, rows, run_id,
                        schema=TABLES[table][0], disposition="WRITE_APPEND")

    def done_years(self, part: str, complete_after_days: int) -> set:
        """Years of `part` with an 'ok' fetch made more than complete_after_days after the year ended."""
        if part not in PARTS or not self.present(TABLE_FETCHES):
            return set()
        rows = self.q(f"SELECT DISTINCT key FROM {self.t(TABLE_FETCHES)} WHERE part = '{part}' AND status = 'ok' "
                      f"AND REGEXP_CONTAINS(key, r'^[0-9]{{4}}$') "
                      f"AND DATE(fetched_at) > DATE_ADD(DATE(CAST(key AS INT64), 12, 31), "
                      f"INTERVAL {int(complete_after_days)} DAY) ORDER BY key")
        return {int(r["key"]) for r in rows}

    def split_todo(self) -> List[str]:
        """Symbols whose bars count and that have no finished splits fetch made after their latest 'ok' bars fetch."""
        bars = (f"SELECT symbol, MAX(fetched_at) AS bars_at FROM {self.t(rh.TABLE_FETCHES)} "
                "WHERE track = 'stock' AND status = 'ok' GROUP BY symbol")
        if not self.present(TABLE_FETCHES):
            sql = f"SELECT symbol FROM ({bars}) ORDER BY symbol"
        else:
            done = ", ".join(f"'{s}'" for s in SPLITS_DONE)
            sp = (f"SELECT key AS symbol, MAX(fetched_at) AS sp_at FROM {self.t(TABLE_FETCHES)} "
                  f"WHERE part = 'splits' AND status IN ({done}) GROUP BY key")
            sql = (f"SELECT b.symbol FROM ({bars}) b LEFT JOIN ({sp}) s USING (symbol) "
                   "WHERE s.sp_at IS NULL OR s.sp_at < b.bars_at ORDER BY b.symbol")
        out = [str(r["symbol"]) for r in self.q(sql)]
        for s in out:
            if not s.endswith(".US") or not rh._CODE.fullmatch(s[:-3]):
                raise RuntimeError("the bars hold a code this script cannot read")
        return out


# --------------------------------------------------------------------- one run
class Allowance:
    """The provider requests a run may make: every attempt, a retry included, takes one. ChatGPT, 17 Dec: a year
    may need more pages than planned, so when the allowance is used the provider's live budget is asked again
    (refill) for a few more - at most `checks` times a run - before the run stops for the day."""

    def __init__(self, n: int, refill: Optional[Callable[[], int]] = None, checks: int = 0):
        self.left, self.used, self.refill, self.checks, self.refills = int(n), 0, refill, int(checks), 0

    def __call__(self) -> bool:
        if self.left <= 0 and self.refill is not None and self.refills < self.checks:
            self.refills += 1
            self.left += max(0, int(self.refill()))
        if self.left <= 0:
            return False
        self.left -= 1
        self.used += 1
        return True


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _answer_sha(pages: Sequence[bytes]) -> Optional[str]:
    if not pages:
        return None
    if len(pages) == 1:
        return _sha(pages[0])
    return _sha("".join(_sha(p) + "\n" for p in pages).encode("ascii"))


class Rows:
    """What one run writes, in the order that keeps the archive readable: raw, rows, then fetch rows."""

    def __init__(self, cfg_sha: str, run_id: str, commit: str, now_fn: Callable[[], _dt.datetime]):
        self.cfg_sha, self.run_id, self.commit, self.now_fn = cfg_sha, run_id, commit, now_fn
        self.raw: List[Dict[str, Any]] = []
        self.data: List[Dict[str, Any]] = []
        self.fetches: List[Dict[str, Any]] = []

    def record(self, part: str, key: str, ans: Dict[str, Any], rows: List[Dict[str, Any]], problems: int,
               status: str, extra: Dict[str, Any]) -> Dict[str, Any]:
        fetch_id = f"rr-{part}-{uuid.uuid4().hex[:16]}"
        now = _stamp(self.now_fn())
        pages = ans.get("pages") or []
        dates = [r["date"] for r in rows]
        for a in ans.get("attempts") or []:
            self.raw.append({"fetch_id": fetch_id, "part": part, "key": key, "page": a["page"],
                             "attempt": a["attempt"], "source_url": str(a.get("url") or ans.get("url") or ""),
                             "http": a["http"], "outcome": a["outcome"],
                             "body_b64": base64.b64encode(a["body"]).decode("ascii"), "body_bytes": len(a["body"]),
                             "body_sha256": _sha(a["body"]), "received_at": a.get("received_at") or now})
        fr = {"fetch_id": fetch_id, "part": part, "key": key, "status": status, "http": ans.get("http"),
              "tries": len(ans.get("attempts") or []), "rows": len(rows), "bad_rows": problems,
              "first_date": min(dates) if dates else None, "last_date": max(dates) if dates else None,
              "pages": len(pages) if status == "ok" else 0,
              "answer_bytes": sum(len(p) for p in pages) if pages else None,
              "answer_sha256": _answer_sha(pages), "source_url": str(ans.get("url") or ""), "fetched_at": now,
              "config_sha256": self.cfg_sha, "script_version": __version__, "code_commit": self.commit or None,
              "run_id": self.run_id or None}
        self.data.extend(dict(r, **extra, fetch_id=fetch_id) for r in rows)
        self.fetches.append(fr)
        return fr

    def flush(self, arc: Archive, data_table: str, write: bool) -> None:
        if write and self.fetches:
            if self.raw:
                arc.append(TABLE_RAW, self.raw, self.run_id)
            if self.data:
                arc.append(data_table, self.data, self.run_id)
            arc.append(TABLE_FETCHES, self.fetches, self.run_id)   # last: it makes the rows count
        self.raw, self.data, self.fetches = [], [], []


def _provider_year(source: Any, year: int) -> Dict[str, Any]:
    """Every page of a provider year; every attempt of every page is kept."""
    pages: List[bytes] = []
    attempts: List[Dict[str, Any]] = []
    limit, url, http, offset = 1000, "", None, 0
    for page in range(20):
        ans = source.provider_bills(year, offset, limit, page)
        attempts.extend(ans.get("attempts") or [])
        url, http = url or str(ans.get("url") or ""), ans.get("http")
        if ans["status"] != "ok":
            # 'deferred' after earlier pages: a year cut between pages; run_bills keeps what arrived
            return {"status": ans["status"], "pages": [], "attempts": attempts, "http": http, "url": url,
                    "budget_used": bool(ans.get("budget_used"))}
        pages.append(ans["body"])
        try:
            body = json.loads(ans["body"].decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            body = None
        data = body.get("data") if isinstance(body, dict) else None
        nxt, bad = next_offset(body.get("links") if isinstance(body, dict) else None, year)
        if not isinstance(data, list) or bad:
            return {"status": "unreadable", "pages": [], "attempts": attempts, "http": http, "url": url}
        if nxt is None:                     # the answer says it is complete; the parser checks it agrees
            return {"status": "ok", "pages": pages, "attempts": attempts, "http": http, "url": url}
        if not data or nxt != offset + len(data):
            # ChatGPT, 17 Dec: a page of 1,000 rows advertising offset 1 was read as offset 1,000, skipping a date
            return {"status": "unreadable", "pages": [], "attempts": attempts, "http": http, "url": url}
        offset = nxt                        # the validated offset, asked of the trusted address
    # twenty pages and still a next one: not an answer this script can call complete
    return {"status": "unreadable", "pages": [], "attempts": attempts, "http": http, "url": url}


def _one_page(ans: Dict[str, Any]) -> Dict[str, Any]:
    return dict(ans, pages=[ans["body"]] if ans["status"] == "ok" else [])


def run_bills(arc: Archive, source: Any, *, cfg: Dict[str, Any], write: bool, limit: int,
              now_fn: Callable[[], _dt.datetime], out: Rows, years_for: Dict[str, List[int]]) -> Dict[str, int]:
    counts = {"years": 0, "rows": 0, "failed": 0, "deferred": 0}
    for src, years in years_for.items():
        part = "bills_" + src
        for y in years:
            ans = _provider_year(source, y) if src == "provider" else _one_page(source.treasury_bills(y))
            if ans["status"] == "deferred":
                counts["deferred"] += 1
                if ans.get("attempts"):            # a year cut between pages: what arrived is kept, the year is not done
                    out.record(part, str(y), dict(ans, pages=[]), [], 0, "failed", {"source": src})
                _out(f"{part}: the day's budget is used; the next run carries on")
                break
            rows: List[Dict[str, Any]] = []
            problems: List[str] = []
            status = ans["status"]
            if status == "ok":
                try:
                    texts = [p.decode("utf-8") for p in ans["pages"]]
                    rows, problems = (parse_provider_bills(texts, y) if src == "provider"
                                      else parse_treasury_bills(texts[0], y))
                except (ValueError, ET.ParseError):
                    rows, problems = [], ["the answer cannot be read"]
                if problems:
                    rows, status = [], "unreadable"
            if status in ("failed", "unreadable"):
                counts["failed"] += 1
            out.record(part, str(y), ans, rows, len(problems), status, {"source": src})
            counts["years"] += 1
            counts["rows"] += len(rows)
            _out(f"{part} {y}: {status}, {len(rows)} rows, {len(problems)} problems")
            if ans.get("budget_used"):
                _out(f"{part}: the day's budget is used; the next run carries on")
                break
        out.flush(arc, TABLE_BILLS, write)
    return counts


def _budget_plan(budget: Optional[Callable[[int, float, str], Tuple[bool, str]]], want: int, cfg: Dict[str, Any],
                 today: str) -> Tuple[Optional[int], str]:
    if budget is None:
        return None, "no budget check"
    if want == 0:
        return 0, "nothing to ask the provider"
    share = _share(cfg)
    steps = [s for s in ((cfg.get("capture") or {}).get("budget_steps") or []) if s < want]
    why = ""
    for planned in [want] + steps:
        ok, why = budget(planned, share, today)
        if ok:
            return planned, why
    return 0, why


def _share(cfg: Dict[str, Any]) -> float:
    try:
        v = float(rh._env("TFB_RESEARCH_EODHD_SHARE") or (cfg.get("capture") or {}).get("budget_share") or 0.0)
    except ValueError:
        v = 0.0
    return min(max(v, 0.0), rh.MAX_SHARE)


def _minutes(cfg: Dict[str, Any]) -> float:
    try:
        v = float(rh._env("TFB_RESEARCH_REFERENCE_MINUTES") or (cfg.get("capture") or {}).get("max_minutes") or 0)
    except ValueError:
        v = 0.0
    return v if v > 0 else 150.0


def run_splits(arc: Archive, source: Any, *, cfg: Dict[str, Any], write: bool, todo: List[str],
               clock: Callable[[], float], out: Rows) -> Dict[str, int]:
    cap = cfg.get("capture") or {}
    start = str((cfg.get("splits") or {}).get("from") or "1990-01-01")
    counts = {"names": 0, "events": 0, "failed": 0, "no_data": 0, "quarantined": 0}
    chunk_rows = int(cap.get("chunk_rows") or 200000)
    stop_after, stop_share = int(cap.get("stop_after_failed") or 50), float(cap.get("stop_failed_share") or 0.2)
    deadline = clock() + _minutes(cfg) * 60.0
    for symbol in todo:
        if clock() > deadline:
            _out("splits: the run's minutes are used; the next run carries on")
            break
        ans = _one_page(source.splits(symbol[:-3], start))
        if ans["status"] == "deferred":
            _out("splits: the day's budget is used; the next run carries on")
            break
        rows: List[Dict[str, Any]] = []
        problems: List[str] = []
        status = ans["status"]
        if status == "ok":
            try:
                rows, problems = parse_splits(ans["pages"][0].decode("utf-8"))
                if problems:
                    rows, status = [], "quarantined"
            except ValueError:
                rows, problems, status = [], ["not a list"], "unreadable"
        counts["failed"] += status in ("failed", "unreadable")
        counts["no_data"] += status == "no_data"
        counts["quarantined"] += status == "quarantined"
        out.record("splits", symbol, ans, rows, len(problems), status, {"symbol": symbol})
        counts["names"] += 1
        counts["events"] += len(rows)
        if ans.get("budget_used"):
            _out("splits: the day's budget is used; the next run carries on")
            break
        if len(out.data) >= chunk_rows or len(out.fetches) >= 2000:
            out.flush(arc, TABLE_SPLITS, write)
        if counts["failed"] >= stop_after and counts["failed"] >= stop_share * counts["names"]:
            out.flush(arc, TABLE_SPLITS, write)
            raise RuntimeError(f"requests keep failing: {counts['failed']} of {counts['names']}")
    out.flush(arc, TABLE_SPLITS, write)
    _out(f"splits: {counts['names']} names read, {counts['events']} events, {counts['no_data']} no data, "
         f"{counts['quarantined']} quarantined, {counts['failed']} failed or unreadable")
    return counts


def run(arc: Archive, source: Any, *, cfg: Dict[str, Any], cfg_sha: str, part: str, write: bool, limit: int,
        now_fn: Callable[[], _dt.datetime], clock: Callable[[], float],
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]], run_id: str, commit: str) -> int:
    if write:
        arc.ensure()
    elif not arc.present(rh.TABLE_FETCHES):
        _out("the research history is not there yet: nothing to read")
        return 0
    b = cfg.get("bills") or {}
    first, this_year = int(b.get("from_year") or 2002), now_fn().astimezone(UTC).year
    years_for: Dict[str, List[int]] = {}
    if part in ("all", "bills"):
        for src in b.get("sources") or []:
            if "bills_" + str(src) not in PARTS:
                raise ValueError("a bill source is not known")
            done = arc.done_years("bills_" + src, int(b.get("complete_after_days") or 10)) if write else set()
            years = [y for y in range(first, this_year + 1) if y not in done]
            years_for[src] = years[-(limit or 2):] if not write else (years[:limit] if limit else years)
    todo: List[str] = []
    if part in ("all", "splits"):
        todo = arc.split_todo()
        _out(f"splits: {len(todo)} names to read")
        look = int((cfg.get("capture") or {}).get("look_limit") or 25)
        todo = todo[:min(limit, look) if limit else look] if not write else (todo[:limit] if limit else todo)
    want = PROVIDER_PAGES * len(years_for.get("provider", [])) + len(todo)   # a provider year may need two pages
    planned, why = _budget_plan(budget, want, cfg, now_fn().astimezone(UTC).strftime("%Y-%m-%d"))
    _out(f"the provider: {why}")
    cap = cfg.get("capture") or {}
    today = now_fn().astimezone(UTC).strftime("%Y-%m-%d")

    def refill() -> int:
        """More requests, only if the provider's day still has room for them (the same check as the plan)."""
        for n in (int(cap.get("refill_requests") or 10), 1):
            ok, _why = budget(n, _share(cfg), today) if budget is not None else (False, "")
            if ok:
                return n
        return 0
    source.gate = (Allowance(planned, refill if planned else None, int(cap.get("refill_checks") or 0))
                   if planned is not None else None)
    out = Rows(cfg_sha, run_id, commit, now_fn)
    if years_for:
        c = run_bills(arc, source, cfg=cfg, write=write, limit=limit, now_fn=now_fn, out=out, years_for=years_for)
        _out(f"bills: {c['years']} source-years read, {c['rows']} rows, {c['failed']} failed or unreadable")
    if part in ("all", "splits"):
        run_splits(arc, source, cfg=cfg, write=write, todo=todo, clock=clock, out=out)
    if source.gate is not None:
        _out(f"the provider: {source.gate.used} requests made, {planned} planned, "
             f"{source.gate.refills} further budget checks")
    if not write:
        _out("nothing was loaded (no --write)")
    return 0


# --------------------------------------------------------------------- main
_SYMBOL = re.compile(r"[A-Za-z0-9^][A-Za-z0-9._\-]*\.US\b")


def main(argv: Optional[Sequence[str]] = None, session: Any = None, source: Any = None,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC),
         clock: Callable[[], float] = time.monotonic) -> int:
    ap = argparse.ArgumentParser(description="The bill series and the split events beside the research history.")
    ap.add_argument("--write", action="store_true", help="load into BigQuery (append only)")
    ap.add_argument("--part", choices=("all", "bills", "splits"), default="all")
    ap.add_argument("--limit", type=int, default=0, help="read at most this many keys a part in this run")
    ap.add_argument("--final", action="store_true",
                    help="the last sweep: afterwards no name may be left without a finished splits fetch")
    ap.add_argument("--config", default=str(CONFIG_PATH))
    args = ap.parse_args(argv)
    if args.final and (args.part != "splits" or not args.write):
        _out("--final is a splits sweep with --write")
        return 2
    if not enabled():
        _out("TFB_RESEARCH_REFERENCE is off: nothing was read")
        return 0
    if args.limit < 0:
        _out("--limit is a count")
        return 2
    cfg, cfg_sha = load_config(Path(args.config))
    token = rh._env("EODHD_API_KEY")
    budget = None
    if source is None:
        if not token:
            _out("EODHD_API_KEY is missing")
            return 2
        source = LiveSource(token, cfg)
        budget = lambda planned, share, today: asd.budget_check(  # noqa: E731
            token, planned, share, ams._default_opener, today=today)
    try:
        session = session if session is not None else ams.make_session()
        arc = Archive(session, rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36"),
                      rh._env("TFB_BQ_DATASET", "tfb_archive"), rh._env("TFB_BQ_LOCATION", "US"))
        rc = run(arc, source, cfg=cfg, cfg_sha=cfg_sha, part=args.part, write=args.write, limit=args.limit,
                 now_fn=now_fn, clock=clock, budget=budget, run_id=rh._env("GITHUB_RUN_ID"),
                 commit=rh._env("GITHUB_SHA"))
        if args.final:
            left = arc.split_todo()
            if left:
                _out(f"final sweep: {len(left)} names still have no finished splits fetch")
                return 1
            _out("final sweep: every name whose bars count has a finished splits fetch")
        return rc
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL, a key or a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
