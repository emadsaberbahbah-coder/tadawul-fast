#!/usr/bin/env python3
"""scripts/research_reference.py - the bill series and the split events beside the research history.

WHY
The research registry (config/research_registry_v1.json) needs two things the bars do not carry. Its cash
rule is the US Treasury 4-week bill's coupon-equivalent yield, the last quote on or before each formation
date, and before_the_run says the bill series is archived with its source and date. Its dollar volume is
price as traded times shares as traded; the provider gives the volume adjusted for later splits, so the
documented split events are needed to undo that (ChatGPT, 17 Dec 2026: documented split events are the
primary source, jumps in the close are only a cross-check, and the provider's values are kept as given).

WHAT IT COLLECTS (config/research_reference_v1.json)
  bills    the daily bill rates of every tenor the source gives, a calendar year a request, from
           bills.from_year to this year, from two sources:
             treasury  the US Treasury's own Daily Treasury Bill Rates feed (home.treasury.gov):
                       the primary source (ChatGPT, 17 Dec 2026)
             provider  the market-data provider's US Treasury bill-rates endpoint: an independent
                       cross-check
           Both are kept side by side. The comparison of every formation-date quote, and what
           happens to a difference above one basis point, is the acceptance record's work.
  splits   the provider's split events for every stock whose bars count (its latest 'ok' fetch in
           research_fetches), one request a name, the ratio kept as the text given.

DATA ONLY. Nothing here ranks a name, measures a return, computes a factor or tests a rule, and nothing
live reads these tables.

WHAT IT WRITES (only with --write; every load is an append)
  research_bill_rates         one row a source, date and tenor
  research_split_events       one row a split event as the provider gives it
  research_reference_raw      every answer exactly as downloaded, with the address asked (never the
                              key), its SHA-256 and the time it arrived
  research_reference_fetches  one row a request, written last: part, key (the year or the symbol),
                              status, rows kept and dropped, first and last date, the address asked
                              and the SHA-256 of the answer
No code path truncates, replaces or deletes these tables.

HOW A READER USES IT
A key's rows are the rows whose fetch_id is that key's latest fetch with status 'ok' in
research_reference_fetches - the rule of research_history.

RESUMES
  bills    a year is done for a source once it has an 'ok' fetch made more than complete_after_days
           after the year ended; until then (this year included) every run reads it again.
  splits   a name is done once it has an 'ok' or 'no_data' splits fetch made after its latest 'ok' bars
           fetch, so every split that could have adjusted its stored bars has been asked for.
A run stops when the names are done, when its minutes are used, when the provider's daily budget would
be passed, or when requests keep failing.

'ok' WITH NO ROWS is an answer that is an empty list: the provider knows no split for that name. 'no_data'
is the provider's 404. An answer that is not what the part expects is 'unreadable'; it is read again.

THE LOG prints counts and years only - never a symbol.

SWITCH: repository Variable TFB_RESEARCH_REFERENCE=off reads and writes nothing (default on). Without
--write it reads a handful of keys and loads nothing.

ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT,
TFB_BQ_DATASET, TFB_BQ_LOCATION, TFB_RESEARCH_REFERENCE, TFB_RESEARCH_EODHD_SHARE,
TFB_RESEARCH_REFERENCE_MINUTES, GITHUB_RUN_ID, GITHUB_SHA.

v1.0.0 (2026-12-17)  new.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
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

__version__ = "1.0.0"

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

_S, _I, _F = "STRING", "INTEGER", "FLOAT"
_f = rh._f
SCHEMA_BILLS = [
    _f("source", _S, "REQUIRED", "provider or treasury"),
    _f("date", "DATE", "REQUIRED", "the day the rate is for"),
    _f("tenor", _S, "REQUIRED", "the bill's term as 4WK, 13WK and so on"),
    _f("discount", _F, "NULLABLE", "the bank discount rate, percent, as given"),
    _f("coupon", _F, "NULLABLE", "the coupon-equivalent (investment) yield, percent, as given"),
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
    _f("status", _S, "REQUIRED", "ok, no_data, failed or unreadable"),
    _f("http", _I, "NULLABLE", "the last HTTP status"),
    _f("tries", _I, "NULLABLE", "requests made"),
    _f("rows", _I, "REQUIRED", "rows kept"),
    _f("bad_rows", _I, "REQUIRED", "rows of the answer that were dropped"),
    _f("first_date", "DATE", "NULLABLE", "the first date kept"),
    _f("last_date", "DATE", "NULLABLE", "the last date kept"),
    _f("answer_bytes", _I, "NULLABLE", "size of the answer as downloaded"),
    _f("answer_sha256", _S, "NULLABLE", "SHA-256 of the answer as downloaded"),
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
    _f("source_url", _S, "REQUIRED", "the address asked, without the key"),
    _f("body", _S, "REQUIRED", "the answer exactly as downloaded (a provider year's pages joined by a newline)"),
    _f("body_sha256", _S, "REQUIRED", "SHA-256 of the body"),
    _f("fetched_at", "TIMESTAMP", "REQUIRED", "when the answer arrived (UTC)"),
]
TABLES = {
    TABLE_BILLS: (SCHEMA_BILLS, None, ["source", "tenor", "date"],
                  "Research reference: daily US Treasury bill rates from two sources (research_reference.py). "
                  "A year's rows are those of its latest 'ok' fetch; append-only"),
    TABLE_SPLITS: (SCHEMA_SPLITS, None, ["symbol", "date"],
                   "Research reference: the provider's split events as given (research_reference.py). "
                   "A symbol's rows are those of its latest 'ok' fetch; append-only"),
    TABLE_FETCHES: (SCHEMA_FETCHES, None, ["part", "key"],
                    "Research reference: one row a request, written after its rows; append-only"),
    TABLE_RAW: (SCHEMA_RAW, None, ["part", "key"],
                "Research reference: every answer exactly as downloaded, with its address and hash; append-only"),
}


# --------------------------------------------------------------------- small things
def _out(msg: str) -> None:
    sys.stderr.write(f"[research_reference v{__version__}] {msg}\n")


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_REFERENCE", "on").lower() not in ("off", "0", "false", "no")


def load_config(path: Path = CONFIG_PATH) -> Tuple[Dict[str, Any], str]:
    data = path.read_bytes()
    return json.loads(data.decode("utf-8")), hashlib.sha256(data).hexdigest()


_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?Z?)?")


def _day(v: Any) -> Optional[str]:
    """A date as YYYY-MM-DD from a date, or from a date with a time of day (the Treasury's 2024-01-02T00:00:00)."""
    s = v.strip() if isinstance(v, str) else ""
    return rh.day_of(s[:10]) if _STAMP.fullmatch(s) else None


def _num(v: Any) -> Optional[float]:
    return rh.num(v)


# --------------------------------------------------------------------- the sources
class LiveSource:
    """Both sources. Every answer comes back as {status, text, http, tries, bytes}; the key never does."""

    def __init__(self, token: str, cfg: Dict[str, Any],
                 opener: Callable[..., Any] = ams._default_opener,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        cap = cfg.get("capture") or {}
        self.token, self.opener, self.sleep = token, opener, sleep
        self.attempts = max(1, int(cap.get("attempts") or 3))
        self.max_bytes = int(cap.get("max_answer_bytes") or 20_000_000)

    def _read(self, url: str, public: str, timeout: float, accept: str, check: Callable[[str], bool]) -> Dict[str, Any]:
        status, text, http, tries = "failed", "", None, 0
        for attempt in range(self.attempts):
            tries += 1
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
            try:
                with self.opener(req, timeout) as resp:
                    raw = resp.read(self.max_bytes + 1)
                http = 200
                if len(raw) > self.max_bytes:
                    status, text = "unreadable", ""
                    break
                body = raw.decode("utf-8", "replace")
                if check(body):
                    status, text = "ok", body
                    break
                status, text = "unreadable", body          # kept for the raw archive, never parsed
            except Exception as exc:  # noqa: BLE001 - the error text can carry the request; only its code is kept
                http = getattr(exc, "code", None)
                status = "failed"
                if http == 404:
                    status = "no_data"
                    break
            if attempt + 1 < self.attempts:
                self.sleep(20.0 * (attempt + 1) if http == 429 else 1.5 * (attempt + 1))
        return {"status": status, "text": text, "http": http, "tries": tries, "url": public}

    @staticmethod
    def _is_json(body: str) -> bool:
        try:
            json.loads(body)
            return True
        except ValueError:
            return False

    def provider_bills(self, year: int, offset: int, limit: int) -> Dict[str, Any]:
        args = {"filter[year]": str(year), "page[limit]": str(limit), "page[offset]": str(offset), "fmt": "json"}
        public = f"{asd.EODHD_API}/ust/bill-rates?{urllib.parse.urlencode(args)}"
        q = urllib.parse.urlencode(dict(args, api_token=self.token))
        return self._read(f"{asd.EODHD_API}/ust/bill-rates?{q}", public, 90, "application/json", self._is_json)

    def treasury_bills(self, year: int) -> Dict[str, Any]:
        q = urllib.parse.urlencode({"data": "daily_treasury_bill_rates", "field_tdr_date_value": str(year)})
        return self._read(f"{TREASURY_URL}?{q}", f"{TREASURY_URL}?{q}", 120, "application/xml, text/xml",
                          lambda body: body.lstrip().startswith("<"))

    def splits(self, code: str, start: str) -> Dict[str, Any]:
        path = f"{asd.EODHD_API}/splits/{urllib.parse.quote(code + '.US', safe='')}"
        public = f"{path}?{urllib.parse.urlencode({'from': start, 'fmt': 'json'})}"
        q = urllib.parse.urlencode({"from": start, "api_token": self.token, "fmt": "json"})
        return self._read(f"{path}?{q}", public, 60, "application/json", self._is_json)


# --------------------------------------------------------------------- parsing
_TENOR = re.compile(r"\d{1,2}WK")
_RATIO = re.compile(r"\s*([0-9]+(?:\.[0-9]+)?)\s*/\s*([0-9]+(?:\.[0-9]+)?)\s*")


def parse_provider_bills(pages: Sequence[str]) -> Tuple[List[Dict[str, Any]], int]:
    """(rows, rows dropped) of the provider's answer pages. ValueError when a page is not the expected
    object, or when the rows read differ from the total the answer states."""
    items: List[Any] = []
    total: Optional[int] = None
    for text in pages:
        payload = json.loads(text)
        if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
            raise ValueError("the bill-rates answer is not an object with a data list")
        meta = payload.get("meta") or {}
        t = meta.get("total") if isinstance(meta, dict) else None
        if t is not None:
            total = int(t)
        items.extend(payload["data"])
    if total is not None and total != len(items):
        raise ValueError(f"the bill-rates answer states {total} rows and gives {len(items)}")
    rows: Dict[Tuple[str, str], Dict[str, Any]] = {}
    bad = 0
    for it in items:
        day = _day(it.get("date")) if isinstance(it, dict) else None
        tenor = str(it.get("tenor") or "").strip().upper() if isinstance(it, dict) else ""
        disc, coup = (_num(it.get("discount")), _num(it.get("coupon"))) if isinstance(it, dict) else (None, None)
        if day is None or not _TENOR.fullmatch(tenor) or (disc is None and coup is None):
            bad += 1
            continue
        if (day, tenor) in rows:
            bad += 1
        rows[(day, tenor)] = {"date": day, "tenor": tenor, "discount": disc, "coupon": coup,
                              "avg_discount": _num(it.get("avg_discount")), "avg_coupon": _num(it.get("avg_coupon")),
                              "maturity_date": _day(it.get("maturity_date")),
                              "cusip": rh.text_of(it.get("cusip"), 20)}
    return [rows[k] for k in sorted(rows)], bad


_T_DISC = re.compile(r"ROUND_B1_CLOSE_(\d{1,2})WK_2")
_T_COUP = re.compile(r"ROUND_B1_YIELD_(\d{1,2})WK_2")
_T_MAT = re.compile(r"MATURITY_DATE_(\d{1,2})WK")
_T_CUSIP = re.compile(r"CUSIP_(\d{1,2})WK")
_T_AVG = re.compile(r"CS_(\d{1,2})WK_CLOSE_AVG")


def parse_treasury_bills(text: str) -> Tuple[List[Dict[str, Any]], int]:
    """(rows, rows dropped) of the Treasury's XML feed: one row a day and tenor. ValueError when the
    answer is not XML or holds no day at all."""
    if "<!DOCTYPE" in text[:2000].upper() or "<!ENTITY" in text.upper():
        raise ValueError("the Treasury answer declares a document type")
    root = ET.fromstring(text)
    rows: Dict[Tuple[str, str], Dict[str, Any]] = {}
    bad = days = 0
    for props in root.iter():
        if not str(props.tag).endswith("}properties") and props.tag != "properties":
            continue
        days += 1
        fields = {str(c.tag).split("}")[-1]: (c.text or "").strip() for c in props}
        named = [fields[k] for k in ("INDEX_DATE", "NEW_DATE", "RECORD_DATE", "QUOTE_DATE") if fields.get(k)]
        other = [v for k, v in fields.items() if k.endswith("DATE") and not k.startswith("MATURITY") and v]
        day = _day((named or other or [None])[0])
        per: Dict[str, Dict[str, Any]] = {}
        for name, value in fields.items():
            for rx, key in ((_T_DISC, "discount"), (_T_COUP, "coupon"), (_T_MAT, "maturity_date"),
                            (_T_CUSIP, "cusip"), (_T_AVG, "avg_discount")):
                m = rx.fullmatch(name)
                if m:
                    per.setdefault(m.group(1) + "WK", {})[key] = value
        if day is None:
            bad += 1
            continue
        for tenor, vals in per.items():
            disc, coup = _num(vals.get("discount")), _num(vals.get("coupon"))
            if disc is None and coup is None:
                continue                    # the tenor was not issued that day: not a row, not a fault
            if (day, tenor) in rows:
                bad += 1
            rows[(day, tenor)] = {"date": day, "tenor": tenor, "discount": disc, "coupon": coup,
                                  "avg_discount": _num(vals.get("avg_discount")), "avg_coupon": None,
                                  "maturity_date": _day(vals.get("maturity_date")),
                                  "cusip": rh.text_of(vals.get("cusip"), 20)}
    if days == 0:
        raise ValueError("the Treasury answer holds no day")
    return [rows[k] for k in sorted(rows)], bad


def parse_splits(text: str) -> Tuple[List[Dict[str, Any]], int]:
    """(events by date, rows dropped). An event needs a real date and a ratio of two numbers above zero.
    ValueError when the answer is not a list."""
    payload = json.loads(text)
    if not isinstance(payload, list):
        raise ValueError("the splits answer is not a list")
    kept: Dict[str, Dict[str, Any]] = {}
    bad = 0
    for it in payload:
        day = _day(it.get("date")) if isinstance(it, dict) else None
        ratio = str(it.get("split") or "") if isinstance(it, dict) else ""
        m = _RATIO.fullmatch(ratio)
        new, old = (float(m.group(1)), float(m.group(2))) if m else (0.0, 0.0)
        if day is None or new <= 0 or old <= 0:
            bad += 1
            continue
        if day in kept:
            bad += 1
        kept[day] = {"date": day, "split": ratio.strip()[:40], "new_shares": new, "old_shares": old}
    return [kept[d] for d in sorted(kept)], bad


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
        """Symbols whose bars count and that have no splits fetch made after their latest 'ok' bars fetch."""
        bars = (f"SELECT symbol, MAX(fetched_at) AS bars_at FROM {self.t(rh.TABLE_FETCHES)} "
                "WHERE track = 'stock' AND status = 'ok' GROUP BY symbol")
        if not self.present(TABLE_FETCHES):
            sql = f"SELECT symbol FROM ({bars}) ORDER BY symbol"
        else:
            sp = (f"SELECT key AS symbol, MAX(fetched_at) AS sp_at FROM {self.t(TABLE_FETCHES)} "
                  "WHERE part = 'splits' AND status IN ('ok', 'no_data') GROUP BY key")
            sql = (f"SELECT b.symbol FROM ({bars}) b LEFT JOIN ({sp}) s USING (symbol) "
                   "WHERE s.sp_at IS NULL OR s.sp_at < b.bars_at ORDER BY b.symbol")
        out = [str(r["symbol"]) for r in self.q(sql)]
        for s in out:
            if not s.endswith(".US") or not rh._CODE.fullmatch(s[:-3]):
                raise RuntimeError("the bars hold a code this script cannot read")
        return out


# --------------------------------------------------------------------- one run
def _fetch_row(part: str, key: str, ans: Dict[str, Any], rows: List[Dict[str, Any]], bad: int, status: str,
               now: _dt.datetime, cfg_sha: str, run_id: str, commit: str) -> Dict[str, Any]:
    dates = [r["date"] for r in rows]
    text = ans.get("text") or ""
    return {"fetch_id": f"rr-{part}-{uuid.uuid4().hex[:16]}", "part": part, "key": key, "status": status,
            "http": ans.get("http"), "tries": ans.get("tries"), "rows": len(rows), "bad_rows": bad,
            "first_date": min(dates) if dates else None, "last_date": max(dates) if dates else None,
            "answer_bytes": len(text.encode("utf-8")) if text else None,
            "answer_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest() if text else None,
            "source_url": str(ans.get("url") or ""),
            "fetched_at": now.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"), "config_sha256": cfg_sha,
            "script_version": __version__, "code_commit": commit or None, "run_id": run_id or None}


def _raw_row(fr: Dict[str, Any], ans: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The answer exactly as downloaded, beside its fetch row; None when nothing arrived."""
    text = ans.get("text") or ""
    if not text:
        return None
    return {"fetch_id": fr["fetch_id"], "part": fr["part"], "key": fr["key"], "source_url": fr["source_url"],
            "body": text, "body_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
            "fetched_at": fr["fetched_at"]}


def _provider_year(source: Any, year: int) -> Dict[str, Any]:
    """Every page of a provider year, as one answer whose text is the pages joined by a newline."""
    pages, tries, limit, url = [], 0, 1000, ""
    for page in range(20):
        ans = source.provider_bills(year, page * limit, limit)
        tries += ans.get("tries") or 0
        url = url or str(ans.get("url") or "")
        if ans["status"] != "ok":
            return dict(ans, tries=tries, url=url, text="\n".join(pages + [ans.get("text") or ""]).strip("\n"))
        pages.append(ans["text"])
        body = json.loads(ans["text"])
        data = body.get("data") if isinstance(body, dict) else None
        nxt = (body.get("links") or {}).get("next") if isinstance(body, dict) else None
        if not isinstance(data, list) or len(data) < limit or not nxt:
            return {"status": "ok", "text": "\n".join(pages), "http": ans.get("http"), "tries": tries,
                    "pages": pages, "url": url}
    return {"status": "unreadable", "text": "\n".join(pages), "http": None, "tries": tries, "url": url}


def run_bills(arc: Archive, source: Any, *, cfg: Dict[str, Any], cfg_sha: str, write: bool, limit: int,
              now_fn: Callable[[], _dt.datetime], run_id: str, commit: str) -> Dict[str, int]:
    b = cfg.get("bills") or {}
    first, this_year = int(b.get("from_year") or 2002), now_fn().astimezone(UTC).year
    after = int(b.get("complete_after_days") or 10)
    counts = {"years": 0, "rows": 0, "failed": 0}
    for src in b.get("sources") or []:
        part = "bills_" + str(src)
        if part not in PARTS:
            raise ValueError("a bill source is not known")
        done = arc.done_years(part, after) if write else set()
        years = [y for y in range(first, this_year + 1) if y not in done]
        if not write:
            years = years[-(limit or 2):]
        elif limit:
            years = years[:limit]
        rows_out, fetches, raws = [], [], []
        for y in years:
            ans = _provider_year(source, y) if src == "provider" else source.treasury_bills(y)
            rows, bad, status = [], 0, ans["status"]
            if status == "ok":
                try:
                    rows, bad = (parse_provider_bills(ans["pages"]) if src == "provider"
                                 else parse_treasury_bills(ans["text"]))
                    if not rows:
                        status = "no_data" if not bad else "unreadable"
                except (ValueError, ET.ParseError):
                    rows, bad, status = [], 0, "unreadable"
            if status in ("failed", "unreadable"):
                counts["failed"] += 1
            fr = _fetch_row(part, str(y), ans, rows, bad, status, now_fn(), cfg_sha, run_id, commit)
            rows_out.extend(dict(r, source=src, fetch_id=fr["fetch_id"]) for r in rows)
            fetches.append(fr)
            raw = _raw_row(fr, ans)
            if raw:
                raws.append(raw)
            counts["years"] += 1
            counts["rows"] += len(rows)
            _out(f"{part} {y}: {status}, {len(rows)} rows, {bad} dropped")
        if write and fetches:
            if raws:
                arc.append(TABLE_RAW, raws, run_id)
            if rows_out:
                arc.append(TABLE_BILLS, rows_out, run_id)
            arc.append(TABLE_FETCHES, fetches, run_id)       # last: it makes the rows count
    return counts


def _budget_plan(budget: Optional[Callable[[int, float, str], Tuple[bool, str]]], want: int, cfg: Dict[str, Any],
                 today: str) -> Tuple[int, str]:
    if budget is None or want == 0:
        return want, "no budget check"
    share = _share(cfg)
    steps = [s for s in ((cfg.get("capture") or {}).get("budget_steps") or [want]) if s <= want] or [want]
    for planned in [want] + [s for s in steps if s < want]:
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


def run_splits(arc: Archive, source: Any, *, cfg: Dict[str, Any], cfg_sha: str, write: bool, limit: int,
               now_fn: Callable[[], _dt.datetime], clock: Callable[[], float],
               budget: Optional[Callable[[int, float, str], Tuple[bool, str]]], run_id: str,
               commit: str) -> Dict[str, int]:
    cap = cfg.get("capture") or {}
    start = str((cfg.get("splits") or {}).get("from") or "1990-01-01")
    todo = arc.split_todo()
    _out(f"splits: {len(todo)} names to read")
    if not write:
        todo = todo[: int(cap.get("look_limit") or 25) if not limit else min(limit, 25)]
    elif limit:
        todo = todo[:limit]
    planned, why = _budget_plan(budget, len(todo), cfg, now_fn().astimezone(UTC).strftime("%Y-%m-%d"))
    _out(f"splits: budget {why}")
    todo = todo[:planned]
    counts = {"names": 0, "events": 0, "failed": 0, "no_data": 0, "stopped": 0}
    chunk_rows = int(cap.get("chunk_rows") or 200000)
    stop_after, stop_share = int(cap.get("stop_after_failed") or 50), float(cap.get("stop_failed_share") or 0.2)
    deadline = clock() + _minutes(cfg) * 60.0
    rows_out: List[Dict[str, Any]] = []
    fetches: List[Dict[str, Any]] = []
    raws: List[Dict[str, Any]] = []

    def flush() -> None:
        if write and fetches:
            if raws:
                arc.append(TABLE_RAW, raws, run_id)
            if rows_out:
                arc.append(TABLE_SPLITS, rows_out, run_id)
            arc.append(TABLE_FETCHES, fetches, run_id)   # last: it makes the rows count
        rows_out.clear()
        fetches.clear()
        raws.clear()

    for symbol in todo:
        if clock() > deadline:
            counts["stopped"] = 1
            _out("splits: the run's minutes are used; the next run carries on")
            break
        ans = source.splits(symbol[:-3], start)
        rows, bad, status = [], 0, ans["status"]
        if status == "ok":
            try:
                rows, bad = parse_splits(ans["text"])
                if bad and not rows:
                    status = "unreadable"
            except ValueError:
                rows, bad, status = [], 0, "unreadable"
        if status in ("failed", "unreadable"):
            counts["failed"] += 1
        if status == "no_data":
            counts["no_data"] += 1
        fr = _fetch_row("splits", symbol, ans, rows, bad, status, now_fn(), cfg_sha, run_id, commit)
        rows_out.extend(dict(r, symbol=symbol, fetch_id=fr["fetch_id"]) for r in rows)
        fetches.append(fr)
        raw = _raw_row(fr, ans)
        if raw:
            raws.append(raw)
        counts["names"] += 1
        counts["events"] += len(rows)
        if len(rows_out) >= chunk_rows or len(fetches) >= 2000:
            flush()
        if counts["failed"] >= stop_after and counts["failed"] >= stop_share * counts["names"]:
            flush()
            raise RuntimeError(f"requests keep failing: {counts['failed']} of {counts['names']}")
    flush()
    _out(f"splits: {counts['names']} names read, {counts['events']} events, {counts['no_data']} no data, "
         f"{counts['failed']} failed or unreadable")
    return counts


def run(arc: Archive, source: Any, *, cfg: Dict[str, Any], cfg_sha: str, part: str, write: bool, limit: int,
        now_fn: Callable[[], _dt.datetime], clock: Callable[[], float],
        budget: Optional[Callable[[int, float, str], Tuple[bool, str]]], run_id: str, commit: str) -> int:
    if write:
        arc.ensure()
    elif not all(arc.present(t) for t in (rh.TABLE_FETCHES,)):
        _out("the research history is not there yet: nothing to read")
        return 0
    if part in ("all", "bills"):
        c = run_bills(arc, source, cfg=cfg, cfg_sha=cfg_sha, write=write, limit=limit, now_fn=now_fn,
                      run_id=run_id, commit=commit)
        _out(f"bills: {c['years']} source-years read, {c['rows']} rows, {c['failed']} failed or unreadable")
    if part in ("all", "splits"):
        run_splits(arc, source, cfg=cfg, cfg_sha=cfg_sha, write=write, limit=limit, now_fn=now_fn, clock=clock,
                   budget=budget, run_id=run_id, commit=commit)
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
    ap.add_argument("--config", default=str(CONFIG_PATH))
    args = ap.parse_args(argv)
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
        return run(arc, source, cfg=cfg, cfg_sha=cfg_sha, part=args.part, write=args.write, limit=args.limit,
                   now_fn=now_fn, clock=clock, budget=budget, run_id=rh._env("GITHUB_RUN_ID"),
                   commit=rh._env("GITHUB_SHA"))
    except Exception as exc:  # noqa: BLE001 - a public log never carries a provider URL, a key or a symbol
        _out("stopped: " + _SYMBOL.sub("<symbol>", asd._scrub(f"{type(exc).__name__}: {exc}", token))[:300])
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
