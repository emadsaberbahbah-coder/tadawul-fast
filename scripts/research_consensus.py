#!/usr/bin/env python3
# scripts/research_consensus.py
"""
================================================================================
TFB Research Consensus - v1.0.1 (catalyst programme, step 2: prospective consensus archiving)
================================================================================
WHY: config/research_catalysts_v1.json 1.0.0 (frozen, SHA-256 pinned below), hypothesis E1 and ruling Q1: an
  earnings surprise counts only against a PROVABLE pre-release consensus - "our own archived snapshot captured before
  the earliest public earnings release"; a report-date estimate alone is insufficient; "consensus archiving starts
  now, prospectively". A day not archived is lost for good: the provider's calendar shows today's estimate, never
  what it showed before.
WHAT: one request a run to the provider's earnings calendar for a window of report dates (the run's date in New York
  to that date plus --days), kept as it arrived:
    - research_consensus_snapshots: the answer's bytes (gzip, base64), their SHA-256, the address asked (the key is
      never part of it), the window, the HTTP status, retrieved_at (the instant the last byte was read) - one row a
      run whose answer was accepted;
    - research_consensus_rows: every US record of that answer (codes ending .US) with its ordinal in the answer and
      every field as the provider gave it: numbers as their exact JSON text, null as NULL, never converted;
    - research_consensus_runs: one row a run, written last and read back, carrying the row counts and digests of
      the other two as read back - including a run whose answer was refused, so collection failures are on record.
  An answer is accepted only as a complete HTTP 200 (no Content-Range; EITHER exactly one Content-Length equal to the
  bytes read and no Transfer-Encoding, OR - since 1.0.1 - one chunked transfer whose framing is proven exactly on the
  wire bytes, with no Content-Length; nothing raised, the exit included), that does not carry the credential in any form
  (raw or URL-decoded, in the bytes or in the one strict decode ingestion uses), and is UTF-8 JSON with no member named twice at any depth, whose top level is an
  object with the window asked (from/to) and an earnings list of objects. A record without a code, with a padded
  code, or without an ASCII YYYY-MM-DD report date naming a real day is counted as malformed and kept only in the
  bytes. Revised before merge on ChatGPT's reviews of f414424d and 20d99556 (R1 credential echoes in every form and
  one strict decode shared by scan and projection, R2 Content-Length only, exits, timing, repeated members and dates,
  R3 NULL kept apart from empty text, every field required, the run id checked, and the bytes unpacked from the one
  checked read).
1.0.1: the first scheduled run (18 Dec) was refused three times as "not a complete HTTP 200" although each answer was
  an HTTP 200, most likely because the provider sends this calendar chunked, without a Content-Length. A chunked
  transfer is now accepted only when its framing is proven on the wire bytes themselves (dechunk(): bare-hex sizes,
  exact CRLFs, the last chunk, well-formed trailers, the empty line and nothing after) - http.client's own decoding
  accepts a truncated or malformed end (review of 20d99556, R2), so it is bypassed. Chunked is accepted only from an
  HTTP/1.1 answer, a Content-Length, Content-Range or Transfer-Encoding trailer is refused, and retrieved_at is taken
  when the last byte is read, before parsing (review of 51c65812, R1-R3). Two framings, any other transfer coding, a
  Content-Range or an oversize answer are still refused. Each attempt now also records why a 200 was
  refused (`why`: framing, chunks, partial, oversize, status or error) - a word, never a header value.
NOT DONE HERE: nothing decides whether a snapshot preceded a release - that needs the release's own time (the EDGAR
  acceptance of the 8-K, the issuer's release) and is the event study's step under the C7 protocol. No basis (GAAP
  or adjusted), fiscal period or currency is inferred: the provider's fields are kept as they are. Nothing is ranked,
  no return is measured, no live table is read or written.
PRIVACY: logs and the report are counts only - no code, no estimate. The key never appears in an address, a log, a
  report or a row.
ENV: EODHD_API_KEY, GOOGLE_SHEETS_CREDENTIALS (the archive's service account), TFB_BQ_PROJECT, TFB_BQ_DATASET,
  TFB_BQ_LOCATION, TFB_RESEARCH_CONSENSUS (on by default; off = nothing is read).
EXIT: 0 recorded (or read without --write), 1 refused or stopped.
Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import gzip
import hashlib
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import uuid
from http.client import IncompleteRead
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import archive_market_series as ams  # same folder: the BigQuery session and the default opener
import archive_symbol_deep as asd    # same folder: table and load helpers
import capture_safety as cs          # same folder: a query read in full
import research_history as rh        # same folder: env and field helpers

__version__ = "1.0.1"

ROOT = Path(__file__).resolve().parents[1]
CONVENTIONS_PATH = ROOT / "config" / "research_catalysts_v1.json"
CONVENTIONS_SHA256 = "2488283627ace4603ad3c622e19df4eccb17cdf2b0bb0cbe990937dfcd1a6733"
CALENDAR_URL = "https://eodhd.com/api/calendar/earnings"
UA = "TFB-research-consensus/1.0"
UTC = _dt.timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
QUERY_LABEL = "research-consensus"
MAX_BYTES = 50_000_000
MAX_WIRE = 2 * MAX_BYTES          # 1.0.1: a chunked answer as sent, framing included
ATTEMPTS = 3
RETRY_PAUSE = 10.0
DAYS_DEFAULT, DAYS_MIN, DAYS_MAX = 21, 1, 45
FIELDS = ("code", "report_date", "date", "before_after_market", "currency", "actual", "estimate", "difference",
          "percent")
NUMBERS = ("actual", "estimate", "difference", "percent")
TEXTS = ("code", "report_date", "date", "before_after_market", "currency")

TABLE_SNAPS = "research_consensus_snapshots"
TABLE_ROWS = "research_consensus_rows"
TABLE_RUNS = "research_consensus_runs"


def _f(name: str, typ: str, mode: str, desc: str) -> Dict[str, str]:
    return {"name": name, "type": typ, "mode": mode, "description": desc}


_S, _I, _T = "STRING", "INTEGER", "TIMESTAMP"
SCHEMA_SNAPS = [
    _f("consensus_run", _S, "REQUIRED", "the run (research_consensus_runs.consensus_run)"),
    _f("body_sha256", _S, "REQUIRED", "SHA-256 of the answer's bytes as they arrived"),
    _f("body_bytes", _I, "REQUIRED", "length of the answer in bytes"),
    _f("body_gz_b64", _S, "REQUIRED", "the answer's bytes, gzip (mtime 0) then base64"),
    _f("url", _S, "REQUIRED", "the address asked, without the key"),
    _f("window_from", "DATE", "REQUIRED", "first report date asked"),
    _f("window_to", "DATE", "REQUIRED", "last report date asked"),
    _f("http", _I, "REQUIRED", "the HTTP status of the accepted answer"),
    _f("retrieved_at", _T, "REQUIRED", "when the answer's last byte was read (UTC)"),
    _f("records", _I, "REQUIRED", "records in the answer, every market"),
    _f("records_us", _I, "REQUIRED", "records whose code ends .US"),
    _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_ROWS = [
    _f("consensus_run", _S, "REQUIRED", "the run"),
    _f("body_sha256", _S, "REQUIRED", "the snapshot this record is read from"),
    _f("ordinal", _I, "REQUIRED", "the record's position in the answer's earnings list (0-based)"),
    _f("code", _S, "REQUIRED", "the provider's code, as given (ends .US)"),
    _f("report_date", _S, "REQUIRED", "the provider's report date, as given (YYYY-MM-DD)"),
    _f("fiscal_date", _S, "NULLABLE", "the provider's 'date' (the fiscal period end), as given"),
    _f("before_after_market", _S, "NULLABLE", "as given"),
    _f("currency", _S, "NULLABLE", "as given"),
    _f("actual", _S, "NULLABLE", "the JSON number's exact text, as given"),
    _f("estimate", _S, "NULLABLE", "the JSON number's exact text, as given (the consensus EPS the provider showed)"),
    _f("difference", _S, "NULLABLE", "the JSON number's exact text, as given"),
    _f("percent", _S, "NULLABLE", "the JSON number's exact text, as given"),
    _f("retrieved_at", _T, "REQUIRED", "the snapshot's retrieved_at"),
    _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)"),
]
SCHEMA_RUNS = [
    _f("consensus_run", _S, "REQUIRED", "the run's id; its rows carry it"),
    _f("decided_at", _T, "REQUIRED", "when the run decided (UTC)"),
    _f("window_from", "DATE", "REQUIRED", "first report date asked"),
    _f("window_to", "DATE", "REQUIRED", "last report date asked"),
    _f("outcome", _S, "REQUIRED", "recorded, or refused: <reason> (no snapshot is kept for a refused answer)"),
    _f("attempts", _S, "REQUIRED", "JSON: every attempt's HTTP status (or null) and outcome"),
    _f("report", _S, "REQUIRED", "the report as JSON: counts only"),
    _f("report_sha256", _S, "REQUIRED", "SHA-256 of the report as stored"),
    _f("snapshots_rows", _I, "REQUIRED", "research_consensus_snapshots rows of this run, as read back"),
    _f("snapshots_sha256", _S, "REQUIRED", "digest of those rows as read back (rows_digest)"),
    _f("rows_rows", _I, "REQUIRED", "research_consensus_rows rows of this run, as read back"),
    _f("rows_sha256", _S, "REQUIRED", "digest of those rows as read back (rows_digest)"),
    _f("conventions_sha256", _S, "REQUIRED", "SHA-256 of config/research_catalysts_v1.json"),
    _f("script_version", _S, "REQUIRED", "version of this script"),
    _f("code_commit", _S, "NULLABLE", "the commit the run checked out"),
    _f("run_id", _S, "NULLABLE", "the workflow run"),
]
SPECS = {
    TABLE_SNAPS: (SCHEMA_SNAPS, "retrieved_at", ["consensus_run"],
                  "Research consensus: the provider's earnings calendar as it arrived, one answer a run; append-only"),
    TABLE_ROWS: (SCHEMA_ROWS, "retrieved_at", ["code"],
                 "Research consensus: every US record of each snapshot, fields as given; append-only"),
    TABLE_RUNS: (SCHEMA_RUNS, None, ["outcome"], "Research consensus: one row a run, written last; append-only"),
}
SNAP_FIELDS = tuple(f["name"] for f in SCHEMA_SNAPS if f["name"] != "consensus_run")
ROW_FIELDS = tuple(f["name"] for f in SCHEMA_ROWS if f["name"] != "consensus_run")
RUN_FIELDS = tuple(f["name"] for f in SCHEMA_RUNS if f["name"] != "consensus_run")
TIMESTAMPS = ("decided_at", "retrieved_at")
DATES = ("window_from", "window_to")
_RUN = re.compile(r"rc-\d{8}T\d{6}Z-[0-9a-f]{8}")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")     # ASCII digits only


class Stop(RuntimeError):
    """A condition this script does not continue past."""


def _out(msg: str) -> None:
    print(f"[research-consensus] {msg}", flush=True)


def enabled() -> bool:
    return rh._env("TFB_RESEARCH_CONSENSUS", "on").lower() not in ("off", "0", "false", "no")


def sha_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha_text(t: str) -> str:
    return sha_bytes(t.encode("utf-8"))


def check_conventions(path: Path = CONVENTIONS_PATH) -> str:
    """The frozen catalyst conventions, by their SHA-256, or a stop."""
    try:
        got = sha_bytes(path.read_bytes())
    except OSError:
        raise Stop("the catalyst conventions are missing") from None
    if got != CONVENTIONS_SHA256:
        raise Stop("the catalyst conventions are not the frozen 1.0.0")
    return got


def window(now: _dt.datetime, days: int) -> Tuple[str, str]:
    """The run's date in New York, and that date plus `days`."""
    if not DAYS_MIN <= days <= DAYS_MAX:
        raise Stop(f"--days must be {DAYS_MIN} to {DAYS_MAX}")
    start = now.astimezone(NEW_YORK).date()
    return start.isoformat(), (start + _dt.timedelta(days=days)).isoformat()


def public_url(start: str, end: str) -> str:
    return CALENDAR_URL + "?" + urllib.parse.urlencode({"fmt": "json", "from": start, "to": end})


def _stamp(t: _dt.datetime) -> str:
    return t.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def fetch(url: str, opener: Callable[..., Any], now_fn: Callable[[], _dt.datetime],
          timeout: float = 120) -> Dict[str, Any]:
    """One GET. Accepted only as a complete HTTP 200 (reviews of f414424d and 20d99556, R2): EITHER exactly one
    Content-Length equal to the bytes read and no Transfer-Encoding header at all, OR (1.0.1) exactly one transfer
    coding, chunked, no Content-Length, and the chunk framing itself proven by dechunk() on the wire bytes as they
    arrived (the HTTP layer's own chunk decoding is bypassed: it accepts a truncated or malformed end, review of
    20d99556 R2); no Content-Range; nothing raised anywhere, the context's exit included; not over MAX_BYTES (decoded)
    or MAX_WIRE (as sent). retrieved_at is sampled the moment the read returns. `why` names the first failed condition
    in one word. The address is never returned: it carries the key."""
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json",
                                               "Accept-Encoding": "identity"})
    http, raw, ok, at, why = None, b"", False, None, "error"
    try:
        with opener(req, timeout) as resp:
            http = getattr(resp, "status", None)
            if http is None and callable(getattr(resp, "getcode", None)):
                http = resp.getcode()
            fields = [(k.lower(), str(v).strip()) for k, v in (getattr(resp, "headers", None) or {}).items()]
            lengths = [v for k, v in fields if k == "content-length"]
            codings = _tokens(fields, "transfer-encoding")
            partial = any(k == "content-range" for k, _ in fields)
            # review of 51c65812 R3: chunked framing exists only in HTTP/1.1 (RFC 9112: faulty in HTTP/1.0)
            by_chunks = codings == ["chunked"] and not lengths and getattr(resp, "version", None) == 11
            chunks_ok, too_long = True, False
            try:
                if by_chunks:
                    # The wire bytes as sent, read to the end of the connection (urllib asks Connection: close).
                    wire = resp.fp.read(MAX_WIRE + 1)
                    at = _stamp(now_fn())                          # R2: the last byte read, before any parsing
                    too_long = len(wire) > MAX_WIRE
                    decoded = None if too_long else dechunk(wire)
                    chunks_ok = decoded is not None
                    raw = decoded or b""
                else:
                    raw = resp.read(MAX_BYTES + 1)
                    at = _stamp(now_fn())                          # the instant the last byte was read
            except IncompleteRead as exc:
                raw, partial = exc.partial, True
                at = _stamp(now_fn())
            too_long = too_long or len(raw) > MAX_BYTES
            by_length = lengths == [str(len(raw))] and not codings   # one matching length, no transfer coding
            ok = http == 200 and not partial and not too_long and (by_length or (by_chunks and chunks_ok))
            why = ("ok" if ok else "status" if http != 200 else "partial" if partial
                   else "oversize" if too_long else "chunks" if by_chunks else "framing")
    except Exception as exc:  # noqa: BLE001 - only the status code is kept (an error's text can carry the address)
        ok, why = False, "error"                                   # an exception anywhere, the exit included
        code = getattr(exc, "code", None)
        http = code if isinstance(code, int) and not isinstance(code, bool) else http
    return {"http": http, "body": raw if ok else b"", "ok": ok, "why": why, "retrieved_at": at or _stamp(now_fn())}


_CHUNK_SIZE = re.compile(rb"[0-9A-Fa-f]{1,15}")
_TRAILER = re.compile(rb"([!#$%&'*+.^_`|~0-9A-Za-z-]+):[\t\x20-\x7e]*")
# review of 51c65812 R1: framing and range fields cannot arrive as trailers (RFC 9110 section 6.5.1)
_TRAILER_FORBIDDEN = frozenset({b"content-length", b"content-range", b"transfer-encoding"})


def dechunk(wire: bytes) -> Optional[bytes]:
    """1.0.1: the payload of a chunked body, or None unless its framing is exactly complete: every size line bare hex
    (no sign, no space, no extension) ended by CRLF, every chunk's data followed by exactly CRLF, the last chunk
    (size 0), trailer lines each a header field and none of them a framing or range field (Content-Length,
    Content-Range, Transfer-Encoding, any case), the empty line, and nothing after it. Chunk extensions stay refused
    on purpose: HTTP allows them, this archive's ingestion policy does not (review of 51c65812, Q(b))."""
    out = bytearray()
    view = memoryview(wire)
    i, n = 0, len(wire)
    while True:
        j = wire.find(b"\r\n", i)
        if j < 0 or not _CHUNK_SIZE.fullmatch(wire[i:j]):
            return None
        size, i = int(wire[i:j], 16), j + 2
        if size == 0:
            break
        if i + size + 2 > n or wire[i + size:i + size + 2] != b"\r\n":
            return None
        out += view[i:i + size]
        i += size + 2
    while True:
        j = wire.find(b"\r\n", i)
        if j < 0:
            return None
        line, i = wire[i:j], j + 2
        if line == b"":
            return bytes(out) if i == n else None
        field = _TRAILER.fullmatch(line)
        if field is None or field.group(1).lower() in _TRAILER_FORBIDDEN:
            return None


def _tokens(fields: Sequence[Tuple[str, str]], name: str) -> List[str]:
    """Every coding of every header of that name; an empty token ("chunked,") is kept as "" and so refused."""
    return [t.strip().lower() for k, v in fields if k == name for t in v.split(",")]


def _forms(x: str) -> List[str]:
    """A text as it stands and after one URL decode under each convention (percent, and plus for space)."""
    return [x, urllib.parse.unquote(x), urllib.parse.unquote_plus(x)]


def carries_secret(body: bytes, token: str, doc: Any) -> bool:
    """R1 (reviews of f414424d and 20d99556): the answer carries the credential - in the raw bytes as they stand or
    after one URL decode (either convention, any hex case), or as an echoed api_token parameter; or, in the ONE
    strict decode that ingestion itself uses (`doc`, from decode()), inside any member name or string value as it
    stands or after one URL decode. The key is matched case-sensitively; the parameter name in any case."""
    if not token:
        return False
    text = body.decode("utf-8", "replace")
    if any(token in f or "api_token" in f.lower() for f in _forms(text)):
        return True

    def walk(x: Any) -> bool:
        if isinstance(x, str):
            return any(token in f or "api_token" in f.lower() for f in _forms(x))
        if isinstance(x, dict):
            return any(walk(k) or walk(v) for k, v in x.items())
        if isinstance(x, list):
            return any(walk(e) for e in x)
        return False
    return walk(doc)


class Num(str):
    """A JSON number's exact text."""


def _reject_constant(name: str) -> Any:
    raise ValueError(name)


def _text(v: Any) -> bool:
    """A JSON string (not a number's text)."""
    return isinstance(v, str) and not isinstance(v, Num)


class _Repeated(ValueError):
    """A JSON object names a member twice."""


def _pairs(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    """R2: an object that names a member twice is refused at every depth - the last value would silently win."""
    out: Dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise _Repeated(k)
        out[k] = v
    return out


def _calendar_day(v: Any) -> bool:
    """ASCII YYYY-MM-DD that names a real day."""
    if not (_text(v) and _DAY.fullmatch(v)):
        return False
    try:
        _dt.date.fromisoformat(v)
    except ValueError:
        return False
    return True


def decode(body: bytes) -> Tuple[Any, Optional[str]]:
    """The one strict decode (R1): UTF-8, numbers as their exact text (no integer conversion, so no digit limit), no
    NaN or Infinity, no member named twice at any depth. (document, None) or (None, reason)."""
    try:
        text = body.decode("utf-8")
        return json.loads(text, parse_float=Num, parse_int=Num, parse_constant=_reject_constant,
                          object_pairs_hook=_pairs), None
    except _Repeated:
        return None, "a JSON object names a member twice"
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None, "not UTF-8 JSON"


def parse_answer(body: bytes, start: str, end: str) -> Dict[str, Any]:
    """The answer read: {records, us, counts} or a refusal {refused: reason}. Numbers stay their exact text."""
    doc, why = decode(body)
    if why:
        return {"refused": why}
    if not isinstance(doc, dict) or not isinstance(doc.get("earnings"), list):
        return {"refused": "not an object with an earnings list"}
    if doc.get("from") != start or doc.get("to") != end:
        return {"refused": "the answer's window is not the one asked"}
    recs = doc["earnings"]
    if any(not isinstance(r, dict) for r in recs):
        return {"refused": "a record is not an object"}
    counts = {"records": len(recs), "us": 0, "us_with_estimate": 0, "malformed": 0, "outside_window": 0,
              "duplicates": 0, "not_a_number": 0, "not_text": 0, "unknown_fields": 0, "report_dates": 0}
    rows, seen, days = [], set(), set()
    for i, r in enumerate(recs):
        code, day = r.get("code"), r.get("report_date")
        if set(r) - set(FIELDS):
            counts["unknown_fields"] += 1
        if not (_text(code) and code.strip()) or code != code.strip():
            counts["malformed"] += 1                 # no code, or a padded one: checked before the market suffix
            continue
        if not code.endswith(".US"):
            continue                                 # another market: kept in the bytes only
        if not _calendar_day(day) or len(code) <= 3:
            counts["malformed"] += 1
            continue
        counts["us"] += 1
        row = {"ordinal": i, "code": code, "report_date": day}
        for k in TEXTS[2:]:
            v = r.get(k)
            if v is not None and not _text(v):
                counts["not_text"] += 1
                v = None
            row["fiscal_date" if k == "date" else k] = v
        for k in NUMBERS:
            v = r.get(k)
            if v is not None and not isinstance(v, Num):
                counts["not_a_number"] += 1          # a string or a structure where a number belongs: not kept
                v = None
            row[k] = str(v) if v is not None else None
        if row["estimate"] is not None:
            counts["us_with_estimate"] += 1
        if not start <= day <= end:
            counts["outside_window"] += 1
        key = (code, day, row["fiscal_date"])
        if key in seen:
            counts["duplicates"] += 1
        seen.add(key)
        days.add(day)
        rows.append(row)
    counts["report_dates"] = len(days)
    return {"rows": rows, "counts": counts}


def gz_b64(body: bytes) -> str:
    return base64.b64encode(gzip.compress(body, mtime=0)).decode("ascii")


def unpack(text: str) -> bytes:
    try:
        return gzip.decompress(base64.b64decode(text, validate=True))
    except (ValueError, TypeError, OSError, EOFError):
        raise Stop("a stored snapshot's bytes are not intact") from None


def collect(token: str, start: str, end: str, opener: Callable[..., Any], sleep: Callable[[float], None],
            now_fn: Callable[[], _dt.datetime]) -> Dict[str, Any]:
    """Up to ATTEMPTS requests; the first accepted answer is kept. Every attempt is recorded (status and outcome)."""
    url = CALENDAR_URL + "?" + urllib.parse.urlencode({"api_token": token, "fmt": "json", "from": start, "to": end})
    attempts: List[Dict[str, Any]] = []
    for n in range(ATTEMPTS):
        if n:
            sleep(RETRY_PAUSE)
        got = fetch(url, opener, now_fn)
        if not got["ok"]:
            attempts.append({"http": got["http"], "outcome": "not a complete HTTP 200", "why": got.get("why")})
            continue
        doc, why = decode(got["body"])
        if why:
            attempts.append({"http": got["http"], "outcome": why})          # not fully inspectable: refused
            continue
        if carries_secret(got["body"], token, doc):
            attempts.append({"http": got["http"], "outcome": "the answer carries the credential"})
            continue                                     # never stored, never edited: retried within the limit
        read = parse_answer(got["body"], start, end)
        if "refused" in read:
            attempts.append({"http": got["http"], "outcome": read["refused"]})
            continue
        attempts.append({"http": got["http"], "outcome": "accepted"})
        return dict(read, body=got["body"], http=got["http"], retrieved_at=got["retrieved_at"], attempts=attempts)
    return {"refused": attempts[-1]["outcome"], "attempts": attempts}


def make_report(res: Dict[str, Any], start: str, end: str) -> Dict[str, Any]:
    rep = {"window_from": start, "window_to": end, "attempts": len(res["attempts"]),
           "outcome": "refused: " + res["refused"] if "refused" in res else "accepted",
           "script_version": __version__}
    if "refused" not in res:
        rep.update(res["counts"])
        rep["bytes"] = len(res["body"])
    return rep


def _norm(v: Any) -> Optional[str]:
    """R3: NULL stays NULL (distinct from empty text); a REST number or boolean is compared as its text."""
    if v is None:
        return None
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def rows_digest(rows: Sequence[Dict[str, Any]], fields: Sequence[str]) -> str:
    """Every selected field must be present in every row (a missing field is not a NULL)."""
    for r in rows:
        if any(k not in r for k in fields):
            raise Stop("a row lacks a selected field: nothing is published")
    return sha_text("\n".join(sorted(json.dumps([_norm(r[k]) for k in fields], separators=(",", ":"))
                                     for r in rows)))


def sql_readback(project: str, dataset: str, table: str, run: str, fields: Sequence[str]) -> str:
    if not _RUN.fullmatch(run or ""):
        raise Stop("the run id is not one this script makes")

    def col(k: str) -> str:
        if k in DATES:
            return f"CAST(x.{k} AS STRING) AS {k}"
        if k in TIMESTAMPS:
            return f"FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', x.{k}, 'UTC') AS {k}"
        return f"x.{k}"
    return (f"SELECT x.consensus_run, {', '.join(col(k) for k in fields)} "
            f"FROM `{project}.{dataset}.{table}` AS x WHERE x.consensus_run = '{run}'")


def write(session: Any, project: str, dataset: str, location: str, res: Dict[str, Any], report: Dict[str, Any],
          start: str, end: str, conv_sha: str, decided: _dt.datetime) -> str:
    """The snapshot and its rows first, both read back and compared with what was kept; only then the run row with
    their digests, read back too. Missing or changed rows leave no run row."""
    run = "rc-" + decided.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    stamp = _stamp(decided)
    run_id = rh._env("GITHUB_RUN_ID")
    rq = lambda sql: cs.query_all(session, project, location, sql, label=QUERY_LABEL)  # noqa: E731
    for table, spec in SPECS.items():
        asd.ensure_table(session, project, dataset, table, spec=spec)
    snaps: List[Dict[str, Any]] = []
    rows: List[Dict[str, Any]] = []
    if "refused" not in res:
        body = res["body"]
        packed = gz_b64(body)
        if unpack(packed) != body:
            raise Stop("the snapshot does not pack and unpack to its own bytes: nothing is written")
        sha = sha_bytes(body)
        snaps.append({"consensus_run": run, "body_sha256": sha, "body_bytes": len(body), "body_gz_b64": packed,
                      "url": public_url(start, end), "window_from": start, "window_to": end, "http": res["http"],
                      "retrieved_at": res["retrieved_at"], "records": res["counts"]["records"],
                      "records_us": res["counts"]["us"], "decided_at": stamp})
        rows = [dict(r, consensus_run=run, body_sha256=sha, retrieved_at=res["retrieved_at"], decided_at=stamp)
                for r in res["rows"]]
        asd.load(session, project, dataset, location, TABLE_SNAPS, None, snaps, run_id, schema=SCHEMA_SNAPS,
                 disposition="WRITE_APPEND")
        if rows:
            asd.load(session, project, dataset, location, TABLE_ROWS, None, rows, run_id, schema=SCHEMA_ROWS,
                     disposition="WRITE_APPEND")
    checked, read_back = {}, {}
    for table, fields, mine in ((TABLE_SNAPS, SNAP_FIELDS, snaps), (TABLE_ROWS, ROW_FIELDS, rows)):
        back = rq(sql_readback(project, dataset, table, run, fields))
        if len(back) != len(mine) or any(b.get("consensus_run") != run for b in back) \
                or rows_digest(back, fields) != rows_digest(mine, fields):
            raise Stop(f"the rows written to {table} are not the rows kept: no run row is written")
        checked[table], read_back[table] = (len(back), rows_digest(back, fields)), back
    # R3: the bytes are unpacked from the very rows whose count, run and digest were just checked - one read
    for b, kept in zip(read_back[TABLE_SNAPS], snaps):
        again = unpack(str(b.get("body_gz_b64")))
        if again != res["body"] or sha_bytes(again) != kept["body_sha256"] \
                or b.get("body_sha256") != kept["body_sha256"] or _norm(b.get("body_bytes")) != str(len(again)):
            raise Stop("the snapshot read back is not the answer kept: no run row is written")
    text = json.dumps(report, sort_keys=True, separators=(",", ":"))
    row = {"consensus_run": run, "decided_at": stamp, "window_from": start, "window_to": end,
           "outcome": "recorded" if "refused" not in res else report["outcome"],
           "attempts": json.dumps(res["attempts"], sort_keys=True, separators=(",", ":")), "report": text,
           "report_sha256": sha_text(text), "snapshots_rows": checked[TABLE_SNAPS][0],
           "snapshots_sha256": checked[TABLE_SNAPS][1], "rows_rows": checked[TABLE_ROWS][0],
           "rows_sha256": checked[TABLE_ROWS][1], "conventions_sha256": conv_sha, "script_version": __version__,
           "code_commit": rh._env("GITHUB_SHA") or None, "run_id": run_id or None}
    asd.load(session, project, dataset, location, TABLE_RUNS, None, [row], run_id, schema=SCHEMA_RUNS,
             disposition="WRITE_APPEND")
    back = rq(sql_readback(project, dataset, TABLE_RUNS, run, RUN_FIELDS))
    if len(back) != 1 or back[0].get("consensus_run") != run or any(k not in back[0] for k in RUN_FIELDS) \
            or any(_norm(back[0][k]) != _norm(row.get(k)) for k in RUN_FIELDS) \
            or sha_text(str(back[0].get("report"))) != str(back[0].get("report_sha256")):
        raise Stop("the run row read back is not the one written: the publication is not valid")
    _out(f"recorded run {run}: {len(snaps)} snapshot, {len(rows)} US records, read back and verified")
    return run


def main(argv: Optional[Sequence[str]] = None, session: Any = None, opener: Callable[..., Any] = None,
         sleep: Callable[[float], None] = time.sleep,
         now_fn: Callable[[], _dt.datetime] = lambda: _dt.datetime.now(UTC)) -> int:
    ap = argparse.ArgumentParser(description="Prospective consensus archiving: the provider's earnings calendar, kept "
                                             "as it arrived. Decides nothing.")
    ap.add_argument("--days", type=int, default=DAYS_DEFAULT, help="report dates from today (New York) to today + days")
    ap.add_argument("--write", action="store_true", help="append the snapshot, its rows and the run row")
    ap.add_argument("--out", default="research_consensus.json", help="where the counts-only report is written")
    args = ap.parse_args(argv)
    if not enabled():
        _out("TFB_RESEARCH_CONSENSUS is off: nothing was read")
        return 0
    project = rh._env("TFB_BQ_PROJECT", "project-2e3530e6-2311-4aa3-b36")
    dataset = rh._env("TFB_BQ_DATASET", "tfb_archive")
    location = rh._env("TFB_BQ_LOCATION", "US")
    try:
        conv_sha = check_conventions()
        token = rh._env("EODHD_API_KEY")
        if not token:
            raise Stop("EODHD_API_KEY is missing")
        start, end = window(now_fn(), args.days)
        res = collect(token, start, end, opener or ams._default_opener, sleep, now_fn)
        report = make_report(res, start, end)
        report["conventions_sha256"] = conv_sha
        Path(args.out).write_text(json.dumps(dict(report, recorded=False), sort_keys=True) + "\n", encoding="utf-8")
        if "refused" in res:
            _out(f"refused after {len(res['attempts'])} attempts: {res['refused']}")
        else:
            c = res["counts"]
            _out(f"window {start} to {end}: {c['records']} records, {c['us']} US ({c['us_with_estimate']} with an "
                 f"estimate, {c['report_dates']} report dates); malformed {c['malformed']}, outside the window "
                 f"{c['outside_window']}, duplicates {c['duplicates']}, not a number {c['not_a_number']}")
        if args.write:
            run = write(session if session is not None else ams.make_session(), project, dataset, location, res,
                        report, start, end, conv_sha, now_fn().astimezone(UTC))
            Path(args.out).write_text(json.dumps(dict(report, recorded=True, consensus_run=run), sort_keys=True) + "\n",
                                      encoding="utf-8")
        else:
            _out("not recorded (no --write)")
        return 1 if "refused" in res else 0
    except Exception as exc:  # noqa: BLE001 - a public log never carries the key or a record
        _out("stopped: " + (f"Stop: {exc}"[:300] if isinstance(exc, Stop) else type(exc).__name__))
        _out("at " + rh.where(exc))
        return 1


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
