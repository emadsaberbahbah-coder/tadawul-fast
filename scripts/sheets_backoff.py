#!/usr/bin/env python3
"""
scripts/sheets_backoff.py - every request of a page job waits out the Sheets quota
==================================================================================
VERSION 1.1.1 (2026-12-18) - optional strict_writes for Corporate Actions
Only an actual HTTP 429 can retry a write in this mode. Error text cannot override the transport status.
Other callers keep the existing policy.

VERSION 1.1.0 (2026-12-06) - A READ IS TRIED AGAIN WHEN THE WORKBOOK IS BUSY [READ-RETRY]
WHY (owner, Sun 6 Dec 2026 10:48 Riyadh: build the improvements of the morning's review). The Daily Plan run
47608022196 (6 Dec 04:24 UTC) ended red at its first call: "ERROR: cannot open workbook: APIError [409]". Google
answered the workbook OPEN (a GET of the spreadsheet's metadata) with a conflict - the workbook was busy with another
job's write - and the next run, minutes later, opened it. 1.0.0 retried only the quota answer (HTTP 429), so a
passing conflict or server fault on a read ended the run.
WHAT: a READ (an HTTP GET, the workbook open included) that is answered with a passing conflict (HTTP 409, ABORTED)
or a passing server fault (HTTP 500/502/503/504, sheets_quota.is_server_transient) is sent again after READ_WAITS
(15, 30, 60) seconds plus a random 0-10 s, at most three more times. A GET changes nothing, so sending it again
cannot write twice. A WRITE (POST, PUT, PATCH, DELETE) is still never repeated on anything but the quota answer,
exactly as in 1.0.0. The quota answer keeps its own waits (65 s, three times) on every request.
TFB_SHEETS_READ_RETRY = on (default) | off (= 1.0.0). Used by every job that opens the workbook through
scripts/run_calendar_sync.py _open_book (28 scripts).

VERSION 1.0.0 (2026-11-25) - NEW SCRIPT
WHY (full audit of 25 Nov 2026): in the 36 hours before, five hourly page runs
ended red on Sheets HTTP 429 "Read requests per minute per user":
  Evidence Board  24 Nov 13:06 UTC - one second after start: the workbook OPEN
                  (spreadsheet metadata) was never retried by any job;
  Trial Labels    24 Nov 14:42 - both of its 65 s retries met the quota again;
  News Now        24 Nov 13:42 and 16:42;
  Holding Read    23 Nov 21:42.
They all start in the same minute after the hourly Exit Plan, share one
service account, and retried on the same 65 s beat, so they met each other
again a minute later.
WHAT: quota_http_client() returns a gspread HTTP client class that waits out a
quota answer on EVERY request it sends - the open included - CLIENT_WAITS
(65, 65, 65) seconds plus a random 0-20 s, so jobs that collided spread apart.
Only the quota answer (sheets_quota.is_quota: HTTP 429) is retried: Google
refuses such a request before carrying it out, so sending it again cannot
write twice. Every other answer, a server fault (5xx) included, is raised
unchanged - a write is never repeated on a guess.
Used by scripts/run_calendar_sync.py 1.3.1 _open_book, the opener of 15 page
jobs. Rollback: TFB_SHEETS_BACKOFF=off in a job's env (the plain client), or
revert. scripts/sheets_quota.py (pure, no client) is unchanged.
"""
from __future__ import annotations

import os
import random
import sys
import time
from typing import Any, Callable

from scripts.sheets_quota import is_quota, is_server_transient

__version__ = "1.1.1"

CLIENT_WAITS = (65.0, 65.0, 65.0)          # seconds before each further try; the quota is counted per minute
CLIENT_JITTER = 20.0                       # plus up to this many seconds, so jobs that collided spread apart
READ_WAITS = (15.0, 30.0, 60.0)            # 1.1.0: seconds before each further try of a READ that met a busy workbook
READ_JITTER = 10.0
_SLEEP: Callable[[float], None] = time.sleep
_RANDOM: Callable[[], float] = random.random


def _say(msg: str) -> None:
    sys.stderr.write("[sheets_backoff v%s] %s\n" % (__version__, msg))


def read_retry_on() -> bool:
    """1.1.0 [READ-RETRY]: TFB_SHEETS_READ_RETRY = off / 0 / false / no restores the 1.0.0 client exactly."""
    return os.environ.get("TFB_SHEETS_READ_RETRY", "").strip().lower() not in ("off", "0", "false", "no")


def is_conflict(e: BaseException) -> bool:
    """1.1.0: True for the Sheets conflict answer (HTTP 409, status ABORTED): the request was not carried out."""
    code = getattr(getattr(e, "response", None), "status_code", None)
    status = getattr(getattr(e, "resp", None), "status", None)
    if str(code) == "409" or str(status) == "409":
        return True
    s = "%s %s" % (type(e).__name__, e)
    return "[409]" in s or "HttpError 409" in s or '"ABORTED"' in s


def is_read(args: Any, kwargs: Any) -> bool:
    """1.1.0: the request is an HTTP GET (gspread's HTTPClient.request(method, endpoint, ...))."""
    method = args[0] if args else kwargs.get("method", "")
    return str(method or "").strip().upper() == "GET"


def read_wait(e: BaseException, tries: int) -> Any:
    """1.1.0: seconds to wait before the next try of a READ that met a passing conflict or server fault, else None
    (`tries` = the further tries already made for that reason)."""
    if tries >= len(READ_WAITS) or not (is_conflict(e) or is_server_transient(e)):
        return None
    return READ_WAITS[tries] + READ_JITTER * _RANDOM()


def backoff_on() -> bool:
    """TFB_SHEETS_BACKOFF = off / 0 / false / no restores the plain gspread client."""
    return os.environ.get("TFB_SHEETS_BACKOFF", "").strip().lower() not in ("off", "0", "false", "no")


def quota_http_client(*, strict_writes: bool = False) -> Any:
    """A gspread HTTPClient subclass that waits out the per-minute quota (HTTP 429) on every request and tries
    again, at most len(CLIENT_WAITS) more times; 1.1.0: a READ (GET) that meets a passing conflict (409) or server
    fault (5xx) is tried again too, at most len(READ_WAITS) more times. Every other answer is raised at once."""
    from gspread.http_client import HTTPClient  # local import: CI only

    class QuotaBackOffHTTPClient(HTTPClient):
        def request(self, *args: Any, **kwargs: Any) -> Any:
            n = r = 0
            while True:
                try:
                    return super().request(*args, **kwargs)
                except Exception as e:  # noqa: BLE001 - re-raised unless it is a retried answer and tries remain
                    if strict_writes and not is_read(args, kwargs):
                        # gspread APIError.response is the response for this request.
                        if getattr(getattr(e, "response", None), "status_code", None) != 429:
                            raise
                    if is_quota(e):
                        if n >= len(CLIENT_WAITS):
                            raise
                        wait = CLIENT_WAITS[n] + CLIENT_JITTER * _RANDOM()
                        n += 1
                        _say("Sheets quota reached: waiting %d s, then try %d of %d" % (wait, n, len(CLIENT_WAITS)))
                        _SLEEP(wait)
                        continue
                    wait = read_wait(e, r) if read_retry_on() and is_read(args, kwargs) else None
                    if wait is None:
                        raise
                    r += 1
                    _say("Sheets %s on a read: waiting %d s, then try %d of %d" % (
                        "busy (409)" if is_conflict(e) else "server fault", wait, r, len(READ_WAITS)))
                    _SLEEP(wait)

    return QuotaBackOffHTTPClient
