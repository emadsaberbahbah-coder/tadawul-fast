#!/usr/bin/env python3
# scripts/archive_to_bigquery.py
"""
================================================================================
TFB BigQuery Archive - v1.4.1 (program register C8, Phase 1)
================================================================================
v1.4.1 (22 Dec 2026): THE CAPTURE THAT A WEEK STANDS ON IS NOT REPLACED. A day
has one partition, and a second run of the day replaces it. On 2, 3 and 15 Dec
2026 the nightly slot came 13 to 18 hours late, after the catch-up had already
written the day, and replaced it at 18:07, 22:03 and 16:40 UTC. On the day of a
weekly entry (the first session after a week's last one) that would take away
the last capture from before the open, on which the paper recommendations fix
the week and the selection arms judge it: the week would be lost for good. On
that day, from ENTRY_GUARD (two hours) before the open to the end of the UTC
day, the pages in COMPLETION_TABS are therefore not loaded over a capture from
before the open, nor when it cannot be read whether there is one. Every other
tab, day and hour is as before, a page without such a capture is loaded, and
the exit code does not change. When the calendar cannot be read, every day counts
as such a day, with a warning. A tab named in another spelling than its own
(--tabs global_markets) is refused: it reached the same table past the rule.
TFB_BQ_ENTRY_GUARD=off removes the rule.
v1.4.0 (22 Dec 2026): WHEN A CAPTURE WAS FINISHED IS RECORDED (ChatGPT's ruling
of 22 Dec on scripts/paper_recommendations.py). captured_at is stamped once,
before the first tab is read, and a second run of the same day replaces the
day's partition: neither the stamp nor the partition proves later that a page
had been read before a market opened. After the load of each tab in
COMPLETION_TABS is done, one row is appended to capture_completions: the page,
the partition, captured_at, the end of BigQuery's own load job, the row count,
the number of distinct symbols, a digest of every cell (content_digest;
content_digest_sql() is the same digest computed by BigQuery from the stored
rows), and the captures that this load replaced, read from the partition just
before it (null when that could not be read). A reader can so follow every
capture of a day back to the first, and sees when one is unaccounted for. Rows
are only ever appended, with a job id fixed by the capture, so none is written
twice; an end before the capture's own stamp is refused. A completion that
cannot be recorded is printed as a warning and changes nothing else: the day's
copy is loaded, the run's exit code is as before, and a reader that needs the
proof finds none and says so. TFB_BQ_COMPLETIONS=off writes no completion row.
v1.3.0 (12 Dec 2026): A TAB THE WORKBOOK DID NOT ANSWER IS READ AGAIN. Run
48931287178 (12 Dec 04:32 UTC) started with about twenty other jobs in the three
minutes after the morning sync. Sixteen of its eighteen tabs met HTTP 429 "Read
requests per minute per user" and each was given up at once: the run ended red
with 2/18 tabs, and the day's archive was whole only when a second run came 70
minutes later. read_tab() asked once and never again.
read_tab() now reads a tab again after a quota answer (65 s, then 65 s), a
passing server fault (15 s, 30 s) or a read that got no answer (30 s, 60 s) -
the waits of scripts/sheets_quota.wait_for_read, the same every other reader of
this workbook uses - at most READ_RETRIES = 2 more times a tab. The run as a
whole waits at most READ_WAIT_BUDGET_S = 600 seconds this way, so a workbook
that stays shut ends the run in bounded time, as before with the tabs it could
not read listed. A tab the workbook refuses for another reason (a range it
cannot parse, no permission) is not read again. Reads only: a read changes
nothing, so reading again cannot write twice; no BigQuery load is repeated.
The log gives each wait: "<tab>: HTTP 429 - waiting 65 s, then try 2 of 3".
v1.2.0 (26 Nov 2026, the news read twice): one more tab, header row 1 -
_News_LLM, the language model's label of each headline the news gate read,
beside the word lists' (scripts/news_llm_reader.py 1.0.0, observe only).
WHY (owner, 26 Nov 2026 15:34 Riyadh, in Arabic: "let us start with this
too ... linked with BigQuery and the other files"): the model is judged
against what the prices did next (apply_bq_views 1.32.0, v_news_llm_eval
and v_news_llm_duel), and that needs every day's labels kept. The tab
exists from the gate's first written run after news_macro_gate 1.8.0
(26 Nov 2026); the copy grows by at most a few hundred rows a day.
v1.1.0 (31 Oct 2026, Looker pages 3-6): seven more tabs, all with header
row 1 - the four market pages (Market_Leaders, Global_Markets, Mutual_Funds,
Commodities_FX: one 115-column layout, core/sheets/schema_registry.py) and
the news gate's _News_Items, _News_Gate and _Econ_Events
(scripts/news_macro_gate.py). WHY (owner request 31 Oct 2026): the World
Top-25 ROI table, the My Portfolio / Top-10 evidence pages and the one-symbol
deep-dive need every instrument's price, forecast, scores and decision, and
the news and economic calendar, kept day by day - the pages themselves are
overwritten by each sync and the news tabs roll over. Same read-only
contract: one values.get per tab, nothing written to the workbook, one
partition per day (about 10,000 market rows a night).
WHY (owner decision 27 Oct 2026): the decision workbook overwrites most of
its learning surfaces every day - the Top-10 board, Calendar_Events, the
nightly _Board_Scorecard, My_Portfolio, Portfolio_Decision - and the logs
(_Selection_Log, Signal_History, Performance_Log, _Run_Log) live inside a
spreadsheet with a cell budget. The self-correcting program needs the
history of what the board said and what happened next, queryable over
months (champion vs challenger, post-earnings tags, scorecard drift), and
Looker Studio dashboards on top. A BigQuery project with billing enabled
(no 60-day sandbox expiry) now exists: project-2e3530e6-2311-4aa3-b36,
dataset tfb_archive (US).

WHAT: a READ-ONLY daily copy. For each tab in TABS (or --tabs) the script
reads every value once (Sheets API values.get; UNFORMATTED values, dates
as the sheet's text), turns each non-empty row into
    {snapshot_date, captured_at, run_id, tab, row_num, cells[], record_json}
and loads the rows into <dataset>.<table>$YYYYMMDD with WRITE_TRUNCATE: a
re-run on the same day replaces that day's copy, every other day stays as
it was. snapshot_date = the UTC calendar date of the capture (the scheduled
23:05 UTC run lands after the US close and the nightly scorecard).
cells = the row exactly as the sheet holds it (positional, lossless);
record_json = {header: value} (non-empty values only) for tabs whose header
row is known, so ad-hoc SQL can say JSON_VALUE(record_json, '$."Symbol"').
Tables are created on first use, DAY-partitioned on snapshot_date, one
fixed schema for every tab. NOTHING is written to the workbook; the live
system never reads BigQuery.

GATE: TFB_BQ_ARCHIVE = on|1|true|yes arms the script (default off here -
the workflow arms it; kill with the repo Variable TFB_BQ_ARCHIVE=off).
Without --write the script is a dry run: it reads the tabs and prints what
it would load, and calls BigQuery only to check the dataset exists.

ENV: TFB_BQ_PROJECT, TFB_BQ_DATASET (default tfb_archive), TFB_BQ_LOCATION
(default US), DEFAULT_SPREADSHEET_ID, GOOGLE_SHEETS_CREDENTIALS (service
account JSON or base64; the same account the sync uses, granted BigQuery
Data Editor + Job User on the project), GITHUB_RUN_ID.
CLI: --write | --dry-run (default) ; --tabs A,B ; --date YYYY-MM-DD.
Exit: 0 all tabs done, 1 any tab failed (the others are still archived),
2 configuration missing.

Not a licensed financial adviser; the owner decides and executes every trade.
================================================================================
"""
from __future__ import annotations

import argparse
import base64
import datetime as _dt
import hashlib
import json
import os
import re
import sys
import time
import uuid
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import quote

__version__ = "1.4.1"

# (tab, header_row): header_row is the 1-based row holding column names, 0 when
# the tab is a multi-zone layout (title rows, several tables) - cells only.
TABS: Tuple[Tuple[str, int], ...] = (
    ("Top_10_Investments", 0),
    ("_Selection_Log", 1),
    ("_Shadow_Rank_Log", 1),
    ("_Board_Scorecard", 0),
    ("Calendar_Events", 1),
    ("Signal_History", 1),
    ("Performance_Log", 0),     # a summary block sits above / beside its table
    ("My_Portfolio", 1),
    ("Portfolio_Decision", 0),
    ("_Run_Log", 1),
    # v1.1.0: the market pages (one 115-column header) and the news gate tabs
    ("Market_Leaders", 1),
    ("Global_Markets", 1),
    ("Mutual_Funds", 1),
    ("Commodities_FX", 1),
    ("_News_Items", 1),
    ("_News_Gate", 1),
    ("_Econ_Events", 1),
    # v1.2.0: the language model's reading of the gate's headlines
    ("_News_LLM", 1),
)
# v1.4.0: the pages whose captures a reader has to date (paper_recommendations)
COMPLETION_TABS = ("Market_Leaders", "Global_Markets")
ENTRY_GUARD = _dt.timedelta(hours=2)     # v1.4.1: how long before a weekly entry's open its last capture is settled
COMPLETION_TABLE = "capture_completions"
COMPLETION_SCHEMA: List[Dict[str, str]] = [
    {"name": "source_page", "type": "STRING", "mode": "REQUIRED", "description": "workbook tab name"},
    {"name": "snapshot_date", "type": "DATE", "mode": "REQUIRED", "description": "the daily partition the capture was loaded into"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "the capture's stamp (before the page was read)"},
    {"name": "completed_at", "type": "TIMESTAMP", "mode": "REQUIRED", "description": "the end of BigQuery's own load job"},
    {"name": "rows_n", "type": "INTEGER", "mode": "REQUIRED", "description": "archive rows loaded"},
    {"name": "symbols_n", "type": "INTEGER", "mode": "NULLABLE", "description": "distinct non-blank values of the Symbol column"},
    {"name": "content_sha256", "type": "STRING", "mode": "REQUIRED", "description": "digest of every cell (content_digest)"},
    {"name": "replaced", "type": "STRING", "mode": "NULLABLE",
     "description": "JSON list: captured_at of what the partition held just before this load; null when not known"},
    {"name": "load_job", "type": "STRING", "mode": "REQUIRED", "description": "the load job whose end is completed_at"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE", "description": "GitHub Actions run id of the capture"},
    {"name": "script_version", "type": "STRING", "mode": "REQUIRED", "description": "version of this script"},
]
MAX_ROWS_PER_TAB = 250_000
MAX_COLS = 400
SCOPES = ("https://www.googleapis.com/auth/spreadsheets.readonly",
          "https://www.googleapis.com/auth/bigquery")
SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
BQ_API = "https://bigquery.googleapis.com/bigquery/v2"
BQ_UPLOAD = "https://bigquery.googleapis.com/upload/bigquery/v2"
SCHEMA: List[Dict[str, str]] = [
    {"name": "snapshot_date", "type": "DATE", "mode": "REQUIRED",
     "description": "UTC calendar date of the capture (one partition per day)"},
    {"name": "captured_at", "type": "TIMESTAMP", "mode": "REQUIRED",
     "description": "when the archive read the tab"},
    {"name": "run_id", "type": "STRING", "mode": "NULLABLE",
     "description": "GitHub Actions run id of the capture"},
    {"name": "tab", "type": "STRING", "mode": "REQUIRED",
     "description": "workbook tab name"},
    {"name": "row_num", "type": "INTEGER", "mode": "REQUIRED",
     "description": "1-based sheet row"},
    {"name": "cells", "type": "STRING", "mode": "REPEATED",
     "description": "the row as the sheet held it (unformatted values as text)"},
    {"name": "record_json", "type": "STRING", "mode": "NULLABLE",
     "description": "{header: value} for tabs with a header row, non-empty values only"},
]


def _out(msg: str) -> None:
    sys.stderr.write(f"[bq_archive v{__version__}] {msg}\n")


def _env(name: str, default: str = "") -> str:
    return (os.getenv(name) or default).strip()


def archive_enabled() -> bool:
    return _env("TFB_BQ_ARCHIVE").lower() in ("on", "1", "true", "yes")


def table_name(tab: str) -> str:
    """'_Selection_Log' -> 'selection_log' (BigQuery-safe, stable)."""
    name = re.sub(r"[^a-z0-9_]+", "_", str(tab).strip().lower()).strip("_")
    return name or "tab"


def cell_text(value: Any) -> str:
    """One sheet value as text: '' for blanks, TRUE/FALSE for booleans,
    integral floats without '.0', other numbers via repr."""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return str(value)
        return str(int(value)) if value.is_integer() and abs(value) < 1e15 else repr(value)
    return str(value)


def header_names(row: Sequence[Any]) -> List[str]:
    """Column names from a header row: blank -> col_N, duplicates -> name_2..."""
    names: List[str] = []
    seen: Dict[str, int] = {}
    for i, raw in enumerate(row):
        base = cell_text(raw).strip() or f"col_{i + 1}"
        n = seen.get(base, 0) + 1
        seen[base] = n
        names.append(base if n == 1 else f"{base}_{n}")
    return names


def build_rows(tab: str, values: Sequence[Sequence[Any]], header_row: int,
               snapshot_date: str, captured_at: str, run_id: str
               ) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """The archive rows of one tab (empty rows skipped) and its counts."""
    rows: List[Dict[str, Any]] = []
    names: List[str] = []
    if header_row and len(values) >= header_row:
        names = header_names(list(values[header_row - 1])[:MAX_COLS])
    cells_total = 0
    truncated = 0
    for i, raw in enumerate(values):
        if i >= MAX_ROWS_PER_TAB:
            truncated = len(values) - MAX_ROWS_PER_TAB
            break
        cells = [cell_text(v) for v in list(raw)[:MAX_COLS]]
        if not any(c != "" for c in cells):
            continue
        rec: Dict[str, Any] = {
            "snapshot_date": snapshot_date, "captured_at": captured_at,
            "run_id": run_id or None, "tab": tab, "row_num": i + 1, "cells": cells,
            "record_json": None,
        }
        if names and i + 1 > header_row:
            extra = len(names)
            mapping: Dict[str, str] = {}
            for j, c in enumerate(cells):
                if c == "":
                    continue
                key = names[j] if j < len(names) else f"col_{j + 1}"
                if j >= extra and key in mapping:
                    key = f"{key}_{j + 1}"
                mapping[key] = c
            rec["record_json"] = json.dumps(mapping, ensure_ascii=False, sort_keys=True)
        cells_total += len(cells)
        rows.append(rec)
    return rows, {"rows": len(rows), "cells": cells_total, "truncated": truncated}


def symbols_count(rows: Sequence[Dict[str, Any]], header_row: int = 1) -> int:
    """v1.4.0: the distinct non-blank values of the Symbol column under the header row; 0 without that column (a page
    that was still loading has no symbol, and v_universe has no row of it)."""
    head = next((list(r["cells"]) for r in rows if r["row_num"] == header_row), [])
    if "Symbol" not in head:
        return 0
    i = head.index("Symbol")
    return len({r["cells"][i].strip() for r in rows if r["row_num"] > header_row and len(r["cells"]) > i
                and r["cells"][i].strip()})


def content_digest(rows: Sequence[Dict[str, Any]]) -> str:
    """v1.4.0: SHA-256 over the SHA-256 of each row (its sheet row, its number of cells and the cells), in row order."""
    def one(row: Dict[str, Any]) -> str:
        cells = list(row["cells"])
        text = "\x1f".join([str(row["row_num"]), str(len(cells))] + cells)
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
    return hashlib.sha256("\n".join(one(r) for r in sorted(rows, key=lambda r: r["row_num"])).encode("utf-8")).hexdigest()


def content_digest_sql() -> str:
    """The same digest as a BigQuery aggregate over the stored rows (columns row_num and cells)."""
    return ("TO_HEX(SHA256(STRING_AGG(TO_HEX(SHA256(CONCAT(CAST(row_num AS STRING), '\\x1f', "
            "CAST(ARRAY_LENGTH(cells) AS STRING), IF(ARRAY_LENGTH(cells) > 0, '\\x1f', ''), "
            "ARRAY_TO_STRING(cells, '\\x1f')))), '\\n' ORDER BY row_num)))")


def ndjson(rows: Iterable[Dict[str, Any]]) -> bytes:
    return "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n"
                   for r in rows).encode("utf-8")


# ----------------------------------------------------------------------------- #
# HTTP (an AuthorizedSession-like object: .get / .post / .put returning
# responses with .status_code, .json(), .text, .headers)
# ----------------------------------------------------------------------------- #
def _credentials_info() -> Optional[Dict[str, Any]]:
    raw = _env("GOOGLE_SHEETS_CREDENTIALS") or _env("GOOGLE_CREDENTIALS")
    if not raw:
        return None
    try:
        if not raw.startswith("{"):
            raw = base64.b64decode(raw).decode("utf-8")
        info = json.loads(raw)
        return info if isinstance(info, dict) else None
    except Exception:
        return None


def make_session():  # pragma: no cover - needs google-auth and a real key
    from google.oauth2 import service_account
    from google.auth.transport.requests import AuthorizedSession
    info = _credentials_info()
    if not info:
        raise RuntimeError("GOOGLE_SHEETS_CREDENTIALS missing or unreadable")
    creds = service_account.Credentials.from_service_account_info(info, scopes=list(SCOPES))
    return AuthorizedSession(creds)


def _err(resp: Any) -> str:
    try:
        body = resp.json()
        msg = ((body or {}).get("error") or {}).get("message") or ""
    except Exception:
        msg = ""
    return f"HTTP {getattr(resp, 'status_code', '?')}" + (f": {msg[:300]}" if msg else "")


READ_RETRIES = 2              # v1.3.0: a tab the workbook did not answer is read again, twice at most
READ_WAIT_BUDGET_S = 600.0    # v1.3.0: seconds one run may spend waiting to read again, over all its tabs


class SheetReadError(RuntimeError):
    """v1.3.0: a tab read the Sheets API refused. `response` is its answer, so the shared rule
    (scripts/sheets_quota) can tell a quota answer or a passing server fault from a refusal that will not pass."""

    def __init__(self, message: str, response: Any = None) -> None:
        super().__init__(message)
        self.response = response


def _read_tab_once(session: Any, sid: str, tab: str) -> List[List[Any]]:
    rng = quote("'" + tab.replace("'", "''") + "'", safe="")
    url = (f"{SHEETS_API}/{sid}/values/{rng}?majorDimension=ROWS"
           "&valueRenderOption=UNFORMATTED_VALUE&dateTimeRenderOption=FORMATTED_STRING")
    resp = session.get(url, timeout=300)   # v1.1.0: 120 -> 300 s (Global_Markets ~800k cells)
    if resp.status_code != 200:
        raise SheetReadError(f"read {tab}: {_err(resp)}", resp)
    return list((resp.json() or {}).get("values") or [])


def read_tab(session: Any, sid: str, tab: str, *, sleep: Any = None, say: Any = None,
             budget: Optional[Dict[str, float]] = None) -> List[List[Any]]:
    """Read one tab's values. v1.3.0: after a quota answer, a passing server fault or a read that got no answer,
    wait as scripts/sheets_quota.wait_for_read says and read again, at most READ_RETRIES more times and never past
    the run's waiting budget (`budget["left"]`, seconds; None = no budget). Any other refusal is raised at once."""
    from scripts.sheets_quota import wait_for_read  # noqa: PLC0415 - one small pure helper
    tries = 0
    while True:
        try:
            return _read_tab_once(session, sid, tab)
        except Exception as exc:  # noqa: BLE001 - raised again unless it is a passing fault and tries remain
            wait = wait_for_read(exc, tries + 1)
            left = None if budget is None else float(budget.get("left", 0.0))
            if wait is None or tries >= READ_RETRIES or (left is not None and wait > left):
                raise
            tries += 1
            if budget is not None:
                budget["left"] = left - wait
            (say or _out)("%s: %s - waiting %d s, then try %d of %d" % (
                tab, _fault_word(exc), wait, tries + 1, READ_RETRIES + 1))
            (sleep or time.sleep)(wait)


def _fault_word(exc: BaseException) -> str:
    """v1.3.0: a few words for the log - the HTTP status when the API answered, else the fault's type."""
    code = getattr(getattr(exc, "response", None), "status_code", None)
    return ("HTTP %s" % code) if code is not None else type(exc).__name__


def dataset_exists(session: Any, project: str, dataset: str) -> bool:
    resp = session.get(f"{BQ_API}/projects/{project}/datasets/{dataset}", timeout=60)
    if resp.status_code == 200:
        return True
    if resp.status_code == 404:
        return False
    raise RuntimeError(f"dataset {project}.{dataset}: {_err(resp)}")


def ensure_table(session: Any, project: str, dataset: str, table: str, tab: str) -> bool:
    """True when the table was created now, False when it existed."""
    base = f"{BQ_API}/projects/{project}/datasets/{dataset}/tables"
    resp = session.get(f"{base}/{table}", timeout=60)
    if resp.status_code == 200:
        return False
    if resp.status_code != 404:
        raise RuntimeError(f"table {table}: {_err(resp)}")
    body = {
        "tableReference": {"projectId": project, "datasetId": dataset, "tableId": table},
        "schema": {"fields": SCHEMA},
        "timePartitioning": {"type": "DAY", "field": "snapshot_date"},
        "description": (f"TFB archive of the workbook tab '{tab}': one partition per "
                        "snapshot_date (UTC capture date). cells = the row as the sheet held "
                        "it; record_json = header -> value when the tab has a header row. "
                        f"Written by scripts/archive_to_bigquery.py v{__version__}."),
    }
    resp = session.post(base, json=body, timeout=60)
    if resp.status_code not in (200, 201):
        if resp.status_code == 409:   # created by a concurrent run
            return False
        raise RuntimeError(f"create {table}: {_err(resp)}")
    return True


def load_partition(session: Any, project: str, dataset: str, table: str, day: str,
                   location: str, data: bytes, run_id: str, poll_s: float = 2.0,
                   timeout_s: float = 600.0) -> Dict[str, Any]:
    """Load NDJSON `data` into table$YYYYMMDD with WRITE_TRUNCATE; wait for it."""
    job_id = "tfb_archive_%s_%s_%s_%s" % (table, day.replace("-", ""),
                                          re.sub(r"[^0-9A-Za-z_-]", "", run_id or "local") or "local",
                                          uuid.uuid4().hex[:8])
    return _load(session, project, dataset, table, f"{table}${day.replace('-', '')}", location, data, job_id,
                 SCHEMA, "WRITE_TRUNCATE", poll_s, timeout_s)


def _load(session: Any, project: str, dataset: str, table: str, target: str, location: str, data: bytes,
          job_id: str, schema: List[Dict[str, str]], disposition: str, poll_s: float = 2.0,
          timeout_s: float = 600.0) -> Dict[str, Any]:
    config = {
        "jobReference": {"projectId": project, "jobId": job_id, "location": location},
        "configuration": {"load": {
            "destinationTable": {"projectId": project, "datasetId": dataset,
                                 "tableId": target},
            "sourceFormat": "NEWLINE_DELIMITED_JSON",
            "writeDisposition": disposition,
            "createDisposition": "CREATE_NEVER",
            "schema": {"fields": schema},
            "maxBadRecords": 0,
        }},
    }
    start = session.post(f"{BQ_UPLOAD}/projects/{project}/jobs?uploadType=resumable",
                         json=config, timeout=60,
                         headers={"X-Upload-Content-Type": "application/octet-stream",
                                  "X-Upload-Content-Length": str(len(data))})
    if start.status_code not in (200, 201):
        raise RuntimeError(f"load {table}: start {_err(start)}")
    upload_url = (getattr(start, "headers", {}) or {}).get("Location") or \
        (getattr(start, "headers", {}) or {}).get("location")
    if not upload_url:
        raise RuntimeError(f"load {table}: no upload session")
    put = session.put(upload_url, data=data, timeout=600,
                      headers={"Content-Type": "application/octet-stream"})
    if put.status_code not in (200, 201):
        raise RuntimeError(f"load {table}: upload {_err(put)}")
    deadline = time.monotonic() + timeout_s
    job = put.json() or {}
    while True:
        status = (job.get("status") or {})
        if status.get("state") == "DONE":
            if status.get("errorResult"):
                raise RuntimeError(f"load {table}: {status['errorResult'].get('message', 'job failed')[:300]}")
            return job
        if time.monotonic() > deadline:
            raise RuntimeError(f"load {table}: job {job_id} not done after {int(timeout_s)}s")
        time.sleep(poll_s)
        resp = session.get(f"{BQ_API}/projects/{project}/jobs/{job_id}?location={location}", timeout=60)
        if resp.status_code != 200:
            raise RuntimeError(f"load {table}: poll {_err(resp)}")
        job = resp.json() or {}


def job_end(job: Dict[str, Any]) -> Optional[str]:
    """The end of a finished job as BigQuery records it (statistics.endTime, milliseconds), or None."""
    try:
        ms = int(str((job.get("statistics") or {}).get("endTime")))
    except (TypeError, ValueError):
        return None
    if ms <= 0:
        return None
    return (_dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc) + _dt.timedelta(milliseconds=ms)
            ).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def ensure_completion_table(session: Any, project: str, dataset: str) -> None:
    base = f"{BQ_API}/projects/{project}/datasets/{dataset}/tables"
    resp = session.get(f"{base}/{COMPLETION_TABLE}", timeout=60)
    if resp.status_code == 200:
        return
    if resp.status_code != 404:
        raise RuntimeError(f"table {COMPLETION_TABLE}: {_err(resp)}")
    resp = session.post(base, json={
        "tableReference": {"projectId": project, "datasetId": dataset, "tableId": COMPLETION_TABLE},
        "schema": {"fields": COMPLETION_SCHEMA},
        "description": ("When each capture of the market pages was finished: one row a capture, appended after its load "
                        "job is done, never changed (scripts/archive_to_bigquery.py).")}, timeout=60)
    if resp.status_code not in (200, 201, 409):
        raise RuntimeError(f"create {COMPLETION_TABLE}: {_err(resp)}")


def held_captures(session: Any, project: str, dataset: str, location: str, table: str, day: str) -> Optional[List[str]]:
    """v1.4.0: the captures the day's partition holds now, just before it is replaced; None when that is not known."""
    sql = (f"SELECT DISTINCT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', captured_at, 'UTC') AS c "
           f"FROM `{project}.{dataset}.{table}` WHERE snapshot_date = DATE '{day}' ORDER BY c")
    for _try in (1, 2):                                 # a read: asking again changes nothing
        try:
            resp = session.post(f"{BQ_API}/projects/{project}/queries", timeout=90, json={
                "query": sql, "useLegacySql": False, "location": location, "timeoutMs": 60000})
            body = resp.json() or {}
            if resp.status_code == 200 and body.get("jobComplete") is True and not body.get("errors") \
                    and not body.get("pageToken"):
                out = [str(row["f"][0]["v"]) for row in body.get("rows") or []]
                if len(out) == int(body.get("totalRows") or 0):
                    return out
        except Exception:  # noqa: BLE001 - not known is an answer; the copy goes on
            pass
    return None


def entry_open(day: str) -> Optional[_dt.datetime]:
    """v1.4.1: the open of `day` (UTC) when a week is entered on it: the first session after the last one of an earlier
    calendar week, by the paper ledger's own calendar. None on any other day."""
    here = str(Path(__file__).resolve().parent)
    if here not in sys.path:                            # imported from the repository's root
        sys.path.append(here)
    import portfolio_evidence as pe                     # same folder; needed on this path only
    cal = pe.Calendar.from_config(pe.load_config()[0])
    start = (_dt.date.fromisoformat(day) - _dt.timedelta(days=14)).isoformat()
    sessions = cal.sessions(start, day)
    return cal.open_at(day) if day in [entry for _f, entry in pe.formations(sessions, start)] else None


def settled(day: str, captured_at: str, before: Optional[Sequence[str]]) -> bool:
    """v1.4.1: whether the day's partition holds, or may hold, the capture that a week stands on, and this load comes too
    late to take its place. before: the captures in the partition; None when that is not known."""
    if not _guarded():
        return False
    try:
        first = last = entry_open(day)
    except Exception as exc:  # noqa: BLE001 - not known: any day may be one, and New York opens at 13:30 or 14:30 UTC
        _out(f"WARNING: the calendar of the weekly entries was not read: {str(exc)[:200]}")
        noon = _dt.datetime.fromisoformat(day + "T12:00:00+00:00")
        first, last = noon + _dt.timedelta(minutes=90), noon + _dt.timedelta(minutes=150)
    if first is None or last is None:
        return False
    stamp = lambda t: t.strftime("%Y-%m-%dT%H:%M:%S.%fZ")  # noqa: E731 - both sides are UTC, fixed width
    return captured_at >= stamp(first - ENTRY_GUARD) and (before is None or any(c < stamp(last) for c in before))


def _guarded() -> bool:
    return _env("TFB_BQ_ENTRY_GUARD", "on").lower() in ("on", "1", "true", "yes")


def record_completion(session: Any, *, project: str, dataset: str, location: str, tab: str, snapshot_date: str,
                      captured_at: str, rows: Sequence[Dict[str, Any]], job: Dict[str, Any], run_id: str,
                      replaced: Optional[Sequence[str]] = None, header_row: int = 1) -> str:
    """v1.4.0: one appended row that says when this capture of `tab` was finished; its completed_at."""
    done = job_end(job)
    if done is None:
        raise RuntimeError("the load job gave no end time")
    if done < captured_at:                              # both are UTC, fixed width
        raise RuntimeError("the load job ended before the capture began")
    ensure_completion_table(session, project, dataset)
    row = {"source_page": tab, "snapshot_date": snapshot_date, "captured_at": captured_at, "completed_at": done,
           "rows_n": len(rows), "symbols_n": symbols_count(rows, header_row), "content_sha256": content_digest(rows),
           "replaced": None if replaced is None else json.dumps(list(replaced)),
           "load_job": str((job.get("jobReference") or {}).get("jobId") or "unknown"), "run_id": run_id or None,
           "script_version": __version__}
    job_id = "tfb_capture_done_%s_%s" % (table_name(tab), re.sub(r"[^0-9]", "", captured_at))
    for again in (False, True):                          # one missing row costs a reader weeks: a fault is tried twice
        try:
            _load(session, project, dataset, COMPLETION_TABLE, COMPLETION_TABLE, location, ndjson([row]), job_id,
                  COMPLETION_SCHEMA, "WRITE_APPEND")
            return done
        except Exception as exc:  # noqa: BLE001
            if again and "already exists" in str(exc).lower():
                state = _job_state(session, project, location, job_id)
                if state is True:
                    return done                          # the first try had been taken: written once, not twice
                raise RuntimeError("the completion row's load did not succeed") from None
            if again:
                raise
            time.sleep(5.0)
    return done


def _job_state(session: Any, project: str, location: str, job_id: str) -> Optional[bool]:
    """True: the job is done without an error; False: done with one; None: not known."""
    try:
        resp = session.get(f"{BQ_API}/projects/{project}/jobs/{job_id}?location={location}", timeout=60)
        status = ((resp.json() or {}).get("status") or {}) if resp.status_code == 200 else {}
        return None if status.get("state") != "DONE" else not status.get("errorResult")
    except Exception:  # noqa: BLE001
        return None


def completions_enabled() -> bool:
    return _env("TFB_BQ_COMPLETIONS", "on").lower() in ("on", "1", "true", "yes")


# ----------------------------------------------------------------------------- #
# Main
# ----------------------------------------------------------------------------- #
def run(session: Any, *, sid: str, project: str, dataset: str, location: str,
        tabs: Sequence[Tuple[str, int]], snapshot_date: str, captured_at: str,
        run_id: str, write: bool, sleep: Any = None) -> int:
    try:
        if not dataset_exists(session, project, dataset):
            _out(f"ERROR: dataset {project}.{dataset} not found")
            return 2
    except Exception as exc:   # e.g. 403 before the IAM grant
        _out(f"ERROR: {str(exc)[:400]}")
        return 2
    failed: List[str] = []
    total_rows = 0
    budget = {"left": READ_WAIT_BUDGET_S}        # v1.3.0: the run's whole allowance for waiting to read again
    for tab, header_row in tabs:
        table = table_name(tab)
        try:
            values = read_tab(session, sid, tab, sleep=sleep, budget=budget)
            rows, n = build_rows(tab, values, header_row, snapshot_date, captured_at, run_id)
            total_rows += n["rows"]
            target = f"{dataset}.{table}${snapshot_date.replace('-', '')}"
            note = f" | {n['truncated']} row(s) over the cap left out" if n["truncated"] else ""
            if not write:
                _out(f"{tab} -> {target}: {n['rows']} rows ({n['cells']} cells){note} | dry run")
                continue
            created = ensure_table(session, project, dataset, table, tab)
            dated = tab in COMPLETION_TABS and completions_enabled()
            watched = tab in COMPLETION_TABS and (dated or _guarded())            # one answer for the guard and for `replaced`
            before = held_captures(session, project, dataset, location, table, snapshot_date) if rows and watched else None
            if rows and watched and settled(snapshot_date, captured_at, before):
                loaded = "nothing: the capture from before this week's entry open stays (TFB_BQ_ENTRY_GUARD)"
            elif rows:
                job = load_partition(session, project, dataset, table, snapshot_date, location,
                                     ndjson(rows), run_id)
                stats = ((job.get("statistics") or {}).get("load") or {})
                loaded = stats.get("outputRows", str(n["rows"]))
                if dated:
                    try:
                        note += " | finished " + record_completion(
                            session, project=project, dataset=dataset, location=location, tab=tab,
                            snapshot_date=snapshot_date, captured_at=captured_at, rows=rows, job=job, run_id=run_id,
                            replaced=before, header_row=header_row)
                    except Exception as exc:  # the copy is loaded: a missing proof is said, never a failed archive
                        note += " | completion NOT recorded"
                        _out(f"WARNING {tab}: completion not recorded: {str(exc)[:300]}")
            else:
                loaded = "0 (nothing to load; the day's partition left as it was)"
            _out(f"{tab} -> {target}: {n['rows']} rows ({n['cells']} cells){note} | loaded {loaded}"
                 + (" | table created" if created else ""))
        except Exception as exc:  # one tab never stops the others
            failed.append(tab)
            _out(f"ERROR {tab}: {str(exc)[:400]}")
    _out(f"done: {len(tabs) - len(failed)}/{len(tabs)} tab(s), {total_rows} rows, "
         f"snapshot {snapshot_date}{'' if write else ' (dry run)'}"
         + (f"; FAILED: {', '.join(failed)}" if failed else ""))
    return 1 if failed else 0


def _select_tabs(spec: str) -> List[Tuple[str, int]]:
    if not spec.strip():
        return list(TABS)
    known = dict(TABS)
    own = {table_name(name): name for name in known}
    out: List[Tuple[str, int]] = []
    for name in [s.strip() for s in spec.split(",") if s.strip()]:
        if own.get(table_name(name), name) != name:     # v1.4.1: another spelling would pass by what is asked of that page
            raise ValueError(f"the tab {name!r} is written {own[table_name(name)]!r}")
        out.append((name, known.get(name, 1)))
    return out


def main(argv: Optional[Sequence[str]] = None, session: Any = None,
         now: Optional[_dt.datetime] = None, sleep: Any = None) -> int:
    ap = argparse.ArgumentParser(description="TFB BigQuery archive (read-only daily copy)")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="load into BigQuery")
    mode.add_argument("--dry-run", action="store_true", help="read and report only (default)")
    ap.add_argument("--tabs", default="", help="comma-separated tab names (default: TABS)")
    ap.add_argument("--date", default="", help="snapshot date YYYY-MM-DD (default: today UTC)")
    args = ap.parse_args(argv)
    if not archive_enabled():
        _out("TFB_BQ_ARCHIVE is off - nothing read, nothing written")
        return 0
    sid = _env("DEFAULT_SPREADSHEET_ID")
    project = _env("TFB_BQ_PROJECT")
    dataset = _env("TFB_BQ_DATASET", "tfb_archive")
    location = _env("TFB_BQ_LOCATION", "US")
    if not sid or not project:
        _out("ERROR: DEFAULT_SPREADSHEET_ID and TFB_BQ_PROJECT are required")
        return 2
    now = now or _dt.datetime.now(_dt.timezone.utc)
    snapshot_date = args.date.strip() or now.date().isoformat()
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", snapshot_date):
        _out(f"ERROR: --date must be YYYY-MM-DD, got {snapshot_date!r}")
        return 2
    try:
        tabs = _select_tabs(args.tabs)
    except ValueError as exc:
        _out(f"ERROR: {exc}")
        return 2
    captured_at = now.astimezone(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    session = session or make_session()
    return run(session, sid=sid, project=project, dataset=dataset, location=location,
               tabs=tabs, snapshot_date=snapshot_date,
               captured_at=captured_at, run_id=_env("GITHUB_RUN_ID"), write=bool(args.write), sleep=sleep)


if __name__ == "__main__":
    sys.exit(main())
