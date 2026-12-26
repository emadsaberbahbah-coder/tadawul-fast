#!/usr/bin/env python3
"""tests/test_sync_portfolio_mask_and_tail.py - run_dashboard_sync v6.76.0 HOLDINGS-MASK + PF-TAIL.

Two faults of the My_Portfolio leg, read on 10-11 Dec 2026:

  1. the public run log named a holding (the read-back line's "attr(N): <symbols>");
  2. the in-place write (--no-clear) left the old rows under a block that got shorter.

Every symbol here is invented. The production task runner, its guards, its read-back, the ledger
reader, the coverage audit and SheetsWriter.clear_ranges are real; only the backend transport and
the Sheets service are in memory.

  M1-M4  the mask: what is matched, where it applies, the switch
  L1-L3  the three public channels: log handlers, annotations (print), the uploaded report
  R1-R3  the production leg and the production run: nothing public names a holding
  T1-T4  the rows under the block: the plan, the ranges, the gate, the bounded clear
  P1-P9  the production leg with rows under its block
  W1-W2  the workflows pass the two settings; CI runs this file
  V1     version, head, nothing removed
"""
from __future__ import annotations

import ast
import asyncio
import contextvars
import copy
import io
import json
import logging
import re
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

_REPO = Path(__file__).resolve().parent.parent
if str(_REPO) not in sys.path:
    sys.path.insert(0, str(_REPO))

from scripts import audit_full_refresh_coverage as cov  # noqa: E402
from scripts import run_dashboard_sync as sync  # noqa: E402
from tests.test_portfolio_active_targets import HEADERS, NOW, quote_row  # noqa: E402

PAGE = "My_Portfolio"
LEDGER_PAGE = "_Portfolio_CostBasis"
SR, AA, BB, CC, DD = "7777.SR", "QQAA.US", "QQBB.US", "QQCC.US", "QQDD.US"
THREE = [SR, AA, BB]                         # sorted, as the leg writes them
LOT = {SR: (7.0, 20.0, "SAR"), AA: (2.5, 8.125, "USD"), BB: (3.0, 31.0, "USD"),
       CC: (4.0, 12.5, "USD"), DD: (5.0, 9.75, "USD")}
SYMBOL_COL = HEADERS.index("Symbol")
LAST_COL = "DR"                              # the 122nd column
AUDIT_RULE = next(rule for rule in cov.rules() if rule.page == PAGE)
TAIL = "[PF-TAIL v6.76.0] My_Portfolio | mode=%s block_rows=%d | "
SYNC_SRC = (_REPO / "scripts" / "run_dashboard_sync.py").read_text(encoding="utf-8")


def ledger(active, sold=()):
    """The cost-basis ledger in its real shape: three rows above the header row."""
    rows = [[s.lower(), "Synthetic holding", LOT[s][2].lower(), "Active", "2026-01-01", LOT[s][1], LOT[s][0]]
            for s in active]
    rows += [[s.lower(), "Synthetic holding", LOT[s][2].lower(), "Sold", "2026-01-01", LOT[s][1], LOT[s][0]]
             for s in sold]
    return [["Synthetic cost-basis ledger"], [], ["Synthetic metadata"],
            ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares"], *rows]


def page_row(symbol):
    qty, cost, currency = LOT[symbol]
    return quote_row(symbol, currency=currency, qty=qty, cost=cost)


def _a1(text):
    m = re.fullmatch(r"([A-Z]+)(\d+):([A-Z]+)(\d+)", text)
    assert m, text
    return (sync._a1_col_to_idx(m.group(1)), int(m.group(2)), sync._a1_col_to_idx(m.group(3)), int(m.group(4)))


class Response:
    def __init__(self, value):
        self.value = value

    def execute(self):
        return self.value


class Book:
    """An in-memory workbook. My_Portfolio is a real grid: a write lands in place from A1, a read
    answers the rectangle asked for the way the Sheets API does (no trailing blanks), and a clear
    goes through the production SheetsWriter.clear_ranges into batchClear below."""

    _safe_sheet_a1 = sync.SheetsWriter._safe_sheet_a1
    clear_ranges = sync.SheetsWriter.clear_ranges

    def __init__(self, ledgers, rows=()):
        self.ledgers = list(ledgers)            # one per read; the last one repeats
        self.ledger_reads = 0
        self.grid = [list(HEADERS)] + [list(r) for r in copy.deepcopy(list(rows))]
        self.page_reads = []
        self.unreadable = set()                 # page ranges answered None
        self.fail_after = None                  # page reads answered None from this read number on
        self.cleared = []
        self.clear_error = None
        self.clear_is_noop = False
        self.runlog = []
        self.writes = 0
        self.write_short = 0

    # -- the service surface the production code touches ----------------------
    def _get_service(self):
        return self

    def spreadsheets(self):
        return self

    def values(self):
        return self

    def get(self, **_kwargs):
        return Response({"values": [["Page"], [PAGE]]})

    def update(self, **_kwargs):
        return Response({})

    def append(self, **kwargs):
        self.runlog.append(copy.deepcopy(kwargs["body"]["values"][0]))
        return Response({})

    def batchClear(self, spreadsheetId, body):          # noqa: N802 - the API's own name
        if self.clear_error is not None:
            raise self.clear_error
        for full in body["ranges"]:
            name, rng = full.split("!")
            assert name == PAGE and spreadsheetId == "offline"
            self.cleared.append(rng)
            if self.clear_is_noop:
                continue
            c0, r0, c1, r1 = _a1(rng)
            for r in range(r0, r1 + 1):
                if r - 1 < len(self.grid):
                    row = self.grid[r - 1]
                    for c in range(c0, min(c1, len(row)) + 1):
                        row[c - 1] = ""
        return Response({})

    # -- SheetsWriter's own methods --------------------------------------------
    def read_values(self, _sid, page, a1="A1:EZ2000"):
        if page == LEDGER_PAGE:
            item = self.ledgers[min(self.ledger_reads, len(self.ledgers) - 1)]
            self.ledger_reads += 1
            if isinstance(item, Exception):
                raise item
            return copy.deepcopy(item)
        assert page == PAGE, page
        self.page_reads.append(a1)
        if a1 in self.unreadable or (self.fail_after is not None and len(self.page_reads) >= self.fail_after):
            return None
        c0, r0, c1, r1 = _a1(a1)
        out = []
        for row in self.grid[r0 - 1:r1]:
            cells = ["" if v is None else v for v in row[c0 - 1:c1]]
            while cells and cells[-1] == "":
                cells.pop()
            out.append(cells)
        while out and not out[-1]:
            out.pop()
        return copy.deepcopy(out)

    def write_table(self, _sid, page, start, headers, rows):
        assert page == PAGE and start == "A1" and list(headers) == list(HEADERS)
        self.writes += 1
        self.grid[0] = list(headers)
        for i, row in enumerate(rows, start=1):
            if i < len(self.grid):
                self.grid[i] = list(row)
            else:
                self.grid.append(list(row))
        return len(rows) - self.write_short

    def clear_from(self, *_args):
        raise AssertionError("the in-place path never clears to the end of the sheet")

    # -- reading the result ---------------------------------------------------------
    def symbols(self):
        return [str(r[SYMBOL_COL]) for r in self.grid[1:] if len(r) > SYMBOL_COL and str(r[SYMBOL_COL]).strip()]

    def audit(self, active):
        grid = [[("" if v is None else v) for v in row] for row in self.grid]
        return cov.audit_grid(grid, AUDIT_RULE, HEADERS, NOW, list(active))


class Backend:
    def __init__(self):
        self.payloads = []

    async def get_json(self, _path):
        return {"status": "ok"}, None, 200

    async def close(self):
        pass

    async def post_json(self, _endpoint, payload):
        self.payloads.append(copy.deepcopy(payload))
        return {"headers": HEADERS, "rows_matrix": [page_row(s) for s in payload["symbols"]]}, None, 200


LEG_ENV = {
    "TFB_PORTFOLIO_REBUILD": "1", "TFB_SYNC_STATUS_STAMP": "0", "TFB_SYNC_STATUS_TRUTH": "0",
    "TFB_SYNC_WRITE_SENTINEL": "0", "TFB_SYNC_NAME_DEDUP_MODE": "off", "TFB_SYNC_ROW_ID_FIREWALL": "0",
    "TFB_SYNC_OHLC_LAKE": "0", "TFB_SYNC_OHLC_PREWRITE": "0", "TFB_SYNC_OHLC_READBACK": "0",
    "TFB_SYNC_FALSE_GREEN_SCREEN": "0", "TFB_SYNC_SYMBOL_BATCHING": "0",
    "TFB_SYNC_MARKET_SYMBOL_READBACK": "0", "TFB_SYNC_SYMBOL_PERSISTENCE": "0",
    "TFB_SYNC_KEEP_LAST_GOOD": "0", "TFB_SYNC_MIN_COVERAGE_PCT": "0", "TFB_SYNC_STRICT_MEMBERSHIP": "0",
    "TFB_SYNC_MANUAL_GUARD": "1", "TFB_SYNC_STALE_SKIP_RED": "1", "GITHUB_RUN_ID": "synthetic-tail",
}
UNSET = ("TFB_SYNC_PF_TAIL", "TFB_SYNC_PF_TAIL_MAX", "TFB_SYNC_HOLDINGS_MASK", "TFB_SYNC_PAGE_READ_MAX_ROW")


def run_leg(monkeypatch, book, *, tail=None, env=None, clear_before_write=False, rebuild=True, explicit=()):
    """The production task runner for My_Portfolio over `book` (the --no-clear leg by default)."""
    for name in UNSET:
        monkeypatch.delenv(name, raising=False)
    for name, value in {**LEG_ENV, "TFB_PORTFOLIO_REBUILD": "1" if rebuild else "0", **(env or {})}.items():
        monkeypatch.setenv(name, value)
    if tail is not None:
        monkeypatch.setenv("TFB_SYNC_PF_TAIL", tail)
    monkeypatch.setattr(sync, "_read_symbols", lambda *_args: list(explicit))
    monkeypatch.setattr(sync, "_utc_now", lambda: NOW)
    backend = Backend()
    result = asyncio.run(sync._run_one_task(
        sync.TaskSpec("MY_PORTFOLIO", PAGE, "enriched", allow_empty_symbols=True),
        "offline", "A1", -1, clear_before_write, False, backend, book))
    return result, backend


def tail_lines(result):
    return [w for w in result.warnings if w.startswith("[PF-TAIL")]


def _uninstall():
    """A test that put the filter on the process's own handlers takes it off again."""
    for handler in logging.getLogger().handlers + sync.logger.handlers:
        handler.removeFilter(sync._HOLDINGS_LOG_FILTER)


@pytest.fixture(autouse=True)
def clean_registry():
    """What one test registered is not on the next test's page."""
    saved = dict(sync._HOLDINGS_STATE, forms=set(sync._HOLDINGS_STATE["forms"]))
    sync._HOLDINGS_STATE.update(forms=set(), patterns=(), whole_run=False, overflow=False)
    yield
    sync._HOLDINGS_STATE.update(saved)
    _uninstall()


@pytest.fixture
def public_log():
    """What the run log shows: a handler of this script's logger, with the installed filter."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(levelname)s | %(message)s"))
    handler.setLevel(logging.DEBUG)
    level = sync.logger.level
    sync.logger.addHandler(handler)
    sync.logger.setLevel(logging.INFO)
    assert sync._holdings_mask_install(sync.logger) == 1
    try:
        yield stream
    finally:
        sync.logger.removeHandler(handler)
        sync.logger.setLevel(level)


@pytest.fixture
def three(monkeypatch):
    """The page as a leg wrote it for three holdings, built by the production runner."""
    book = Book([ledger(THREE)])
    result, _ = run_leg(monkeypatch, book)
    assert result.status == "success" and book.symbols() == THREE, result.error
    sync._HOLDINGS_STATE.update(forms=set(), patterns=(), whole_run=False, overflow=False)
    return [list(r) for r in book.grid[1:]]


# ============================================================ M: the mask =====
def test_m1_a_symbol_is_matched_as_the_page_gives_it_in_any_case():
    assert sync._holdings_register([AA, " qqbb.us ", SR, None, ""]) == 3
    mask = lambda text: sync._holdings_mask_text(text, True)      # noqa: E731
    assert mask("attr(2): QQAA.US, QQBB.US") == "attr(2): [holding], [holding]"
    assert mask("ex: qqaa.us; Qqbb.Us (open)") == "ex: [holding]; [holding] (open)"
    assert mask("report_QQAA.US.json [7777.SR]") == "report_[holding].json [[holding]]"
    # a longer token that merely contains the form is another symbol
    assert mask("XQQAA.US QQAA.USD 17777.SR 7777.SRX") == "XQQAA.US QQAA.USD 17777.SR 7777.SRX"


def test_m1b_the_code_before_the_suffix_is_matched_alone_and_in_capitals():
    sync._holdings_register([AA, SR])
    mask = lambda text: sync._holdings_mask_text(text, True)      # noqa: E731
    assert mask("no data for QQAA (provider)") == "no data for [holding] (provider)"
    assert mask("'QQAA', \"7777\"") == "'[holding]', \"[holding]\""
    assert mask("requested=7777") == "requested=[holding]"          # a bare numeric code is hidden wherever it stands
    # lower case is a word, not a code; a code inside a name, a decimal, a date or another symbol is left
    for text in ("qqaa", "QQAAX", "XQQAA", "QQAA_ROWS", "TFB_QQAA", "QQAA-B", "QQAA.L",
                 "7777.5ms", "0.7777", "17777", "77770", "7777-12-11", "2026-7777", "v7777.1"):
        assert mask(text) == text, text


def test_m1c_a_code_that_is_an_ordinary_word_of_a_log_line_is_not_replaced_where_it_stands():
    # "ALL pages", "A row", "retry ON": replacing the word would point at the holding instead of hiding it.
    sync._holdings_register(["ALL.US", "A.US", "ON.US", "KEY.US", "NOW.US", "F.US", "QQAA.US"])
    mask = lambda text: sync._holdings_mask_text(text, True)      # noqa: E731
    line = "A row of ALL pages is ON; the KEY is written NOW; column F (grade F)"
    assert mask(line) == line                                        # a single letter is never a code on its own
    assert mask("ex: ALL.US, a.us, ON.US, KEY.US, NOW.US, F.US") == "ex: " + ", ".join(["[holding]"] * 6)
    assert {"A", "ALL", "ON", "KEY", "NOW", "INFO", "HOLD", "BUY", "WATCH", "OPEN", "RUN"} <= sync._HOLDINGS_PLAIN_WORDS
    assert all(word.isalpha() and word.isupper() for word in sync._HOLDINGS_PLAIN_WORDS)
    assert mask("QQAA") == "[holding]"                               # a code that is no word still is


def test_m1d_a_page_form_without_a_suffix_is_matched_alone_and_in_capitals():
    sync._holdings_register(["QQEE", "8888"])
    mask = lambda text: sync._holdings_mask_text(text, True)      # noqa: E731
    assert mask("ex: QQEE, 8888") == "ex: [holding], [holding]"
    assert mask("qqee QQEEX 8888.5 18888") == "qqee QQEEX 8888.5 18888"


def test_m2_the_registry_takes_symbols_only():
    junk = ["a sentence in the symbol cell", "x" * 40, "#N/A", "-", "\u0633\u0647\u0645", 12.5, ["QQAA.US"]]
    assert sync._holdings_register(junk) == 1 and sync._HOLDINGS_STATE["forms"] == {"12.5"}
    assert sync._holdings_register(None) == 1 and sync._holdings_register(object()) == 0   # never throws


def test_m2a_a_large_cohort_is_masked_whole_and_a_full_registry_fails_closed(monkeypatch):
    # Codex P2 on #1234: the first version kept 500 symbols and printed the 501st. The ledger rebuild
    # accepts far more, so every one of them is kept...
    assert sync._HOLDINGS_MAX_FORMS >= 2 * sync._request_limit_ceiling() and sync._HOLDINGS_CHUNK == 400
    cohort = ["QQ%04d.US" % i for i in range(1300)] + ["%04d.SR" % i for i in range(7000, 7100)]
    assert sync._holdings_register(cohort) == 1400 and sync._HOLDINGS_STATE["overflow"] is False
    assert len(sync._HOLDINGS_STATE["patterns"]) == 8               # 1,400 forms and 1,400 codes, 400 to a pattern
    line = "My_Portfolio | attr(4): QQ0000.US, qq0500.us, QQ1299.US, 7099.SR | codes QQ0501 7000 | rows=1400"
    assert sync._holdings_mask_text(line) == ("My_Portfolio | attr(4): [holding], [holding], [holding], [holding] "
                                              "| codes [holding] [holding] | rows=1400")
    assert sync._holdings_mask_text("My_Portfolio | ex: QQ1300.US") == "My_Portfolio | ex: QQ1300.US"   # not on the page
    for symbol in cohort:                                            # every one of them, and every code: none falls between two patterns
        assert sync._holdings_mask_text("My_Portfolio " + symbol + " " + symbol.split(".")[0]) == "My_Portfolio [holding] [holding]"
    # ...and if the registry ever fills, what it could not keep is still not printed: every capital
    # token with an exchange suffix is replaced in the lines in scope, and only there.
    sync._HOLDINGS_STATE.update(forms=set(), patterns=(), overflow=False)
    monkeypatch.setattr(sync, "_HOLDINGS_MAX_FORMS", 3)
    assert sync._holdings_register([AA, BB, SR, AA, "qqbb.us"]) == 3 and sync._HOLDINGS_STATE["overflow"] is False
    assert sync._holdings_register([CC, DD]) == 3 and sync._HOLDINGS_STATE["overflow"] is True
    assert sync._HOLDINGS_STATE["forms"] == {AA, BB, SR}
    line = "My_Portfolio v6.76.0 | attr(3): QQAA.US, QQCC.US, BRK-B.US | file a.b.py QQDD.US.json 12.5 QQEE.us"
    assert sync._holdings_mask_text(line) == ("My_Portfolio v6.76.0 | attr(3): [holding], [holding], [holding] "
                                              "| file a.b.py QQDD.US.json 12.5 QQEE.us")
    other = "Global_Markets | ex: QQCC.US"
    assert sync._holdings_mask_text(other) == other and sync._holdings_mask_text(other, True) == "Global_Markets | ex: [holding]"


def test_m2b_the_rows_of_a_table_register_their_symbol_column():
    rows = [page_row(AA), page_row(SR), [], [""], [None, "a name"], ["a note in the symbol cell"], None]
    assert sync._holdings_register_rows(HEADERS, rows) == 2 and sync._HOLDINGS_STATE["forms"] == {AA, SR}
    assert sync._holdings_register_rows(["Name", "Price"], [["QQBB.US", 1]]) == 2      # no symbol column: nothing added
    assert sync._holdings_register_rows(None, None) == 2


def test_m3_scope_a_mixed_run_masks_the_pages_own_lines_only():
    sync._holdings_register([AA])
    other = "[OHLC-LAKE v6.75.0] Global_Markets | lake_flagged=1 | ex: QQAA.US"
    mine = "[OHLC-READBACK v6.41.0] My_Portfolio | status=MATCHED | attr(1): QQAA.US"
    assert sync._holdings_mask_text(other) == other                  # a market page may list the same symbol
    assert sync._holdings_mask_text(mine) == mine.replace(AA, "[holding]")
    # inside the portfolio page's own task every line is the page's, named or not (the manual-cell
    # guard's note does not name it); the other tasks of the same run have their own context
    unnamed = "[v6.5.0 PORTFOLIO-GUARD] skip: would blank Qty/Avg Cost for 1 holding(s) [QQAA.US]"

    def inside_the_task():
        sync._HOLDINGS_TASK.set(True)
        return sync._holdings_mask_text(unnamed), sync._holdings_in_scope("anything")

    assert contextvars.copy_context().run(inside_the_task) == (unnamed.replace(AA, "[holding]"), True)
    assert sync._holdings_mask_text(unnamed) == unnamed and sync._HOLDINGS_TASK.get() is False
    seam = SYNC_SRC[SYNC_SRC.index("        if _is_portfolio:                    # v6.76.0 [HOLDINGS-MASK]"):][:260]
    assert "_HOLDINGS_TASK.set(True)\n            _holdings_register(symbols)\n" in seam
    assert sync._holdings_mask_text("MY_PORTFOLIO -> my_portfolio | QQAA.US") == "MY_PORTFOLIO -> my_portfolio | [holding]"
    assert sync._holdings_mask_text(other, True) == other.replace(AA, "[holding]")     # force: the page's own text
    task = lambda page: sync.TaskSpec("K", page, "enriched")       # noqa: E731
    assert sync._holdings_scope([task(PAGE), task("Global_Markets")]) is False
    assert sync._holdings_mask_text(other) == other
    assert sync._holdings_scope([task(PAGE)]) is True                # the portfolio leg: every line is about holdings
    assert sync._holdings_mask_text(other) == other.replace(AA, "[holding]")
    assert sync._holdings_scope([]) is False and sync._holdings_scope(None) is False


def test_m3b_a_run_that_writes_the_page_says_once_which_lines_it_masks(caplog, monkeypatch):
    task = lambda page: sync.TaskSpec("K", page, "enriched")       # noqa: E731
    caplog.set_level(logging.INFO, logger=sync.logger.name)
    sync._holdings_scope([task("Global_Markets"), task("Market_Leaders")])
    assert not [r for r in caplog.records if "HOLDINGS-MASK" in r.getMessage()]
    sync._holdings_scope([task(PAGE)])
    sync._holdings_scope([task(PAGE), task("Global_Markets")])
    monkeypatch.setenv("TFB_SYNC_HOLDINGS_MASK", "0")
    sync._holdings_scope([task(PAGE)])
    assert [r.getMessage() for r in caplog.records if "HOLDINGS-MASK" in r.getMessage()] == [
        "[HOLDINGS-MASK v6.76.0] on | scope=every line of this run",
        "[HOLDINGS-MASK v6.76.0] on | scope=the lines of My_Portfolio",
        "[HOLDINGS-MASK v6.76.0] OFF (TFB_SYNC_HOLDINGS_MASK) | scope=every line of this run"]


@pytest.mark.parametrize("value,on", [(None, True), ("", True), ("1", True), ("on", True), ("anything", True),
                                      ("0", False), ("false", False), (" OFF ", False), ("No", False)])
def test_m4_the_switch_is_on_unless_it_is_turned_off(monkeypatch, value, on):
    monkeypatch.delenv("TFB_SYNC_HOLDINGS_MASK", raising=False)
    if value is not None:
        monkeypatch.setenv("TFB_SYNC_HOLDINGS_MASK", value)
    sync._holdings_register([AA])
    line = "My_Portfolio | attr(1): QQAA.US"
    assert sync._holdings_mask_enabled() is on
    assert sync._holdings_mask_text(line) == (line.replace(AA, "[holding]") if on else line)


def test_m4b_with_nothing_registered_every_text_is_returned_as_it_came():
    line = "My_Portfolio | attr(1): QQAA.US"
    assert sync._holdings_mask_text(line) is line and sync._holdings_mask_text(line, True) is line
    sync._holdings_register([AA])
    for value in (None, 7, b"QQAA.US", ["QQAA.US"], ""):
        assert sync._holdings_mask_text(value, True) is value


# ================================================= L: the public channels =====
def _record(msg, *args, exc=None, stack=None, name="DashboardSync"):
    return logging.LogRecord(name, logging.WARNING, __file__, 1, msg, args, exc, sinfo=stack)


def test_l1_the_handler_filter_rewrites_message_exception_and_stack():
    sync._holdings_register([AA, SR])
    flt = sync._HOLDINGS_LOG_FILTER
    rec = _record("%s %s | attr(%d): %s", "[TAG]", PAGE, 2, "QQAA.US, 7777.SR")
    assert flt.filter(rec) is True
    assert rec.getMessage() == "[TAG] My_Portfolio | attr(2): [holding], [holding]" and rec.args is None
    try:
        raise KeyError("QQAA.US")
    except KeyError:
        rec = _record("write failed on My_Portfolio", exc=sys.exc_info(), stack="Stack:\n  for QQAA.US")
    assert flt.filter(rec) is True
    text = logging.Formatter("%(message)s").format(rec)
    assert "KeyError: '[holding]'" in text and "for [holding]" in text and AA not in text
    # out of scope: the record is not touched at all
    rec = _record("%s | ex: %s", "Global_Markets", AA)
    assert flt.filter(rec) is True and rec.args == ("Global_Markets", AA) and rec.exc_text is None
    # a record whose arguments do not fit its format is passed on, never dropped and never raised on
    rec = _record("My_Portfolio %d %d", "QQAA.US")
    assert flt.filter(rec) is True
    # a message that is an object (logger.warning(exc)) is read the way logging reads it
    rec = logging.LogRecord("DashboardSync", logging.WARNING, __file__, 1, RuntimeError("My_Portfolio QQAA.US"), None, None)
    assert flt.filter(rec) is True and rec.getMessage() == "My_Portfolio [holding]"


def test_l1b_the_filter_sits_on_the_handlers_once_and_serves_any_logger(public_log):
    assert sync._holdings_mask_install(sync.logger) == 0            # idempotent
    sync._holdings_mask_install()                                    # the default targets: root and this script's
    sync._holdings_mask_install()
    assert all(h.filters.count(sync._HOLDINGS_LOG_FILTER) == 1
               for h in logging.getLogger().handlers + sync.logger.handlers)
    sync._holdings_register([AA])
    logging.getLogger("DashboardSync.child").warning("My_Portfolio | ex: %s", AA)
    sync.logger.info("Global_Markets | ex: %s", AA)
    sync._HOLDINGS_STATE["whole_run"] = True
    sync.logger.info("no page named here: %s", AA)
    assert public_log.getvalue().splitlines() == [
        "WARNING | My_Portfolio | ex: [holding]", "INFO | Global_Markets | ex: QQAA.US",
        "INFO | no page named here: [holding]"]


def test_l1c_the_filter_works_under_the_secret_redaction_formatter():
    from core.secret_redaction import RedactingFormatter
    secret = "synthetic-holdings-probe-78621"
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(RedactingFormatter(logging.Formatter("%(message)s"), secret_values=(secret,)))
    handler.addFilter(sync._HOLDINGS_LOG_FILTER)
    sync._holdings_register([AA])
    probe = logging.getLogger("tfb.holdings.probe")
    probe.addHandler(handler)
    probe.propagate = False
    try:
        probe.warning("My_Portfolio sent %s ex: %s", secret, AA)
    finally:
        probe.removeHandler(handler)
    out = stream.getvalue()
    assert "[holding]" in out and AA not in out and secret not in out


def test_l1d_importing_the_module_puts_nothing_on_a_handler():
    # tests/test_no_import_side_effects.py holds the whole tree to this; here it is said for the filter.
    code = ("import logging, sys; sys.path.insert(0, '.'); logging.basicConfig(); h = logging.getLogger().handlers[0]; "
            "before = tuple(h.filters); from scripts import run_dashboard_sync as s; "
            "assert tuple(h.filters) == before == (), h.filters; assert s._holdings_mask_install() == 1; "
            "assert tuple(h.filters) == (s._HOLDINGS_LOG_FILTER,); print('IMPORT-CLEAN')")
    done = subprocess.run([sys.executable, "-c", code], cwd=_REPO, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0 and "IMPORT-CLEAN" in done.stdout, done.stderr[-2000:]


def test_l2_this_modules_annotations_pass_the_mask(capsys):
    assert sync.print is not print and "print" in sync.__dict__     # the module's own, not the built-in
    sync.print("::warning::[v6.5.0 PORTFOLIO-GUARD] My_Portfolio [QQAA.US]")
    assert capsys.readouterr().out == "::warning::[v6.5.0 PORTFOLIO-GUARD] My_Portfolio [QQAA.US]\n"   # nothing registered
    sync._holdings_register([AA, SR])
    sync.print("::warning::[v6.5.0 PORTFOLIO-GUARD] My_Portfolio would blank 2 holding(s) [QQAA.US, 7777.SR]")
    sync.print("::warning::[FG] Global_Markets | ex: QQAA.US", 3, None)
    sync.print("My_Portfolio", "QQAA.US", sep=" / ", end="!\n", file=sys.stderr)
    captured = capsys.readouterr()
    assert captured.out == ("::warning::[v6.5.0 PORTFOLIO-GUARD] My_Portfolio would blank 2 holding(s) "
                            "[[holding], [holding]]\n::warning::[FG] Global_Markets | ex: QQAA.US 3 None\n")
    assert captured.err == "My_Portfolio / QQAA.US!\n"              # each argument is judged as its own text
    sync._HOLDINGS_STATE["whole_run"] = True
    sync.print("::warning::fetch failed for", "QQAA.US")
    assert capsys.readouterr().out == "::warning::fetch failed for [holding]\n"
    # every print of the module goes through it: none is spelled another way
    assert SYNC_SRC.count("builtins.print(") == SYNC_SRC.count("_hm_builtins.print(") == 1


def test_l3_the_report_masks_the_portfolio_results_own_warnings_and_error():
    sync._holdings_register([AA, SR])
    mine = sync.TaskResult("MY_PORTFOLIO", PAGE, "failed", "2026-12-11T00:00:00+00:00",
                           warnings=["would blank Qty/Avg Cost for 2 holding(s) [QQAA.US, 7777.SR]", 7,
                                     "retry for QQAA.US with password=abc"],
                           error="Write failed: KeyError: 'QQAA.US' password=abc")
    out = mine.to_dict()
    assert out["warnings"] == ["would blank Qty/Avg Cost for 2 holding(s) [[holding], [holding]]", 7,
                               "retry for [holding] with password=[REDACTED]"]
    assert out["error"] == "Write failed: KeyError: '[holding]' password=[REDACTED]"   # the secret redaction still runs
    assert mine.warnings[0].endswith("[QQAA.US, 7777.SR]")          # the result in memory is not rewritten
    other = sync.TaskResult("GLOBAL_MARKETS", "Global_Markets", "success", "2026-12-11T00:00:00+00:00",
                            warnings=["ex: QQAA.US", "xpage: differs from My_Portfolio for QQAA.US"], error=None)
    assert other.to_dict()["warnings"] == ["ex: QQAA.US", "xpage: differs from My_Portfolio for [holding]"]
    assert other.to_dict()["error"] is None


# ============================================ R: the production leg and run =====
def names(symbol: str, text: str) -> bool:
    """Check the synthetic holdings independently of the production masker.
    A duration such as 16.336000007777 must not trip the numeric-code check.
    """
    # M1. A full exchange-qualified symbol can occur in a filename or in mixed case.
    forms = [symbol] if "." in symbol else [s for s in THREE if s.startswith(symbol + ".")]
    for full in forms:
        if re.search(r"(?<![A-Za-z0-9])" + re.escape(full) + r"(?![A-Za-z0-9])", text, re.I):
            return True
    # M1b. A bare code stands alone, outside a date, decimal or other symbol.
    return symbol.isalnum() and re.search(
        r"(?<![A-Za-z0-9._-])" + re.escape(symbol) + r"(?![A-Za-z0-9_-]|\.[A-Za-z0-9])", text
    ) is not None


def test_r0_the_leak_check_matches_tokens_not_digits_inside_numbers():
    assert names("7777", "requested=7777") and names("7777", "[7777.SR]") and names("7777", "'7777',")
    assert names("QQAA", "no data for QQAA (provider)") and names("7777.SR", "x 7777.SR y")
    for text in ('"duration_ms": 16.336000007777,', "0.7777", "17777", "77770", "7777.5ms", "XQQAA", "QQAAX"):
        assert not names("7777", text) and not names("QQAA", text), text


@pytest.mark.parametrize("text,expected", [
    ("report_QQAA.US.json", True), ("[qqaa.us]", True), ("QqBb.Us (open)", True),
    ("price_7777.SR", True), ("requested=7777", True), ("[7777.SR]", True),
    ("QQAA (provider)", True), ('"duration_ms": 16.336000007777', False),
    ("0.7777", False), ("7777-12-11", False), ("2026-7777", False),
    ("QQAA-B", False), ("QQAA.L", False), ("QQAA.USD", False), ("7777.SRX", False),
    ("QQAA_ROWS", False), ("17777.SR", False), ("xQQAA.US", False), ("qqaa", False),
])
def test_r0b_public_check_obeys_m1_and_m1b(text, expected):
    # Independent expected values. A broken production masker must not weaken this test.
    assert any(names(s, text) for s in THREE + ["QQAA", "QQBB", "7777"]) == expected


READBACK = {"TFB_SYNC_OHLC_PREWRITE": "1", "TFB_SYNC_OHLC_READBACK": "1"}


def test_r1_the_10_dec_line_names_no_holding(monkeypatch, public_log):
    book = Book([ledger(THREE)])
    result, _ = run_leg(monkeypatch, book, env=READBACK)
    assert result.status == "success" and book.symbols() == THREE
    line = next(l for l in public_log.getvalue().splitlines() if "[OHLC-READBACK v6.41.0] My_Portfolio" in l)
    assert line.endswith("status=MATCHED | attr(3): [holding], [holding], [holding]"), line
    public = "\n".join((public_log.getvalue(), json.dumps(result.to_dict())))
    for symbol in THREE + ["QQAA", "QQBB", "7777"]:
        assert not names(symbol, public), symbol
    # the names stay where they are private: the workbook's _Run_Log row of the same read-back
    private = [row for row in book.runlog if "[OHLC-READBACK v6.41.0] My_Portfolio" in str(row[5])]
    assert len(private) == 1 and sorted(json.loads(private[0][9])["open_diff_syms"]) == THREE
    assert sync._HOLDINGS_STATE["forms"] == set(THREE)


def test_r1b_with_the_switch_off_the_line_is_the_v6750_line(monkeypatch, public_log):
    book = Book([ledger(THREE)])
    result, _ = run_leg(monkeypatch, book, env={**READBACK, "TFB_SYNC_HOLDINGS_MASK": "0"})
    line = next(l for l in public_log.getvalue().splitlines() if "[OHLC-READBACK v6.41.0] My_Portfolio" in l)
    assert result.status == "success" and line.endswith("attr(3): 7777.SR, QQAA.US, QQBB.US")


def test_r1c_a_row_the_leg_writes_is_on_the_page_whoever_asked_for_it(monkeypatch, public_log):
    # Holdings named by the caller (the ledger rebuild off). The backend answers with one row more
    # than was asked; the leg writes it, so the read-back lists it: it is on the page now.
    book = Book([ledger([AA])])

    async def post_json(_endpoint, payload):
        return {"headers": HEADERS, "rows_matrix": [page_row(s) for s in payload["symbols"] + [CC]]}, None, 200

    monkeypatch.setattr(Backend, "post_json", staticmethod(post_json))
    result, _ = run_leg(monkeypatch, book, rebuild=False, explicit=[AA], env=READBACK)
    assert result.status == "success" and book.symbols() == [AA, CC]
    line = next(l for l in public_log.getvalue().splitlines() if "[OHLC-READBACK v6.41.0] My_Portfolio" in l)
    assert line.endswith("attr(2): [holding], [holding]") and "QQCC" not in public_log.getvalue()
    assert sync._HOLDINGS_STATE["forms"] == {AA, CC}


def test_r2_a_leg_that_fails_before_the_write_names_no_holding(monkeypatch, public_log, three):
    # The manual-cell guard lists the holdings it protects; its note is a warning of the result.
    book = Book([ledger(THREE)], three)
    monkeypatch.setattr(sync, "_portfolio_write_guard", lambda *_a: (
        False, "[v6.5.0 PORTFOLIO-GUARD] skip: outgoing payload would blank existing Qty/Avg Cost for "
               "2 holding(s) [7777.SR, QQAA.US]; write skipped"))
    result, _ = run_leg(monkeypatch, book)
    assert book.writes == 0 and any("[7777.SR, QQAA.US]" in w for w in result.warnings)
    public = public_log.getvalue() + json.dumps(result.to_dict())
    assert "2 holding(s) [[holding], [holding]]" in public
    assert not [s for s in THREE if s in public]


def run_main(tmp_path, book, keys, env):
    """The production run (main_async) over the in-memory workbook; returns what it left in public."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)            # added after import, as a host's handler would be
    handler.setFormatter(logging.Formatter("%(levelname)s | %(message)s"))
    root = logging.getLogger()
    level = root.level
    root.handlers.insert(0, handler)                   # first: no other handler's filter runs before it
    root.setLevel(logging.INFO)
    report = tmp_path / "report.json"
    tasks = [sync.TaskSpec("MY_PORTFOLIO", PAGE, "enriched", allow_empty_symbols=True)]
    patches = [patch.dict("os.environ", {**LEG_ENV, **env}, clear=True),
               patch.object(sync, "BackendClient", return_value=Backend()),
               patch.object(sync, "SheetsWriter", return_value=book),
               patch.object(sync, "_default_tasks", return_value=tasks),
               patch.object(sync, "_read_symbols", lambda *_a: []),
               patch.object(sync, "_utc_now", lambda: NOW)]
    for item in patches:
        item.start()
    try:
        code = asyncio.run(sync.main_async(["--sheet-id", "offline", "--backend", "https://synthetic.invalid",
                                            "--keys", *keys, "--no-lock", "--start-cell", "A1", "--no-clear",
                                            "--json-out", str(report)]))
    finally:
        for item in reversed(patches):
            item.stop()
        root.removeHandler(handler)
        root.setLevel(level)
        _uninstall()                                   # the run put the filter on every root handler
    return code, stream.getvalue(), report.read_text(encoding="utf-8")


def test_r3_the_portfolio_run_leaves_nothing_public_that_names_a_holding(tmp_path, capsys, three):
    # The leg the workflows run: --keys MY_PORTFOLIO --no-clear, read-back on, one holding sold since the last leg.
    book = Book([ledger([SR, AA], sold=[BB])], three)
    code, log, report = run_main(tmp_path, book, ["MY_PORTFOLIO"], {**READBACK, "TFB_SYNC_PF_TAIL": "enforce"})
    out = capsys.readouterr()
    assert code == 0 and book.symbols() == [SR, AA]
    assert "[HOLDINGS-MASK v6.76.0] on | scope=every line of this run" in log
    assert "attr(2): [holding], [holding]" in log and "cleared sheet rows 4; remaining=0" in log
    assert json.loads(report)["results"][0]["status"] == "success"
    public = "\n".join((log, report, out.out, out.err))
    for symbol in THREE + ["QQAA", "QQBB", "7777"]:
        assert not names(symbol, public), symbol
    assert any(BB in str(row[5]) for row in book.runlog)             # the workbook's own log names what was cleared
    assert sync._HOLDINGS_STATE["whole_run"] is True and BB in sync._HOLDINGS_STATE["forms"]


# ================================================ T: the rows under the block =====
def _row(symbol, note=None):
    row = [""] * len(HEADERS)
    row[SYMBOL_COL] = symbol
    if note is not None:
        row[5] = note
    return row


def test_t1_the_plan_sorts_each_row_under_the_block():
    block = [_row(SR), _row(" qqaa.us")]
    below = [_row("qqaa.us "), [], _row("", "a note"), _row(BB), _row(DD), ["", "", ""], _row(CC)]
    plan = sync._pf_tail_plan(HEADERS, block, below, 4, {SR, AA, "qqdd.us"})
    assert plan == {"rows_below": 4, "other_rows": 1, "duplicate": [AA], "stale": [BB, CC], "kept_new": [DD],
                    "unknown": [], "clear_rows": [4, 7, 10], "symbols": [AA, BB, DD, CC]}
    # the ledger not read: a duplicate is still a duplicate, nothing else is judged
    plan = sync._pf_tail_plan(HEADERS, block, below, 4, None)
    assert (plan["duplicate"], plan["stale"], plan["kept_new"], plan["unknown"], plan["clear_rows"]) == (
        [AA], [], [], [BB, DD, CC], [4])
    # an empty ledger read is "nothing is active": every row that is no duplicate is stale
    assert sync._pf_tail_plan(HEADERS, block, below, 4, set())["stale"] == [BB, DD, CC]
    for nothing in ([], None, [[], ["", None, "  "]]):
        assert sync._pf_tail_plan(HEADERS, block, nothing, 4, set())["rows_below"] == 0
    assert sync._pf_tail_plan(["Name", "Price"], block, below, 4, set())["clear_rows"] == []    # no symbol column


def test_t2_the_ranges_are_closed_rectangles_over_the_blocks_columns():
    assert sync._pf_tail_ranges([7, 4, 5, 5, 9, 10, 11], "A", "DR") == ["A4:DR5", "A7:DR7", "A9:DR11"]
    assert sync._pf_tail_ranges([], "A", "DR") == [] and sync._pf_tail_ranges(None, "B", "C") == []
    assert sync._pf_tail_ranges([12], "B", "DS") == ["B12:DS12"]


@pytest.mark.parametrize("value,mode", [(None, "off"), ("", "off"), ("1", "off"), ("true", "off"), ("on", "off"),
                                        ("clear", "off"), ("observe", "observe"), (" Enforce ", "enforce")])
def test_t3_the_gate_takes_two_words(monkeypatch, value, mode):
    monkeypatch.delenv("TFB_SYNC_PF_TAIL", raising=False)
    if value is not None:
        monkeypatch.setenv("TFB_SYNC_PF_TAIL", value)
    assert sync._pf_tail_mode() == mode


@pytest.mark.parametrize("value,bound", [(None, 3), ("", 3), ("x", 3), ("0", 1), ("-4", 1), ("5", 5), ("500", 50),
                                         ("2.5", 3)])
def test_t3b_the_bound_is_clamped(monkeypatch, value, bound):
    monkeypatch.delenv("TFB_SYNC_PF_TAIL_MAX", raising=False)
    if value is not None:
        monkeypatch.setenv("TFB_SYNC_PF_TAIL_MAX", value)
    assert sync._pf_tail_max() == bound


class Service:
    def __init__(self):
        self.calls = []

    def spreadsheets(self):
        return self

    def values(self):
        return self

    def batchClear(self, **kwargs):                     # noqa: N802
        self.calls.append(kwargs)
        return Response({})


def test_t4_clear_ranges_sends_closed_rectangles_only():
    writer = sync.SheetsWriter.__new__(sync.SheetsWriter)
    service = Service()
    writer._get_service = lambda: service
    assert writer.clear_ranges("sid", PAGE, ["A12:DR13", "A20:DR20"]) == 2
    assert writer.clear_ranges("sid", "Sheet with space", ["B2:C3"]) == 1
    assert service.calls == [
        {"spreadsheetId": "sid", "body": {"ranges": ["My_Portfolio!A12:DR13", "My_Portfolio!A20:DR20"]}},
        {"spreadsheetId": "sid", "body": {"ranges": ["'Sheet with space'!B2:C3"]}}]
    for bad in ("A12", "A12:DR", "A12:ZZ", "A:A", "12:13", "a12:dr13", "My_Portfolio!A12:DR13", "A0:B1",
                "A12:DR13,A1:B2", "", None, "A1:B2 "):
        with pytest.raises(ValueError):
            writer.clear_ranges("sid", PAGE, ["A12:DR13", bad])
    assert len(service.calls) == 2                                   # a refused call sends nothing, not even its good range
    assert writer.clear_ranges("sid", PAGE, []) == 0 and writer.clear_ranges("sid", PAGE, None) == 0
    writer._get_service = lambda: None
    assert writer.clear_ranges("sid", PAGE, ["A12:DR13"]) == 0 and len(service.calls) == 2


# ======================================= P: the production leg, rows under it =====
def test_p1_a_block_that_got_shorter_leaves_a_second_row_and_enforce_clears_it(monkeypatch, public_log, three):
    # 7777.SR sold: the block is [QQAA, QQBB] and the old third row is a second row of QQBB (the Codex P2 case).
    book = Book([ledger([AA, BB], sold=[SR])], three)
    result, backend = run_leg(monkeypatch, book, tail="enforce")
    assert result.status == "success" and backend.payloads[0]["symbols"] == [AA, BB]
    assert book.cleared == ["A4:%s4" % LAST_COL] and book.symbols() == [AA, BB] and book.ledger_reads == 2
    assert book.page_reads[-2:] == ["A3:%s12000" % LAST_COL] * 2    # one read from the block's last row, one more after the clear
    line = TAIL % ("enforce", 2) + ("rows_below=1 (duplicate=1 stale=0 kept_new=0 unknown=0) other_rows=0 | "
                                    "cleared sheet rows 4; remaining=0")
    assert "INFO | " + line in public_log.getvalue().splitlines() and tail_lines(result) == []
    audit = book.audit([AA, BB])
    assert audit.status == "PASS" and not audit.duplicates and not audit.extra_portfolio
    private = [row for row in book.runlog if "[PF-TAIL" in str(row[5])]
    assert len(private) == 1 and private[0][1:5] == ["INFO", "run_dashboard_sync", PAGE, "CLEARED"]
    assert "duplicate: QQBB.US | sheet rows 4" in private[0][5]
    meta = json.loads(private[0][9])
    assert (meta["duplicate"], meta["stale"], meta["clear_rows"], meta["cleared"], meta["remaining"]) == (
        [BB], [], [4], 1, 0) and meta["version"] == "6.76.2"
    assert BB not in public_log.getvalue() and "QQBB" not in json.dumps(result.to_dict())


def test_p1b_the_same_page_without_the_tail_fails_the_final_audit(monkeypatch, three):
    book = Book([ledger([AA, BB], sold=[SR])], three)
    result, _ = run_leg(monkeypatch, book)                           # the gate unset: v6.75.0
    assert result.status == "success" and book.symbols() == [AA, BB, BB] and book.cleared == []
    assert book.ledger_reads == 1 and not [r for r in book.page_reads if r.startswith("A3:")]
    assert not any("PF-TAIL" in w for w in result.warnings) and not book.runlog
    audit = book.audit([AA, BB])
    assert audit.status == "FAIL" and audit.duplicates == [BB]


def test_p2_a_sold_holding_left_under_the_block_is_cleared(monkeypatch, public_log, three):
    book = Book([ledger([SR, AA], sold=[BB])], three)                # the last one sold: its row is simply left
    assert book.audit([SR, AA]).extra_portfolio == [BB]
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert book.cleared == ["A4:%s4" % LAST_COL] and book.symbols() == [SR, AA]
    assert TAIL % ("enforce", 2) + ("rows_below=1 (duplicate=0 stale=1 kept_new=0 unknown=0) other_rows=0 | "
                                    "cleared sheet rows 4; remaining=0") in public_log.getvalue()
    audit = book.audit([SR, AA])
    assert audit.status == "PASS" and not audit.extra_portfolio and result.status == "success"


def test_p3_observe_reads_reports_and_clears_nothing(monkeypatch, public_log, three):
    book = Book([ledger([AA, BB], sold=[SR])], three)
    result, _ = run_leg(monkeypatch, book, tail="observe")
    line = TAIL % ("observe", 2) + ("rows_below=1 (duplicate=1 stale=0 kept_new=0 unknown=0) other_rows=0 | "
                                    "would clear sheet rows 4 (observe: nothing cleared)")
    assert result.status == "success" and tail_lines(result) == [line]
    assert "WARNING | " + line in public_log.getvalue().splitlines()
    assert book.cleared == [] and book.symbols() == [AA, BB, BB] and book.ledger_reads == 2
    assert [row[4] for row in book.runlog if "[PF-TAIL" in str(row[5])] == ["WOULD_CLEAR"]


def test_p3b_a_page_with_nothing_under_its_block_costs_one_read(monkeypatch, public_log, three):
    book = Book([ledger(THREE)], three)
    for mode in ("observe", "enforce"):
        reads, ledger_reads = len(book.page_reads), book.ledger_reads
        result, _ = run_leg(monkeypatch, book, tail=mode)
        assert result.status == "success" and tail_lines(result) == [] and book.cleared == []
        assert book.page_reads[reads:].count("A4:%s12000" % LAST_COL) == 1
        assert book.ledger_reads == ledger_reads + 1                 # the ledger is not read a second time
        assert TAIL % (mode, 3) + "rows_below=0 other_rows=0 | nothing under the block" in public_log.getvalue()
    assert not [row for row in book.runlog if "[PF-TAIL" in str(row[5])]


def test_p4_a_holding_bought_while_the_leg_ran_is_kept(monkeypatch, public_log, three):
    # The leg read the ledger with QQBB sold. While it ran, the owner recorded a purchase of QQDD and the
    # workbook's own feeder appended its row. The second ledger read lists QQDD: that row is not an old one.
    first, second = ledger([SR, AA], sold=[BB]), ledger([SR, AA, DD], sold=[BB])
    book = Book([first, second], three + [page_row(DD)])
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert book.cleared == ["A4:%s4" % LAST_COL] and book.symbols() == [SR, AA, DD]
    assert TAIL % ("enforce", 2) + ("rows_below=2 (duplicate=0 stale=1 kept_new=1 unknown=0) other_rows=0 | "
                                    "cleared sheet rows 4; remaining=0") in public_log.getvalue()
    assert book.audit([SR, AA, DD]).status == "PASS" and result.status == "success"
    meta = json.loads(next(row for row in book.runlog if "[PF-TAIL" in str(row[5]))[9])
    assert (meta["stale"], meta["kept_new"]) == ([BB], [DD])
    # nothing but such a row under the block: nothing to clear, and no warning
    book = Book([ledger([SR, AA]), ledger([SR, AA, DD])], three[:2] + [page_row(DD)])
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert book.cleared == [] and tail_lines(result) == [] and book.symbols() == [SR, AA, DD]
    assert "(duplicate=0 stale=0 kept_new=1 unknown=0) other_rows=0 | nothing to clear" in public_log.getvalue()
    assert [row[4] for row in book.runlog if "[PF-TAIL" in str(row[5])] == ["KEPT"]


def test_p5_more_rows_than_the_bound_are_not_cleared(monkeypatch, three):
    old = three + [page_row(CC), page_row(DD)]                      # five rows were on the page
    grids = [ledger([AA], sold=[SR, BB, CC, DD])]
    book = Book(grids, old)
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    line = TAIL % ("enforce", 1) + ("rows_below=4 (duplicate=1 stale=3 kept_new=0 unknown=0) other_rows=0 | "
                                    "4 rows to clear exceed the bound 3; nothing cleared (TFB_SYNC_PF_TAIL_MAX)")
    assert result.status == "success" and tail_lines(result) == [line] and book.cleared == []
    assert book.symbols() == [AA, AA, BB, CC, DD]
    assert [row[4] for row in book.runlog if "[PF-TAIL" in str(row[5])] == ["REFUSED"]
    book = Book(grids, old)
    result, _ = run_leg(monkeypatch, book, tail="enforce", env={"TFB_SYNC_PF_TAIL_MAX": "4"})
    assert book.cleared == ["A3:%s6" % LAST_COL] and book.symbols() == [AA] and tail_lines(result) == []
    assert book.audit([AA]).status == "PASS"


def test_p6_what_cannot_be_judged_is_left(monkeypatch, three):
    # the ledger is not readable when the rows are judged
    book = Book([ledger([AA, BB], sold=[SR]), []], three)
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert tail_lines(result) == [TAIL % ("enforce", 2) + (
        "rows_below=1 (duplicate=1 stale=0 kept_new=0 unknown=0) other_rows=0 | "
        "the ledger was not readable at this moment; nothing cleared")]
    assert book.cleared == [] and result.status == "success"
    assert [row[4] for row in book.runlog if "[PF-TAIL" in str(row[5])] == ["LEDGER_UNREAD"]
    # the rows under the block are not readable
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.unreadable.add("A3:%s12000" % LAST_COL)
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert tail_lines(result) == [TAIL % ("enforce", 2) + "the rows under the block were not read; nothing cleared"]
    assert book.cleared == [] and book.ledger_reads == 1 and result.status == "success" and not book.runlog
    # a row with content and no symbol is nobody's holding: it is counted and never cleared
    note = [""] * len(HEADERS)
    note[3] = "a note the owner left"
    book = Book([ledger([AA, BB], sold=[SR])], three + [note])
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert book.cleared == ["A4:%s4" % LAST_COL] and book.grid[4][3] == "a note the owner left"
    assert tail_lines(result) == [] and json.loads(book.runlog[-1][9])["other_rows"] == 1


def test_p7_a_clear_that_fails_or_does_not_take_is_named_and_the_write_stands(monkeypatch, three):
    counts = "rows_below=1 (duplicate=1 stale=0 kept_new=0 unknown=0) other_rows=0 | "
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.clear_error = RuntimeError("quota: QQBB.US")
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert tail_lines(result) == [TAIL % ("enforce", 2) + "skipped (RuntimeError); nothing cleared"]
    assert result.status == "success" and result.rows_written == 2 and book.symbols() == [AA, BB, BB]
    assert "quota" not in "".join(result.warnings)                  # the error's text is not carried, only its type
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.clear_is_noop = True
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert tail_lines(result) == [TAIL % ("enforce", 2) + counts + "cleared sheet rows 4; remaining=1"]
    assert [row[4] for row in book.runlog if "[PF-TAIL" in str(row[5])] == ["CLEARED_PARTLY"]
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.fail_after = len(book.page_reads) + 3                       # the guard's read, the tail's read, then nothing
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert tail_lines(result) == [TAIL % ("enforce", 2) + counts + "cleared sheet rows 4; the rows were not read again"]
    assert book.symbols() == [AA, BB] and result.status == "success"


def test_p8_the_tail_runs_only_after_a_complete_in_place_write_of_the_ledgers_cohort(monkeypatch, public_log, three):
    # a write that did not land whole
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.write_short = 1
    result, _ = run_leg(monkeypatch, book, tail="enforce")
    assert result.status == "partial" and book.cleared == [] and tail_lines(result) == []
    assert TAIL % ("enforce", 2) + "not run: the write was not complete" in public_log.getvalue()
    assert not [r for r in book.page_reads if r.startswith("A3:")]
    # the clearing path (no --no-clear) trims for itself
    book = Book([ledger([AA, BB], sold=[SR])], three)
    book.clear_from = lambda *_a: None
    result, _ = run_leg(monkeypatch, book, tail="enforce", clear_before_write=True)
    assert result.status == "success" and book.cleared == [] and not [r for r in book.page_reads if r.startswith("A3:")]
    # holdings the caller named, the ledger rebuild off: not the ledger's cohort
    book = Book([ledger([AA, BB])], three)
    result, _ = run_leg(monkeypatch, book, tail="enforce", rebuild=False, explicit=[AA, BB])
    assert book.cleared == [] and not [r for r in book.page_reads if r.startswith("A3:")]
    assert "PF-TAIL" not in public_log.getvalue().split("not run: the write was not complete")[-1]
    # another page, or no workbook: nothing
    assert sync._pf_tail_after_write(book, "offline", "Global_Markets", "A1", HEADERS, three, result) is None
    monkeypatch.setenv("TFB_SYNC_PF_TAIL", "enforce")
    assert sync._pf_tail_after_write(None, "offline", PAGE, "A1", HEADERS, three, result) is None


class Sheets:
    """The least a workbook needs for the tail alone: the range read and the clear."""

    def __init__(self, last=AA, under=None):
        self.reads, self.cleared = [], []
        self.last = last
        self.under = [_row("zz"), _row(BB)[:SYMBOL_COL + 1]] if under is None else under

    def read_values(self, _sid, page, a1=None):
        if page == LEDGER_PAGE:
            return ledger([AA])
        self.reads.append(a1)
        if self.last is None:
            return []
        return [_row(self.last)] + ([] if self.cleared else copy.deepcopy(self.under))

    def clear_ranges(self, _sid, _page, ranges):
        self.cleared.extend(ranges)

    def _get_service(self):
        return None


def _done(rows_written=1, status="success"):
    return sync.TaskResult("MY_PORTFOLIO", PAGE, status, "2026-12-11T00:00:00+00:00", rows_written=rows_written)


def test_p8b_the_block_is_found_from_its_start_cell_and_its_last_row(monkeypatch):
    monkeypatch.setenv("TFB_SYNC_PF_TAIL", "enforce")
    monkeypatch.setenv("TFB_SYNC_PAGE_READ_MAX_ROW", "1000")
    sheets = Sheets()
    out = sync._pf_tail_after_write(sheets, "offline", PAGE, "$B$5", HEADERS, [_row(AA)], _done())
    # header on row 5 and the one row on 6: the read starts on row 6, the rows under the block on 7;
    # 122 columns from B end in DS
    assert sheets.reads == ["B6:DS1000", "B6:DS1000"] and sheets.cleared == ["B7:DS8"]
    assert (out["state"], out["stale"], out["cleared"], out["remaining"], out["max_rows"]) == ("cleared", 2, 2, 0, 3)
    # the block's last row is not where this leg wrote it (another symbol, a blank row, nothing at all):
    # the place is not proven, so nothing under it is judged or cleared
    for last in (BB, "", None):
        sheets, res = Sheets(last=last), _done()
        out = sync._pf_tail_after_write(sheets, "offline", PAGE, "A1", HEADERS, [_row(AA)], res)
        assert (out["state"], sheets.cleared, len(sheets.reads)) == ("unaligned", [], 1), last
        assert res.warnings == [TAIL % ("enforce", 1) + "the block's last row is not where it was written; nothing cleared"]
    sheets = Sheets(last="")                                         # a last row without a symbol proves no place
    out = sync._pf_tail_after_write(sheets, "offline", PAGE, "A1", HEADERS, [_row(AA), _row("")], _done(2))
    assert (out["state"], sheets.cleared) == ("unaligned", [])
    sheets = Sheets(last="qqaa.us ")                                 # the same symbol, as the sheet gives it back
    assert sync._pf_tail_after_write(sheets, "offline", PAGE, "A1", HEADERS, [_row(AA)], _done())["state"] == "cleared"
    # a sheet whose grid ends with the block answers the one row: nothing under it, and no warning
    sheets, res = Sheets(under=[]), _done()
    out = sync._pf_tail_after_write(sheets, "offline", PAGE, "A1", HEADERS, [_row(AA)], res)
    assert (out["state"], res.warnings, sheets.reads) == ("clean", [], ["A2:DR1000"])
    res2 = _done()
    out = sync._pf_tail_after_write(Sheets(), "offline", PAGE, "not a cell", HEADERS, [_row(AA)], res2)
    assert out["state"] == "no_geometry" and len(res2.warnings) == 1
    assert sync._pf_tail_after_write(Sheets(), "offline", PAGE, "A1", HEADERS, [], res2)["state"] == "write_incomplete"
    # each half of "the write was complete" on its own: the status, and the count of rows that landed
    for status, written in (("partial", 1), ("failed", 1), ("success", 0), ("success", 2)):
        sheets, res3 = Sheets(), _done(written, status)
        out = sync._pf_tail_after_write(sheets, "offline", PAGE, "A1", HEADERS, [_row(AA)], res3)
        assert (out["state"], sheets.reads, sheets.cleared, res3.warnings) == ("write_incomplete", [], [], []), status


def test_p8c_the_run_log_line_is_private_best_effort_and_only_for_rows_found(capsys, monkeypatch):
    monkeypatch.setattr(sync.time, "sleep", lambda *_a: None)        # the appender waits a second between its two tries
    book = Book([ledger([AA])])
    out = {"mode": "enforce", "state": "cleared", "block_rows": 1, "cleared": 1, "remaining": 0, "max_rows": 3}
    plan = sync._pf_tail_plan(HEADERS, [_row(AA)], [_row(BB)], 3, {AA})
    sync._append_runlog_pf_tail(book, "offline", PAGE, out, dict(plan, rows_below=0))      # nothing found: no line
    sync._append_runlog_pf_tail(None, "offline", PAGE, out, plan)                          # no workbook: no line
    assert book.runlog == []
    sync._append_runlog_pf_tail(book, "offline", PAGE, out, plan)
    assert len(book.runlog) == 1 and book.runlog[0][4] == "CLEARED" and "stale: QQBB.US | sheet rows 3" in book.runlog[0][5]
    assert json.loads(book.runlog[0][9])["run_id"]                   # the run's id, as on every _Run_Log line
    book.append = lambda **_k: (_ for _ in ()).throw(RuntimeError("QQBB.US could not be appended"))
    sync._holdings_register([BB])
    sync._append_runlog_pf_tail(book, "offline", PAGE, out, plan)     # its own failure is one annotation, by type
    assert capsys.readouterr().out == "::warning::[PF-TAIL v6.76.0] _Run_Log append FAILED for My_Portfolio - RuntimeError\n"


def test_p9_the_read_back_reads_the_page_as_the_leg_leaves_it(monkeypatch, public_log, three):
    def readback_line(tail):
        book = Book([ledger([AA, BB], sold=[SR])], three)
        result, _ = run_leg(monkeypatch, book, tail=tail, env=READBACK)
        assert result.status == "success"
        return [l for l in public_log.getvalue().splitlines() if "[OHLC-READBACK v6.41.0] My_Portfolio" in l][-1]

    assert " rows_delta=+1 status=ROWS_DELTA " in readback_line(None)          # v6.75.0: the old row is still there
    assert " rows_delta=+0 status=MATCHED " in readback_line("enforce")
    src = SYNC_SRC
    assert src.index("_pf_tail_after_write(sheets, spreadsheet_id, task.sheet_name,") < src.index(
        "# --- v6.41.0 (W1A-6c) POST-WRITE READBACK")
    assert "if _pf_cost_basis and not clear_before_write:\n                _pf_tail_after_write(" in src


# ============================================================ W: wiring =====
WORKFLOWS = _REPO / ".github" / "workflows"
TAIL_ENV = "${{ vars.TFB_SYNC_PF_TAIL || 'observe' }}"
MASK_ENV = "${{ vars.TFB_SYNC_HOLDINGS_MASK || '1' }}"


def test_w1_every_job_that_writes_the_portfolio_page_passes_the_settings(monkeypatch):
    monkeypatch.delenv("TFB_SYNC_PF_TAIL", raising=False)
    writers = []
    for path in sorted(WORKFLOWS.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        doc = yaml.safe_load(text)
        for name, job in (doc.get("jobs") or {}).items():
            if str((job.get("env") or {}).get("TFB_PORTFOLIO_REBUILD", "")) == "1":
                writers.append((path.name, name, job["env"]))
        # the ledger rebuild is armed in job envs only: nowhere a step or a whole workflow could arm it unseen
        assert text.count("TFB_PORTFOLIO_REBUILD:") == sum(1 for w in writers if w[0] == path.name), path.name
    assert [(f, n) for f, n, _ in writers] == [("daily_sync.yml", "sync-dashboard"),
                                               ("daily_sync.yml", "recover-missing-market-pages"),
                                               ("page_refresh_recovery.yml", "recover-page")]
    for _file, name, env in writers:
        assert env["TFB_SYNC_HOLDINGS_MASK"] == MASK_ENV, name
        assert env["TFB_SYNC_PF_TAIL"] == TAIL_ENV, name
        assert env["TFB_SYNC_PF_TAIL_MAX"] == "${{ vars.TFB_SYNC_PF_TAIL_MAX || '3' }}", name
    daily_text = (WORKFLOWS / "daily_sync.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.0.20 (2026-12-11) -- THE PORTFOLIO LEG NAMES NO HOLDING AND LEAVES NO OLD ROW\n" in daily_text
    assert "# VERSION 1.0.19 (2026-12-11) -- THE PORTFOLIO PAGE CATCHES UP WITH THE LEDGER\n" in daily_text
    # the catch-up step replays the leg inside the recovery job, so its child process has that job's env
    daily = yaml.safe_load(daily_text)
    steps = daily["jobs"]["recover-missing-market-pages"]["steps"]
    step = next(s for s in steps if "Bring My_Portfolio in step with the ledger" in s.get("name", ""))
    assert "TFB_SYNC_PF_TAIL" not in (step.get("env") or {}) and "portfolio_ledger_catchup.py" in step["run"]
    # the defaults the workflows pass are the words the script reads
    assert sync._pf_tail_mode() == "off"                              # the script alone: off
    assert re.search(r"\|\| '(\w+)' \}\}", TAIL_ENV).group(1) == "observe"


def test_w2_ci_runs_this_file_in_the_lean_lane():
    ci = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
    assert ("VERSION 1.1.158 (2026-12-11) -- THE PORTFOLIO LEG NAMES NO HOLDING AND LEAVES NO OLD ROW" in ci
            or "(1.1.158, 2026-12-11: THE PORTFOLIO LEG NAMES NO HOLDING AND LEAVES NO OLD ROW)" in ci)
    assert "(1.1.157, 2026-12-11: THE PORTFOLIO PAGE CATCHES UP WITH THE LEDGER)" in ci
    runs = [step.get("run", "") for job in yaml.safe_load(ci)["jobs"].values() for step in job.get("steps", [])]
    assert any("tests/test_sync_portfolio_mask_and_tail.py" in run and "tests/test_portfolio_ledger_catchup.py" in run
               for run in runs)


# ============================================================ V: version =====
NEW_NAMES = {"_holdings_mask_enabled", "_holdings_patterns", "_holdings_register", "_holdings_register_rows",
             "_holdings_in_scope", "_holdings_mask_text", "_holdings_report_text", "_HoldingsLogFilter",
             "_holdings_mask_install", "_holdings_scope", "print", "_pf_tail_mode", "_pf_tail_max",
             "_pf_tail_plan", "_pf_tail_ranges", "_append_runlog_pf_tail", "_pf_tail_after_write"}


def test_v1_version_head_and_names():
    assert sync.SCRIPT_VERSION == "6.76.2"
    head = SYNC_SRC[:3000]
    assert "DASHBOARD SYNC RUNNER (v6.76.2)" in head
    assert "v6.76.0 - the portfolio leg names no holding and leaves no old row (2026-12-11)" in head
    assert "# v6.76.0 (2026-12-11) - HOLDINGS-MASK + PF-TAIL [the portfolio leg]:" in SYNC_SRC
    vd = (_REPO / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("run_dashboard_sync", "6.76.2", "dashboard sync")' in vd
    tree = ast.parse(SYNC_SRC)
    top = [n.name for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]
    assert NEW_NAMES <= set(top) and len(top) == len(set(top))      # each defined once, at module level
    methods = {n.name for cls in tree.body if isinstance(cls, ast.ClassDef) and cls.name == "SheetsWriter"
               for n in cls.body if isinstance(n, ast.FunctionDef)}
    assert {"clear_ranges", "clear_from", "write_table", "read_values"} <= methods
    assert sync._PF_TAIL_TAG == "[PF-TAIL v6.76.0]" and sync._HOLDINGS_MASK_TAG == "[HOLDINGS-MASK v6.76.0]"


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
