#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/plain_symbol_links.py - a symbol is not a web address
================================================================================
VERSION 1.0.0 (2026-12-26) - NEW SCRIPT [PLAIN-SYMBOLS]
  WHY: Google shows the owner a banner on the workbook: it "looks suspicious", with links that might be used to steal
       personal information. Nobody wrote those links. Google Sheets makes a web link of any text that reads like an
       address, and .US, .SR, .PA, .HK and others are real domain endings: a symbol such as QQA.US becomes a link to
       http://QQA.US. In the owner's export of 25 December 200,685 cells in 78 columns carry such a link: 134,650 are
       symbols, to more than 8,000 names that strangers can own, and 63,103 the names of news sites. A file that Google
       finds in violation can no longer be shared, and every job of this project reaches the workbook by a share.
       One page has none: today_action_plan.py writes its cells with hyperlinkDisplayType PLAIN_TEXT, and none of its
       47 symbols is a link (the export, and the live page on 25 December: the field "hyperlink" is absent there and
       reads http://<symbol> on every other page).
  WHAT, report (the default - nothing is written): the columns, tab by tab, in which Google made links of the text,
       and the columns that also hold links that somebody wrote.
  WHAT, apply (three gates: --apply, --confirm PLAIN, env TFB_PLAIN_LINKS_APPLY=1): such a column is set to show its
       text as text - one field of the cell format, hyperlinkDisplayType. Then the same cells are read again: a column
       that still has a made link is a failure, named by tab and column.
  WHAT, undo (--undo with the same gates): the field is taken off the same way; the links come back.
  RULES:
       made link    the cell's link is "http://" and the cell's own text. Any other link was written by somebody.
       column       changed only when no link of the cells read was written by somebody (news, sources): a column with
                    both is named and left alone.
       never        a value, a formula, a colour, a width, another field of the format, a tab named in --exclude.
       reads        a tab of up to 800 rows whole, a longer one in eight pieces of 100 rows from its first row to its
                    last. Tried on the export: all 78 columns are seen, and none of them holds a written link. A column
                    whose symbols stand between the pieces would not be seen.
  AFTERWARDS: a job that writes values alone leaves the format, so the change stays. A page that is cleared and built
       again (the page scripts' sheet.clear()) comes back with links: a few hundred cells of the smaller pages.
  LOGS: tab names, column letters and counts only - no symbol, no address, no value.
  Not among the files that the operating registry freezes. No decision, order, page value or schedule changes.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

__version__ = "1.0.0"

WHOLE_ROWS = 800            # a tab up to this many rows is read whole
PIECES, PIECE_ROWS = 8, 100  # a longer one in this many pieces of this many rows
CELLS_A_READ = 60_000       # cells asked for in one request
PAUSE_S = 1.2               # between two requests: under the Sheets quota of 60 reads and 60 writes a minute
MAX_COLS = 60               # columns looked at in a tab (the farthest symbol column on 25 December is the 27th)
OWN_FORMAT = ("Today_Action_Plan", "Today_Action_Plan_Preview")   # today_action_plan.py gives these the same field itself
FIELD = "hyperlinkDisplayType"
READ_FIELDS = "sheets(properties(sheetId,title),data(startRow,startColumn,rowData(values(hyperlink,formattedValue))))"
META_FIELDS = "sheets.properties(sheetId,title,sheetType,gridProperties(rowCount,columnCount))"


def _out(msg: str) -> None:
    print("[plain-links] " + msg, flush=True)


def col_letter(n: int) -> str:
    """0 -> A, 25 -> Z, 26 -> AA."""
    s, n = "", n + 1
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(65 + r) + s
    return s


def made(cell: Any) -> Optional[bool]:
    """None: the cell has no link. True: Google made it of the cell's own text. False: somebody wrote it."""
    link = str((cell or {}).get("hyperlink") or "")
    if not link:
        return None
    text = str(cell.get("formattedValue") or "").strip().lower()
    return link.strip().lower().rstrip("/") == "http://" + text


def tabs_from_meta(meta: Any) -> List[Dict[str, Any]]:
    """The grids of the workbook: title, id, rows, columns."""
    out = []
    for s in (meta or {}).get("sheets") or []:
        p = s.get("properties") or {}
        g = p.get("gridProperties") or {}
        if p.get("sheetType", "GRID") == "GRID" and g.get("rowCount") and g.get("columnCount"):
            out.append({"title": p["title"], "id": p["sheetId"], "rows": int(g["rowCount"]), "cols": min(int(g["columnCount"]), MAX_COLS)})
    return out


def pieces(rows: int) -> List[Tuple[int, int]]:
    """The rows to read, 1-based, both ends in: all of them, or PIECES pieces from the first row to the last."""
    if rows <= WHOLE_ROWS:
        return [(1, rows)]
    step = (rows - PIECE_ROWS) / (PIECES - 1)
    return [(int(round(k * step)) + 1, int(round(k * step)) + PIECE_ROWS) for k in range(PIECES)]


def ranges_of(tab: Dict[str, Any], cols: Optional[Sequence[int]] = None) -> List[str]:
    """The A1 ranges of a tab's pieces: all of its columns, or only `cols`."""
    name = "'%s'!" % tab["title"].replace("'", "''")
    spans = [(0, tab["cols"] - 1)] if cols is None else [(c, c) for c in cols]
    return ["%s%s%d:%s%d" % (name, col_letter(a), r1, col_letter(b), r2) for a, b in spans for r1, r2 in pieces(tab["rows"])]


def batches(tabs: Sequence[Dict[str, Any]]) -> List[List[Dict[str, Any]]]:
    """Tabs together in one read up to CELLS_A_READ cells; a larger one alone."""
    out: List[List[Dict[str, Any]]] = []
    room = 0
    for t in tabs:
        need = sum(b - a + 1 for a, b in pieces(t["rows"])) * t["cols"]
        if not out or need > room:
            out.append([])
            room = CELLS_A_READ
        out[-1].append(t)
        room -= need
    return out


def count_links(got: Any) -> Dict[int, Dict[int, List[int]]]:
    """{sheet id: {column: [links that Google made, links that somebody wrote]}} of one answer."""
    out: Dict[int, Dict[int, List[int]]] = {}
    for s in (got or {}).get("sheets") or []:
        by = out.setdefault(int((s.get("properties") or {}).get("sheetId") or 0), {})
        for d in s.get("data") or []:
            first = int(d.get("startColumn") or 0)
            for row in d.get("rowData") or []:
                for k, cell in enumerate(row.get("values") or []):
                    kind = made(cell)
                    if kind is not None:
                        by.setdefault(first + k, [0, 0])[0 if kind else 1] += 1
    return out


def request_of(sheet_id: int, col: int, undo: bool = False) -> Dict[str, Any]:
    """One field of the format of one whole column."""
    return {"repeatCell": {"range": {"sheetId": sheet_id, "startColumnIndex": col, "endColumnIndex": col + 1},
                           "cell": {} if undo else {"userEnteredFormat": {FIELD: "PLAIN_TEXT"}},
                           "fields": "userEnteredFormat." + FIELD}}


def gates_missing(apply_flag: bool, confirm: str, env: Dict[str, str]) -> List[str]:
    """Empty: every gate is open."""
    out = [] if apply_flag else ["--apply"]
    if (confirm or "").strip() != "PLAIN":
        out.append("--confirm PLAIN")
    if (env.get("TFB_PLAIN_LINKS_APPLY") or "").strip().lower() not in ("1", "true", "yes", "on"):
        out.append("env TFB_PLAIN_LINKS_APPLY=1")
    return out


class Book:
    """The workbook, by the client that waits out the Sheets quota."""

    def __init__(self) -> None:  # pragma: no cover - network
        from scripts.run_calendar_sync import _open_book  # noqa: PLC0415
        self.sh = _open_book()

    def meta(self) -> Any:  # pragma: no cover - network
        return self.sh.fetch_sheet_metadata(params={"fields": META_FIELDS})

    def read(self, ranges: Sequence[str]) -> Any:  # pragma: no cover - network
        return self.sh.fetch_sheet_metadata(params={"ranges": list(ranges), "includeGridData": "true", "fields": READ_FIELDS})

    def write(self, requests: Sequence[Dict[str, Any]]) -> None:  # pragma: no cover - network
        self.sh.batch_update({"requests": list(requests)})


def look(book: Any, tabs: Sequence[Dict[str, Any]], sleep: Callable[[float], None]) -> Dict[int, Dict[int, List[int]]]:
    out: Dict[int, Dict[int, List[int]]] = {}
    for group in batches(tabs):
        out.update(count_links(book.read([r for t in group for r in ranges_of(t)])))
        sleep(PAUSE_S)
    return out


def write(book: Any, todo: Sequence[Tuple[Dict[str, Any], List[int]]], undo: bool, sleep: Callable[[float], None]
          ) -> Tuple[List[Tuple[Dict[str, Any], List[int]]], List[str]]:
    """One request a tab: (what was written, the tabs that refused it). A tab that refuses does not stop the others."""
    done, bad = [], []
    for t, cols in todo:
        try:
            book.write([request_of(t["id"], c, undo) for c in cols])
            done.append((t, cols))
        except Exception as e:  # noqa: BLE001 - named by the caller
            bad.append("%s (%s)" % (t["title"], type(e).__name__))
        sleep(PAUSE_S)
    return done, bad


def work(book: Any, tabs: Sequence[Dict[str, Any]], apply: bool, undo: bool = False,
         sleep: Callable[[float], None] = time.sleep, log: Callable[[str], None] = _out) -> int:
    """0: nothing left to do, or a report. 1: a tab could not be changed, or still shows a link that Google made."""
    if undo:                                               # a column that was changed shows no link any more, so each one is given back
        tabs = [t for t in tabs if t["title"] not in OWN_FORMAT]
        done, bad = write(book, [(t, list(range(t["cols"]))) for t in tabs], True, sleep)
        log("the field was taken off in %d tab(s)%s" % (len(done), "; not in: " + ", ".join(bad) if bad else ""))
        return 1 if bad else 0
    seen = look(book, tabs, sleep)
    todo: List[Tuple[Dict[str, Any], List[int]]] = []
    links = mixed = 0
    for t in tabs:
        by = seen.get(t["id"]) or {}
        cols = sorted(c for c, (auto, own) in by.items() if auto and not own)
        both = sorted(c for c, (auto, own) in by.items() if auto and own)
        links += sum(by[c][0] for c in cols)
        mixed += len(both)
        if cols:
            todo.append((t, cols))
            log("%s: column(s) %s, %d made link(s) in the cells read" % (t["title"], ", ".join(col_letter(c) for c in cols), sum(by[c][0] for c in cols)))
        if both:
            log("%s: column(s) %s hold links that somebody wrote as well - left alone" % (t["title"], ", ".join(col_letter(c) for c in both)))
    log("%d tab(s) looked at; %d column(s) of %d tab(s) hold %d made link(s) in the cells read; %d column(s) left alone"
        % (len(tabs), sum(len(c) for _, c in todo), len(todo), links, mixed))
    if not apply:
        log("report only - nothing was written")
        return 0
    done, bad = write(book, todo, False, sleep)
    left = 0
    for t, cols in done:                                   # the same cells again
        after = count_links(book.read(ranges_of(t, cols))).get(t["id"]) or {}
        still = sorted(c for c in cols if (after.get(c) or [0, 0])[0])
        if still:
            left += len(still)
            bad.append("%s (column %s still shows links)" % (t["title"], ", ".join(col_letter(c) for c in still)))
        sleep(PAUSE_S)
    log("written: %d column(s) of %d tab(s); read again: %d column(s) still show a made link" % (sum(len(c) for _, c in done), len(done), left))
    if bad:
        log("::error::not done: " + "; ".join(bad))
    return 1 if bad else 0


def main(argv: Optional[Sequence[str]] = None, book: Any = None, sleep: Callable[[float], None] = time.sleep) -> int:
    ap = argparse.ArgumentParser(description="Symbols shown as text, not as web links (report by default)")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--undo", action="store_true", help="take the field off again (needs the same gates)")
    ap.add_argument("--confirm", default="", help="PLAIN")
    ap.add_argument("--only", default="", help="tabs to look at, comma separated (default: every tab)")
    ap.add_argument("--exclude", default="", help="tabs to leave alone, comma separated")
    a = ap.parse_args(argv)
    names = lambda s: {x.strip() for x in s.split(",") if x.strip()}  # noqa: E731
    only, out = names(a.only), names(a.exclude)
    if a.apply or a.undo:
        missing = gates_missing(a.apply, a.confirm, dict(os.environ))
        if missing:
            _out("refused - missing: " + ", ".join(missing))
            return 2
    _out("plain_symbol_links %s: %s" % (__version__, "undo" if a.undo else "apply" if a.apply else "report"))
    book = book or Book()
    tabs = tabs_from_meta(book.meta())
    unknown = sorted((only | out) - {t["title"] for t in tabs})
    if unknown:
        _out("refused - no such tab: " + ", ".join(unknown))
        return 2
    return work(book, [t for t in tabs if (not only or t["title"] in only) and t["title"] not in out], a.apply, a.undo, sleep)


if __name__ == "__main__":
    ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)
    sys.exit(main())
