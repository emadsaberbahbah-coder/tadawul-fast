"""scripts/plain_symbol_links.py 1.0.0 - a symbol is shown as text, not as a web link.

The workbook of the tests is a small model of Google's behaviour as it was read on the live workbook on 25 December 2026: a cell whose text reads
like an address has the field "hyperlink" with http:// and that text, unless its column is shown as PLAIN_TEXT; a link that somebody wrote has another
target. Symbols are invented."""
import ast
import random
import re
from pathlib import Path

import pytest

from scripts import plain_symbol_links as pl

ROOT = Path(__file__).resolve().parents[1]
QUIET = lambda *_: None  # noqa: E731
ADDRESS = re.compile(r"^[A-Z0-9-]+\.(US|SR|PA|HK)$", re.I)


class Book:
    """tabs: {title: {"rows", "cols", "cells": {(row, col): text or (text, link)}}}, rows and columns from 1 and 0. plain: {(title, col)}."""

    def __init__(self, tabs, refuse=(), deaf=()):
        self.tabs, self.plain, self.refuse, self.deaf = tabs, set(), set(refuse), set(deaf)
        self.reads, self.writes = [], []
        self.ids = {t: 100 + n for n, t in enumerate(tabs)}

    def meta(self):
        return {"sheets": [{"properties": {"sheetId": self.ids[t], "title": t, "gridProperties": {"rowCount": d["rows"], "columnCount": d["cols"]}}} for t, d in self.tabs.items()]
                + [{"properties": {"sheetId": 9, "title": "a chart", "sheetType": "OBJECT"}}]}

    def _cell(self, title, row, col):
        v = self.tabs[title]["cells"].get((row, col))
        if v is None:
            return {}
        text, link = v if isinstance(v, tuple) else (v, "http://" + v if ADDRESS.match(v) else None)
        out = {"formattedValue": text}
        if link and (title, col) not in self.plain:
            out["hyperlink"] = link
        return out

    def read(self, ranges):
        self.reads.append(list(ranges))
        by = {}
        for r in ranges:
            title, a, r1, b, r2 = re.fullmatch(r"'((?:[^']|'')+)'!([A-Z]+)(\d+):([A-Z]+)(\d+)", r).groups()
            title, num = title.replace("''", "'"), lambda s: sum((ord(ch) - 64) * 26 ** k for k, ch in enumerate(reversed(s))) - 1
            assert int(r2) <= self.tabs[title]["rows"] and num(b) < self.tabs[title]["cols"]
            rows = [{"values": [self._cell(title, n, c) for c in range(num(a), num(b) + 1)]} for n in range(int(r1), int(r2) + 1)]
            by.setdefault(title, []).append(dict({"rowData": rows}, **({"startColumn": num(a)} if num(a) else {})))
        return {"sheets": [{"properties": {"sheetId": self.ids[t], "title": t}, "data": d} for t, d in by.items()]}

    def write(self, requests):
        title = {v: k for k, v in self.ids.items()}[requests[0]["repeatCell"]["range"]["sheetId"]]
        if title in self.refuse:
            raise RuntimeError("protected")
        self.writes.append((title, requests))
        for q in requests:
            c, plain = q["repeatCell"]["range"]["startColumnIndex"], bool(q["repeatCell"]["cell"])
            if title not in self.deaf:
                (self.plain.add if plain else self.plain.discard)((title, c))


def workbook(**kw):
    page = {(1, 0): "Symbol", (1, 1): "Name", (2, 0): "QQA.US", (3, 0): "2222.SR", (4, 0): "QQL.L", (2, 1): "A name", (3, 1): "Another"}
    log = {(1, 2): "sym", **{(n, 2): "QQ%d.US" % n for n in range(462, 5001)}, (1, 0): "at", (2, 3): ("a source", "https://news.example/2")}
    news = {(1, 0): "Symbol", (1, 1): "Link", (2, 0): "QQA.US", (2, 1): ("a headline", "https://news.example/1"), (3, 1): "QQB.US"}
    own = {(1, 0): "Symbol", (2, 0): "QQA.US"}
    book = Book({"Global_Markets": {"rows": 5, "cols": 3, "cells": page}, "_Log": {"rows": 5000, "cols": 4, "cells": log}, "Owner's news": {"rows": 40, "cols": 2, "cells": news},
                 "Today_Action_Plan": {"rows": 9, "cols": 2, "cells": own}, "Empty": {"rows": 1000, "cols": 26, "cells": {}}}, **kw)
    book.plain.add(("Today_Action_Plan", 0))
    return book


ARMED = ["--apply", "--confirm", "PLAIN"]


@pytest.fixture
def armed(monkeypatch):
    monkeypatch.setenv("TFB_PLAIN_LINKS_APPLY", "1")


def run(book, *argv):
    return pl.main(list(argv), book=book, sleep=lambda _s: None)


# ------------------------------------------------------------------------------------------------------------------ L1 which link is a made one
@pytest.mark.parametrize("cell, want", [
    ({}, None), (None, None), ({"formattedValue": "QQA.US"}, None), ({"formattedValue": "QQA.US", "hyperlink": ""}, None),
    ({"formattedValue": "QQA.US", "hyperlink": "http://QQA.US"}, True), ({"formattedValue": " QQA.US ", "hyperlink": "http://qqa.us/"}, True),
    ({"formattedValue": "2222.SR", "hyperlink": "http://2222.SR"}, True), ({"formattedValue": "QQ-B.US", "hyperlink": "http://QQ-B.US"}, True),
    ({"formattedValue": "a headline", "hyperlink": "https://news.example/1"}, False), ({"formattedValue": "QQA", "hyperlink": "http://QQA.US"}, False),
    ({"formattedValue": "QQA.US", "hyperlink": "https://QQA.US"}, False), ({"formattedValue": "http://QQA.US", "hyperlink": "http://QQA.US"}, False),
    ({"hyperlink": "http://"}, False), ({"formattedValue": "QQA.US", "hyperlink": "http://QQA.US/buy"}, False)])
def test_l1_a_made_link_is_the_cells_own_text(cell, want):
    assert pl.made(cell) is want


# ------------------------------------------------------------------------------------------------------------------ L2 what is read
@pytest.mark.parametrize("rows", [1, 2, 799, 800, 801, 900, 1000, 5000, 46640, 63477])
def test_l2_the_pieces_begin_at_the_first_row_and_end_at_the_last(rows):
    got = pl.pieces(rows)
    assert got[0][0] == 1 and got[-1][1] == rows and all(a <= b for a, b in got)
    assert sum(b - a + 1 for a, b in got) == min(rows, 800) and len(got) == (1 if rows <= 800 else 8)
    assert all(x[1] < y[0] for x, y in zip(got, got[1:]))                      # in order, and no row twice


def test_l2_ranges_name_the_tab_and_the_columns():
    tab = {"title": "Owner's news", "rows": 40, "cols": 28}
    assert pl.ranges_of(tab) == ["'Owner''s news'!A1:AB40"] and pl.ranges_of(tab, [0, 26]) == ["'Owner''s news'!A1:A40", "'Owner''s news'!AA1:AA40"]
    assert [pl.col_letter(n) for n in (0, 25, 26, 51, 52, 701, 702)] == ["A", "Z", "AA", "AZ", "BA", "ZZ", "AAA"]
    assert len(pl.ranges_of({"title": "x", "rows": 5000, "cols": 4}, [2, 3])) == 16


def test_l2_each_tab_is_read_once_and_no_read_is_too_large():
    rnd = random.Random(20261226)
    for _ in range(200):
        tabs = [{"title": "t%d" % n, "id": n, "rows": rnd.choice([1, 30, 800, 1000, 46000]), "cols": rnd.choice([1, 12, 26, 60])} for n in range(rnd.randint(0, 40))]
        got = pl.batches(tabs)
        cells = lambda t: sum(b - a + 1 for a, b in pl.pieces(t["rows"])) * t["cols"]  # noqa: E731
        assert [t for g in got for t in g] == tabs and all(g for g in got)
        assert all(len(g) == 1 or sum(map(cells, g)) <= pl.CELLS_A_READ for g in got)


def test_l2_only_grids_and_not_more_columns_than_the_limit():
    meta = {"sheets": [{"properties": {"sheetId": 0, "title": "A", "gridProperties": {"rowCount": 10, "columnCount": 200}}},
                       {"properties": {"sheetId": 5, "title": "B", "sheetType": "OBJECT"}}, {"properties": {"sheetId": 6, "title": "C", "gridProperties": {"rowCount": 0, "columnCount": 4}}},
                       {"properties": {"sheetId": 7, "title": "D", "sheetType": "DATA_SOURCE", "gridProperties": {"rowCount": 9, "columnCount": 4}}}]}
    assert pl.tabs_from_meta(meta) == [{"title": "A", "id": 0, "rows": 10, "cols": 60}] and pl.tabs_from_meta(None) == []


# ------------------------------------------------------------------------------------------------------------------ L3 what is written
def test_l3_one_field_of_the_format_of_a_whole_column():
    assert pl.request_of(7, 2) == {"repeatCell": {"range": {"sheetId": 7, "startColumnIndex": 2, "endColumnIndex": 3},
                                                  "cell": {"userEnteredFormat": {"hyperlinkDisplayType": "PLAIN_TEXT"}}, "fields": "userEnteredFormat.hyperlinkDisplayType"}}
    assert pl.request_of(7, 2, undo=True) == {"repeatCell": {"range": {"sheetId": 7, "startColumnIndex": 2, "endColumnIndex": 3}, "cell": {}, "fields": "userEnteredFormat.hyperlinkDisplayType"}}


def test_l3_the_report_writes_nothing_and_names_no_symbol(capsys):
    book = workbook()
    assert run(book) == 0 and not book.writes
    said = capsys.readouterr().out
    assert "Global_Markets: column(s) A, 2 made link(s)" in said and "_Log: column(s) C, " in said and "report only - nothing was written" in said
    assert "Owner's news: column(s) A, B" not in said and "Owner's news: column(s) B hold links that somebody wrote as well - left alone" in said
    assert "Today_Action_Plan" not in said and "Empty" not in said and said.count("_Log") == 1      # a column of written links alone is not named
    assert not re.search(r"QQ|2222|news\.example|headline|http:", said)
    assert "5 tab(s) looked at; 3 column(s) of 3 tab(s) hold " in said and "; 1 column(s) left alone" in said


def test_l3_apply_changes_the_columns_with_made_links_alone(capsys, armed):
    book = workbook()
    before = {t: dict(d["cells"]) for t, d in book.tabs.items()}
    assert run(book, *ARMED) == 0
    assert [(t, [q["repeatCell"]["range"]["startColumnIndex"] for q in r]) for t, r in book.writes] == [("Global_Markets", [0]), ("_Log", [2]), ("Owner's news", [0])]
    assert before == {t: d["cells"] for t, d in book.tabs.items()}
    said = capsys.readouterr().out
    assert "written: 3 column(s) of 3 tab(s); read again: 0 column(s) still show a made link" in said and "::error::" not in said
    writes = len(book.writes)
    assert run(book, *ARMED) == 0 and len(book.writes) == writes               # a second run finds nothing to do


def test_l3_a_tab_that_refuses_is_named_and_does_not_stop_the_others(capsys, armed):
    book = workbook(refuse=["Global_Markets"])
    assert run(book, *ARMED) == 1
    said = capsys.readouterr().out
    assert [t for t, _ in book.writes] == ["_Log", "Owner's news"] and "::error::not done: Global_Markets (RuntimeError)" in said and "protected" not in said


def test_l3_a_column_that_still_shows_links_is_a_failure(capsys, armed):
    book = workbook(deaf=["_Log"])
    assert run(book, *ARMED) == 1
    said = capsys.readouterr().out
    assert "read again: 1 column(s) still show a made link" in said and "::error::not done: _Log (column C still shows links)" in said


# ------------------------------------------------------------------------------------------------------------------ L4 the gates, the tabs, the way back
@pytest.mark.parametrize("argv, env, missing", [
    (["--apply"], "1", "--confirm PLAIN"), (["--apply", "--confirm", "plain"], "1", "--confirm PLAIN"), (ARMED, "0", "env TFB_PLAIN_LINKS_APPLY=1"), (ARMED, None, "env TFB_PLAIN_LINKS_APPLY=1"),
    (["--undo", "--confirm", "PLAIN"], "1", "--apply")])
def test_l4_a_missing_gate_refuses_before_the_workbook_is_read(argv, env, missing, capsys, monkeypatch):
    monkeypatch.delenv("TFB_PLAIN_LINKS_APPLY", raising=False)
    if env is not None:
        monkeypatch.setenv("TFB_PLAIN_LINKS_APPLY", env)
    book = workbook()
    assert run(book, *argv) == 2 and not book.reads and not book.writes and missing in capsys.readouterr().out


def test_l4_one_tab_first_and_a_tab_left_out(armed, capsys):
    book = workbook()
    assert run(book, *ARMED, "--only", "_Log") == 0 and [t for t, _ in book.writes] == ["_Log"] and all(r.startswith("'_Log'!") for x in book.reads for r in x)
    book = workbook()
    assert run(book, *ARMED, "--exclude", "_Log, Global_Markets") == 0 and [t for t, _ in book.writes] == ["Owner's news"]
    book = workbook()
    assert run(book, "--only", "_Lgo") == 2 and not book.reads and "no such tab: _Lgo" in capsys.readouterr().out


def test_l4_undo_gives_every_column_back_but_the_plans_own(armed, capsys):
    book = workbook()
    assert run(book, *ARMED) == 0 and len(book.plain) == 4
    assert run(book, *ARMED, "--undo") == 0 and book.plain == {("Today_Action_Plan", 0)}
    assert "the field was taken off in 4 tab(s)" in capsys.readouterr().out
    book = workbook(refuse=["Empty"])
    assert run(book, *ARMED, "--undo") == 1 and "not in: Empty (RuntimeError)" in capsys.readouterr().out


def test_l4_the_pages_that_set_the_field_themselves():
    src = (ROOT / "scripts" / "today_action_plan.py").read_text(encoding="utf-8")
    assert '"hyperlinkDisplayType": "PLAIN_TEXT"' in src and pl.OWN_FORMAT == ("Today_Action_Plan", "Today_Action_Plan_Preview")
    assert all('"%s"' % t in src for t in pl.OWN_FORMAT)


# ------------------------------------------------------------------------------------------------------------------ L5 random workbooks
def test_l5_random_workbooks_end_without_a_made_link_and_keep_every_written_one(armed):
    rnd, seen = random.Random(26122026), 0
    for case in range(150):
        tabs = {}
        for k in range(rnd.randint(1, 5)):
            rows, cols, cells = rnd.choice([3, 40, 790]), rnd.choice([1, 4, 27]), {}
            for _ in range(rnd.randint(0, 60)):
                at = (rnd.randint(1, rows), rnd.randrange(cols))
                cells[at] = rnd.choice(["QQ%d.US" % rnd.randint(1, 99), "%d.SR" % rnd.randint(1000, 9999), "a word", "12.5", "QQL.L", ("a headline", "https://news.example/%d" % rnd.randint(1, 9))])
            tabs["t%d_%d" % (case, k)] = {"rows": rows, "cols": cols, "cells": cells}
        book = Book(tabs)
        written = lambda t, c: any(isinstance(v, tuple) for (r, col), v in tabs[t]["cells"].items() if col == c)  # noqa: E731
        made_ = lambda t, c: any(isinstance(v, str) and ADDRESS.match(v) for (r, col), v in tabs[t]["cells"].items() if col == c)  # noqa: E731
        assert run(book, *ARMED) == 0
        for t, d in tabs.items():
            for c in range(d["cols"]):
                assert ((t, c) in book.plain) == (made_(t, c) and not written(t, c)), (t, c)
                seen += (t, c) in book.plain
    assert seen > 200


# ------------------------------------------------------------------------------------------------------------------ L6 the workflow, and what the script can do
def test_l6_by_hand_only_and_no_input_reaches_the_shell_but_by_env():
    import yaml
    path = ROOT / ".github" / "workflows" / "plain_symbol_links.yml"
    wf = yaml.safe_load(path.read_text(encoding="utf-8"))
    on = wf[True] if True in wf else wf["on"]
    assert list(on) == ["workflow_dispatch"] and wf["permissions"] == {"contents": "read", "actions": "read"}
    assert {k: v["default"] for k, v in on["workflow_dispatch"]["inputs"].items()} == {"apply": "false", "confirm": "", "only": "", "exclude": "", "undo": "false"}
    assert wf["concurrency"] == {"group": "tfb-plain-symbol-links", "cancel-in-progress": False}
    steps = wf["jobs"]["plain-symbol-links"]["steps"]
    names = [s.get("name") for s in steps]
    guard, step = steps[names.index("Refuse to write while a production write is in flight")], steps[names.index("Report or set")]
    assert names.index("Refuse to write while a production write is in flight") < names.index("Report or set") == len(names) - 1
    grid = yaml.safe_load((ROOT / ".github" / "workflows" / "grid_trim.yml").read_text(encoding="utf-8"))["jobs"]["grid-trim"]["steps"]
    lines = lambda s: [x for x in s["run"].splitlines() if "curl" in x or "jq" in x or "for WF" in x or "exit" in x or "GITHUB_API_URL" in x or "[[" in x]  # noqa: E731
    assert guard["if"] == "${{ inputs.apply == 'true' }}" and lines(guard) == lines(next(s for s in grid if s.get("name", "").startswith("Refuse to trim")))
    assert "if" not in step and "${{" not in step["run"] and 'python scripts/plain_symbol_links.py "${ARGS[@]}"' in step["run"]
    assert step["env"]["TFB_PLAIN_LINKS_APPLY"] == "${{ inputs.apply == 'true' && '1' || '0' }}"


def test_l6_the_script_has_no_way_to_write_a_value():
    src = (ROOT / "scripts" / "plain_symbol_links.py").read_text(encoding="utf-8")
    assert pl.__version__ == "1.0.0" and src.count("batch_update(") == 1 and src.count('"repeatCell"') == 1
    for word in ("updateCells", "userEnteredValue", "values_update", "values_append", "append_row", "update_acell", "deleteSheet", "deleteDimension", "add_worksheet", "values_clear"):
        assert word not in src, word
    prints = [n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "print"]
    assert len(prints) == 1                                                    # one way out, and the tests above read what goes there
    assert '("plain_symbol_links", "1.0.0", "plain symbol links")' in (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
