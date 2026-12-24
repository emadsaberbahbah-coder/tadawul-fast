"""run_calendar_sync 1.3.5: the columns H to J of the calendar's tab belong to its run, also while it fills A to G alone. Invented symbols.

ChatGPT's last review of #1359 (25541bd9), P2: "With TFB_CAL_LAST_REPORT=off, a handwritten note in H, I or J survives the A-G update.
The sync returns zero and preserves the earnings date, but plan_publication.proved() subsequently reports that one cell differs from what
the run wrote. No new producer record is established ... Treat A-J as reserved for the calendar producer. Add a range-preserving
worksheet test and a clear operator warning. Keep the existing evidence check. Do not silently erase handwritten notes to obtain a
matching proof."
"""
import datetime as dt
import re
from pathlib import Path

import pytest

from scripts import plan_publication as pp
from scripts import run_calendar_sync as sync
from tests import test_calendar_request_outcomes as cal
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: F401 - the environment and the clock of those tests

ROOT = Path(__file__).resolve().parents[1]
_A1 = re.compile(r"([A-Z])(\d+):([A-Z])(\d*)")


def keep_to_the_range(monkeypatch, width):
    """The calendar's tab as Google Sheets has it: a read gives the range that was asked, an update touches the cells of its range alone."""
    init = cal.CalBook.__init__

    def made(self, *args, **kw):
        init(self, *args, **kw)
        ws = self.tabs["Calendar_Events"]
        ws.col_count = width

        def get(q):
            a, _n, b, _m = _A1.fullmatch(q).groups()
            return [list(r)[ord(a) - 65: ord(b) - 64] for r in ws.values]

        def update(values, range_name, value_input_option):
            _a, _n, b, last = _A1.fullmatch(range_name).groups()
            cols, grid = ord(b) - 64, [list(r) + [""] * (width - len(r)) for r in ws.values]
            grid += [[""] * width for _ in range(int(last) - len(grid))]
            for r, new in enumerate(values):
                grid[r][:cols] = [("" if c is None else c) for c in new[:cols]]
            ws.values, ws.writes = grid, ws.writes + 1
        ws.get, ws.update = get, update
        self.kept = ws
        made.last = ws
    monkeypatch.setattr(cal.CalBook, "__init__", made)
    return made


def two_days(monkeypatch, tmp_path, capsys, width, notes, lane="off"):
    """The calendar of the 9th, a person's notes in it, and the run of the 10th: (its exit code, the tab, what it said, what the proof says)."""
    cal.as_the_workflow_asks(monkeypatch)
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", "off")
    names = ("QQA.US", "QQB.US")
    first = cal.runs(monkeypatch, (names, dict(respond=cal.each({"QQA.US": "2026-11-12", "QQB.US": "2026-12-24"}), day=cal.NINTH, today=cal.NINTH)))
    page = [list(r) + [""] * (width - len(r)) for r in first]
    for (row, col), word in notes.items():
        page[row][col] = word
    proof = tmp_path / "producer_page.json"
    monkeypatch.setenv(pp.PROOF, str(proof))
    monkeypatch.setenv("TFB_CAL_LAST_REPORT", lane)
    monkeypatch.setattr(cal.cp, "fetch_last_earnings_sync", lambda *a: {})
    made = keep_to_the_range(monkeypatch, width)
    capsys.readouterr()
    code, _grid, writes = cal.synced(monkeypatch, cal.each({"QQA.US": "2026-11-12", "QQB.US": "2026-12-24"}), main=names, held_=(), calendar=page, run_of=cal.ran(first, names), day=cal.TODAY, today=cal.TODAY)
    said, tab = capsys.readouterr().err, made.last.values
    assert (code, writes) == (0, 1), said
    return tab, said, pp.proved("calendar_sync", [r[:10] for r in tab], str(proof))


@pytest.mark.parametrize("width", [8, 9, 10, 12])
def test_a_note_in_a_reserved_column_is_named_and_not_erased(monkeypatch, tmp_path, capsys, width):
    last = min(width, 10) - 1
    tab, said, proof = two_days(monkeypatch, tmp_path, capsys, width, {(1, 7): "ask the desk", (2, last): "me too"})
    cells = ["H2", "%s3" % "ABCDEFGHIJ"[last]]
    assert "WARN: 2 cell(s) of Calendar_Events in the columns H to J hold text that this run did not write and does not erase (%s)" % ", ".join(cells) in said
    assert "NO record of this run is left" in said and "Clear those cells by hand and run it again" in said and "ask the desk" not in said      # the cells by their names, never what they say
    assert tab[1][7] == "ask the desk" and tab[2][last] == "me too"            # nothing of a person's is erased
    assert [r[:2] for r in tab[1:3]] == [["QQA.US", "2026-11-12"], ["QQB.US", "2026-12-24"]]
    assert proof == "2 cell(s) of the page are not as this run wrote them"     # ... and the check of the evidence is as it was


@pytest.mark.parametrize("width,notes", [(7, {}), (10, {}), (12, {(1, 10): "in column K"}), (10, {(1, 8): "   "})])
def test_a_page_without_one_is_proven_and_nothing_is_said(monkeypatch, tmp_path, capsys, width, notes):
    _tab, said, proof = two_days(monkeypatch, tmp_path, capsys, width, notes)
    assert "hold text that this run did not write" not in said and proof == ""


def test_the_lane_on_writes_over_them_and_the_header_it_left_is_cleared(monkeypatch, tmp_path, capsys):
    """With the lane on the run fills A to J itself; the columns that an earlier ON run left are cleared by the run, as before: neither is a note."""
    _tab, said, proof = two_days(monkeypatch, tmp_path, capsys, 10, {(1, 7): "ask the desk"}, lane="on")
    assert "hold text that this run did not write" not in said and proof == ""
    old = {(0, 7 + n): h for n, h in enumerate(sync.LAST_REPORT_HEADERS)}
    tab, said, proof = two_days(monkeypatch, tmp_path, capsys, 10, {**old, (1, 7): "2026-10-01"})
    assert "clearing H:J left by an earlier ON run" in said and "hold text that this run did not write" not in said and proof == "" and tab[1][7] == ""


def test_the_cells_are_named_as_the_sheet_names_them():
    wide = [["Symbol"] + [""] * 9, [""] * 7 + ["x", None, 0], ["a"] * 12, ["short"]]
    assert sync.reserved_cells(wide) == ["H2", "J2", "H3", "I3", "J3"] and sync.reserved_cells(None) == [] and sync.reserved_cells([]) == []


def test_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    assert '("run_calendar_sync", "%s", ' % sync.__version__ in pins and "tests/test_calendar_reserved_columns.py" in ci and dt.date(2026, 12, 24)
