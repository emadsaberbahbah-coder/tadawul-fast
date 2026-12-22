"""scripts/plan_publication.py 1.0.0 and daily_plan 1.37.0 [PUBLICATION]: one record of what a publication of the plan was made of.
Invented symbols only."""
from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path

import pytest

from scripts import daily_plan as dp
from scripts import plan_publication as pp
from tests.test_daily_plan import CAL, NOW, SRC, Sheet, _env, board, book, qrow  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
QUAL = [qrow(1, "QQA.US", "Technology", 34.7, ""), qrow(2, "QQB.US", "Energy", 24.3, "")]
ROWS = [SRC[0] + ["Last Updated (UTC)"], ["QQA.US", "QQA", "USD", "Technology", "51.82", "", "2026-11-10 07:00:00"], ["QQB.US", "QQB", "USD", "Energy", "25.00", "", ""]]


def tabs(qual=QUAL, **over):
    return book(Top_10_Investments=Sheet(board(qual=qual)), Global_Markets=Sheet(ROWS), Calendar_Events=Sheet([CAL[0], ["QQA.US", "2026-12-24", 44, "", ""]]),
                _Portfolio_CostBasis=Sheet([["Symbol", "Ccy", "Status", "Buy Date", "Sell Date", "Market Value SAR"]]), **over)


def run(b, now=NOW, on="on", monkeypatch=None):
    if on:
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", on)
    return dp.run_once(False, book=b, now=now)[0]


def record(b):
    return pp.read(b.tabs[pp.TAB].values) if pp.TAB in b.tabs else None


def test_b1_the_cut_is_recorded_once_and_the_rows_are_the_ledgers(monkeypatch):
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("TFB_ANY_TOKEN", "never")
    b = tabs()
    assert run(b, monkeypatch=monkeypatch) == 0
    one, day = record(b), NOW.astimezone(dp.RIYADH).date().isoformat()
    assert one["cut"]["state"] == "cut" and one["cut"]["commit"] == "c0ffee" and one["cut"]["quality"] == "VERIFIED" and one["cut"]["render"]
    assert one["cut"]["settings"]["TFB_PLAN_PICKS"] == "2" and "TFB_ANY_TOKEN" not in json.dumps(one) and None not in one["cut"]["files"].values()
    assert one["cut"]["names"]["QQA.US"]["quote_at"] == "2026-11-10T07:00:00Z" and one["cut"]["names"]["QQB.US"]["quote_at"] is None and one["cut"]["names"]["QQA.US"]["earn_days"] == 44
    assert pp.matches(one, b.tabs["_Daily_Plan"].values, day) == "" and one["status"]["rows"] == 2
    monkeypatch.setenv("TFB_PLAN_PICKS", "1")
    monkeypatch.setenv("GITHUB_SHA", "later")
    assert run(b, NOW + dt.timedelta(hours=1), monkeypatch=monkeypatch) == 0
    two = record(b)
    assert two["cut"] == one["cut"] and two["status"]["at"] != one["status"]["at"] and pp.matches(two, b.tabs["_Daily_Plan"].values, day) == ""


def test_b2_any_change_of_a_row_shows_and_the_note_column_does_not(monkeypatch):
    b, day = tabs(), NOW.astimezone(dp.RIYADH).date().isoformat()
    run(b, monkeypatch=monkeypatch)
    one, rows = record(b), b.tabs["_Daily_Plan"].values
    for c in range(pp.COLUMNS):
        changed = [list(r) for r in rows]
        changed[1] = (changed[1] + [""] * 29)[:29]
        changed[1][c] = str(changed[1][c]) + "1" if c else "2026-11-09"
        assert pp.matches(one, changed, day) != "", c
    noted = [list(r) + [""] * (29 - len(r)) for r in rows]
    noted[1][28] = "bought"
    assert pp.matches(one, noted, day) == "" and pp.matches(one, rows[:1] + rows[:0:-1], day) != "" and pp.matches(one, rows[:2], day) != ""
    assert "another day" in pp.matches(one, rows, "2026-11-11") and "missing" in pp.matches(None, rows, day)


def test_b3_a_day_without_a_name_and_a_day_not_cut(monkeypatch):
    day = NOW.astimezone(dp.RIYADH).date().isoformat()
    b = tabs(qual=[])
    run(b, monkeypatch=monkeypatch)
    assert record(b)["cut"]["state"] == "empty" and pp.matches(record(b), b.tabs["_Daily_Plan"].values, day) == "" and record(b)["status"]["rows"] == 0
    early = tabs()
    run(early, NOW.replace(hour=1), monkeypatch=monkeypatch)
    assert record(early)["cut"] is None and "without a record" in pp.matches(record(early), early.tabs["_Daily_Plan"].values, day)
    lost = board(qual=[])
    lost = [r for r in lost if not str((r or [""])[0]).startswith("ALL QUALIFIED")]
    b = book(Top_10_Investments=Sheet(lost), Global_Markets=Sheet(ROWS))
    run(b, monkeypatch=monkeypatch)
    assert record(b)["cut"] is None                                          # the table is not there: nothing is known of its names


def test_b4_a_day_cut_before_the_record_existed_keeps_none(monkeypatch):
    b = tabs()
    run(b, on="", monkeypatch=monkeypatch)
    assert pp.TAB not in b.tabs                                              # off in the code
    run(b, NOW + dt.timedelta(hours=1), monkeypatch=monkeypatch)
    assert record(b)["cut"] is None and record(b)["status"]["rows"] == 2


def test_b5_a_fault_changes_nothing(monkeypatch, capsys):
    plain, b = tabs(), tabs()
    run(plain, on="", monkeypatch=monkeypatch)
    monkeypatch.setattr(pp, "cells", lambda _r: (_ for _ in ()).throw(RuntimeError("x")))
    assert run(b, monkeypatch=monkeypatch) == 0 and "publication record not written: RuntimeError" in capsys.readouterr().out
    assert b.tabs["_Daily_Plan"].values == plain.tabs["_Daily_Plan"].values and b.tabs["Daily_Plan"].values == plain.tabs["Daily_Plan"].values


def test_b6_the_cells_hold_a_long_record_and_refuse_a_torn_one():
    rec = {"format": "1", "plan_date": "2027-01-04", "cut": {"x": "س" * 100000}, "status": {}}
    grid = pp.cells(rec)
    assert len(grid) == 4 and all(len(r[1]) <= pp.CELL_MAX for r in grid[1:]) and pp.read(grid) == rec
    for bad in (grid[:-1], [grid[0], grid[2], grid[1], grid[3]], [], [[""]], [["x"] + grid[0][1:]] + grid[1:], [grid[0][:2] + ["no"] + grid[0][3:]] + grid[1:]):
        assert pp.read(bad) is None
    assert pp.read(pp.cells(dict(rec, format="0"))) is None


@pytest.mark.parametrize("name,kept", [("TFB_PLAN_PICKS", True), ("TFB_BQ_DATASET", True), ("TFB_MAIL_TO", False), ("TFB_X_TOKEN", False), ("TFB_PRODUCER_RECEIPT_KEY", False),
                                       ("TFB_IBKR_CAPTURE_FOLDER_ID", False), ("GITHUB_TOKEN", False)])
def test_b7_no_secret_and_no_address_among_the_settings(name, kept):
    assert (name in pp.settings({name: "v"})) is kept


def test_b8_pins_and_ci():
    assert pp.__version__ == "1.0.0" and dp.__version__ == "1.37.0" and "[PUBLICATION]" in dp.__doc__
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_publication.py" in ci and re.search(r"TFB_PLAN_PUBLICATION: .*'on'", (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
