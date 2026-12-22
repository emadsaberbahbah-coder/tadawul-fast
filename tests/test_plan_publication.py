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
    was = one["cut"]["sizing"]["names"]
    assert was["QQA.US"]["quote_at"] == "2026-11-10T07:00:00Z" and was["QQB.US"]["quote_at"] is None and was["QQA.US"]["earn_days"] == 44
    assert one["cut"]["board"] == {"titles": 1, "declared": 2, "header": True, "read": 2, "whole": True} and one["cut"]["sizing"]["cash"]["sar"] > 0 and one["cut"]["cut_before"] is None
    assert [(x["Symbol"], x["Kind"], x["Status"]) for x in pp.originals(one["cut"])] == [("QQA.US", "PICK", ""), ("QQB.US", "PICK", "")]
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
    assert record(early)["cut"] is None and "not cut yet" in pp.matches(record(early), early.tabs["_Daily_Plan"].values, day)
    lost = board(qual=[])
    lost = [r for r in lost if not str((r or [""])[0]).startswith("ALL QUALIFIED")]
    b = book(Top_10_Investments=Sheet(lost), Global_Markets=Sheet(ROWS))
    run(b, monkeypatch=monkeypatch)
    assert record(b)["cut"]["board"]["whole"] is False and "not whole" in pp.matches(record(b), b.tabs["_Daily_Plan"].values, day)       # the table is not there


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


def again(b, hours, monkeypatch):
    return run(b, NOW + dt.timedelta(hours=hours), monkeypatch=monkeypatch)


def column(b, name):
    return b.tabs["_Daily_Plan"].values[0].index(name)


def test_b9_a_later_run_cannot_vouch_for_a_changed_recommendation(monkeypatch):
    """ChatGPT P1-1: 21 shares became 999, a purchase was taken out, ten minutes later the record vouched for both."""
    day = NOW.astimezone(dp.RIYADH).date().isoformat()

    def changed(edit):
        b = tabs()
        run(b, monkeypatch=monkeypatch)
        assert pp.matches(record(b), b.tabs["_Daily_Plan"].values, day) == ""
        edit(b, b.tabs["_Daily_Plan"].values)
        again(b, 0.2, monkeypatch)
        return pp.matches(record(b), b.tabs["_Daily_Plan"].values, day)

    def put(name, v, n=1):
        return lambda b, rows: rows[n].__setitem__(column(b, name), v)
    assert changed(lambda b, rows: None) == ""
    for name, v in (("Qty", 999), ("Rank", 9), ("Stop", 1.0), ("Zone High", 99.0), ("Symbol", "QQZ.US"), ("Labels", "x"), ("Kind", "PIPELINE"), ("Entry", 1.0), ("Score", 1)):
        assert changed(put(name, v)) == "the plan's rows are not as they were first cut", name
    assert changed(lambda b, rows: rows.pop()) == "the plan's rows are not as they were first cut"
    assert changed(lambda b, rows: rows.append(rows.pop(1))) == "the plan's rows are not as they were first cut"

    def swap(b, rows):
        q, k = column(b, "Qty"), column(b, "Rank")
        rows[0][q], rows[0][k] = rows[0][k], rows[0][q]
    assert changed(swap) != ""


def test_b9_a_status_may_change(monkeypatch):
    b, day = tabs(), NOW.astimezone(dp.RIYADH).date().isoformat()
    run(b, monkeypatch=monkeypatch)
    b.tabs["Global_Markets"].values[1][4] = "10.00"                          # under the stop: withdrawn
    again(b, 0.2, monkeypatch)
    rows = b.tabs["_Daily_Plan"].values
    assert rows[1][column(b, "Status")] == "INVALIDATED" and pp.matches(record(b), rows, day) == ""


@pytest.mark.parametrize("damage", ["header", "first symbol", "second symbol", "no count", "two titles", "count"])
def test_b10_a_damaged_table_is_no_decision(damage, monkeypatch):
    """ChatGPT P1-2."""
    grid = board(qual=QUAL)
    at = next(n for n, r in enumerate(grid) if str((r or [""])[0]).startswith("ALL QUALIFIED"))
    if damage == "header":
        grid.pop(at + 1)
    elif damage.endswith("symbol"):
        row = at + (2 if damage.startswith("first") else 3)
        grid[row] = [grid[row][0], ""] + list(grid[row][2:])
    elif damage == "no count":
        grid[at] = ["ALL QUALIFIED"]
    elif damage == "count":
        grid[at] = ["ALL QUALIFIED (3)"]
    else:
        grid.append(["ALL QUALIFIED (0)"])
    b = book(Top_10_Investments=Sheet(grid), Global_Markets=Sheet(ROWS), Calendar_Events=Sheet(CAL), _Portfolio_CostBasis=Sheet([["Symbol", "Ccy", "Status", "Buy Date", "Sell Date", "Market Value SAR"]]))
    run(b, monkeypatch=monkeypatch)
    assert pp.matches(record(b), b.tabs["_Daily_Plan"].values, NOW.astimezone(dp.RIYADH).date().isoformat()) == "the main page's table was not whole at the cut"


def test_b11_the_sizing_is_kept_from_before_the_live_prices(monkeypatch):
    """ChatGPT P1-4: sized on 51.82 of 07:00, and both snapshots held the price of the refresh."""
    from scripts import exit_plan
    late = NOW - dt.timedelta(minutes=1)
    monkeypatch.setattr(exit_plan, "live_quote", lambda _s: (52.02, late))
    monkeypatch.setenv("TFB_PLAN_LIVE_PRICE", "on")
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    one = record(b)
    assert (one["cut"]["sizing"]["names"]["QQA.US"]["price"], one["cut"]["sizing"]["names"]["QQA.US"]["quote_at"]) == (51.82, "2026-11-10T07:00:00Z")
    assert (one["status"]["names"]["QQA.US"]["price"], one["status"]["names"]["QQA.US"]["quote_at"]) == (52.02, pp.stamp(late))


def test_b12_a_day_cut_twice_says_so_and_an_empty_day_may_still_be_cut(monkeypatch):
    b, day = tabs(), NOW.astimezone(dp.RIYADH).date().isoformat()
    run(b, monkeypatch=monkeypatch)
    b.tabs["_Daily_Plan"].values = []                                        # the ledger is lost: the plan is cut again
    again(b, 0.2, monkeypatch)
    assert record(b)["cut"]["cut_before"] and pp.matches(record(b), b.tabs["_Daily_Plan"].values, day) == "the day was cut more than once"
    b = tabs(qual=[])
    run(b, monkeypatch=monkeypatch)
    b.tabs["Top_10_Investments"] = Sheet(board(qual=QUAL))
    again(b, 0.2, monkeypatch)
    assert pp.matches(record(b), b.tabs["_Daily_Plan"].values, day) == "" and record(b)["cut"]["state"] == "cut"


@pytest.mark.parametrize("a,b", [(20, "20"), (20.0, "20"), ("1,234.50", 1234.5), (51.8, "51.80"), ("", None), (" x ", "x"), ("0.50", 0.5)])
def test_b13_a_cell_and_what_the_workbook_gives_back_are_one(a, b):
    assert pp.plain(a) == pp.plain(b)
    assert pp.plain("2026-11-10") == "2026-11-10" and pp.plain(20) != pp.plain(21) and pp.plain("-") == "-"
