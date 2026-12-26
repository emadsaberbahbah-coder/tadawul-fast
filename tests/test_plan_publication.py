"""scripts/plan_publication.py 1.0.0 and daily_plan 1.37.0 [PUBLICATION]: one record of what a publication of the plan was made of.
(1.1.0 and 1.38.0, what the rules of a cut rested on: tests/test_selection_evidence.py.)
Invented symbols only."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
from pathlib import Path

import pytest

from scripts import daily_plan as dp
from scripts import decision_receipt as dr
from scripts import plan_publication as pp
from tests.test_daily_plan import CAL, NOW, SRC, Sheet, _env, board, book, qrow  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
QUAL = [qrow(1, "QQA.US", "Technology", 34.7, ""), qrow(2, "QQB.US", "Energy", 24.3, "")]
MORE = [c for c in pp.TABLES["Global_Markets"] if c not in (*SRC[0], "Last Updated (UTC)")]
ROWS = [SRC[0] + ["Last Updated (UTC)"] + MORE, ["QQA.US", "QQA", "USD", "Technology", "51.82", "", "2026-11-10 07:00:00"], ["QQB.US", "QQB", "USD", "Energy", "25.00", "", ""]]
LEADERS = [ROWS[0], ["ZQZ.US", "ZQZ", "USD", "Energy", "9.00", "", "2026-11-10 07:00:00"]]
CAL_HEAD = CAL[0] + ["Updated At (Riyadh)", "Source"]                      # 1.1.0: the calendar says whether its provider answered
ANSWERED = "eodhd via calendar_provider v1.5.0 [earnings: answered at 2026-11-09 15:16]"      # run_calendar_sync 1.3.4: each row says how and when its own request went
NO_DATE = "eodhd via calendar_provider v1.5.0 [events unknown:earnings/ex-div] [earnings: answered at 2026-11-09 15:16]"      # asked, and nothing is scheduled


def div_said(names, paid=None):
    """The dividend part of a calendar run's record (run_calendar_sync 1.3.6): each of `names` was asked about and answered. paid: {SYMBOL: [ex-date, amount, currency]}."""
    return {"answered": sorted(set(names)), "unread": {}, "never": {}, "known": {s: [list(x)] for s, x in (paid or {}).items()}, "tab": True}


RAN = "ab" * 16                                                               # the name that a run of the calendar gave itself (run_calendar_sync 1.3.7)


def marked(tabs_):
    """The book's tabs with the mark of the run whose record they hold (pp.ATTEMPT_TAB): the last run that asked the provider is the one on record. A
    record that a test made without a name gets one; a tab of marks that the test brings is its own."""
    rec = tabs_.get(pp.producer_tab("calendar_sync"))
    said = pp.read_producer(rec.values, "calendar_sync") if rec is not None and pp.ATTEMPT_TAB not in tabs_ else None
    if said is None or pp.when_utc(said.get("at")) is None:
        return tabs_
    if not said.get("attempt"):
        text = json.dumps(dict(said, attempt=RAN), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        rec.values = [["Producer run", "calendar_sync", hashlib.sha256(text.encode("utf-8")).hexdigest()], [text, "", ""]]
    return dict(tabs_, **{pp.ATTEMPT_TAB: Sheet(pp.attempt_cells(pp.when_utc(said["at"]), said.get("run_id"), said.get("attempt") or RAN))})


def tabs(qual=QUAL, paid=None, **over):
    """paid: the dividends that the calendar's run has on its record - {SYMBOL: [ex-date, amount, currency]} (run_calendar_sync 1.3.6)."""
    over = dict({"Market_Leaders": Sheet(LEADERS), "Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"])]), "Global_Markets": Sheet(ROWS)}, **over)
    asked = [[q[1], "", "", "", "", "", NO_DATE] for q in qual if q[1] != "QQA.US"]      # 1.38.0: a name the calendar was never asked about is not bought
    cal = [CAL_HEAD, ["QQA.US", "2026-12-24", 44, "", "", "2026-11-09 15:16", ANSWERED], *asked]
    if "Calendar_Events" not in over:                                      # 1.38.0: and a calendar page counts as the one its run wrote (the run's own record of it)
        over.setdefault(pp.producer_tab("calendar_sync"), Sheet(pp.producer_record(
            "calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, NOW - dt.timedelta(hours=18, minutes=43), cal,
            {"harvest": {"at": "2026-11-09 15:16", "pages": {"Top_10_Investments": len(qual)}, "symbols": len(qual), "keys": "ab" * 32, "reports": True, "dividends": div_said([q[1] for q in qual], paid)}})))
    return book(**marked(dict({"Top_10_Investments": Sheet(board(qual=qual)), "Calendar_Events": Sheet(cal), "_Portfolio_CostBasis": Sheet([list(pp.TABLES["_Portfolio_CostBasis"])])}, **over)))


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
    assert one["cut"]["sources"] == {"primary": {"titles": 1, "declared": 2, "header": True, "ranked": 2, "read": 2, "whole": True}, "rebound_list": {"mode": "off"}} and one["cut"]["sizing"]["cash"]["sar"] > 0 and one["broken"] == ""
    assert [(x["Symbol"], x["Kind"], x["Status"]) for x in pp.originals(one["cut"])] == [("QQA.US", "PICK", ""), ("QQB.US", "PICK", "")]
    assert pp.matches(one, b.tabs["_Daily_Plan"].values, day) == "" and one["status"]["rows"] == 2
    monkeypatch.setenv("TFB_PLAN_PICKS", "1")
    monkeypatch.setenv("GITHUB_SHA", "later")
    assert run(b, NOW + dt.timedelta(hours=1), monkeypatch=monkeypatch) == 0
    two = record(b)
    assert [x["settings_sha256"] == two["looks"][0]["settings_sha256"] for x in two["looks"]] == [True, False]                                    # the other setting is seen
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
    assert "not whole" in pp.source_faults(record(b))["primary"]             # the table is not there


def test_b4_a_day_cut_before_the_record_existed_keeps_none(monkeypatch):
    b = tabs()
    run(b, on="", monkeypatch=monkeypatch)
    assert pp.TAB not in b.tabs                                              # off in the code
    run(b, NOW + dt.timedelta(hours=1), monkeypatch=monkeypatch)
    assert record(b)["cut"] is None and record(b)["status"]["rows"] == 2


def test_b5_a_fault_changes_nothing(monkeypatch, capsys):
    plain, b = tabs(), tabs()
    run(plain, monkeypatch=monkeypatch)                                       # 1.38.0: with the record on, a name is also held to its evidence - the plan to compare with is that one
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
    assert pp.__version__ == "1.1.2" and dp.__version__ == "1.40.1" and "[PUBLICATION]" in dp.__doc__
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_publication.py" in ci and re.search(r"TFB_PLAN_PUBLICATION: .*'on'", (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))


def again(b, hours, monkeypatch):
    return run(b, NOW + dt.timedelta(hours=hours), monkeypatch=monkeypatch)


def column(b, name):
    return b.tabs["_Daily_Plan"].values[0].index(name)


DAYS = NOW.astimezone(dp.RIYADH).date().isoformat()


def state(b):
    return pp.matches(record(b), b.tabs["_Daily_Plan"].values, DAYS)


@pytest.mark.parametrize("name,v", [("Qty", 999), ("Qty", "21.000000001"), ("Rank", 9), ("Stop", 1.0), ("Zone High", 99.0), ("Symbol", "QQZ.US"), ("Labels", "x"), ("Kind", "PIPELINE"),
                                    ("Entry", 1.0), ("Score", 1), ("Status", "INVALIDATED"), ("Status", "EXECUTED"), ("Status", "WAIT"), ("Last Price", 1.0), ("Status Reason", "x")])
def test_b9_the_next_look_does_not_vouch_for_a_change_and_the_day_stays_broken(name, v, monkeypatch):
    """ChatGPT P1-1 of 3809db5c, P1-3 and P1-4 of 1df5c93c: a changed quantity, a changed status were vouched for ten minutes later."""
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    assert state(b) == ""
    rows = b.tabs["_Daily_Plan"].values
    was = rows[1][column(b, name)]
    rows[1][column(b, name)] = v
    assert state(b) != ""
    again(b, 0.2, monkeypatch)
    assert state(b) == "the day's rows were changed between two looks"
    b.tabs["_Daily_Plan"].values[1][column(b, name)] = was
    again(b, 0.4, monkeypatch)
    assert state(b) == "the day's rows were changed between two looks"       # for good


@pytest.mark.parametrize("edit", ["a row less", "another order", "swapped columns", "all rows gone"])
def test_b9_rows_and_columns(edit, monkeypatch):
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    rows = b.tabs["_Daily_Plan"].values
    if edit == "a row less":
        rows.pop()
    elif edit == "another order":
        rows.append(rows.pop(1))
    elif edit == "swapped columns":
        q, k = column(b, "Qty"), column(b, "Rank")
        rows[0][q], rows[0][k] = rows[0][k], rows[0][q]
    else:
        del rows[1:]
    assert state(b) != ""
    again(b, 0.2, monkeypatch)
    assert state(b) != "" and record(b)["broken"]


def test_b9_a_cut_that_is_lost_while_the_page_cannot_be_read_stays_lost(monkeypatch):
    """ChatGPT P1-2 of 1df5c93c: cut at 12:00, rows gone and the board unreadable at 12:05, the board back at 12:10: a second cut read as the first."""
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    one, whole = record(b), b.tabs["Top_10_Investments"]
    del b.tabs["_Daily_Plan"].values[1:]
    b.tabs["Top_10_Investments"] = Sheet([["nothing"]])
    again(b, 0.1, monkeypatch)
    assert record(b)["broken"] and record(b)["cut"] == one["cut"]
    b.tabs["Top_10_Investments"] = whole
    again(b, 0.2, monkeypatch)
    assert record(b)["broken"] and record(b)["cut"] == one["cut"] and state(b) != "" and len(record(b)["looks"]) == 3
    torn = b.tabs[pp.TAB].values
    torn[1][1] = torn[1][1][:-5]
    again(b, 0.3, monkeypatch)
    assert record(b)["broken"] == "an earlier record of the day is torn" and state(b) != ""


def test_b9_a_status_may_change_and_is_kept_with_its_evidence(monkeypatch):
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    b.tabs["Global_Markets"].values[1][4] = "10.00"                          # under the stop: withdrawn
    again(b, 0.2, monkeypatch)
    rows, moves = b.tabs["_Daily_Plan"].values, record(b)["transitions"]
    assert rows[1][column(b, "Status")] == "INVALIDATED" and state(b) == ""
    last = [m for m in moves if m["symbol"] == "QQA.US"][-1]
    assert (last["to"], last["price"], last["at"]) == ("INVALIDATED", 10.0, pp.stamp(NOW + dt.timedelta(hours=0.2))) and last["from"] == "OPEN" and "stop" in last["why"]
    b.tabs[pp.TAB].values = pp.cells(dict(record(b), transitions=moves[:-1]))
    assert state(b) == "a status of the ledger is not the one that the record's looks gave it"


@pytest.mark.parametrize("damage", ["header", "first symbol", "second symbol", "no count", "two titles", "count"])
def test_b10_a_damaged_table_is_no_decision_of_its_source(damage, monkeypatch):
    """ChatGPT P1-2 of 3809db5c."""
    grid = board(qual=QUAL)
    at = next(n for n, r in enumerate(grid) if str((r or [""])[0]).startswith("ALL QUALIFIED"))
    if damage == "header":
        grid.pop(at + 1)
    elif damage.endswith("symbol"):
        line = at + (2 if damage.startswith("first") else 3)
        grid[line] = [grid[line][0], ""] + list(grid[line][2:])
    elif damage == "no count":
        grid[at] = ["ALL QUALIFIED"]
    elif damage == "count":
        grid[at] = ["ALL QUALIFIED (3)"]
    else:
        grid.append(["ALL QUALIFIED (0)"])
    b = tabs()
    b.tabs["Top_10_Investments"] = Sheet(grid)
    run(b, monkeypatch=monkeypatch)
    assert pp.source_faults(record(b)) == {"primary": "the main page's table was not whole at the cut"}


def test_b10_an_empty_day_needs_its_last_look_whole(monkeypatch):
    b = tabs(qual=[])
    run(b, monkeypatch=monkeypatch)
    assert state(b) == "" and pp.source_faults(record(b)) == {"primary": ""}
    b.tabs["Top_10_Investments"] = Sheet([["nothing"]])
    again(b, 0.2, monkeypatch)
    assert record(b)["cut"]["state"] == "empty" and "last look" in pp.source_faults(record(b))["primary"]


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


@pytest.mark.parametrize("first,then,said", [(0, 0.2, {}), (0, 4, {}), (0.5, 4, {"primary": 0.5}), (4, 4.2, {"primary": 4}), (0, 3.4, {})])
def test_b12_an_empty_cut_is_a_look_until_the_window_opens_and_the_decision_after(first, then, said, monkeypatch):
    """ChatGPT P1-2 of def76202: a verified empty cut at 12:00 and a BUY at 12:10 of the same day. The window opens at 10:30 UTC that day."""
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(qual=[])
    run(b, NOW + dt.timedelta(hours=first), monkeypatch=monkeypatch)
    b.tabs["Top_10_Investments"] = Sheet(board(qual=QUAL))
    again(b, then, monkeypatch)
    one = record(b)
    assert state(b) == "" and one["cut"]["state"] == "cut" and len(one["looks"]) == 2
    assert [e["cut"]["at"] for e in one["earlier"]] == ([pp.stamp(NOW + dt.timedelta(hours=first))] if then > 3.5 else [])      # kept; whether it decides is the receipt's rule: good evidence at the opening too
    assert dr.settled(one, dt.date(2026, 11, 10), {}) == {k: pp.stamp(NOW + dt.timedelta(hours=v)) for k, v in said.items()}
    again(b, then + 0.2, monkeypatch)
    assert record(b)["earlier"] == one["earlier"]


def test_b12_an_empty_cut_that_was_not_whole_decides_nothing(monkeypatch):
    b = tabs(qual=[])
    run(b, NOW + dt.timedelta(hours=4), monkeypatch=monkeypatch)
    old = record(b)
    old["status"]["board"]["whole"] = False
    b.tabs[pp.TAB].values = pp.cells(old)
    b.tabs["Top_10_Investments"] = Sheet(board(qual=QUAL))
    again(b, 4.2, monkeypatch)
    assert dr.settled(record(b), dt.date(2026, 11, 10), {}) == {} and len(record(b)["earlier"]) == 1 and record(b)["cut"]["state"] == "cut"
    assert pp.window_open("2026-11-10", "2026-11-10T10:30:00Z") and not pp.window_open("2026-11-10", "2026-11-10T10:29:59Z") and not pp.window_open("2026-11-08", "2026-11-08T12:00:00Z") and not pp.window_open("x", "y")


@pytest.mark.parametrize("col,v", [("Status", "EXECUTED"), ("Status", "INVALIDATED"), ("Status Reason", "another"), ("Last Price", "9.99"), ("Status At (Riyadh)", "2026-11-10 09:00")])
def test_b9_a_status_that_changed_between_the_write_and_the_reading_back(col, v, monkeypatch):
    """ChatGPT P1-3 of def76202: OPEN was written, EXECUTED was read back, and the record vouched for it."""
    b = tabs()
    write = dp.write_grid

    def meddled(book_, tab, *a, **k):
        write(book_, tab, *a, **k)
        if tab == "Daily_Plan":
            b.tabs["_Daily_Plan"].values[1][column(b, col)] = v
    monkeypatch.setattr(dp, "write_grid", meddled)
    run(b, monkeypatch=monkeypatch)
    assert "does not hold the status" in record(b)["broken"] and "does not hold the status" in state(b)
    monkeypatch.setattr(dp, "write_grid", write)
    again(b, 0.2, monkeypatch)
    assert state(b) != ""                                                    # for good


@pytest.mark.parametrize("a,b,exact,ok", [(20, "20", True, True), (20.0, "20.0", True, True), (21, "21.000000001", True, False), (51.823456789012, "51.82345679", False, True),
                                          (51.82, "51.83", False, False), ("", "", False, True), (None, "", False, True), ("a", "b", False, False), (1234.5, "1,234.5", False, True), ("x", "1", False, False)])
def test_b13_what_the_workbook_gives_back_for_what_was_decided(a, b, exact, ok):
    assert pp.same_cell(a, b, exact) is ok


def test_b14_the_cash_of_the_cut():
    """ChatGPT P1-5 of 1df5c93c: a blank cell was cash of zero."""
    at = dt.datetime(2026, 11, 10, 5, tzinfo=dt.timezone.utc)
    say = lambda source, panel=None, snap=None, day="", cap=None, cash=0.0: dp.cash_evidence(cash, source, panel, snap, day, cap, "")  # noqa: E731
    assert say("panel")["sar"] is None and say("panel", panel=0.0)["sar"] == 0.0 and say("snapshot")["sar"] is None
    assert (say("snapshot", snap=5.0, day="2026-11-09 · X", cash=5.0)["sar"], say("snapshot", snap=5.0, day="2026-11-09 · X")["snapshot_day"]) == (5.0, "2026-11-09")
    assert say("IBKR capture", cap={"as_of": at}, cash=7.0) == {"from": "IBKR capture", "sar": 7.0, "snapshot_day": None, "capture_as_of": "2026-11-10T05:00:00Z", "capture_not_used": ""}


LIST = [["Rebound watch"], ["Funnel: 9 | on the list 2"], list(pp.REBOUND_COLUMNS), ["1", "QQR.US"], ["2", "QQS.US"], ["note"]]


@pytest.mark.parametrize("grid,read,whole", [(LIST, ["QQR.US", "QQS.US"], True), ([LIST[0], ["Funnel | on the list 0"], LIST[2]], [], True), (LIST[:1], [], False), (LIST[:3], [], False),
                                             ([LIST[0], *LIST[2:]], ["QQR.US", "QQS.US"], False), ([LIST[0], LIST[2]], [], False), ([LIST[1], *LIST], ["QQR.US", "QQS.US"], False), (LIST + [["List", "Symbol"]], ["QQR.US", "QQS.US"], False), ([*LIST[:2], ["52W old" if c == "52W high" else c for c in LIST[2]], *LIST[3:]], ["QQR.US", "QQS.US"], False),
                                             ([*LIST[:2], [*LIST[2][:-1], "Engine says"], *LIST[3:]], ["QQR.US", "QQS.US"], False),
                                             ([*LIST[:3], ["1", ""], ["2", "QQS.US"]], [], False), ([*LIST[:3], ["1", "QQR.US"], ["3", "QQS.US"]], ["QQR.US", "QQS.US"], False),
                                             ([*LIST[:3], ["1", "QQR.US"], ["1", "QQS.US"]], ["QQR.US", "QQS.US"], False), ([], [], False),
                                             ([LIST[0], ["Funnel: 9 | on the list 3"], *LIST[2:]], ["QQR.US", "QQS.US"], False)])
def test_b15_the_rebound_lists_table(grid, read, whole):
    assert pp.rebound_state(grid, read)["whole"] is whole


def test_b15_the_second_source_at_the_cut():
    today = dt.date(2026, 11, 10)
    st = {"mode": "enforce", "applies": True, "state": "weak"}
    seen = {"grid": LIST, "read": ["QQR.US", "QQS.US"], "cut": today, "done": True}
    say = lambda state=st, seen=seen, **k: dp.rebound_evidence(dict({"rebound": "on", "state": state, "plan_date": today, "rebound_max_age_d": 4}, **k), seen).get("whole")  # noqa: E731
    assert say() is True and dp.rebound_evidence({"rebound": "off"}, {}) == {"mode": "off"} and say(state=dict(st, state="calm"), seen={}) is True
    assert say(state=dict(st, applies=False)) is False and say(seen={}) is False and say(seen=dict(seen, done=False)) is False and say(seen=dict(seen, cut=None)) is False
    assert say(seen=dict(seen, cut=today - dt.timedelta(days=5))) is False and say(seen=dict(seen, cut=today + dt.timedelta(days=1))) is False and say(seen=dict(seen, read=["QQR.US"])) is False


def test_b16_a_record_is_of_a_page_that_its_run_wrote(monkeypatch, tmp_path):
    """ChatGPT P1-6 of def76202 and P1-4 of 7353ffd9: a run without an update gave fresh evidence to a page that someone had changed."""
    env, tab = {"TFB_PLAN_PUBLICATION": "on", "TFB_REBOUND_A": "1"}, pp.producer_tab("rebound_watch")
    b = book(Rebound_Watch=Sheet([list(r) for r in LIST]))
    proof = tmp_path / "page.json"
    env[pp.PROOF] = str(proof)
    monkeypatch.setenv(pp.PROOF, str(proof))

    def leave(hours, **more):
        pp.main(["--producer", "rebound_watch"], book=b, now=NOW + dt.timedelta(hours=hours), env=dict(env, **more))
        return pp.read_producer(b.tabs[tab].values, "rebound_watch") if tab in b.tabs else None
    write = lambda: dp.write_grid(b, "Rebound_Watch", [list(r) for r in rows], 7, 10)  # noqa: E731
    rows = [list(r) for r in LIST]
    assert leave(0) is None                                                  # this run wrote no page: it can say nothing of the one that is there
    write()
    one = leave(0)
    proof.unlink()
    assert one["page_sha256"] == pp.page_sha(LIST, "rebound_watch") and leave(24, TFB_REBOUND_A="2") == one
    b.tabs["Rebound_Watch"].values[4][1] = "QQZ.US"
    assert leave(47) == one and pp.page_sha(b.tabs["Rebound_Watch"].values, "rebound_watch") != one["page_sha256"]      # changed by another hand, and no run renews it
    rows[4][1] = "QQZ.US"
    write()
    b.tabs["Rebound_Watch"].values[3][1] = "QQY.US"                          # changed again before the page was read back
    assert leave(47.5) == one
    write()
    two = leave(48, TFB_REBOUND_A="2")
    assert two["at"] != one["at"] and two["page_sha256"] != one["page_sha256"] and two["settings"]["TFB_REBOUND_A"] == "2"
    assert pp.page_sha([["a", " b ", "", None], [], [""]], "exit_plan") == pp.page_sha([["a", "b"]], "exit_plan") != pp.page_sha([["a"], ["b"]], "exit_plan")
    assert pp.page_sha([["x"] * 16 + ["ALIGNED"]], "exit_plan") != pp.page_sha([["x"] * 16 + ["BROKER LOOSER"]], "exit_plan")      # column Q is read too
    assert pp.page_sha([["x"] * 17 + ["more"]], "exit_plan") == pp.page_sha([["x"] * 17], "exit_plan")
    monkeypatch.setenv(pp.PROOF, str(tmp_path / "no" / "way.json"))
    write()                                                                  # a proof that cannot be left costs the page nothing
    for name, (page_, rng) in pp.PAGES.items():
        wf = (ROOT / ".github/workflows" / (name + ".yml")).read_text(encoding="utf-8")
        script = {"calendar_sync": "run_calendar_sync"}.get(name, name)        # 1.1.0: the calendar's producer is scripts/run_calendar_sync.py
        assert 'export PRODUCER_PAGE_PROOF="$RUNNER_TEMP/producer_page.json"; rm -f' in wf and wf.index("export PRODUCER_PAGE_PROOF") < wf.index("python scripts/%s.py" % script)


def test_b16_a_producer_leaves_its_settings_and_its_code(monkeypatch, capsys, tmp_path):
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_EXIT_A": "1", "TFB_X_TOKEN": "never", "GITHUB_RUN_ID": "7", pp.PROOF: str(tmp_path / "p.json")}
    monkeypatch.setenv(pp.PROOF, env[pp.PROOF])
    b = book()
    dp.write_grid(b, "Exit_Plan", [["EXIT PLAN", 12.5]], 17, 10)
    assert pp.main(["--producer", "exit_plan"], book=b, now=NOW, env=env) == 0
    got = pp.read_producer(b.tabs[pp.producer_tab("exit_plan")].values, "exit_plan")
    assert got["settings"] == {"TFB_EXIT_A": "1", "TFB_PLAN_PUBLICATION": "on"} and None not in got["files"].values() and got["run_id"] == "7"
    assert pp.read_producer(b.tabs[pp.producer_tab("exit_plan")].values, "rebound_watch") is None and pp.read_producer([], "exit_plan") is None
    off = book()
    assert pp.main(["--producer", "exit_plan"], book=off, now=NOW, env={}) == 0 and pp.producer_tab("exit_plan") not in off.tabs
    monkeypatch.setattr(pp, "producer_record", lambda *a: 1 / 0)
    dp.write_grid(b, "Exit_Plan", [["another page"]], 17, 10)
    assert pp.main(["--producer", "exit_plan"], book=b, now=NOW, env=env) == 0 and "was not recorded: ZeroDivisionError" in capsys.readouterr().out
    for name in pp.PRODUCERS:
        wf = (ROOT / ".github/workflows" / (name + ".yml")).read_text(encoding="utf-8")
        assert "python scripts/plan_publication.py --producer %s; fi" % name in wf and "TFB_PLAN_PUBLICATION: ${{ vars.TFB_PLAN_PUBLICATION || 'on' }}" in wf


def test_b17_a_purchase_of_the_rebound_list_alone_is_a_plan(monkeypatch):
    """ChatGPT P1-7 of 1df5c93c: the picker bought one name of the list and the day read NO BUY, because the main page listed none."""
    from tests.test_daily_plan_v1270_state import FALLING
    from tests.test_daily_plan_v1310_rebound import SRC as MORE
    from tests.test_daily_plan_v1310_rebound import on, page
    on(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")

    def cut(**more):
        # 1.38.0 (P1-1 of fa11e129): a list whose tables were not whole makes no pick, so the tables of this cut are whole
        head = list(MORE[0]) + [c for c in pp.TABLES["Global_Markets"] if c not in MORE[0]]
        whole = {"Global_Markets": Sheet([head] + [list(r) + [""] * (len(head) - len(r)) for r in MORE[1:]]), "Market_Leaders": Sheet(LEADERS),
                 "Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"])]), "Calendar_Events": Sheet([CAL_HEAD, ["ZQZ.US", "", "", "", "", "", NO_DATE]]),
                 "_Portfolio_CostBasis": Sheet([list(pp.TABLES["_Portfolio_CostBasis"])])}
        ran = pp.producer_record("calendar_sync", {}, ROOT, NOW - dt.timedelta(hours=18), whole["Calendar_Events"].values)
        b = book(Top_10_Investments=Sheet(board(qual=[])), **marked(dict(whole, **{pp.producer_tab("calendar_sync"): Sheet(ran)}, **more)))      # 1.1.2: seats are given out beside one run's page, record and mark
        assert dp.run_once(False, book=b, now=NOW, regime=FALLING)[0] == 0
        return b, [r for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"]
    made = pp.producer_record("rebound_watch", {"TFB_A": "1"}, ROOT, NOW - dt.timedelta(hours=1), page())
    b, picks = cut(Rebound_Watch=Sheet(page()), **{pp.producer_tab("rebound_watch"): Sheet(made)})
    list_ = record(b)["cut"]["sources"]["rebound_list"]
    assert set(record(b)["cut"]["considered"]["rebound_list"]) == {"FALA.US", "FALB.US", "FALC.US", "FALD.US", "LOW1.US"} and record(b)["cut"]["considered"]["primary"] == {}
    read = dp._read

    def blind(book_, tab, *a, **k):                                          # ChatGPT P1-1 of 7353ffd9: the lookup of the evidence cost the purchase
        if tab == pp.producer_tab("rebound_watch"):
            raise RuntimeError("no")
        return read(book_, tab, *a, **k)
    monkeypatch.setattr(dp, "_read", blind)
    c, again_ = cut(Rebound_Watch=Sheet(page()))
    assert [r[6] for r in again_] == ["FALA.US"] and record(c)["cut"]["sources"]["rebound_list"]["producer"] is None
    assert any("that made its page is not known" in w for w in dr.record_faults(record(c), c.tabs["_Daily_Plan"].values, dt.date(2026, 11, 10), NOW + dt.timedelta(minutes=1), {}, [])["rebound_list"])
    monkeypatch.setattr(dp, "_read", read)
    assert list_["producer"] == pp.read_producer(made, "rebound_watch") and list_["page_sha256"] == list_["producer"]["page_sha256"]
    assert [(r[5], r[6]) for r in picks] == [(901, "FALA.US")] and state(b) == "" and pp.source_faults(record(b)) == {"primary": "", "rebound_list": ""}
    short = page()[: next(n for n, r in enumerate(page()) if r and r[0] == "List") + 1]      # ChatGPT P1-9: cut after its header, without its count
    short[2] = ["Funnel: 5000 read"]
    b, picks = cut(Rebound_Watch=Sheet(short))
    assert picks == [] and "damaged" in pp.source_faults(record(b))["rebound_list"] and pp.source_faults(record(b))["primary"] == ""
    b, picks = cut()                                                         # its page is missing: no answer of that source, a NO BUY of the other
    faults = pp.source_faults(record(b))
    assert picks == [] and state(b) == "" and faults["primary"] == "" and "not whole" in faults["rebound_list"]


FAILED = "Last run 2026-11-10 07:31 | status: error | output: NONE"


@pytest.mark.parametrize("empty,failed,then,said", [(4, 4.05, 4.2, {"primary": 4}), (0, 3.55, 3.7, {}), (3.3, 3.4, 3.7, {"primary": 3.3}), (3.3, 3.4, 3.45, {})])
def test_b15_a_failed_look_takes_nothing_from_an_empty_cut_and_renews_none(empty, failed, then, said, monkeypatch):
    """ChatGPT P1-4 of da0d4ce1: empty at noon, a failed look, and then a BUY; empty at seven, a failed look at 10:31 (UTC), and the day was NO BUY. A cut before
    the window opens takes the place of the empty one."""
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = tabs(qual=[])
    run(b, NOW + dt.timedelta(hours=empty), monkeypatch=monkeypatch)
    b.tabs["Top_10_Investments"] = Sheet(board(line=FAILED, qual=[]))
    again(b, failed, monkeypatch)
    mid = record(b)
    assert mid["cut"]["state"] == "empty" and not mid["status"]["made"] and mid["stood"]["status"]["made"] and pp.source_faults(mid)["primary"]
    b.tabs["Top_10_Investments"] = Sheet(board(qual=QUAL))
    again(b, then, monkeypatch)
    one = record(b)
    assert one["cut"]["state"] == "cut" and one["stood"] is None and [x["made"] for x in one["looks"]] == [True, False, True]
    assert dr.settled(one, dt.date(2026, 11, 10), {}) == {k: pp.stamp(NOW + dt.timedelta(hours=v)) for k, v in said.items()}


def renamed(rows):
    return [["Price old" if c == "Current Price" else c for c in rows[0]], *rows[1:]]


@pytest.mark.parametrize("change", ["column", "leaders", "unnamed", "blank page", "calendar", "lots", "an earnings row without a symbol", "a dividend row without a symbol", "a lot without a symbol", "two price columns", "two price columns, turned",
                                    "two rows that differ", "two earnings rows that differ", "a call under another name"])
def test_b16_a_damaged_table_is_seen_in_the_record_of_the_cut(change, monkeypatch):
    """ChatGPT P1-6 of da0d4ce1."""
    assert pp.tables_fault(record_after(tabs(), monkeypatch)["cut"]["tables"]) == ""
    over = {"column": {"Global_Markets": Sheet(renamed(ROWS))}, "leaders": {"Market_Leaders": Sheet(renamed(LEADERS))}, "unnamed": {"Global_Markets": Sheet(ROWS + [["", "x", "USD", "Energy", "3.00"]])},
            "blank page": {"Market_Leaders": Sheet(LEADERS[:1])}, "calendar": {"Dividend_Events": Sheet([["Symbol"]])}, "lots": {}, "an earnings row without a symbol": {}, "a lot without a symbol": {},
            "a dividend row without a symbol": {"Dividend_Events": Sheet([list(pp.TABLES["Dividend_Events"]), ["", "2026-11-11", "1", "3"]])},
            "two price columns": {"Global_Markets": Sheet([ROWS[0] + ["Current Price"], *[[*r, *[""] * (len(ROWS[0]) - len(r)), "65"] for r in ROWS[1:]]])},
            "two price columns, turned": {"Global_Markets": Sheet([["Current Price"] + ROWS[0], *[["65"] + r for r in ROWS[1:]]])},
            "two rows that differ": {"Global_Markets": Sheet(ROWS + [["QQA.US", "QQA", "USD", "Technology", "65", "", "2026-11-10 07:00:00"]])},
            "two earnings rows that differ": {}, "a call under another name": {"Global_Markets": Sheet([["Call" if c == "Recommendation" else c for c in ROWS[0]], *ROWS[1:]])}}[change]
    b = tabs(**over)
    if change == "lots":
        b.tabs["_Portfolio_CostBasis"] = Sheet([["Symbol", "Status"]])
    if change == "a lot without a symbol":
        b.tabs["_Portfolio_CostBasis"] = Sheet([list(pp.TABLES["_Portfolio_CostBasis"]), ["", "USD", "Active", "2026-11-02", "49", "10"]])
    if change == "an earnings row without a symbol":
        b.tabs["Calendar_Events"] = Sheet([CAL[0], ["", "2026-11-11", 1, "", ""], ["QQA.US", "2026-12-24", 44, "", ""]])
    if change == "two earnings rows that differ":
        b.tabs["Calendar_Events"] = Sheet([CAL[0], ["QQA.US", "2026-11-11", 1, "", ""], ["QQA.US", "2026-12-24", 44, "", ""]])
    one = record_after(b, monkeypatch)
    assert "a table that the plan reads was damaged" in pp.tables_fault(one["cut"]["tables"]) == one["looks"][-1]["tables_fault"] and any("a table that the plan reads" in w for w in dr.cut_faults(one, {}, NOW))


def test_b16_what_is_no_fault_of_a_table():
    same = ROWS + [list(ROWS[1])]                                             # the same row twice says one thing
    assert pp.table_state("Global_Markets", same, ROWS[0])["whole"]
    lot = lambda *v: [*v, *[""] * 3]  # noqa: E731
    two = [list(pp.TABLES["_Portfolio_CostBasis"]), lot("QQA.US", "USD", "Inactive", "2026-09-01"), [], lot("QQA.US", "USD", "Active", "2026-11-02")]
    assert pp.table_state("_Portfolio_CostBasis", two)["whole"]               # a row a lot
    assert pp.table_state("Dividend_Events", [list(pp.TABLES["Dividend_Events"])])["whole"] and not pp.table_state("Calendar_Events", [list(pp.TABLES["Calendar_Events"])])["whole"]


def test_b16_the_columns_of_the_record_are_those_the_readers_take():
    """What a reader of the plan takes and the record does not hold could be missing without a word (P1-4 and P1-6 of 7de7f7c3)."""
    import inspect
    names = lambda f: set(re.findall(r'col\.get\("([^"]+)"\)', inspect.getsource(f).replace("\\u2192", "\u2192")))  # noqa: E731
    assert names(dp.read_sources) == set(pp.TABLES["Global_Markets"]) == set(pp.TABLES["Market_Leaders"]) and names(dp.read_rebound) == set(pp.REBOUND_COLUMNS)
    assert names(dp.read_calendar) | names(dp.read_earnings) | names(dp.dividend_rows) == set(pp.TABLES["Calendar_Events"]) | set(pp.TABLES["Dividend_Events"]) and names(dp.read_qualified) == set(pp.BOARD_COLUMNS)
    assert names(dp.read_record) == set(pp.RECORD_COLUMNS)                    # 1.1.0
    assert names(dp.read_ledger_lots) == set(pp.TABLES["_Portfolio_CostBasis"])


def test_b17_a_later_look_leaves_word_of_its_own_tables(monkeypatch):
    """ChatGPT P1-5 of 7de7f7c3: the whole path of the plan."""
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    b.tabs["Calendar_Events"] = Sheet([["old" if c == "Days To Earnings" else c for c in CAL[0]], ["QQA.US", "2026-11-11", 1, "", ""]])
    again(b, 0.2, monkeypatch)
    one = record(b)
    assert one["looks"][0]["tables_fault"] == "" and "Calendar_Events" in one["looks"][1]["tables_fault"] and pp.tables_fault(one["cut"]["tables"]) == ""
    assert any("status rests on" in w for w in dr.cut_faults(one, {}, NOW + dt.timedelta(hours=1)))


def record_after(b, monkeypatch):
    run(b, monkeypatch=monkeypatch)
    return record(b)


def test_b16_every_ranked_row_counts_down_to_the_next_section():
    """ChatGPT P1-6 of da0d4ce1: the count set to zero, a blank row before the one that was there, and the table was whole and empty."""
    said_ = lambda rows, n: pp.board_state(rows, dp.QUAL_TITLE, [q["symbol"] for q in dp.read_qualified(rows)])["whole"]  # noqa: E731
    page = board(qual=QUAL)
    at = next(n for n, r in enumerate(page) if r and str(r[0]).startswith("ALL QUALIFIED"))
    assert said_(page, 2) and said_(board(qual=[]), 0)
    none = [list(r) for r in page]
    none[at] = [none[at][0].replace("(2)", "(0)")]
    none.insert(at + 2, [])
    assert not said_(none, 0)
    gap = [list(r) for r in page]
    gap[at] = [gap[at][0].replace("(2)", "(1)")]
    gap.insert(at + 3, [])
    assert not said_(gap, 1)
    short = [list(r) for r in page]
    short[at + 1] = ["Risk old" if c == "Risk" else c for c in short[at + 1]]
    assert not said_(short, 2)


class Ranged(Sheet):
    """A worksheet that gives back what the range asks for and no more, as the workbook does."""

    def get(self, range_name):
        m = re.match(r"([A-Z]+)(\d+):([A-Z]+)(\d*)$", range_name)
        rows = super().get(range_name)[int(m.group(2)) - 1: int(m.group(4)) if m.group(4) else None]
        width = 0
        for ch in m.group(3):
            width = width * 26 + ord(ch) - 64
        return [list(r)[:width] for r in rows]


@pytest.mark.parametrize("above", [398, 399, 400, 3999, 6000])
def test_b18_the_tables_are_read_to_their_last_row(above, monkeypatch):
    """ChatGPT P1-2 of d493f427: a lot in row 401, or an event in row 4,001, was not read, and the name was a BUY of record."""
    lots_head, cal_head, div_head = (list(pp.TABLES[t]) for t in ("_Portfolio_CostBasis", "Calendar_Events", "Dividend_Events"))
    old = [["ZZ%d.US" % n, "USD", "Inactive", "2026-01-02", "9", "1", "2026-02-02", "", "1", "3.75"] for n in range(above)]
    far = [["ZZ%d.US" % n, "2027-03-01", 111, "", ""] for n in range(above)]
    assert len(old[0]) == len(lots_head)
    b0 = tabs()
    assert "QQA.US" in [x["Symbol"] for x in pp.originals(record_after(b0, monkeypatch)["cut"]) if x["Kind"] == "PICK"]
    b1 = tabs()
    b1.tabs["_Portfolio_CostBasis"] = Ranged([lots_head, *old, ["QQA.US", "USD", "Active", "2026-11-02", "49", "10", "", "1837", "", "3.75"]])
    one = record_after(b1, monkeypatch)
    assert "QQA.US" not in [x["Symbol"] for x in pp.originals(one["cut"]) if x["Kind"] == "PICK"] and one["cut"]["tables"]["_Portfolio_CostBasis"]["rows"] == above + 1
    b2 = tabs()
    b2.tabs["Calendar_Events"] = Ranged([cal_head, *far, ["QQA.US", "2026-11-11", 1, "", ""]])
    one = record_after(b2, monkeypatch)
    assert "QQA.US" not in [x["Symbol"] for x in pp.originals(one["cut"]) if x["Kind"] == "PICK"] and one["cut"]["tables"]["Calendar_Events"]["rows"] == above + 1
    b3 = tabs()
    b3.tabs["Dividend_Events"] = Ranged([div_head, *[["ZZ%d.US" % n, "2027-03-01", 111, "0.1", "USD"] for n in range(above)], ["QQA.US", "2026-11-11", 1, "3", "USD"]])
    one = record_after(b3, monkeypatch)
    assert one["cut"]["tables"]["Dividend_Events"]["rows"] == above + 1 and one["cut"]["sizing"]["names"]["QQA.US"]["exdiv_days"] == 1


def test_b16_the_header_is_the_one_the_reader_takes_and_a_lot_is_held_or_sold():
    """ChatGPT P2s of d493f427."""
    full = list(pp.TABLES["Calendar_Events"])
    grid = [["Symbol", "Days To Earnings"], full, ["QQA.US", "2026-11-11", 1, "", ""]]
    assert pp.table_state("Calendar_Events", grid)["missing"] and pp.table_state("Calendar_Events", grid[1:])["whole"]
    head = list(pp.TABLES["_Portfolio_CostBasis"])
    for word, whole in (("Active", True), ("INACTIVE", True), ("", False), ("Actve", False)):
        assert pp.table_state("_Portfolio_CostBasis", [head, ["QQA.US", "USD", word, "2026-11-02"]])["whole"] is whole, word


def test_b19_the_record_keeps_the_time_of_the_call_beside_the_live_price(monkeypatch):
    """ChatGPT P1-1 of d493f427: a call stamped 12:20 withdrew the pick at 12:10, and the record held only the live price's time."""
    monkeypatch.setenv("TFB_PLAN_REVOKE", "on")
    b = tabs()
    run(b, monkeypatch=monkeypatch)
    at = NOW + dt.timedelta(minutes=10)
    for ahead, fault in ((10, True), (-10, False)):
        c = tabs()
        run(c, monkeypatch=monkeypatch)
        rows = [[*ROWS[0]], *[[*r, *[""] * (len(ROWS[0]) - len(r))] for r in ROWS[1:]]]
        rows[1][ROWS[0].index("Recommendation")] = "AVOID"
        rows[1][ROWS[0].index("Last Updated (UTC)")] = (at + dt.timedelta(minutes=ahead)).strftime("%Y-%m-%d %H:%M:%S")
        c.tabs["Global_Markets"] = Sheet(rows)
        run(c, at, monkeypatch=monkeypatch)
        last = [m for m in record(c)["transitions"] if m["symbol"] == "QQA.US"][-1]
        assert last["to"] == "INVALIDATED" and last["row_at"] == pp.stamp(at + dt.timedelta(minutes=ahead))
        assert bool(dr.transition_fault(last)) is fault
