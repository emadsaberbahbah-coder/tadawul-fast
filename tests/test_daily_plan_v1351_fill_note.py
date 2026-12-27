#!/usr/bin/env python3
"""
tests/test_daily_plan_v1351_fill_note.py - daily_plan 1.35.1 [FILL-NOTE]
========================================================================
A pick bought after its plan day's last run stayed OPEN in the plan's ledger for good. The status of an earlier day
is read by the next cut, so it is not corrected; the ledger gains a last column, Filled, that nothing but a person
and the reports read. These tests hold both halves:

    N1  the ledger's header: 29 columns, the 28 of 1.35.0 first; a 1.35.0 ledger is read, not taken for empty
    N2  bought_lots: every lot, held or closed, by symbol and buy date
    N3  fill_notes: which rows get a note, and that only the Filled cell changes
    N4  no decision reads the column
    N5  run(): an old ledger is upgraded with its history; the earlier pick keeps its status and gains the note;
        the day's plan is the same with the notes on and off; a second run notes nothing new
    N6  the setting, the version, the workflow, the pins and the lane

All symbols, prices and quantities are the invented ones of the main suite.
"""
from __future__ import annotations

import copy
import datetime as dt
import re

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import LOTS, NOW, OK_LINE, QUAL, ROOT, Sheet, _env, board, book, qrow  # noqa: F401

H = dp.LEDGER_HEADERS
LOTS_SH = [LOTS[0], LOTS[1], LOTS[2], LOTS[3] + ["Buy Price", "Shares"]] + [list(r) + ["", ""] for r in LOTS[4:]]


def lot(sym, status, bought, price, shares, sold=""):
    return [sym, sym, "USD", status, bought, sold, "", price, shares]


def led_row(day, kind, sym, status, filled="", qty=10):
    d = {h: "" for h in H}
    d.update({"Plan Date": day, "Kind": kind, "Symbol": sym, "Status": status, "Qty": qty, dp.FILLED_COL: filled,
              "Rank": 1, "Status Reason": "price inside the entry zone"})
    return d


# ----------------------------------------------------------------------------- N1
def test_n1_the_header():
    assert len(dp.LEDGER_HEADERS_1350) == 28 and dp.LEDGER_HEADERS_1350[-1] == "Status At (Riyadh)"
    assert H == dp.LEDGER_HEADERS_1350 + ["Filled"] and dp.FILLED_COL == "Filled" and len(H) == 29
    assert H.index("Status") == 24 and H.index("Qty") == 14            # the columns the other readers use


def test_n1_a_ledger_written_by_1350_is_read_not_taken_for_empty():
    old = [list(dp.LEDGER_HEADERS_1350), ["2026-11-10"] + ["x"] * 27, ["", "blank first cell"]]
    got = dp.parse_ledger(old)
    assert len(got) == 1 and got[0]["Plan Date"] == "2026-11-10" and got[0]["Status At (Riyadh)"] == "x"
    assert got[0]["Filled"] == "" and list(got[0]) == H
    new = [list(H), ["2026-11-10"] + ["x"] * 27 + ["bought 2026-11-10: lot Q"]]
    assert dp.parse_ledger(new)[0]["Filled"] == "bought 2026-11-10: lot Q"
    short = [list(H), ["2026-11-10"] + ["x"] * 20]                     # a row shorter than the header
    assert dp.parse_ledger(short)[0]["Filled"] == "" and dp.parse_ledger(short)[0]["Status"] == ""


@pytest.mark.parametrize("head", [[], ["Plan Date"], list(dp.LEDGER_HEADERS_1350[:-1]),
                                  ["x"] + list(dp.LEDGER_HEADERS_1350[1:]),
                                  list(dp.LEDGER_HEADERS_1350[:27]) + ["Other"]])
def test_n1_another_header_is_still_no_ledger(head):
    assert dp.parse_ledger([head, ["2026-11-10"] + ["x"] * 28]) == []
    assert dp.parse_ledger([]) == []


def test_n1_the_cut_writes_a_blank_filled_cell():
    plan = {"picks": [{"rank": 1, "symbol": "AAA.US", "entry": 10.0, "zone_low": 9.9, "zone_high": 10.1, "qty": 5,
                       "alloc_sar": 187.5, "stop": 9.2, "tp1": 11.0, "tp2": 12.0, "risk_sar": 15.0}],
            "pipeline": [{"rank": 2, "symbol": "BBB.US", "waiting": "next in line"}]}
    rows = dp.ledger_rows(plan, "2026-11-10", "2026-11-10 10:00", "r", "VERIFIED")
    assert [len(r) for r in rows] == [29, 29] and [r[28] for r in rows] == ["", ""]
    assert rows[0][24:28] == ["", "", "", ""]                          # status cells: filled by the status step


# ----------------------------------------------------------------------------- N2
def test_n2_bought_lots():
    grid = LOTS_SH[:4] + [lot("AAA.US", "Active", "2026-11-10", "12.50", "20"),
                          lot("BBB.US", "Inactive", "2026-11-10", "30.00", "40", "2026-11-21"),
                          lot("AAA.US", "Active", "2026-11-10", "12.75", "5"),        # a second lot the same day
                          lot("CCC.US", "Active", "2026-11-09", "7.25", ""),         # no share count
                          lot("", "Active", "2026-11-10", "1", "1"), lot("DDD.US", "Active", "", "1", "1"),
                          lot("eee.us", "Active", "2026-11-10", "", "5")]
    got = dp.bought_lots(grid)
    assert got[("AAA.US", "2026-11-10")] == {"shares": 25.0, "lots": ["AAA.US|2026-11-10|12.5000",
                                                                     "AAA.US|2026-11-10|12.7500"]}
    assert got[("BBB.US", "2026-11-10")] == {"shares": 40.0, "lots": ["BBB.US|2026-11-10|30.0000"]}   # closed: still a lot
    assert got[("CCC.US", "2026-11-09")] == {"shares": 0.0, "lots": ["CCC.US|2026-11-09|7.2500"]}
    assert got[("EEE.US", "2026-11-10")] == {"shares": 5.0, "lots": ["EEE.US|2026-11-10|?"]}
    assert len(got) == 4
    assert dp.bought_lots([["no", "header"]]) == {} and dp.bought_lots([]) == {}
    assert ("AAA.US", "2026-11-10") in dp.bought_lots(LOTS[:4] + [["AAA.US", "", "USD", "Active", "2026-11-10", "", ""]])


# ----------------------------------------------------------------------------- N3
BOUGHT = {("AAA.US", "2026-11-10"): {"shares": 20.0, "lots": ["AAA.US|2026-11-10|12.5000"]},
          ("CCC.US", "2026-11-10"): {"shares": 0.0, "lots": ["CCC.US|2026-11-10|7.2500"]},
          ("TWO.US", "2026-11-10"): {"shares": 50.0, "lots": ["TWO.US|2026-11-10|1.0000", "TWO.US|2026-11-10|2.0000"]}}
NOTE = "bought 2026-11-10: 20 share(s), lot AAA.US|2026-11-10|12.5000 - recorded after the plan day's last run; " \
       "the status is left as cut"


def test_n3_an_open_pick_bought_on_its_plan_day_gets_the_note_and_keeps_its_status():
    row = led_row("2026-11-10", "PICK", "AAA.US", "OPEN")
    before = copy.deepcopy(row)
    assert dp.fill_notes([row], BOUGHT) == 1
    assert row["Filled"] == NOTE
    assert {k: v for k, v in row.items() if k != "Filled"} == {k: v for k, v in before.items() if k != "Filled"}
    assert row["Status"] == "OPEN" and row["Status Reason"] == "price inside the entry zone"
    assert dp.fill_notes([row], BOUGHT) == 0 and row["Filled"] == NOTE          # written once


@pytest.mark.parametrize("status", ["OPEN", "WAIT", "CHECK", ""])
def test_n3_every_status_that_is_not_final(status):
    row = led_row("2026-11-10", "PICK", "aaa.us", status)
    assert dp.fill_notes([row], BOUGHT) == 1 and row["Status"] == status and row["Filled"] == NOTE


@pytest.mark.parametrize("row", [
    led_row("2026-11-10", "PICK", "AAA.US", "EXECUTED"),               # the status already says it
    led_row("2026-11-10", "PICK", "AAA.US", "INVALIDATED"),            # withdrawn: left alone
    led_row("2026-11-10", "PIPELINE", "AAA.US", ""),                   # not a pick
    led_row("2026-11-09", "PICK", "AAA.US", "OPEN"),                   # bought on another day
    led_row("2026-11-10", "PICK", "ZZZ.US", "OPEN"),                   # another name
    led_row("", "PICK", "AAA.US", "OPEN"), led_row("2026-11-10", "PICK", "", "OPEN"),
    led_row("2026-11-10", "PICK", "AAA.US", "OPEN", filled="noted before"),
])
def test_n3_rows_that_get_no_note(row):
    before = copy.deepcopy(row)
    assert dp.fill_notes([row], BOUGHT) == 0 and row == before


def test_n3_wording_without_a_share_count_and_with_two_lots():
    a, b = led_row("2026-11-10", "PICK", "CCC.US", "OPEN"), led_row("2026-11-10", "PICK", "TWO.US", "OPEN")
    assert dp.fill_notes([a, b], BOUGHT) == 2
    assert a["Filled"] == ("bought 2026-11-10: lot CCC.US|2026-11-10|7.2500 - recorded after the plan day's last "
                           "run; the status is left as cut")
    assert b["Filled"].startswith("bought 2026-11-10: 50 share(s), lot TWO.US|2026-11-10|1.0000 + "
                                  "TWO.US|2026-11-10|2.0000 - ")
    assert dp.fill_notes([], BOUGHT) == 0 and dp.fill_notes([led_row("2026-11-10", "PICK", "AAA.US", "OPEN")], {}) == 0


# ----------------------------------------------------------------------------- N4
def test_n4_no_decision_reads_the_column():
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    body = src[src.index("\nimport "):]                                 # the code, without the header's history
    uses = [ln.strip() for ln in body.splitlines() if "FILLED_COL" in ln]
    assert len(uses) == 4, uses                                         # the constant, the header, two in fill_notes
    assert sum(1 for ln in uses if ln.startswith("FILLED_COL =") or ln.startswith("LEDGER_HEADERS =")) == 2
    fn = body[body.index("def fill_notes("):body.index("def live_overlay(")]
    assert fn.count("FILLED_COL") == 2                                  # read once (already noted?), written once
    assert '"Filled"' not in body.replace('FILLED_COL = "Filled"', "")  # never spelled out elsewhere
    assert 'd["Status"]' not in fn and 'd["Status Reason"]' not in fn   # it writes one cell
    # what the next cut reads of an earlier day is its status, as before
    assert body.count('text(d["Kind"]) == "PICK" and text(d["Status"]) != "EXECUTED"') == 1
    assert body.count('and text(d["Status"]) != "EXECUTED" and (num(d.get("Qty")) or 0) > 0}') == 1
    assert "noted = fill_notes(older, bought_lots(lot_grid))" in body
    assert body.index("page = page_rows(today_rows, prev_picks, info)") < body.index("noted = fill_notes(")


# ----------------------------------------------------------------------------- N5
def _two_days(monkeypatch, mode, capsys):
    """Day 1 cuts a plan. Its ledger is put back into 1.35.0's 28 columns. On day 2 the portfolio ledger shows that
    one of day 1's picks was bought on day 1, recorded after that day's last run."""
    if mode is None:
        monkeypatch.delenv("TFB_PLAN_FILL_NOTE", raising=False)
    else:
        monkeypatch.setenv("TFB_PLAN_FILL_NOTE", mode)
    b = book()
    assert dp.main([], book=b, now=NOW) == 0
    day1 = [list(r) for r in b.tabs["_Daily_Plan"].values]
    assert day1[0] == H and [r[6] for r in day1[1:] if r[4] == "PICK"] == ["ITRN.US", "TEN.US", "NMM.US"]
    b.tabs["_Daily_Plan"].values = [[str(c) for c in r[:28]] for r in day1]            # as 1.35.0 wrote it
    lots2 = [list(r) for r in LOTS_SH] + [lot("NMM.US", "Active", "2026-11-10", "61.00", "15")]
    lots2[-1][6] = "8,000"
    q2 = [qrow(1, "SBLK.US", "Industrials", 27.2, ""), qrow(2, "LADR.US", "Real Estate", 29.5, ""),
          qrow(3, "TEN.US", "Energy", 34.3, ""), qrow(6, "ITRN.US", "Technology", 34.7, "")]
    b.tabs["Top_10_Investments"] = Sheet(board(line=OK_LINE.replace("2026-11-10", "2026-11-11"), qual=q2))
    b.tabs["_Portfolio_CostBasis"] = Sheet(lots2)
    capsys.readouterr()
    assert dp.main([], book=b, now=NOW + dt.timedelta(days=1)) == 0
    return b, day1, capsys.readouterr().out


@pytest.mark.parametrize("mode", [None, "on"])
def test_n5_the_old_ledger_is_upgraded_and_the_earlier_pick_is_noted(monkeypatch, capsys, mode):
    b, day1, out = _two_days(monkeypatch, mode, capsys)
    led = b.tabs["_Daily_Plan"].values
    assert led[0] == H                                                  # the header gained its column
    d1 = [r for r in led[1:] if r[0] == "2026-11-10"]
    assert len(d1) == len(day1) - 1                                     # no row of the earlier day was lost
    for old, new in zip(day1[1:], d1):
        assert [str(c) for c in new[:28]] == [str(c) for c in old[:28]] # every cell of 1.35.0's 28 as it was cut
    by = {r[6]: r for r in d1 if r[4] == "PICK"}
    assert by["NMM.US"][24] == "OPEN"                                   # the status is NOT corrected
    assert by["NMM.US"][28] == ("bought 2026-11-10: 15 share(s), lot NMM.US|2026-11-10|61.0000 - recorded after "
                                "the plan day's last run; the status is left as cut")
    assert by["ITRN.US"][28] == "" and by["TEN.US"][28] == ""
    assert all(r[28] == "" for r in d1 if r[4] != "PICK")
    line = [ln for ln in out.splitlines() if "fill notes (1.35.1)" in ln]
    assert len(line) == 1 and "1 earlier pick(s) newly noted" in line[0] and "TFB_PLAN_FILL_NOTE=on" in line[0]
    assert "NMM" not in line[0] and "61.0" not in line[0]               # a count: no name, no figure
    assert [r[0] for r in led[1:]].count("2026-11-11") > 0              # and the day's plan was cut


def test_n5_the_days_plan_is_the_same_with_the_notes_on_and_off(monkeypatch, capsys):
    b_on, _, _ = _two_days(monkeypatch, "on", capsys)
    b_off, _, out_off = _two_days(monkeypatch, "off", capsys)
    on, off = b_on.tabs["_Daily_Plan"].values, b_off.tabs["_Daily_Plan"].values
    assert [r for r in on if r[0] == "2026-11-11"] == [r for r in off if r[0] == "2026-11-11"]   # picks, sizes, levels
    assert b_on.tabs["Daily_Plan"].values == b_off.tabs["Daily_Plan"].values                     # and the page
    assert off[0] == H and all(r[28] == "" for r in off[1:])            # off: the column is there and empty
    assert [r[:28] for r in on] == [r[:28] for r in off]                # nothing else differs anywhere
    assert "0 earlier pick(s) newly noted" in out_off and "TFB_PLAN_FILL_NOTE=off" in out_off
    today = [r[6] for r in on if r[0] == "2026-11-11" and r[4] == "PICK"]
    assert "NMM.US" not in today and today                              # held now: by the ledger, as before 1.35.1


def test_n5_a_second_run_notes_nothing_new(monkeypatch, capsys):
    b, _, _ = _two_days(monkeypatch, "on", capsys)
    first = [list(r) for r in b.tabs["_Daily_Plan"].values]
    assert dp.main([], book=b, now=NOW + dt.timedelta(days=1, hours=1)) == 0
    out = capsys.readouterr().out
    assert "0 earlier pick(s) newly noted" in out
    second = b.tabs["_Daily_Plan"].values
    assert [r[28] for r in second] == [r[28] for r in first]
    assert [r[:24] for r in second if r[0] == "2026-11-10"] == [r[:24] for r in first if r[0] == "2026-11-10"]


# ----------------------------------------------------------------------------- N6
@pytest.mark.parametrize("value,want", [(None, "on"), ("on", "on"), ("ON", "on"), ("anything", "on"),
                                        ("off", "off"), ("OFF", "off"), ("0", "off"), ("false", "off"), ("no", "off")])
def test_n6_the_setting(monkeypatch, value, want):
    if value is None:
        monkeypatch.delenv("TFB_PLAN_FILL_NOTE", raising=False)
    else:
        monkeypatch.setenv("TFB_PLAN_FILL_NOTE", value)
    assert dp.fill_note_mode() == want and dp.knobs()["fill_note"] == want


def test_n6_version_workflow_pins_and_lane():
    doc = dp.__doc__ or ""
    assert dp.__version__ in ("1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.35.1 (2026-12-13): A PICK BOUGHT AFTER ITS PLAN DAY'S LAST RUN" in doc
    assert "[FILL-NOTE]" in doc and "TFB_PLAN_FILL_NOTE" in doc and "1.35.0 (2026-12-08): THE UPSIDE TRIAL" in doc
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "# VERSION 1.33.0 (2026-12-13)" in raw and "# VERSION 1.32.0 (2026-12-08)" in raw
    assert "TFB_PLAN_FILL_NOTE: ${{ vars.TFB_PLAN_FILL_NOTE || 'on' }}" in raw
    yaml.safe_load(raw)
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert re.search(r"\n\s+tests/test_daily_plan_v1351_fill_note\.py \\\n", ci)
    # the other readers of the plan ledger read its first 28 columns and are not touched
    for path, rng in (("scripts/paper_book.py", '"A1:AB2100"'), ("scripts/today_action_plan.py", '"A1:AB2100"'),
                      ("scripts/exit_plan.py", '"A1:AB2001"'), ("scripts/consistency_check.py", '"A1:AB2001"')):
        assert rng in (ROOT / path).read_text(encoding="utf-8"), path
