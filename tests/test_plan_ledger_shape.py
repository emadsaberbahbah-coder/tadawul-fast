"""scripts/plan_ledger_shape.py 1.0.0: what a row of the plan's ledger may hold - exactly, with nothing forgiven.
Every symbol, price and label here is invented."""
from __future__ import annotations

import ast
import datetime as dt
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import plan_ledger_shape as S  # noqa: E402

COL = S.COL


def row(kind="PIPELINE", **over):
    """One row as the Daily Plan leaves it after its second run of a day: every cell text."""
    r = [None] * S.WIDTH
    base = {"Plan Date": "2026-12-08", "Cut At (Riyadh)": "2026-12-08 07:34", "Source Render": "2026-12-08 07:31", "Cut Quality": "VERIFIED", "Kind": kind,
            "Rank": "2", "Symbol": "ZZB.XX", "Name": "Fictional ZZB", "Market": "US", "Sector": "Tech", "Ccy": "USD", "Entry": "7.25", "Score": "81.5",
            "ROI 12M %": "12", "Labels": "evidence rule PASS", "Waiting For": "confirmation 2/3"}
    if kind in ("PICK", S.DIAGNOSTIC):
        base.update({"Rank": "1", "Symbol": "ZZA.XX", "Zone Low": "12", "Zone High": "12.75", "Stop": "11", "TP1": "14", "TP2": "15.5", "Waiting For": None})
    if kind == "PICK":
        base.update({"Qty": "40", "Alloc SAR": "1875.5", "Risk SAR": "225", "Status": "OPEN", "Status At (Riyadh)": "2026-12-08 19:20"})
    if kind == S.DIAGNOSTIC:
        base.update({"Labels": S.TECHNICAL + " of the main list - no recommendation, no size and no right of a kept pick tomorrow: invented"})
    base.update(over)
    for name, value in base.items():
        r[COL[name]] = value
    return r


def test_s01_the_columns_are_the_daily_plans_and_each_has_one_class():
    from scripts import daily_plan, paper_book, plan_publication
    assert list(S.LEDGER_HEADINGS) == list(daily_plan.LEDGER_HEADERS) and S.WIDTH == 29 and S.LEDGER_TAB == daily_plan.LEDGER_TAB
    assert S.LEDGER_HEADINGS[:28] == tuple(paper_book.LEDGER_HEADERS) and plan_publication.COLUMNS == 28
    assert S.MUTABLE == tuple(plan_publication.MUTABLE) + (daily_plan.FILLED_COL,) and len(S.CUT_COLUMNS) == 24
    assert sorted(S.TEXT_COLUMNS + S.INTEGER_COLUMNS + S.NUMBER_COLUMNS) == sorted(S.LEDGER_HEADINGS)          # each column in exactly one class
    assert len(S.TEXT_COLUMNS) == 16 and len(S.NUMBER_COLUMNS) == 11 and S.INTEGER_COLUMNS == ("Rank", "Qty")
    assert S.PROTECTED == ("Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled")
    assert len(S.RESEARCH_COLUMNS) == 22 and not set(S.RESEARCH_COLUMNS) & set(S.PROTECTED) and set(S.RESEARCH_COLUMNS) <= set(S.CUT_COLUMNS)
    assert S.KINDS == ("PICK", "PIPELINE", plan_publication.DIAGNOSTIC) and S.TECHNICAL == plan_publication.TECHNICAL == paper_book.TECHNICAL
    assert S.SYMBOL.pattern == paper_book._SYM_RE.pattern.strip("^$")                                            # the plan table's pattern, matched whole
    assert {"VERIFIED", "UNVERIFIED"} == set(S.CUT_QUALITIES)


def test_s02_it_imports_no_other_script_and_does_no_reading():
    tree = ast.parse((ROOT / "scripts" / "plan_ledger_shape.py").read_text(encoding="utf-8"))
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | \
        {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert imported == {"__future__", "datetime", "math", "re", "typing"}
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Call) and getattr(n.func, "id", "") in ("open", "print", "exec", "eval")]


def test_s03_days_clocks_whole_numbers_and_plain_numbers_are_exact():
    assert S.is_day("2026-12-08") and not any(S.is_day(v) for v in ("2026-12-8", "2026-13-01", "2026-02-30", "2026-12-08 ", " 2026-12-08", "2026-12-08 07:34", "", None, 20261208,
                                                                    dt.date(2026, 12, 8)))
    assert S.is_clock("2026-12-08 07:34") and not any(S.is_clock(v) for v in ("2026-12-08", "2026-12-08 7:34", "2026-12-08 24:00", "2026-12-08 07:60", "2026-12-08 07:34:00",
                                                                              "2026-12-08T07:34", "2026-12-08 07:34 ", "", None, dt.datetime(2026, 12, 8, 7, 34)))
    assert (S.integer_of(40), S.integer_of("40"), S.integer_of(40.0), S.integer_of("0")) == (40, 40, 40, 0)
    assert all(S.integer_of(v) is None for v in (40.0000003, "40.0", "40.0000003", "1.9", 1.9, "40 ", " 40", "+40", "-1", "4e1", "", None, True, "forty", float("nan"), float("inf"),
                                                 "040", "00", "\uff14\uff10"))                      # as the workbook shows a number: no leading zero, plain digits
    assert (S.number_of(12.75), S.number_of("12.75"), S.number_of(12), S.number_of("-3.5"), S.number_of("0")) == (12.75, 12.75, 12.0, -3.5, 0.0)
    assert all(S.number_of(v) is None for v in ("12.75x", "1,275", "1e3", " 12", "12 ", "12.", ".5", "+1", "--1", "", None, True, "n/a", float("nan"), float("inf"), dt.date(2026, 12, 8),
                                                "012.75", "00.5", "-012"))
    assert (S.number_of("0.5"), S.number_of("-0.5"), S.number_of("12.750"), S.number_of("10")) == (0.5, -0.5, 12.75, 10.0)
    assert S.blank(None) and S.blank("") and not S.blank(" ") and not S.blank(0)


def test_s04_what_the_plan_writes_is_in_form_as_text_and_as_numbers():
    assert S.row_faults(row("PICK")) == [] and S.row_faults(row("PIPELINE")) == [] and S.row_faults(row(S.DIAGNOSTIC)) == []
    assert S.row_faults(row("PICK", Rank=1, Entry=12.5, Qty=40, Stop=11.0, **{"Zone Low": 12, "Zone High": 12.75, "Alloc SAR": 1875.5, "Score": 81.5})) == []   # a day's first cut
    assert S.row_faults(row("PIPELINE", **{"Source Render": None, "Score": None, "ROI 12M %": "", "Labels": None, "Waiting For": "", "Name": None})) == []
    assert S.row_faults(row("PIPELINE", Status="WAIT", **{"Status Reason": "a later run", "Last Price": "7.31", "Status At (Riyadh)": "2026-12-08 21:20", "Filled": "a note"})) == []
    assert S.row_faults(row("PIPELINE", Symbol="0440.HK", Ccy="HKD")) == [] and S.row_faults(row("PIPELINE", Symbol="BRK-B")) == []
    assert S.row_faults(row("PICK", TP1=None, TP2="")) == [] and S.row_faults(row(S.DIAGNOSTIC, TP1=None, **{"Zone Low": None})) == []   # a target is not always set
    assert S.row_faults(row("PIPELINE", Entry=None)) == [] and S.row_faults(row("PIPELINE", Entry="")) == []      # a page without a price: the plan writes no entry
    assert S.row_faults(row("PIPELINE", Ccy=None)) == [] and S.row_faults(row("PIPELINE", Ccy="")) == []          # a page without a currency: the plan writes none
    assert S.row_faults(row("PIPELINE", Name="N/A", Labels="#1 of the list")) == []                               # words, not a spreadsheet error
    assert S.head_faults(S.LEDGER_HEADINGS) == [] and S.head_faults(list(S.LEDGER_HEADINGS)) == []
    assert S.head_faults(S.LEDGER_HEADINGS[:-1]) == ["the tab has 28 heading(s) and they are not the ledger's 29"]
    assert S.head_faults([h.upper() for h in S.LEDGER_HEADINGS]) != [] and S.head_faults(S.LEDGER_HEADINGS + ("Extra",)) != []


@pytest.mark.parametrize("kind,change,columns", [
    ("PIPELINE", {"Entry": "12.75x"}, ["Entry"]),                                                   # the six false passes of the review of 1 Jan
    ("PIPELINE", {"Rank": "1.9"}, ["Rank"]), ("PIPELINE", {"Rank": 1.9}, ["Rank"]),
    ("PIPELINE", {"Ccy": "US"}, ["Ccy"]), ("PIPELINE", {"Ccy": 840}, ["Ccy"]),
    ("PICK", {"Qty": "40.0000003"}, ["Qty"]), ("PICK", {"Qty": 40.0000003}, ["Qty"]),
    ("PIPELINE", {"Kind": "BROKEN"}, ["Kind"]),
    ("PIPELINE", {"Plan Date": "2026-12-8"}, ["Plan Date", "Cut At (Riyadh)"]),                     # dates and clocks
    ("PIPELINE", {"Plan Date": "2026-12-09"}, ["Cut At (Riyadh)"]),                                 # a cut on another day than its plan date
    ("PIPELINE", {"Plan Date": dt.datetime(2026, 12, 8)}, ["Plan Date", "Cut At (Riyadh)"]),        # a date cell is not the text the plan writes
    ("PIPELINE", {"Cut At (Riyadh)": "2026-12-08 07:34:00"}, ["Cut At (Riyadh)"]),
    ("PIPELINE", {"Cut At (Riyadh)": None}, ["Cut At (Riyadh)"]),
    ("PIPELINE", {"Source Render": "yesterday"}, ["Source Render"]),
    ("PIPELINE", {"Status At (Riyadh)": "2026-12-08"}, ["Status At (Riyadh)"]),
    ("PIPELINE", {"Cut Quality": "verified"}, ["Cut Quality"]), ("PIPELINE", {"Cut Quality": None}, ["Cut Quality"]),
    ("PIPELINE", {"Kind": "pipeline"}, ["Kind"]), ("PIPELINE", {"Kind": None}, ["Kind"]),
    ("PIPELINE", {"Rank": "0"}, ["Rank"]), ("PIPELINE", {"Rank": None}, ["Rank"]), ("PIPELINE", {"Rank": "1st"}, ["Rank"]),
    ("PIPELINE", {"Symbol": "zzb.xx"}, ["Symbol"]), ("PIPELINE", {"Symbol": "ZZ B"}, ["Symbol"]), ("PIPELINE", {"Symbol": ""}, ["Symbol"]),
    ("PIPELINE", {"Symbol": "^ZZB"}, ["Symbol"]), ("PIPELINE", {"Symbol": 2222}, ["Symbol"]), ("PIPELINE", {"Symbol": "ZZB.XX "}, ["Symbol"]),
    ("PIPELINE", {"Ccy": "usd"}, ["Ccy"]), ("PIPELINE", {"Ccy": "USDT"}, ["Ccy"]), ("PIPELINE", {"Ccy": "USD "}, ["Ccy"]), ("PIPELINE", {"Ccy": " "}, ["Ccy"]),
    ("PICK", {"Entry": None}, ["Entry"]), (S.DIAGNOSTIC, {"Entry": ""}, ["Entry"]),
    ("PIPELINE", {"Entry": "0"}, ["Entry"]), ("PIPELINE", {"Entry": "-7.25"}, ["Entry"]), ("PIPELINE", {"Entry": "7,25"}, ["Entry"]), ("PIPELINE", {"Entry": " "}, ["Entry"]),
    ("PIPELINE", {"Name": "#N/A"}, ["Name"]), ("PIPELINE", {"Labels": "#REF!"}, ["Labels"]), ("PIPELINE", {"Score": "#DIV/0!"}, ["Score"]),
    ("PICK", {"Stop": "#VALUE!"}, ["Stop"]), ("PIPELINE", {"Filled": "#ERROR!"}, ["Filled"]),
    ("PIPELINE", {"Score": "high"}, ["Score"]), ("PIPELINE", {"ROI 12M %": "12%"}, ["ROI 12M %"]), ("PIPELINE", {"Last Price": "1e3"}, ["Last Price"]),
    ("PIPELINE", {"Name": 12}, ["Name"]), ("PIPELINE", {"Labels": 3.5}, ["Labels"]), ("PIPELINE", {"Filled": True}, ["Filled"]),
    ("PIPELINE", {"Zone Low": "7"}, ["Zone Low"]), ("PIPELINE", {"Stop": "6"}, ["Stop"]), ("PIPELINE", {"Qty": "10"}, ["Qty"]),      # a pipeline row has no level and no size,
    ("PIPELINE", {"Zone High": "8"}, ["Zone High"]), ("PIPELINE", {"Alloc SAR": "1875.5"}, ["Alloc SAR"]), ("PIPELINE", {"Risk SAR": "225"}, ["Risk SAR"]),   # no amount, no risk
    ("PIPELINE", {"TP1": "14"}, ["TP1"]), ("PIPELINE", {"TP2": 15.5}, ["TP2"]),                                                        # and no target
    ("PICK", {"Qty": None}, ["Qty"]), ("PICK", {"Qty": "0"}, ["Qty"]), ("PICK", {"Stop": None}, ["Stop"]), ("PICK", {"Zone Low": ""}, ["Zone Low"]),
    ("PICK", {"Zone High": "0"}, ["Zone High"]), ("PICK", {"Alloc SAR": "a lot"}, ["Alloc SAR"]), ("PICK", {"Alloc SAR": None}, ["Alloc SAR"]),
    ("PICK", {"Risk SAR": ""}, ["Risk SAR"]), ("PICK", {"Waiting For": "confirmation 2/3"}, ["Waiting For"]),                           # a pick is sized, and waits for nothing
    (S.DIAGNOSTIC, {"Qty": "40"}, ["Qty"]), (S.DIAGNOSTIC, {"Alloc SAR": "10"}, ["Alloc SAR"]), (S.DIAGNOSTIC, {"Risk SAR": "1"}, ["Risk SAR"]),
    (S.DIAGNOSTIC, {"Waiting For": "a word"}, ["Waiting For"]),
    (S.DIAGNOSTIC, {"Labels": "evidence rule PASS"}, ["Labels"]), (S.DIAGNOSTIC, {"Labels": None}, ["Labels"])])
def test_s05_nothing_else_is_forgiven(kind, change, columns):
    assert S.row_faults(row(kind, **change)) == columns


def test_s05b_a_plan_date_never_stands_under_a_later_one():
    days = lambda *ds: [row("PIPELINE", **{"Plan Date": d, "Cut At (Riyadh)": d + " 07:34"}) for d in ds]  # noqa: E731
    assert S.order_faults(days("2026-12-08", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-10")) == [] and S.order_faults([]) == []
    assert S.order_faults(days("2026-12-08", "2026-12-10", "2026-12-09")) == ["1 row(s) stand under a later plan date"]
    assert S.order_faults(days("2026-12-10", "2026-12-08", "2026-12-09", "2026-12-10")) == ["2 row(s) stand under a later plan date"]
    assert S.order_faults(days("2026-12-08", "8 Dec", "2026-12-09") + [row("PIPELINE")[:-1]]) == []      # a row without its plan date is a fault of its form


def test_s05c_a_day_is_cut_once_and_no_row_repeats_another():
    pick, other, queue = row("PICK"), row("PIPELINE"), row("PIPELINE", Symbol="ZZC.XX", Rank="3")
    later = lambda r: [v.replace("2026-12-08", "2026-12-09") if isinstance(v, str) else v for v in r]  # noqa: E731 - the same row on the next day
    assert S.grid_faults([]) == [] and S.grid_faults([pick, other, queue, later(pick), later(other)]) == []
    assert S.grid_faults([pick, list(pick), other]) == ["1 row(s) repeat the plan date, the kind and the symbol of another row"]       # the first pick once more
    assert S.grid_faults([pick, list(pick), list(pick), other, list(other)]) == ["3 row(s) repeat the plan date, the kind and the symbol of another row"]
    assert S.grid_faults([pick, row("PIPELINE", Symbol="ZZA.XX")]) == []                           # the same symbol under another kind is another key
    assert S.grid_faults([pick, row("PICK", Rank="2", Entry="13", Name="Another name")]) == ["1 row(s) repeat the plan date, the kind and the symbol of another row"]
    for column, value in (("Cut At (Riyadh)", "2026-12-08 09:15"), ("Source Render", "2026-12-08 09:12"), ("Source Render", None), ("Cut Quality", "UNVERIFIED")):
        recut = row("PIPELINE", Symbol="ZZC.XX", **{column: value})
        assert S.grid_faults([pick, other, recut]) == ["1 plan date(s) hold more than one cut time, source render or cut quality"], column
        assert S.grid_faults([pick, other, recut, later(pick), later(other)]) == ["1 plan date(s) hold more than one cut time, source render or cut quality"]
        assert S.grid_faults([pick, recut, later(pick), later(recut)]) == ["2 plan date(s) hold more than one cut time, source render or cut quality"]
    bare = lambda r, v: r[:COL["Source Render"]] + [v] + r[COL["Source Render"] + 1:]              # noqa: E731
    assert S.grid_faults([bare(pick, None), bare(other, ""), bare(queue, None)]) == []              # no source render is one value, as an empty text or as no cell
    assert S.grid_faults([bare(pick, None), bare(queue, "  ")]) == ["1 plan date(s) hold more than one cut time, source render or cut quality"]      # blanks are not empty
    both = S.grid_faults([pick, list(pick), row("PIPELINE", **{"Cut Quality": "UNVERIFIED"})])
    assert both == ["1 row(s) repeat the plan date, the kind and the symbol of another row", "1 plan date(s) hold more than one cut time, source render or cut quality"]
    assert S.grid_faults([pick, row("PICK", **{"Plan Date": "8 Dec"}), row("PICK", **{"Plan Date": "8 Dec"}), pick[:-1], pick[:-1]]) == []    # a row without its plan date is a fault of its form
    assert not any(word in " ".join(both) for word in ("ZZA", "2026", "07:34", "VERIFIED", "PICK"))  # counts, and no value


def test_s06_faults_are_counted_by_column_and_name_no_value():
    rows = [row("PICK"), row("PIPELINE", Entry="12.75x", Rank="1.9"), row("PIPELINE", Entry="secret 99.125"), row(S.DIAGNOSTIC), row("PIPELINE")[:-1]]
    faults, by_column = S.form_faults(rows)
    assert faults == ["3 row(s) do not hold what a ledger row may hold: Rank 1, Entry 2, its width 1"] and by_column == {"Rank": 1, "Entry": 2, "its width": 1}
    assert S.form_faults([row("PICK"), row("PIPELINE")]) == ([], {}) and S.form_faults([]) == ([], {})
    assert "secret" not in faults[0] and "99.125" not in faults[0] and "12.75" not in faults[0] and "ZZ" not in faults[0]
    assert S.row_faults(row("PIPELINE") + ["beyond"]) == ["its width"]
