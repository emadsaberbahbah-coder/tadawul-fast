"""scripts/plan_ledger_archive.py 1.0.2: the plan's ledger, whole, into a private table of its own - nothing forgiven, the
read-back complete, and the writer off. Every symbol, price and label here is invented."""
from __future__ import annotations

import ast
import datetime as dt
import hashlib
import inspect
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import plan_ledger_archive as A  # noqa: E402
from scripts import plan_ledger_shape as S  # noqa: E402

H = A.LEDGER_HEADINGS
COL = A.COL
NOW = dt.datetime(2027, 1, 2, 4, 40, 5, 123456, tzinfo=dt.timezone.utc)
OTHER = {"capture_id": "pl-20270102T074005Z-10", "captured_micros": "1798875605000000", "run_id": "10"}     # a capture of another run, its id its own time's and run's
TRIAL_LABEL = "[observe] trial 15: 22 share(s), limit 50.50, stop 46"
LABELS_1 = "evidence rule PASS \u00b7 " + TRIAL_LABEL
NAME_1 = "\u0634\u0631\u0643\u0629 \"quoted\" \\ back"


def row(day, kind, rank, symbol, entry, **over):
    """A row as the API gives it: text as text, a number cell as a number, an empty cell as ''."""
    r = [""] * len(H)
    base = {"Plan Date": day, "Cut At (Riyadh)": day + " 07:34", "Source Render": day + " 07:31", "Cut Quality": "VERIFIED", "Kind": kind, "Rank": rank,
            "Symbol": symbol, "Ccy": "USD", "Entry": entry}
    if kind == "PICK":
        base.update({"Zone Low": "12", "Zone High": "12.75", "Stop": "11", "Qty": "40", "Alloc SAR": "1875.5", "Risk SAR": "225"})
    base.update(over)
    for name, value in base.items():
        r[COL[name]] = value
    return r


def grid():
    return [list(H),
            row("2026-12-08", "PICK", "1", "ZZA.XX", "12.5", Labels=LABELS_1, Name=NAME_1, Status="EXECUTED", Filled="an invented note",
                **{"Status At (Riyadh)": "2026-12-08 19:20", "Last Price": "12.9"}),
            row("2026-12-08", "PIPELINE", 2, "ZZB.XX", 7.0, Score=0.1 + 0.2),                         # a day's first cut: its numbers are still numbers
            row("2026-12-09", "PIPELINE", "1", "ZZC.XX", "101.25", Labels="a gate's reason", **{"Waiting For": "confirmation 2/3"})]


def micros(stamp):
    return int(dt.datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc).timestamp()) * 1000000


def answer(stored, rows):
    """sql_stored's ONE row for the stored rows of one snapshot, computed as BigQuery computes it: every field a string and none a
    null - the query says "none" where a value does not exist; a null is left out of a count of distinct values and of a least value."""
    def rebuilt(r):
        return hashlib.sha256("\x1f".join(r["cells"]).encode("utf-8")).hexdigest()

    def cell(r, i):
        return r["cells"][i] if i < len(r["cells"]) else None
    if not stored:
        return [{"n": "0", "captures": "0", "capture_id": A.NONE, "stamps": "0", "captured_micros": A.NONE, "runs": "0", "run_id": A.NONE, "unnamed": "0", "dates_off": "0",
                 "declared_off": "0", "first_row": A.NONE, "last_row": A.NONE, "distinct_rows": "0", "odd": "0", "bad": "0", "projected_off": "0", "d": A.NONE}]
    ordered = sorted(stored, key=lambda r: r["row_num"])
    ids, stamps = [r["capture_id"] for r in stored if r["capture_id"] is not None], [r["captured_at"] for r in stored if r["captured_at"] is not None]
    return [{"n": str(len(stored)), "captures": str(len(set(ids))), "capture_id": min(ids) if ids else A.NONE,
             "stamps": str(len(set(stamps))), "captured_micros": str(min(micros(s) for s in stamps)) if stamps else A.NONE,
             "runs": str(len({r["run_id"] or "" for r in stored})), "run_id": min(r["run_id"] or "" for r in stored),
             "unnamed": str(sum(1 for r in stored if r["capture_id"] is None or r["captured_at"] is None)),
             "dates_off": str(sum(1 for r in stored if r["captured_at"] is None or r["snapshot_date"] != r["captured_at"][:10])),
             "declared_off": str(sum(1 for r in stored if r["rows_in_snapshot"] != rows)),
             "first_row": str(min(r["row_num"] for r in stored)), "last_row": str(max(r["row_num"] for r in stored)), "distinct_rows": str(len({r["row_num"] for r in stored})),
             "odd": str(sum(1 for r in stored if len(r["cells"]) != 29)), "bad": str(sum(1 for r in stored if rebuilt(r) != r["row_sha256"])),
             "projected_off": str(sum(1 for r in stored if (r["plan_date"], r["cut_at"], r["kind"], r["status_at"] or "") != (cell(r, 0), cell(r, 1), cell(r, 4), cell(r, 27)))),
             "d": hashlib.sha256("\n".join(r["row_sha256"] for r in ordered).encode()).hexdigest()}]


class Store:
    """The calls a write makes, recorded. What the table holds is answered from the rows it holds, as the table would; a job name is
    taken once, as BigQuery takes it."""

    def __init__(self, table=None, created=True, load_fails=False, jobs=(), answers=None, spoil=None):
        self.table, self.created, self.load_fails, self.jobs, self.answers, self.spoil, self.calls = list(table or []), created, load_fails, set(jobs), answers, spoil, []

    def as_dict(self):
        return {"ensure": self.ensure, "stored": self.stored, "held": self.held, "load": self.load}

    def ensure(self):
        self.calls.append("ensure")
        return self.created

    def stored(self, snapshot, rows):
        self.calls.append("stored")
        if self.answers:
            return self.answers.pop(0)
        return answer([r for r in self.table if r["snapshot_sha256"] == snapshot], rows)

    def held(self, name):
        self.calls.append("held")
        return name in self.jobs

    def load(self, data, name):
        self.calls.append("load")
        if self.load_fails:
            raise RuntimeError("load plan_ledger_snapshots: job not done after 600s")
        if name in self.jobs:
            raise RuntimeError("load plan_ledger_snapshots: start HTTP 409 Already Exists")
        self.jobs.add(name)
        loaded = [json.loads(line) for line in data.decode("utf-8").splitlines()]
        self.table += self.spoil(loaded) if self.spoil else loaded


def run(g=None, store=None, write=True, now=NOW, run_id="9", valued=None, refused=""):
    g = grid() if g is None else g
    return A.run(g, g if valued is None else valued, write=write, now=now, run_id=run_id, store=store.as_dict() if store else None, refused=refused)


def snapshot_of(g=None):
    rows, faults, _c = A.check_grid(g or grid(), g or grid())
    assert faults == []
    return A.build_snapshot(rows, NOW, "9")


# ------------------------------------------------------------------------------------------------------------ the grid
def test_a01_a_whole_ledger_is_taken_cell_for_cell_as_written():
    rows, faults, counts = A.check_grid(grid(), grid())
    assert faults == [] and [n for n, _c in rows] == [2, 3, 4] and all(len(c) == 29 and all(isinstance(x, str) for x in c) for _n, c in rows)
    assert counts == {"rows": 3, "picks": 1, "pipeline": 2, "diagnostic": 0}
    assert rows[0][1][COL["Entry"]] == "12.5" and rows[1][1][COL["Entry"]] == "7" and rows[1][1][COL["Rank"]] == "2" and rows[1][1][COL["Score"]] == "0.30000000000000004"
    assert rows[0][1][COL["Labels"]] == LABELS_1 and rows[0][1][COL["Name"]] == NAME_1               # the complete record: nothing is left out of the cells
    trailing = [list(H)] + [r[:COL["Status At (Riyadh)"] + 1] for r in grid()[1:]]                   # the API drops trailing empty cells
    short = A.check_grid(trailing, trailing)
    assert short[1] == [] and len(short[0][0][1]) == 29
    tail = grid() + [[""] * 29, []]
    assert A.check_grid(tail, tail)[1] == []                                                       # empty rows after the last row are no gap
    assert A.cell_text(None) == "" and A.cell_text(7.0) == "7" and A.cell_text(7) == "7" and A.cell_text(0.1 + 0.2) == "0.30000000000000004" and A.cell_text("07") == "07"


def _set(at, column, value):
    return lambda g: g[at].__setitem__(COL[column], value)


@pytest.mark.parametrize("change,word", [
    (lambda g: g.__setitem__(0, list(H[:-1])), "28 heading(s)"),
    (lambda g: g.__setitem__(0, list(H) + ["Extra"]), "30 heading(s)"),
    (lambda g: g.__setitem__(0, [h.upper() for h in H]), "29 heading(s) and they are not the ledger's 29"),
    (lambda g: g.__setitem__(0, [h + " " for h in H]), "29 heading(s) and they are not the ledger's 29"),
    (lambda g: g.insert(2, [""] * 29), "stand after an empty row"),
    (lambda g: g[1].append("beyond"), "beyond the 29 columns"),
    (_set(2, "Symbol", " "), "Symbol 1"), (_set(2, "Symbol", "zzb.xx"), "Symbol 1"), (_set(2, "Plan Date", "8 Dec"), "Plan Date 1"),
    (_set(2, "Plan Date", 46364), "Plan Date 1"),                                                  # a date cell where the plan writes text
    (_set(3, "Cut At (Riyadh)", ""), "Cut At (Riyadh) 1"), (_set(3, "Cut At (Riyadh)", "2026-12-10 07:34"), "Cut At (Riyadh) 1"),
    (_set(3, "Kind", "BROKEN"), "Kind 1"), (_set(3, "Rank", "1.9"), "Rank 1"), (_set(3, "Rank", 1.9), "Rank 1"), (_set(3, "Entry", "101.25x"), "Entry 1"),
    (_set(1, "Qty", "40.0000003"), "Qty 1"), (_set(1, "Qty", 40.0000003), "Qty 1"), (_set(1, "Qty", ""), "Qty 1"), (_set(2, "Qty", "5"), "Qty 1"),
    (_set(1, "Stop", "#REF!"), "Stop 1"), (_set(3, "Name", "#N/A"), "Name 1"), (_set(3, "Filled", True), "Filled 1"), (_set(3, "Ccy", "usd"), "Ccy 1"),
    (_set(3, "Name", "a\x1fb"), "the character that joins a row's cells"),
    (lambda g: g.append(row("2026-12-08", "PIPELINE", "3", "ZZD.XX", "3")), "1 row(s) stand under a later plan date"),
    (_set(1, "Entry", "012.5"), "Entry 1"),
    (lambda g: g.__delitem__(slice(1, None)), "holds no row"),
    (lambda g: g.extend(row("2026-12-09", "PIPELINE", str(n), "ZZ%d.XX" % n, "1") for n in range(2, A.MAX_ROWS)), "beyond the 2100 a ledger can hold"),
    (lambda g: g.clear(), "0 heading(s)")])
def test_a02_a_ledger_that_is_not_whole_is_not_taken(change, word, capsys, monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    g = grid()
    change(g)
    faults = A.check_grid(g, g)[1]
    assert faults and word in " ".join(faults) and "ZZ" not in " ".join(faults) and "101.25" not in " ".join(faults), faults
    store = Store()
    assert run(g, store) == 1 and store.calls == []
    assert "NOT TAKEN: the ledger is not whole. Nothing was created or loaded." in capsys.readouterr().out


def test_a02b_a_formula_or_a_tab_that_changed_between_the_two_reads_is_not_taken(capsys, monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    as_stored = grid()
    as_stored[2][COL["Entry"]] = "=3.5*2"                                                          # the cell as it is stored; its value is the 7.0 the other read gives
    words = "the tab as stored and the tab as valued are not the same grid, cell for cell and type for type: it holds a formula, or it changed between the two reads"
    assert A.check_grid(as_stored, grid())[1] == [words] and A.check_grid(as_stored, grid())[0] == []
    later = grid() + [row("2026-12-09", "PIPELINE", "2", "ZZD.XX", "3")]                           # a run of the plan wrote between the reads
    assert A.check_grid(grid(), later)[1] == [words]
    store = Store()
    assert run(as_stored, store, valued=grid()) == 1 and store.calls == [] and "NOT TAKEN" in capsys.readouterr().out
    text_formula = grid()
    text_formula[3][COL["Name"]] = "=not a formula, a name written as text"                          # text that begins with = is stored and valued alike
    assert A.check_grid(text_formula, text_formula)[1] == []


# -------------------------------------------------------------------------------------------------------- the snapshot
def test_a02c_the_two_reads_are_the_same_cell_for_cell_and_type_for_type(capsys, monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    words = "the tab as stored and the tab as valued are not the same grid, cell for cell and type for type: it holds a formula, or it changed between the two reads"
    assert A.same_grid(grid(), grid()) and A.same_grid([], []) and A.same_grid([[1, "a", 2.5, True, ""]], [[1, "a", 2.5, True, ""]])
    for mine, theirs in ((True, 1), (1, True), (1, 1.0), (7.0, 7), (False, 0), (0, False), ("1", 1), (1, "1"), ("", None), (None, ""), (True, "TRUE"), (2.5, "2.5")):
        assert not A.same_grid([[mine]], [[theirs]]), (mine, theirs)                               # equal to Python, and not the same cell
    assert not A.same_grid([[1, 2]], [[1]]) and not A.same_grid([[1]], [[1], []]) and not A.same_grid([[1], [2]], [[2], [1]])
    first, second = grid(), grid()
    first[2][COL["Rank"]], second[2][COL["Rank"]] = True, 1                                         # a truth value on the first read, the number 1 on the second
    assert A.check_grid(first, second) == ([], [words], {"rows": 0, "picks": 0, "pipeline": 0, "diagnostic": 0})
    store = Store()
    assert run(first, store, valued=second) == 1 and store.calls == [] and "NOT TAKEN" in capsys.readouterr().out
    first[2][COL["Rank"]], second[2][COL["Rank"]] = 2, 2.0                                          # a whole number on one read, a number with a fraction on the other
    assert A.check_grid(first, second)[1] == [words]
    both = grid()
    both[2][COL["Rank"]] = True                                                                     # a truth value on both reads is no rank
    assert A.check_grid(both, [list(r) for r in both])[1] == ["1 row(s) do not hold what a ledger row may hold: Rank 1"]


def test_a02d_a_day_is_cut_once_and_no_row_repeats_another(capsys, monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    twice = grid()[:2] + [list(grid()[1])] + grid()[2:]                                             # the first pick once more
    assert A.check_grid(twice, twice)[1] == ["1 row(s) repeat the plan date, the kind and the symbol of another row"]
    store = Store()
    assert run(twice, store) == 1 and store.calls == []
    out = capsys.readouterr().out
    assert "NOT TAKEN: the ledger is not whole. Nothing was created or loaded." in out and "1 row(s) repeat the plan date, the kind and the symbol of another row" in out
    for column, value in (("Cut At (Riyadh)", "2026-12-08 09:15"), ("Source Render", "2026-12-08 09:12"), ("Source Render", ""), ("Cut Quality", "UNVERIFIED")):
        recut = grid()
        recut[2][COL[column]] = value                                                               # two cuts on one plan date
        assert A.check_grid(recut, recut)[1] == ["1 plan date(s) hold more than one cut time, source render or cut quality"], column
        store = Store()
        assert run(recut, store) == 1 and store.calls == [] and "NOT TAKEN" in capsys.readouterr().out
    assert "ZZ" not in out and "12.5" not in out and "trial" not in out


def test_a03_a_snapshot_keeps_every_cell_the_stamps_and_the_digests():
    rows, _f, _c = A.check_grid(grid(), grid())
    records, snapshot, mine = A.build_snapshot(rows, NOW, "77")
    assert mine == {"capture_id": "pl-20270102T044005Z-77", "captured_micros": micros("2027-01-02T04:40:05Z"), "run_id": "77"} and re.fullmatch(r"[0-9a-f]{64}", snapshot)
    assert snapshot[:8] not in mine["capture_id"] and A.capture_name(NOW, "") == "pl-20270102T044005Z-local"     # the id says nothing of what the capture holds
    first = records[0]
    assert list(first) == [f["name"] for f in A.SCHEMA]
    assert (first["snapshot_date"], first["captured_at"], first["run_id"], first["row_num"]) == ("2027-01-02", "2027-01-02T04:40:05Z", "77", 2)
    assert (first["plan_date"], first["cut_at"], first["status_at"], first["kind"]) == ("2026-12-08", "2026-12-08 07:34", "2026-12-08 19:20", "PICK")
    assert records[1]["status_at"] is None and all(r["rows_in_snapshot"] == 3 for r in records) and A.build_snapshot(rows, NOW, "")[0][0]["run_id"] is None
    for (n, written), r in zip(rows, records):
        assert r["cells"] == written and r["row_num"] == n and r["row_sha256"] == hashlib.sha256("\x1f".join(written).encode("utf-8")).hexdigest() == A.row_digest(written)
    assert snapshot == hashlib.sha256("\n".join(r["row_sha256"] for r in records).encode()).hexdigest() and {r["snapshot_sha256"] for r in records} == {snapshot}
    assert records[0]["cells"][COL["Labels"]] == LABELS_1 and len(records[0]["cells"]) == 29       # the complete 29-column record
    changed = grid()
    changed[3][COL["Waiting For"]] = "another word"                                                # one cell of a column the plan table drops
    assert snapshot_of(changed)[1] != snapshot
    assert A.build_snapshot(rows, NOW + dt.timedelta(hours=1), "78")[1] == snapshot                # the digest is of the ledger, not of the run
    assert A.job_name(snapshot) == "tfb_plan_ledger_" + snapshot and len(A.job_name(snapshot)) == 80
    lines = A.ndjson(records).decode("utf-8").splitlines()
    assert len(lines) == 3 and json.loads(lines[0])["cells"][COL["Symbol"]] == "ZZA.XX" and json.loads(lines[0])["cells"][COL["Name"]] == NAME_1
    for bad in ("a" * 63, "A" * 64, "x' OR '1'='1", ""):
        with pytest.raises(ValueError):
            A.job_name(bad)


def test_a04_research_reads_22_columns_and_no_digest_and_the_log_prints_no_cell(capsys):
    sql = A.research_select("p.private")
    assert sql.startswith("SELECT snapshot_date, captured_at, capture_id, row_num, rows_in_snapshot, cells[SAFE_OFFSET(0)] AS plan_date, ") and sql.endswith(" FROM `p.private.plan_ledger_snapshots`")
    picked = re.findall(r"cells\[SAFE_OFFSET\((\d+)\)\] AS (\w+)", sql)
    assert [H[int(i)] for i, _n in picked] == list(S.RESEARCH_COLUMNS) and len(picked) == 22 and len({n for _i, n in picked}) == 22
    assert not {H[int(i)] for i, _n in picked} & {"Labels", "Waiting For", "Status", "Status Reason", "Last Price", "Status At (Riyadh)", "Filled"}
    for word in ("sha256", "status", "labels", "waiting", "last_price", "filled", "run_id", " cells,", "cells FROM", "*"):
        assert word not in sql, word                                                               # no protected cell, no digest, not the cells as a whole
    assert dict((n, H[int(i)]) for i, n in picked)["roi_12m_pct"] == "ROI 12M %" and A.field_of("Cut At (Riyadh)") == "cut_at_riyadh"
    assert {"status_at", "row_sha256", "snapshot_sha256", "cells", "run_id"} & set(A.RESEARCH_FIELDS) == set()
    protected = {f["name"]: f["description"] for f in A.SCHEMA}
    assert all(protected[n].startswith(("PROTECTED", "PRIVATE")) for n in ("status_at", "cells", "row_sha256", "snapshot_sha256"))
    assert run(write=False) == 0
    out = capsys.readouterr().out
    assert "ledger: 3 row(s) of 2 plan date(s), 2026-12-08 to 2026-12-09; 1 pick(s), 2 pipeline, 0 diagnostic; read twice, the same grid; snapshot " + snapshot_of()[1] in out
    for secret in ("ZZA", "ZZB", "ZZC", "trial", "50.50", "12.5", "confirmation", "evidence rule", "quoted", "a gate", "an invented note", "EXECUTED"):
        assert secret not in out, secret


# ------------------------------------------------------------------------------------------------------------ the gate
def test_a05_the_writer_is_off_unless_asked_twice_and_refuses_the_research_dataset(monkeypatch, capsys):
    store = Store()
    monkeypatch.delenv(A.SWITCH, raising=False)
    assert A.switch_on() is False
    assert run(store=store) == 0 and store.calls == []
    assert "TFB_PLAN_LEDGER_ARCHIVE is not on" in capsys.readouterr().out
    for value in ("off", "true", "1", "ON ", "enforce", "", "on\n", "observe"):
        monkeypatch.setenv(A.SWITCH, value)
        assert A.switch_on() is (value.strip().lower() == "on")
    monkeypatch.setenv(A.SWITCH, "off")
    assert run(store=store) == 0 and store.calls == []
    monkeypatch.setenv(A.SWITCH, "on")
    assert run(store=store, write=False) == 0 and store.calls == []
    assert "writer off (no --write): nothing was created or loaded" in capsys.readouterr().out
    assert A.private_dataset("tfb_plan_ledger_private", "tfb_archive") == ""
    assert A.private_dataset("", "tfb_archive") == "TFB_PLAN_LEDGER_DATASET names no dataset"
    assert "names the research dataset" in A.private_dataset("tfb_archive", "tfb_archive") and "names the research dataset" in A.private_dataset("TFB_Archive", "tfb_archive")
    assert A.private_dataset("a.b", "tfb_archive") == A.private_dataset("x`; --", "tfb_archive") == "TFB_PLAN_LEDGER_DATASET is not the name of a dataset"
    for why in (A.private_dataset("", "tfb_archive"), A.private_dataset("tfb_archive", "tfb_archive")):
        assert run(store=store, refused=why) == 1 and store.calls == []                            # asked twice, and still no private place: nothing is written
        assert "REFUSED: %s. Nothing was created or loaded." % why in capsys.readouterr().out
    assert run(store=None) == 1 and "REFUSED: no store" in capsys.readouterr().out


def test_a06_a_write_is_one_load_named_by_the_snapshot_and_a_complete_read_back(monkeypatch, capsys):
    monkeypatch.setenv(A.SWITCH, "on")
    store = Store()
    assert run(store=store) == 0
    assert store.calls == ["ensure", "stored", "held", "load", "stored"] and len(store.table) == 3
    _records, snapshot, mine = snapshot_of()
    assert store.jobs == {"tfb_plan_ledger_" + snapshot}                                           # the load's name is the snapshot's whole digest
    out = capsys.readouterr().out
    assert "ARCHIVED pl-20270102T044005Z-9: 3 row(s), table created; read back whole: the count, the declared count, the sheet rows in sequence, one capture of this run" in out
    good = answer(store.table, 3)
    assert A.read_back_faults(good, 3, snapshot, mine) == [] and A.read_back_faults(good, 3, snapshot) == [] and A.stored_count(good) == 3

    def spoiled(**change):
        return [dict(good[0], **change)]
    assert A.read_back_faults(spoiled(**OTHER), 3, snapshot) == []                                  # stored by another run, and whole: its id is its own time's and run's
    for change, word in (({"n": "2"}, "2 row(s) stored against 3 in the snapshot"), ({"n": "6"}, "6 row(s) stored against 3 in the snapshot"),
                         ({"declared_off": "1"}, "1 stored row(s) declare another number of rows than 3"),
                         ({"first_row": "3"}, "the stored sheet rows are not 2 to 4, each once"), ({"last_row": "5"}, "the stored sheet rows are not 2 to 4, each once"),
                         ({"distinct_rows": "2"}, "the stored sheet rows are not 2 to 4, each once"),
                         ({"unnamed": "1"}, "1 stored row(s) name no capture or no capture time"),
                         ({"captures": "2"}, "the stored rows are of 2 capture(s), 1 capture time(s) and 1 run(s); one of each is needed"),
                         ({"stamps": "2"}, "of 1 capture(s), 2 capture time(s) and 1 run(s)"), ({"runs": "2"}, "of 1 capture(s), 1 capture time(s) and 2 run(s)"),
                         ({"capture_id": "pl-another"}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"capture_id": "INVALID"}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"captured_micros": "1"}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"captured_micros": str(mine["captured_micros"] + 1)}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"captured_micros": "99999999999999999"}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"run_id": "10"}, "the stored capture's id is not the one its capture time and its run give"),
                         ({"run_id": ""}, "the stored capture's id is not the one its capture time and its run give"),
                         (OTHER, "the stored capture is not this run's, by its id, its time or its run"),            # a whole capture of another run
                         ({"dates_off": "3"}, "3 stored row(s) hold a capture date that is not the date of their capture time"),
                         ({"odd": "1"}, "1 stored row(s) do not hold 29 cells"), ({"bad": "1"}, "1 stored row(s) do not rebuild to their own digest"),
                         ({"projected_off": "2"}, "2 stored row(s) hold a plan date, a cut time, a kind or a status time that is not their own cell's"),
                         ({"d": "0" * 64}, "the stored rows do not make the snapshot's digest")):
        assert word in " ".join(A.read_back_faults(spoiled(**change), 3, snapshot, mine)), change
        after = Store(answers=[answer([], 3), spoiled(**change)])                                   # nothing stored before; the read-back after the load says otherwise
        assert run(store=after) == 1 and after.calls == ["ensure", "stored", "held", "load", "stored"], change
        out = capsys.readouterr().out
        assert "READ-BACK DIFFERS: " in out and word in out and "ARCHIVED pl-" not in out and "Nothing is tried again." in out
    for malformed in ([], None, [good[0], good[0]], ["a row"], spoiled(n=None), spoiled(n="three"), spoiled(n="-1"), spoiled(bad=None), spoiled(bad=""), spoiled(n=3.0),
                      spoiled(odd=True), [{k: v for k, v in good[0].items() if k != "projected_off"}], [{k: v for k, v in good[0].items() if k != "unnamed"}],
                      spoiled(first_row=None), spoiled(last_row="four"), spoiled(d=None), spoiled(d="0" * 63), spoiled(d="Z" * 64), spoiled(run_id=None), spoiled(run_id=9),
                      spoiled(capture_id=None), spoiled(capture_id=""), spoiled(captured_micros=None), spoiled(captured_micros="soon"), spoiled(captures=None)):
        assert A.stored_count(malformed) is None
        assert A.read_back_faults(malformed, 3, snapshot, mine) == ["the table's answer about this snapshot is missing, malformed or not coherent"]
        after = Store(answers=[answer([], 3), malformed])
        assert run(store=after) == 1 and "READ-BACK DIFFERS: the table's answer about this snapshot is missing, malformed or not coherent" in capsys.readouterr().out
    assert A.stored_count(spoiled(n=3)) == 3                                                       # a whole number as a number is one too


def test_a06b_what_the_load_stored_is_checked_row_by_row(monkeypatch, capsys):
    monkeypatch.setenv(A.SWITCH, "on")

    def one_cell(records):
        records[1]["cells"][COL["Waiting For"]] = "another word"                                   # a cell changed on its way into the table
        return records

    def other_field(records):
        records[2]["cut_at"] = "2026-12-09 08:00"                                                  # a projected field that is not its own cell's
        return records

    def lost(records):
        return records[:2]                                                                         # a row lost

    def renumbered(records):
        records[2]["row_num"] = 9                                                                  # the sheet rows not in sequence
        return records

    def another_day(records):
        for r in records:
            r["snapshot_date"] = "2027-01-03"                                                      # a capture date that is not the date of its capture time
        return records
    for spoil, word in ((one_cell, "1 stored row(s) do not rebuild to their own digest"), (other_field, "1 stored row(s) hold a plan date, a cut time, a kind or a status time"),
                        (lost, "2 row(s) stored against 3 in the snapshot"), (renumbered, "the stored sheet rows are not 2 to 4, each once"),
                        (another_day, "3 stored row(s) hold a capture date that is not the date of their capture time")):
        store = Store(spoil=spoil)
        assert run(store=store) == 1, word
        out = capsys.readouterr().out
        assert "READ-BACK DIFFERS: " + word in out and "ARCHIVED pl-" not in out, word


def test_a07_a_stored_snapshot_counts_only_when_it_reads_back_whole(monkeypatch, capsys):
    monkeypatch.setenv(A.SWITCH, "on")
    first = Store()
    assert run(store=first) == 0
    capsys.readouterr()
    again = Store(table=first.table, jobs=first.jobs)
    assert run(store=again, now=NOW + dt.timedelta(hours=3), run_id="10") == 0 and again.calls == ["ensure", "stored"] and len(again.table) == 3
    assert "this exact snapshot is stored already and reads back whole, as one capture: nothing was loaded" in capsys.readouterr().out
    other_capture = [dict(r, capture_id="pl-20270102T074005Z-10", captured_at="2027-01-02T07:40:05Z", run_id="10") for r in first.table]
    damaged = [dict(r) for r in first.table]
    damaged[0] = dict(damaged[0], cells=damaged[0]["cells"][:22] + ["another label"] + damaged[0]["cells"][23:])
    for table, words in ((first.table[:1], ["1 row(s) stored against 3 in the snapshot", "the stored sheet rows are not 2 to 4, each once", "do not make the snapshot's digest"]),   # one row of three
                         (first.table + other_capture, ["6 row(s) stored against 3 in the snapshot", "of 2 capture(s), 2 capture time(s) and 2 run(s)"]),                        # six rows of three
                         (first.table + first.table, ["6 row(s) stored against 3 in the snapshot", "the stored rows do not make the snapshot's digest"]),                        # the same capture twice
                         (damaged, ["1 stored row(s) do not rebuild to their own digest"]),
                         ([dict(r, rows_in_snapshot=4) for r in first.table], ["3 stored row(s) declare another number of rows than 3"])):
        broken = Store(table=table)
        assert run(store=broken, now=NOW + dt.timedelta(hours=3), run_id="10") == 1 and broken.calls == ["ensure", "stored"], words   # verified, and nothing loaded over it
        out = capsys.readouterr().out
        assert all(w in out for w in words) and "STORED BUT NOT WHOLE: " in out and "Nothing was loaded over them." in out and "ARCHIVED pl-" not in out, words
    invalid = [dict(r, capture_id="INVALID") for r in first.table]                                   # whole in every count, under an id no capture has
    unnamed = [dict(first.table[0], capture_id=None)] + first.table[1:]                             # one row names no capture
    late = [dict(r, captured_at="2027-01-02T04:40:06Z") for r in first.table]                       # an id that is not its capture time's
    for table, words in ((invalid, ["the stored capture's id is not the one its capture time and its run give"]),
                         (late, ["the stored capture's id is not the one its capture time and its run give"]),
                         ([dict(r, run_id="11") for r in first.table], ["the stored capture's id is not the one its capture time and its run give"]),
                         (unnamed, ["1 stored row(s) name no capture or no capture time"])):
        broken = Store(table=table)
        assert run(store=broken, now=NOW + dt.timedelta(hours=3), run_id="10") == 1 and broken.calls == ["ensure", "stored"], words
        out = capsys.readouterr().out
        assert all(w in out for w in words) and "STORED BUT NOT WHOLE: " in out and "Nothing was loaded over them." in out and "ARCHIVED pl-" not in out, words
    assert A.read_back_faults(answer(other_capture, 3), 3, first.table[0]["snapshot_sha256"]) == []  # another run's whole capture is whole
    nothing = answer([], 3)[0]
    assert A.stored_count([nothing]) == 0
    for malformed in ([], None, [{"n": None}], [{"n": "3"}], ["a row"], [dict(nothing, n="many")],
                      [dict(nothing, captures="1", distinct_rows="3")],                             # "no row", and yet a capture and three sheet rows
                      [dict(nothing, captures="1")], [dict(nothing, distinct_rows="3")], [dict(nothing, bad="1")], [dict(nothing, unnamed="1")],
                      [dict(nothing, capture_id="pl-20270102T044005Z-9")], [dict(nothing, run_id="")], [dict(nothing, d="0" * 64)], [dict(nothing, first_row="2")],
                      [dict(nothing, captured_micros="0")], [dict(nothing, last_row="4")], [{k: v for k, v in nothing.items() if k != "stamps"}]):
        assert A.stored_count(malformed) is None, malformed
        silent = Store(answers=[malformed])
        assert run(store=silent) == 1 and silent.calls == ["ensure", "stored"]                      # no answer is not "nothing stored": the run stops
        assert "STOPPED: the table's answer about this snapshot is missing, malformed or not coherent. Nothing was loaded." in capsys.readouterr().out


@pytest.mark.parametrize("field", A.COUNTS + A.VALUES)
def test_a07b_the_answer_names_every_field_that_the_query_asks_for(monkeypatch, capsys, field):
    """1.0.1: a null is a field of the answer, an absent one is not - before the load ("no row of this snapshot") and after it."""
    monkeypatch.setenv(A.SWITCH, "on")
    first = Store()
    assert run(store=first) == 0
    capsys.readouterr()
    for whole, count in ((answer([], 3)[0], 0), (answer(first.table, 3)[0], 3)):
        assert set(whole) == set(A.COUNTS + A.VALUES) and A.stored_count([whole]) == count
        short = [{k: v for k, v in whole.items() if k != field}]
        assert A.stored_count(short) is None
        silent = Store(answers=[short])
        assert run(store=silent) == 1 and silent.calls == ["ensure", "stored"]                      # nothing is loaded on such an answer
        assert "STOPPED: the table's answer about this snapshot is missing, malformed or not coherent. Nothing was loaded." in capsys.readouterr().out
        after = Store(answers=[answer([], 3), short])
        assert run(store=after) == 1 and after.calls == ["ensure", "stored", "held", "load", "stored"]
        assert "READ-BACK DIFFERS: the table's answer about this snapshot is missing, malformed or not coherent" in capsys.readouterr().out


def told(row, names, cells=None):
    """BigQuery's own JSON for one row of the query, with these cells in place of the row's, through the archive's shared reader."""
    from scripts import evidence_board as E
    return E.parse_result({"schema": {"fields": [{"name": n} for n in names]}, "rows": [{"f": [{"v": row[n]} for n in names] if cells is None else cells}]})


def the_fields():
    """The query's fields, in its order."""
    return re.findall(r" AS ([a-z_]+)(?=,| FROM `)", A.sql_stored("p.d", "0" * 64, 3))


def test_a07c_the_fields_are_the_querys_own_and_a_count_closes_the_row():
    names = the_fields()
    assert sorted(names) == sorted(A.COUNTS + A.VALUES) and len(names) == len(set(names)) == 17
    assert names[-1] == "projected_off" in A.COUNTS                                                  # ruling 214 C: a count that is never null comes last
    sql = A.sql_stored("p.d", "0" * 64, 3)
    assert all(re.search(r"IFNULL\(CAST\(.+? AS STRING\), 'none'\) AS %s[, ]" % v, sql) for v in A.VALUES) and sql.count("'none'") == len(A.VALUES)
    nothing = answer([], 3)[0]
    assert None not in nothing.values() and {k for k, v in nothing.items() if v == A.NONE} == set(A.VALUES)
    assert told(nothing, names) == [nothing] and A.stored_count(told(nothing, names)) == 0           # a true answer about an empty table is believed
    assert A.stored_count(told(nothing, [n for n in names if n != "d"])) is None


def test_a07d_an_answer_cut_short_or_with_a_spoiled_cell_is_never_no_row(monkeypatch, capsys):
    """1.0.2, ruling 214 C: the shared reader makes a null of a cell that the row lacks and of one that is not a cell. Every length from
    0 to 16 of the 17 cells, and every cell spoiled in every way, for an empty and for a full answer: nothing is loaded, nothing is believed."""
    monkeypatch.setenv(A.SWITCH, "on")
    first, names = Store(), the_fields()
    assert run(store=first) == 0
    capsys.readouterr()
    for row, count in ((answer([], 3)[0], 0), (answer(first.table, 3)[0], 3)):
        cells = [{"v": row[n]} for n in names]
        assert A.stored_count(told(row, names, cells)) == count
        bad = [cells[:n] for n in range(17)]
        bad += [cells[:i] + [spoilt] + cells[i + 1:] for i in range(17) for spoilt in (None, {}, {"v": None}, "0", 0, [], [{"v": "0"}], {"V": "0"}, {"v": {}}, {"v": ["0"]}, {"v": ""}, {"v": "NONE"})
                if not (names[i] == "run_id" and count and spoilt in ({"v": ""}, {"v": "NONE"})) and not (names[i] == "capture_id" and count and spoilt == {"v": "NONE"})]
        assert len(bad) == 17 + 17 * 12 - (3 if count else 0)
        for cut in bad:
            got = told(row, names, cut)
            assert A.stored_count(got) is None, cut
            silent = Store(answers=[got])
            assert run(store=silent) == 1 and silent.calls == ["ensure", "stored"], cut
            after = Store(answers=[answer([], 3), got])
            assert run(store=after) == 1 and after.calls == ["ensure", "stored", "held", "load", "stored"], cut
    assert "ARCHIVED pl-" not in capsys.readouterr().out
    # the three left out above are well formed and false: a full answer that names no such run or capture fails its own check instead
    _records, snapshot, mine = snapshot_of()
    full = answer(first.table, 3)[0]
    for change in ({"run_id": ""}, {"run_id": "NONE"}, {"capture_id": "NONE"}):
        assert A.stored_count([dict(full, **change)]) == 3 and A.read_back_faults([dict(full, **change)], 3, snapshot, mine) != []


def test_a08_one_load_of_a_snapshot_and_none_tried_again(monkeypatch, capsys):
    monkeypatch.setenv(A.SWITCH, "on")
    store = Store(load_fails=True)
    with pytest.raises(RuntimeError):
        run(store=store)
    assert store.calls == ["ensure", "stored", "held", "load"]                                     # one load, no second try, no read-back
    _records, snapshot, _mine = snapshot_of()
    started = Store(jobs={A.job_name(snapshot)})                                                   # an earlier run's load of this very snapshot failed, or still runs
    assert run(store=started, run_id="10") == 1 and started.calls == ["ensure", "stored", "held"] and started.table == []
    assert "NOT ARCHIVED: a load of this very snapshot was started before, and the table holds no row of it. Nothing is loaded again." in capsys.readouterr().out

    class Overlapping(Store):
        """Two runs that overlap: both asked the table and the job list before either loaded."""
        def held(self, name):
            self.calls.append("held")
            return False
    shared = Overlapping()
    assert run(store=shared, run_id="9") == 0 and len(shared.table) == 3
    second = Overlapping(jobs=shared.jobs)
    second.table = shared.table
    second.answers = [answer([], 3)]                                                               # the second run looked before the first one's rows arrived
    with pytest.raises(RuntimeError, match="409"):
        run(store=second, run_id="10", now=NOW + dt.timedelta(seconds=30))
    assert len(second.table) == 3 and second.calls == ["ensure", "stored", "held", "load"]         # the name was taken: nothing was appended twice
    src = inspect.getsource(A.run) + inspect.getsource(A.main)
    assert src.count('store["load"](') == 1 and "while " not in src and "for _ in" not in src and "sleep" not in src   # one call, in no loop


def test_a08b_the_read_of_the_table_is_one_select_that_checks_every_row():
    from scripts import evidence_board as E
    sql = A.sql_stored("p.d", "a" * 64, 3)
    assert "`p.d.plan_ledger_snapshots`" in sql and sql.endswith("WHERE snapshot_sha256 = '" + "a" * 64 + "'") and "GROUP BY" not in sql      # one row, always
    for part in ("COUNT(*) AS n", "COUNT(DISTINCT capture_id) AS captures", "IFNULL(CAST(UNIX_MICROS(MIN(captured_at)) AS STRING), 'none') AS captured_micros", "COUNT(DISTINCT IFNULL(run_id, '')) AS runs",
                 "COUNTIF(snapshot_date IS DISTINCT FROM DATE(captured_at)) AS dates_off", "COUNTIF(rows_in_snapshot IS DISTINCT FROM 3) AS declared_off",
                 "IFNULL(CAST(MIN(row_num) AS STRING), 'none') AS first_row, IFNULL(CAST(MAX(row_num) AS STRING), 'none') AS last_row, COUNT(DISTINCT row_num) AS distinct_rows", "COUNTIF(ARRAY_LENGTH(cells) IS DISTINCT FROM 29) AS odd",
                 "COUNTIF(row_sha256 IS DISTINCT FROM TO_HEX(SHA256(ARRAY_TO_STRING(cells, '\\x1f')))) AS bad",
                 "CAST(plan_date AS STRING) IS DISTINCT FROM cells[SAFE_OFFSET(0)] OR cut_at IS DISTINCT FROM cells[SAFE_OFFSET(1)] OR kind IS DISTINCT FROM cells[SAFE_OFFSET(4)] "
                 "OR IFNULL(status_at, '') IS DISTINCT FROM cells[SAFE_OFFSET(27)]", "IFNULL(CAST(TO_HEX(SHA256(STRING_AGG(row_sha256, '\\n' ORDER BY row_num))) AS STRING), 'none') AS d"):
        assert part in sql, part
    assert set(A.COUNTS) <= set(re.findall(r" AS ([a-z_]+)", sql)) and set(answer([], 3)[0]) == set(re.findall(r" AS ([a-z_]+)", sql))

    class Session:
        def post(self, url, **kw):
            return type("R", (), {"status_code": 200, "json": lambda s: {"jobComplete": True, "schema": {"fields": []}, "rows": []}})()
    assert E.bq_query(Session(), "p", "US", sql) == []                                             # its own guard takes it: no word of a write
    assert E.bq_query(Session(), "p", "US", A.research_select("p.d")) == []
    for snapshot, rows in (("a" * 63, 3), ("A" * 64, 3), ("x' OR '1'='1", 3), ("", 3), ("a" * 64, 0), ("a" * 64, "3"), ("a" * 64, True)):
        with pytest.raises(ValueError):
            A.sql_stored("p.d", snapshot, rows)


def test_a09_the_table_is_its_own_and_nothing_calls_the_writer():
    from scripts import archive_to_bigquery as G
    from scripts import daily_plan
    assert A.TABLE == "plan_ledger_snapshots" and A.LEDGER_TAB == daily_plan.LEDGER_TAB == "_Daily_Plan"
    assert list(H) == list(daily_plan.LEDGER_HEADERS) and len(H) == 29 and A.MAX_ROWS > daily_plan.MAX_LEDGER_ROWS
    tree = ast.parse((ROOT / "scripts" / "plan_ledger_archive.py").read_text(encoding="utf-8"))
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | \
        {"%s.%s" % (n.module, a.name) for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) for a in n.names}
    assert {m for m in imported if m.startswith("scripts")} == {"scripts.plan_ledger_shape", "scripts.archive_to_bigquery", "scripts.archive_to_bigquery.SHEETS_API",
                                                                "scripts.evidence_board"}         # the shared form; neither the verifier nor a producer
    assert A.LEDGER_TAB not in [t for t, _h in G.TABS] and A.TABLE not in {G.table_name(t) for t, _h in G.TABS}
    assert G.table_name(A.LEDGER_TAB) == G.table_name(daily_plan.PAGE_TAB) != A.TABLE              # why the page archive is not the place for it
    names = [f["name"] for f in A.SCHEMA]
    assert len(names) == len(set(names)) == 13 and "sealed_labels" not in names and {f["type"] for f in A.SCHEMA} <= {"DATE", "TIMESTAMP", "STRING", "INTEGER"}
    assert {f["name"]: f["mode"] for f in A.SCHEMA}["cells"] == "REPEATED"
    for f in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        text = f.read_text(encoding="utf-8")
        assert "plan_ledger_archive" not in text or f.name == "ci.yml", f.name                      # no workflow runs it
        assert A.SWITCH not in text and A.PRIVATE not in text, f.name                               # no workflow can switch it on or name its dataset
    registry = (ROOT / "config" / "operating_registry_v1.json").read_text(encoding="utf-8")
    assert A.SWITCH not in registry and "plan_ledger" not in registry                               # and the frozen registry does not know it
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_ledger_archive.py" in ci and "python scripts/plan_ledger_archive.py" not in ci


class Resp:
    def __init__(self, status=200, body=None):
        self.status_code, self._body = status, body

    def json(self):
        return self._body


class Sheets:
    """The archive's session: it answers the two reads of the tab and the job list, and records every call."""

    def __init__(self, stored=None, valued=None, status=200, job=404):
        self.stored, self.valued, self.status, self.job, self.calls = stored or grid(), valued or grid(), status, job, []

    def get(self, url, **kw):
        self.calls.append(("GET", url))
        if "/jobs/" in url:
            return Resp(self.job)
        return Resp(self.status, {"values": self.stored if "valueRenderOption=FORMULA" in url else self.valued})

    def post(self, url, **kw):
        self.calls.append(("POST", url))
        raise AssertionError("a write left the script")

    put = post


def test_a10_a_run_reads_the_tab_twice_and_writes_nothing_unless_all_three_are_set(monkeypatch, capsys):
    for name in ("DEFAULT_SPREADSHEET_ID", "TFB_BQ_PROJECT"):
        monkeypatch.setenv(name, "invented")
    for name in (A.SWITCH, A.PRIVATE, "TFB_BQ_DATASET"):
        monkeypatch.delenv(name, raising=False)
    session = Sheets()
    assert A.main([], session=session, now=NOW) == 0
    assert [c[0] for c in session.calls] == ["GET", "GET"] and "valueRenderOption=FORMULA" in session.calls[0][1] and "valueRenderOption=UNFORMATTED_VALUE" in session.calls[1][1]
    assert all("/values/%27_Daily_Plan%27?" in c[1] and "dateTimeRenderOption=SERIAL_NUMBER" in c[1] for c in session.calls)
    assert "writer off (no --write)" in capsys.readouterr().out
    monkeypatch.setenv(A.SWITCH, "on")
    session = Sheets()
    assert A.main(["--write"], session=session, now=NOW) == 1 and len(session.calls) == 2           # asked twice, no private dataset: refused, nothing written
    assert "REFUSED: TFB_PLAN_LEDGER_DATASET names no dataset. Nothing was created or loaded." in capsys.readouterr().out
    monkeypatch.setenv(A.PRIVATE, "tfb_archive")
    session = Sheets()
    assert A.main(["--write"], session=session, now=NOW) == 1 and len(session.calls) == 2
    assert "REFUSED: TFB_PLAN_LEDGER_DATASET names the research dataset" in capsys.readouterr().out
    formula = grid()
    formula[2][COL["Entry"]] = "=3.5*2"
    session = Sheets(stored=formula)
    assert A.main([], session=session, now=NOW) == 1 and "it holds a formula, or it changed between the two reads" in capsys.readouterr().out
    assert A.main([], session=Sheets(status=403), now=NOW) == 2 and "NOT READ: RuntimeError" in capsys.readouterr().out
    monkeypatch.delenv("TFB_BQ_PROJECT")
    assert A.main([], session=Sheets(), now=NOW) == 2 and "NOT READ: RuntimeError" in capsys.readouterr().out
    with pytest.raises(ValueError):
        A.read_grid(Sheets(), "s", "_Daily_Plan", "FORMATTED_VALUE")
    assert A.job_exists(Sheets(job=200), "p", "US", "https://x", "n") is True and A.job_exists(Sheets(job=404), "p", "US", "https://x", "n") is False
    with pytest.raises(RuntimeError):
        A.job_exists(Sheets(job=500), "p", "US", "https://x", "n")
