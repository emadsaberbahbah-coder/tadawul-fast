"""scripts/plan_ledger_archive.py 1.0.0: the plan's ledger, whole, into a table of its own - the labels kept apart, and
the writer off. Every symbol, price and label here is invented."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import plan_ledger_archive as A  # noqa: E402

H = A.LEDGER_HEADINGS
COL = {n: i for i, n in enumerate(H)}
NOW = dt.datetime(2027, 1, 2, 4, 40, 5, tzinfo=dt.timezone.utc)
TRIAL_LABEL = "[observe] trial 15: 22 share(s), limit 50.50, stop 46"
LABELS_1 = "evidence rule PASS \u00b7 " + TRIAL_LABEL


def row(day, kind, rank, symbol, entry, labels="", status_at="", name=""):
    r = [""] * len(H)
    r[COL["Plan Date"]], r[COL["Cut At (Riyadh)"]], r[COL["Kind"]], r[COL["Rank"]] = day, day + " 07:34", kind, rank
    r[COL["Symbol"]], r[COL["Entry"]], r[COL["Labels"]], r[COL["Status At (Riyadh)"]], r[COL["Name"]] = symbol, entry, labels, status_at, name
    return r


def grid():
    return [list(H),
            row("2026-12-08", "PICK", 1, "ZZA.XX", 12.5, LABELS_1, "2026-12-08 19:20", "\u0634\u0631\u0643\u0629 \"quoted\" \\ back"),
            row("2026-12-08", "PIPELINE", 2, "ZZB.XX", 7.0),
            row("2026-12-09", "PIPELINE", 1, "ZZC.XX", 101.25, "confirmation 2/3")]


def rebuilt(record):
    """What the read-back's SQL rebuilds from a stored row: its cells with the label put back, joined by U+001F."""
    cells = list(record["cells"])
    cells[A.LABELS] = record["sealed_labels"] or ""
    return hashlib.sha256("\x1f".join(cells).encode("utf-8")).hexdigest()


class Store:
    """The three calls a write makes, recorded. The read-back is answered from what was loaded, as the table would."""

    def __init__(self, already=0, back=None, created=True, load_fails=False):
        self.calls, self.already, self.back, self.created, self.load_fails, self.data = [], already, back, created, load_fails, b""

    def as_dict(self):
        return {"ensure": self.ensure, "query": self.query, "load": self.load}

    def ensure(self):
        self.calls.append("ensure")
        return self.created

    def query(self, what, key):
        self.calls.append(what)
        if what == "already":
            return [{"n": str(self.already)}]
        if self.back is not None:
            return [self.back]
        stored = [json.loads(x) for x in self.data.decode("utf-8").splitlines() if json.loads(x)["capture_id"] == key]
        return [{"n": str(len(stored)), "odd": str(sum(1 for r in stored if len(r["cells"]) != 29)), "unsealed": str(sum(1 for r in stored if r["cells"][22] != "")),
                 "bad": str(sum(1 for r in stored if rebuilt(r) != r["row_sha256"])),
                 "d": hashlib.sha256("\n".join(r["row_sha256"] for r in sorted(stored, key=lambda r: r["row_num"])).encode()).hexdigest(),
                 "k": str(len({r["snapshot_sha256"] for r in stored}))}]

    def load(self, data, capture_id):
        self.calls.append("load")
        if self.load_fails:
            raise RuntimeError("load plan_ledger_snapshots: job not done after 600s")
        self.data, self.capture_id = data, capture_id


# ------------------------------------------------------------------------------------------------------------ the grid
def test_a01_a_whole_ledger_is_taken_cell_for_cell():
    rows, faults = A.check_grid(grid())
    assert faults == [] and [n for n, _c in rows] == [2, 3, 4] and all(len(c) == 29 for _n, c in rows)
    assert rows[0][1][COL["Entry"]] == "12.5" and rows[1][1][COL["Entry"]] == "7" and rows[0][1][COL["Rank"]] == "1"
    short = [r[:4] for r in grid()[1:]]                                                            # rows cut off before their kind and symbol
    assert A.check_grid([list(H)] + short)[1] == ["3 row(s) lack a plan date, a cut time, a kind or a symbol"]
    trailing = [list(H)] + [r[:COL["Status At (Riyadh)"] + 1] for r in grid()[1:]]                 # the API drops trailing empty cells
    assert A.check_grid(trailing)[1] == [] and len(A.check_grid(trailing)[0][0][1]) == 29
    assert A.check_grid(grid() + [[""] * 29, []])[1] == []                                         # empty rows after the last row are no gap
    assert A.cell_text(None) == "" and A.cell_text(7.0) == "7" and A.cell_text(0.1 + 0.2) == "0.30000000000000004" and A.cell_text(True) == "TRUE"


@pytest.mark.parametrize("change,word", [
    (lambda g: g.__setitem__(0, list(H[:-1])), "28 heading(s)"),
    (lambda g: g.__setitem__(0, list(H) + ["Extra"]), "30 heading(s)"),
    (lambda g: g.__setitem__(0, [h.upper() for h in H]), "29 heading(s) and they are not the ledger's 29"),
    (lambda g: g.insert(2, [""] * 29), "stand after an empty row"),
    (lambda g: g[1].append("beyond"), "beyond the 29 columns"),
    (lambda g: g[2].__setitem__(COL["Symbol"], " "), "lack a plan date, a cut time, a kind or a symbol"),
    (lambda g: g[2].__setitem__(COL["Plan Date"], "8 Dec"), "lack a plan date"),
    (lambda g: g[3].__setitem__(COL["Cut At (Riyadh)"], ""), "lack a plan date"),
    (lambda g: g[3].__setitem__(COL["Name"], "a\x1fb"), "the character that joins a row's cells"),
    (lambda g: g.__delitem__(slice(1, None)), "holds no row"),
    (lambda g: g.clear(), "0 heading(s)")])
def test_a02_a_ledger_that_is_not_whole_is_not_taken(change, word, capsys, monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    g = grid()
    change(g)
    faults = A.check_grid(g)[1]
    assert faults and word in " ".join(faults) and "ZZ" not in " ".join(faults)
    store = Store()
    assert A.run(g, write=True, now=NOW, run_id="1", store=store.as_dict()) == 1 and store.calls == []
    assert "Nothing was created or loaded." in capsys.readouterr().out


# -------------------------------------------------------------------------------------------------------- the snapshot
def test_a03_a_snapshot_keeps_every_cell_the_stamps_and_digests_of_the_rows_as_written():
    rows, _f = A.check_grid(grid())
    records, snapshot, capture_id = A.build_snapshot(rows, NOW, "77")
    assert capture_id == "pl-20270102T044005Z-" + snapshot[:8] and re.fullmatch(r"[0-9a-f]{64}", snapshot)
    first = records[0]
    assert list(first) == [f["name"] for f in A.SCHEMA]
    assert (first["snapshot_date"], first["captured_at"], first["run_id"], first["row_num"]) == ("2027-01-02", "2027-01-02T04:40:05Z", "77", 2)
    assert (first["plan_date"], first["cut_at"], first["status_at"], first["kind"]) == ("2026-12-08", "2026-12-08 07:34", "2026-12-08 19:20", "PICK")
    assert records[1]["status_at"] is None and all(r["rows_in_snapshot"] == 3 for r in records) and A.build_snapshot(rows, NOW, "")[0][0]["run_id"] is None
    for (n, written), r in zip(rows, records):
        assert r["row_sha256"] == hashlib.sha256("\x1f".join(written).encode("utf-8")).hexdigest() == A.row_digest(written) == rebuilt(r)
        assert [c for i, c in enumerate(r["cells"]) if i != 22] == [c for i, c in enumerate(written) if i != 22] and r["row_num"] == n
    assert snapshot == hashlib.sha256("\n".join(r["row_sha256"] for r in records).encode()).hexdigest() and {r["snapshot_sha256"] for r in records} == {snapshot}
    changed = grid()
    changed[3][COL["Waiting For"]] = "another word"                                                # one cell of a column the plan table drops
    assert A.build_snapshot(A.check_grid(changed)[0], NOW, "77")[1] != snapshot
    assert A.build_snapshot(rows, NOW + dt.timedelta(hours=1), "78")[1] == snapshot                # the digest is of the ledger, not of the run
    lines = A.ndjson(records).decode("utf-8").splitlines()
    assert len(lines) == 3 and json.loads(lines[0])["cells"][COL["Symbol"]] == "ZZA.XX" and json.loads(lines[0])["cells"][COL["Name"]] == grid()[1][COL["Name"]]


def test_a04_the_labels_are_kept_apart_and_never_printed(capsys):
    rows, _f = A.check_grid(grid())
    records, snapshot, _c = A.build_snapshot(rows, NOW, "")
    assert all(r["cells"][22] == "" and len(r["cells"]) == 29 for r in records)                    # no label among the cells, whatever it says
    assert [r["sealed_labels"] for r in records] == [LABELS_1, None, "confirmation 2/3"]           # as written; an empty cell stays empty
    assert not any("trial" in c or "confirmation" in c for r in records for c in r["cells"])
    relabelled = grid()
    relabelled[1][COL["Labels"]] = "evidence rule PASS"                                            # the same row without its trial label
    other, other_snapshot, _c = A.build_snapshot(A.check_grid(relabelled)[0], NOW, "")
    assert other[0]["cells"] == records[0]["cells"] and other[0]["row_sha256"] != records[0]["row_sha256"] and other_snapshot != snapshot
    assert "has_trial_label" not in records[0] and not any("trial" in f["name"] for f in A.SCHEMA)  # no open column tells which rows are in the trial
    assert A.run(grid(), write=False, now=NOW, run_id="1") == 0
    out = capsys.readouterr().out
    assert "3 row(s) of 2 plan date(s), 2026-12-08 to 2026-12-09; 2 with labels, kept apart; snapshot " + snapshot in out
    for secret in ("ZZA", "ZZB", "ZZC", "trial", "50.50", "12.5", "confirmation", "evidence rule", "quoted"):
        assert secret not in out, secret


# ------------------------------------------------------------------------------------------------------------ the gate
def test_a05_the_writer_is_off_unless_asked_twice(monkeypatch, capsys):
    store = Store()
    monkeypatch.delenv(A.SWITCH, raising=False)
    assert A.switch_on() is False
    assert A.run(grid(), write=True, now=NOW, run_id="1", store=store.as_dict()) == 0 and store.calls == []
    assert "TFB_PLAN_LEDGER_ARCHIVE is not on" in capsys.readouterr().out
    for value in ("off", "true", "1", "ON ", "enforce", "", "on\n", "observe"):
        monkeypatch.setenv(A.SWITCH, value)
        assert A.switch_on() is (value.strip().lower() == "on")
    monkeypatch.setenv(A.SWITCH, "off")
    assert A.run(grid(), write=True, now=NOW, run_id="1", store=store.as_dict()) == 0 and store.calls == []
    monkeypatch.setenv(A.SWITCH, "on")
    assert A.run(grid(), write=False, now=NOW, run_id="1", store=store.as_dict()) == 0 and store.calls == []
    assert "writer off (no --write): nothing was created or loaded" in capsys.readouterr().out


def test_a06_a_write_is_one_load_and_a_read_back_of_the_stored_rows(monkeypatch, capsys):
    monkeypatch.setenv(A.SWITCH, "on")
    store = Store()
    assert A.run(grid(), write=True, now=NOW, run_id="9", store=store.as_dict()) == 0
    assert store.calls == ["ensure", "already", "load", "read_back"] and len(store.data.splitlines()) == 3
    out = capsys.readouterr().out
    assert "ARCHIVED " + store.capture_id + ": 3 row(s), table created; read back: the same count, every row's digest rebuilt from its stored cells" in out
    again = Store(already=3)
    assert A.run(grid(), write=True, now=NOW, run_id="9", store=again.as_dict()) == 0 and again.calls == ["ensure", "already"]
    assert "stored already: nothing was loaded" in capsys.readouterr().out
    good = Store()
    A.run(grid(), write=True, now=NOW, run_id="9", store=good.as_dict())
    answer = good.query("read_back", good.capture_id)[0]
    capsys.readouterr()
    for change, word in (({"n": "2"}, "2 row(s) stored against 3 sent"), ({"odd": "1"}, "1 stored row(s) do not hold 29 cells"),
                         ({"unsealed": "1"}, "1 hold a label among the cells"), ({"bad": "1"}, "1 stored row(s) do not rebuild to their own digest"),
                         ({"d": "0" * 64}, "do not make the snapshot's digest"), ({"k": "2"}, "do not make the snapshot's digest"),
                         ({"d": None}, "do not make the snapshot's digest"), ({"bad": None}, "-1 stored row(s) do not rebuild")):
        bad = Store(back=dict(answer, **change))
        assert A.run(grid(), write=True, now=NOW, run_id="9", store=bad.as_dict()) == 1, change
        out = capsys.readouterr().out
        assert "READ-BACK DIFFERS: " in out and word in out and "ARCHIVED" not in out
    assert A.run(grid(), write=True, now=NOW, run_id="9", store=Store(back={}).as_dict()) == 1     # a read-back with no answer is not a pass
    assert A.read_back_faults(answer, 3, json.loads(good.data.splitlines()[0])["snapshot_sha256"]) == []


def test_a07_a_load_that_fails_is_not_tried_again(monkeypatch):
    monkeypatch.setenv(A.SWITCH, "on")
    store = Store(load_fails=True)
    with pytest.raises(RuntimeError):
        A.run(grid(), write=True, now=NOW, run_id="9", store=store.as_dict())
    assert store.calls == ["ensure", "already", "load"]                                            # one load, no second try, no read-back
    import inspect
    src = inspect.getsource(A.run) + inspect.getsource(A.main)
    assert src.count('store["load"](') == 1 and "while " not in src and "for _ in" not in src and "sleep" not in src   # one call, in no loop


def test_a08_the_two_reads_are_selects_that_the_read_only_helper_takes():
    from scripts import evidence_board as E
    already, back = A.sql_already("p.d", "a" * 64), A.sql_read_back("p.d", "pl-20270102T044005Z-0a1b2c3d")
    assert "`p.d.plan_ledger_snapshots`" in already and "`p.d.plan_ledger_snapshots`" in back
    assert "snapshot_date = '2027-01-02' AND capture_id = 'pl-20270102T044005Z-0a1b2c3d'" in back and "ORDER BY row_num" in back
    assert "ARRAY_TO_STRING(ARRAY(SELECT IF(o = 22, IFNULL(sealed_labels, ''), c) FROM UNNEST(cells) AS c WITH OFFSET o ORDER BY o), '\\x1f')" in back
    assert "STRING_AGG(row_sha256, '\\n' ORDER BY row_num)" in back and "ARRAY_LENGTH(cells) != 29" in back and "cells[SAFE_OFFSET(22)] != ''" in back

    class Session:
        def post(self, url, **kw):
            return type("R", (), {"status_code": 200, "json": lambda s: {"jobComplete": True, "schema": {"fields": []}, "rows": []}})()
    for sql in (already, back):
        assert E.bq_query(Session(), "p", "US", sql) == []                                         # its own guard takes both: no word of a write
    for bad in ("a" * 63, "A" * 64, "x' OR '1'='1", ""):
        with pytest.raises(ValueError):
            A.sql_already("p.d", bad)
    for bad in ("pl-1", "pl-20270102T044005Z-0a1b2c3d' --", "pl-20270102T044005Z-0A1B2C3D", ""):
        with pytest.raises(ValueError):
            A.sql_read_back("p.d", bad)


def test_a09_the_table_is_its_own_and_nothing_calls_the_writer():
    from scripts import archive_to_bigquery as G
    from scripts import daily_plan
    assert A.TABLE == "plan_ledger_snapshots" and A.LEDGER_TAB == daily_plan.LEDGER_TAB == "_Daily_Plan" and A.LABELS == 22 == list(daily_plan.LEDGER_HEADERS).index("Labels")
    assert list(H) == list(daily_plan.LEDGER_HEADERS) and len(H) == 29                             # the writer's own list is the Daily Plan's
    import ast
    tree = ast.parse((ROOT / "scripts" / "plan_ledger_archive.py").read_text(encoding="utf-8"))
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | \
        {"%s.%s" % (n.module, a.name) for n in ast.walk(tree) if isinstance(n, ast.ImportFrom) for a in n.names}
    assert {m for m in imported if m.startswith("scripts")} == {"scripts.archive_to_bigquery", "scripts.evidence_board"}   # neither the verifier nor a producer
    assert A.LEDGER_TAB not in [t for t, _h in G.TABS] and A.TABLE not in {G.table_name(t) for t, _h in G.TABS}
    assert G.table_name(A.LEDGER_TAB) == G.table_name(daily_plan.PAGE_TAB) != A.TABLE              # why the page archive is not the place for it
    names = [f["name"] for f in A.SCHEMA]
    assert len(names) == len(set(names)) == 14 and "sealed_labels" in names and {f["type"] for f in A.SCHEMA} <= {"DATE", "TIMESTAMP", "STRING", "INTEGER"}
    assert {f["name"]: f["mode"] for f in A.SCHEMA}["cells"] == "REPEATED" and "SEALED" in {f["name"]: f["description"] for f in A.SCHEMA}["sealed_labels"]
    for f in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        text = f.read_text(encoding="utf-8")
        assert "plan_ledger_archive" not in text or f.name == "ci.yml", f.name                      # no workflow runs it
        assert A.SWITCH not in text, f.name                                                         # no workflow can switch it on
    registry = (ROOT / "config" / "operating_registry_v1.json").read_text(encoding="utf-8")
    assert A.SWITCH not in registry and "plan_ledger" not in registry                               # and the frozen registry does not know it
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_plan_ledger_archive.py" in ci and "python scripts/plan_ledger_archive.py" not in ci
