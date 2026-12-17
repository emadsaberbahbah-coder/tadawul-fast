"""research_reconcile 1.0.0 - the reconciliation the research registry asks for before any return.

The archive is faked: each query is answered by what it asks for. No real share appears.

C1   the report: coverage, integrity, dropped rows, bars, identity and split candidates, in counts
C2   the open items: not yet read, unreadable or failed, integrity, unlinked ISIN groups; none when all is clean
C3   an 'ok' fetch with no bars, a count, date or span mismatch, or a fetch in the wrong table is an integrity item;
     orphan, superseded and failed-fetch bars are reported and are not
C4   the queries read the four research tables only and change nothing; the list id and fund codes are checked
C5   the collector's rule for a name's state: 'ok' first, then 'no_data', then the latest status
C6   main(): the switch reads nothing; without --write nothing is created or loaded; the report file is written
C7   main() --write: one dated row appended, its SHA-256 the report's
C8   the log, the summary and the report name no symbol; a stop says where and names no symbol
C9   an answer that is short or missing a track stops the run with exit 1, never a quiet zero
C10  the pin, the workflow and the read-only source
"""
import datetime as dt
import hashlib
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402
import research_reconcile as rr  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 17, 12, 5, 0, tzinfo=UTC)
LIST_ID = "rl-20261217T072551Z-d20c92bb"


def clean_answers():
    return {
        "head": [{"list_id": LIST_ID, "captured": "2026-12-17 07:25:51+00"}],
        "coverage": [
            {"tier": "1", "delisted": "false", "names": "10", "ok": "10", "ok_empty": "0", "no_data": "0",
             "unreadable": "0", "failed": "0", "other": "0", "not_read": "0"},
            {"tier": "1", "delisted": "true", "names": "8", "ok": "6", "ok_empty": "0", "no_data": "2",
             "unreadable": "0", "failed": "0", "other": "0", "not_read": "0"},
            {"tier": "2", "delisted": "false", "names": "5", "ok": "5", "ok_empty": "0", "no_data": "0",
             "unreadable": "0", "failed": "0", "other": "0", "not_read": "0"},
        ],
        "funds": [{"names": "3", "ok": "3", "ok_empty": "0", "no_data": "0", "unreadable": "0", "failed": "0",
                   "other": "0", "not_read": "0"}],
        "off": [{"n": "0"}],
        "integrity": [
            {"track": "fund", "ok_fetches": "3", "recorded_not_stored": "0", "count_mismatch": "0",
             "duplicate_dates": "0", "span_mismatch": "0", "bars_counted": "300", "orphan_bars": "0",
             "bars_on_not_ok": "0", "superseded_bars": "0", "wrong_table_fetches": "0"},
            {"track": "stock", "ok_fetches": "21", "recorded_not_stored": "0", "count_mismatch": "0",
             "duplicate_dates": "0", "span_mismatch": "0", "bars_counted": "4000", "orphan_bars": "0",
             "bars_on_not_ok": "0", "superseded_bars": "0", "wrong_table_fetches": "0"},
        ],
        "dropped": [{"tier": "2", "delisted": "false", "band": "1_to_10pct", "names": "2", "dropped": "9", "kept": "200"}],
        "bars": [
            {"track": "fund", "bars": "300", "high_below_low": "0", "close_outside": "0", "open_outside": "0",
             "no_adj_close": "0", "no_volume": "0", "zero_volume": "1", "flat_zero_volume": "1", "weekend": "0",
             "after_capture": "0", "names_with_bars": "3"},
            {"track": "stock", "bars": "4000", "high_below_low": "0", "close_outside": "2", "open_outside": "3",
             "no_adj_close": "0", "no_volume": "0", "zero_volume": "40", "flat_zero_volume": "30", "weekend": "0",
             "after_capture": "0", "names_with_bars": "21"},
        ],
        "identity": [{"names": "23", "no_isin": "12", "isin_groups": "0", "isin_group_codes": "0",
                      "isin_groups_both_lists": "0", "isin_groups_across_tiers": "0", "renamed_codes": "1",
                      "renamed_bases": "1", "renamed_bases_held_again": "1", "codes_on_both_lists": "0"}],
        "splits": [{"tier": "1", "events": "4", "names": "3", "reverse_events": "2"}],
    }


def kind_of(sql):
    if "GROUP BY list_id ORDER BY MAX(captured_at)" in sql:
        return "head"
    if "FROM UNNEST([" in sql:
        return "funds"
    if "NOT IN (SELECT symbol FROM" in sql:
        return "off"
    if "AS recorded_not_stored" in sql:
        return "integrity"
    if "AS band" in sql:
        return "dropped"
    if "AS flat_zero_volume" in sql:
        return "bars"
    if "AS isin_groups" in sql:
        return "identity"
    if "AS reverse_events" in sql:
        return "splits"
    if "AS not_read" in sql:
        return "coverage"
    raise AssertionError("a query this test does not know")


class Archive:
    def __init__(self, answers=None):
        self.answers = answers or clean_answers()
        self.sql = []
        self.labels = []
        self.loads = []
        self.ensured = []

    def query_all(self, session, project, location, sql, *, page_rows=5000, max_waits=30, label="x"):
        self.sql.append(sql)
        self.labels.append(label)
        ans = self.answers[kind_of(sql)]
        if isinstance(ans, Exception):
            raise ans
        return json.loads(json.dumps(ans))

    def ensure_table(self, session, project, dataset, table, spec=None):
        self.ensured.append((table, spec))
        return True

    def load(self, session, project, dataset, location, table, day, rows, run_id, schema=None, disposition=None):
        self.loads.append({"table": table, "day": day, "rows": rows, "schema": schema, "disposition": disposition})
        return len(rows)


@pytest.fixture
def arc(monkeypatch, tmp_path):
    a = Archive()
    monkeypatch.setattr(cs, "query_all", a.query_all)
    monkeypatch.setattr(asd, "ensure_table", a.ensure_table)
    monkeypatch.setattr(asd, "load", a.load)
    monkeypatch.setenv("TFB_RESEARCH_RECONCILE", "on")
    monkeypatch.setenv("GITHUB_RUN_ID", "77")
    monkeypatch.setenv("GITHUB_SHA", "abc123")
    a.out = tmp_path / "r.json"
    a.go = lambda *args: rr.main(["--out", str(a.out), *args], session=object(), now_fn=lambda: NOW)
    return a


# --------------------------------------------------------------------------- C1
def test_c1_the_report_holds_every_part_in_counts(arc):
    assert arc.go() == 0
    rep = json.loads(arc.out.read_text(encoding="utf-8"))
    assert rep["list_id"] == LIST_ID and rep["list_captured_day"] == "2026-12-17" and rep["made_at"] == "2026-12-17T12:05:00Z"
    assert [c["tier"] + c["delisted"] for c in rep["coverage"]["stocks"]] == ["1false", "1true", "2false"]
    assert rep["coverage"]["stocks"][1] == {"tier": "1", "delisted": "true", "names": 8, "ok": 6, "ok_empty": 0,
                                           "no_data": 2, "unreadable": 0, "failed": 0, "other": 0, "not_read": 0}
    assert rep["coverage"]["funds"]["names"] == 3 and rep["coverage"]["fetched_not_on_list"] == 0
    assert [r["track"] for r in rep["integrity"]] == ["fund", "stock"] and rep["integrity"][1]["bars_counted"] == 4000
    assert rep["bars"][1]["flat_zero_volume"] == 30 and rep["identity"]["renamed_bases_held_again"] == 1
    assert rep["splits"] == [{"tier": "1", "events": 4, "names": 3, "reverse_events": 2}]
    assert rep["dropped"][0]["dropped"] == 9
    assert rep["thresholds"] == {"split_up": 1.8, "split_down": 0.55, "adjusted_still": 0.15}
    assert re.fullmatch(r"[0-9a-f]{64}", rep["registry_sha256"]) and rep["script_version"] == rr.__version__
    assert set(arc.labels) == {"research-reconcile"}
    assert len(arc.sql) == 9


# --------------------------------------------------------------------------- C2
def test_c2_clean_has_no_open_item(arc):
    assert arc.go() == 0
    assert json.loads(arc.out.read_text(encoding="utf-8"))["blocks"] == []


@pytest.mark.parametrize("where,field,block", [
    ("coverage", "not_read", "not_yet_read"),
    ("funds", "not_read", "not_yet_read"),
    ("coverage", "unreadable", "unreadable_or_failed"),
    ("coverage", "failed", "unreadable_or_failed"),
    ("coverage", "other", "unreadable_or_failed"),
    ("coverage", "ok_empty", "integrity"),
])
def test_c2_each_coverage_item_opens_its_block(arc, where, field, block):
    arc.answers[where][0][field] = "1"
    assert arc.go() == 0
    assert json.loads(arc.out.read_text(encoding="utf-8"))["blocks"] == [block]


def test_c2_isin_groups_stay_open_until_linked(arc):
    arc.answers["identity"][0]["isin_groups"] = "2"
    arc.answers["coverage"][2]["not_read"] = "4"
    assert arc.go() == 0
    assert json.loads(arc.out.read_text(encoding="utf-8"))["blocks"] == ["not_yet_read", "isin_groups_unlinked"]


# --------------------------------------------------------------------------- C3
@pytest.mark.parametrize("field,opens", [
    ("recorded_not_stored", True), ("count_mismatch", True), ("duplicate_dates", True), ("span_mismatch", True),
    ("wrong_table_fetches", True), ("orphan_bars", False), ("superseded_bars", False), ("bars_on_not_ok", False),
])
def test_c3_integrity_items(arc, field, opens):
    arc.answers["integrity"][1][field] = "5"
    assert arc.go() == 0
    rep = json.loads(arc.out.read_text(encoding="utf-8"))
    assert rep["integrity"][1][field] == 5
    assert rep["blocks"] == (["integrity"] if opens else [])


# --------------------------------------------------------------------------- C4
def test_c4_the_queries_read_four_tables_and_change_nothing(arc):
    assert arc.go() == 0
    tables = set()
    for sql in arc.sql:
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|DROP|CREATE|ALTER)\b", sql, re.I)
        tables |= set(re.findall(r"`project-2e3530e6-2311-4aa3-b36\.tfb_archive\.([a-z_]+)`", sql))
    assert tables == {"research_symbols", "research_fetches", "research_stock_bars", "research_fund_bars"}
    assert sum(LIST_ID in s for s in arc.sql) == 5


def test_c4_a_strange_list_id_or_code_or_name_is_refused():
    t = rr.Tables("p", "d")
    for bad in ("x' OR '1'='1", "", "rl-2026"):
        with pytest.raises(RuntimeError, match="cannot read"):
            rr.sql_coverage(t, bad)
    with pytest.raises(ValueError):
        rr.sql_funds(t, ["SPY", "X'Y"])
    with pytest.raises(ValueError):
        rr.sql_bars(t, "2026-12-17' OR 1=1")
    for bad in ("p.d", "p`x", ""):
        with pytest.raises(ValueError):
            rr.Tables(bad, "d")


def test_c4_a_strange_list_id_in_the_archive_stops_the_run(arc, capsys):
    arc.answers["head"] = [{"list_id": "x' OR '1'='1", "captured": "2026-12-17"}]
    assert arc.go() == 1
    assert "cannot read" in capsys.readouterr().err
    assert len(arc.sql) == 1


# --------------------------------------------------------------------------- C5
def test_c5_the_state_follows_the_collector():
    sql = rr.sql_coverage(rr.Tables("p", "d"), LIST_ID)
    assert ("CASE WHEN LOGICAL_OR(status = 'ok') THEN 'ok' WHEN LOGICAL_OR(status = 'no_data') THEN 'no_data'"
            in sql)
    assert "ORDER BY fetched_at DESC, fetch_id DESC LIMIT 1)[OFFSET(0)]" in sql
    assert "COUNTIF(s.state IS NULL) AS not_read" in sql and "LEFT JOIN" in sql
    assert list(rr.STATES) == ["ok", "ok_empty", "no_data", "unreadable", "failed", "other", "not_read"]
    assert tuple(rr.BLOCKS) == ("not_yet_read", "unreadable_or_failed", "integrity", "isin_groups_unlinked")


# --------------------------------------------------------------------------- C6
def test_c6_the_switch_reads_nothing(arc, monkeypatch, capsys):
    monkeypatch.setenv("TFB_RESEARCH_RECONCILE", "off")
    assert arc.go("--write") == 0
    assert arc.sql == [] and arc.loads == [] and not arc.out.exists()
    assert "off: nothing was read" in capsys.readouterr().err


def test_c6_without_write_nothing_is_created_or_loaded(arc, capsys):
    assert arc.go() == 0
    assert arc.ensured == [] and arc.loads == [] and arc.out.exists()
    assert "not recorded" in capsys.readouterr().err


# --------------------------------------------------------------------------- C7
def test_c7_write_appends_one_dated_row(arc):
    assert arc.go("--write") == 0
    assert [e[0] for e in arc.ensured] == ["research_reconciliations"] and arc.ensured[0][1] == rr.SPEC_RECON
    assert len(arc.loads) == 1
    ld = arc.loads[0]
    assert ld["table"] == "research_reconciliations" and ld["day"] is None and ld["disposition"] == "WRITE_APPEND"
    assert ld["schema"] == rr.SCHEMA_RECON and len(ld["rows"]) == 1
    row = ld["rows"][0]
    text = arc.out.read_text(encoding="utf-8").rstrip("\n")
    assert row["report"] == text and row["report_sha256"] == hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert row["reconciled_at"] == "2026-12-17T12:05:00Z" and row["list_id"] == LIST_ID and row["blocks"] == ""
    assert row["run_id"] == "77" and row["code_commit"] == "abc123" and row["script_version"] == rr.__version__
    assert [f["name"] for f in rr.SCHEMA_RECON] == list(row)


def test_c7_open_items_are_in_the_row(arc):
    arc.answers["coverage"][0]["not_read"] = "3"
    arc.answers["identity"][0]["isin_groups"] = "1"
    assert arc.go("--write") == 0
    assert arc.loads[0]["rows"][0]["blocks"] == "not_yet_read,isin_groups_unlinked"


# --------------------------------------------------------------------------- C8
def test_c8_no_symbol_anywhere(arc, capsys):
    assert arc.go("--write") == 0
    err = capsys.readouterr().err
    assert err.count(f"[research_reconcile v{rr.__version__}]") >= 10
    assert ".US" not in err and ".US" not in arc.out.read_text(encoding="utf-8")
    assert "open items: none" in err


def test_c8_a_stop_says_where_and_names_no_symbol(arc, capsys):
    arc.answers["bars"] = RuntimeError("bad bar on ZQA.US and ZQB_old.US")
    assert arc.go("--write") == 1
    err = capsys.readouterr().err
    assert "ZQA" not in err and "ZQB" not in err and "<symbol>" in err
    assert "research_reconcile.py:" in err and "build_report" in err
    assert arc.loads == [] and not arc.out.exists()


# --------------------------------------------------------------------------- C9
@pytest.mark.parametrize("kind,answer", [
    ("head", []), ("funds", []), ("off", []), ("identity", []),
    ("integrity", [{"track": "stock", "ok_fetches": "1"}]),
])
def test_c9_a_short_answer_stops_the_run(arc, kind, answer):
    arc.answers[kind] = answer
    assert arc.go("--write") == 1
    assert arc.loads == [] and not arc.out.exists()


# --------------------------------------------------------------------------- C10
def test_c10_pin_workflow_and_read_only_source():
    assert rr.__version__ == "1.0.0"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_reconcile", "1.0.0",' in pins
    src = (ROOT / "scripts" / "research_reconcile.py").read_text(encoding="utf-8")
    assert src.count("asd.load(") == 1 and src.count('disposition="WRITE_APPEND"') == 1
    for word in ("WRITE_TRUNCATE", "DELETE ", "TRUNCATE TABLE", "DROP TABLE", "requests.delete"):
        assert word not in src
    wf_path = ROOT / ".github" / "workflows" / "research_reconcile.yml"
    wf = wf_path.read_text(encoding="utf-8")
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(wf)
    on = doc.get("on", doc.get(True))
    assert [c["cron"] for c in on["schedule"]] == ["47 5 18-31 12 *"]
    steps = doc["jobs"]["reconcile"]["steps"]
    assert steps[0]["id"] == "window" and '"$(date -u +%Y)" != "2026"' in steps[0]["run"]
    assert all(s["if"].startswith("steps.window.outputs.open == 'true'") for s in steps[1:])
    assert "scripts/research_reconcile.py" in wf and "contents: read" in wf and "contents: write" not in wf
    assert "TFB_RESEARCH_RECONCILE: ${{ vars.TFB_RESEARCH_RECONCILE || 'on' }}" in wf
    assert "actions/upload-artifact" in wf and "research_reconcile.json" in wf
