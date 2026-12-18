"""research_reconcile 1.0.0 - the reconciliation the research registry asks for before any return.

The archive is faked: each query is answered by what it asks for. No real share appears.

C1   the report: coverage, integrity, dropped rows, bars, identity and split candidates, in counts
C2   the open items: not yet read, unreadable or failed, integrity, unlinked ISIN groups; none when all is clean
C3   integrity items: recorded but not stored, a count, date or span mismatch, bars under another name, a
     repeated fetch id, an 'ok' fetch with no bars; orphan, superseded and failed-fetch bars are reported only
C4   the queries read the four research tables only and change nothing; the list id and fund codes are checked
C5   the collector's rule for a name's state; the accepted fetch is matched on track, symbol and fetch id
C6   main(): the switch reads nothing; without --write nothing is created or loaded; the report file is written
C7   main() --write: the private list, then one dated row, its SHA-256 the report's
C8   the log, the summary and the report name no symbol; a stop says where and names no symbol
C9   an answer that is short or lacks a field stops the run with exit 1, never a quiet zero
C10  the pin, the workflow and the read-only source
C11  one snapshot: every table every query reads is read at the instant the first query took
C12  the parts must agree, or nothing is published
C13  the private exception list holds exactly what the counts say - one row a key, every detail of its shape,
     the members adding up - and never reaches the log or the report
C14  names with bars match the accepted fetches with bars; a null or broken count is refused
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
import research_history as rh  # noqa: E402
import research_reconcile as rr  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 17, 12, 5, 0, tzinfo=UTC)
AT = "2026-12-17 12:04:59.123456+00"
LIST_ID = "rl-20261217T072551Z-d20c92bb"
N_FUNDS = len(rh.fund_codes(rh.load_config()[0]))


def cell(tier, delisted, names, **states):
    c = {"tier": tier, "delisted": delisted, "names": str(names)}
    c.update({k: str(states.get(k, 0)) for k in rr.STATES})
    return c


def clean_answers():
    funds = {"names": str(N_FUNDS), "ok": str(N_FUNDS)}
    funds.update({k: "0" for k in rr.STATES if k != "ok"})
    return {
        "snapshot": [{"at": AT}],
        "head": [{"list_id": LIST_ID, "captured": "2026-12-17 07:25:51+00"}],
        "coverage": [cell("1", "false", 10, ok=10), cell("1", "true", 8, ok=6, no_data=2), cell("2", "false", 5, ok=5)],
        "funds": [funds],
        "off": [{"stock_off": "0", "stock_off_ok": "0", "stock_off_nonempty": "0", "fund_off_ok": "0",
                 "fund_off_nonempty": "0"}],
        "integrity": [
            {"track": "fund", "ok_fetches": str(N_FUNDS), "ok_nonempty": str(N_FUNDS), "recorded_not_stored": "0", "count_mismatch": "0",
             "duplicate_dates": "0", "span_mismatch": "0", "bars_counted": "300", "orphan_bars": "0",
             "foreign_bars": "0", "bars_on_not_ok": "0", "superseded_bars": "0", "duplicate_fetch_ids": "0"},
            {"track": "stock", "ok_fetches": "21", "ok_nonempty": "21", "recorded_not_stored": "0", "count_mismatch": "0",
             "duplicate_dates": "0", "span_mismatch": "0", "bars_counted": "4000", "orphan_bars": "0",
             "foreign_bars": "0", "bars_on_not_ok": "0", "superseded_bars": "0", "duplicate_fetch_ids": "0"},
        ],
        "dropped": [{"tier": "2", "delisted": "false", "band": "1_to_10pct", "names": "2", "dropped": "9", "kept": "200"}],
        "bars": [
            {"track": "fund", "bars": "300", "high_below_low": "0", "close_outside": "0", "open_outside": "0",
             "no_adj_close": "0", "no_volume": "0", "zero_volume": "1", "flat_zero_volume": "1", "weekend": "0",
             "after_capture": "0", "names_with_bars": str(N_FUNDS)},
            {"track": "stock", "bars": "4000", "high_below_low": "0", "close_outside": "2", "open_outside": "3",
             "no_adj_close": "0", "no_volume": "0", "zero_volume": "40", "flat_zero_volume": "30", "weekend": "0",
             "after_capture": "0", "names_with_bars": "21"},
        ],
        "identity": [{"names": "23", "no_isin": "12", "isin_groups": "0", "isin_group_codes": "0",
                      "isin_groups_both_lists": "0", "isin_groups_across_tiers": "0", "renamed_codes": "1",
                      "renamed_bases": "1", "renamed_bases_held_again": "1", "codes_on_both_lists": "0"}],
        "splits": [{"tier": "1", "events": "4", "names": "3", "reverse_events": "2"}],
        "exceptions": [{"kind": "renamed_code", "key": "ZQOLD", "detail": '{"renamed":["ZQOLD_old"],"held_again":true}'}],
    }


GROUP = ('[{"symbol":"ZQG1.US","tier":1,"delisted":true},{"symbol":"ZQG2.US","tier":1,"delisted":false}]')


def kind_of(sql):
    if "FORMAT_TIMESTAMP" in sql and "FROM" not in sql:
        return "snapshot"
    if "ORDER BY MAX(ls.captured_at)" in sql:
        return "head"
    if "'isin_group' AS kind" in sql:
        return "exceptions"
    if "AS stock_off" in sql:
        return "off"
    if "FROM UNNEST([" in sql:
        return "funds"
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
        self.events = []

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
    a.report = lambda: json.loads(a.out.read_text(encoding="utf-8"))
    return a


def move(arc, where, field, idx=0):
    """One name of a coverage cell moved from 'ok' to `field`, with the accepted fetches kept in step."""
    c = arc.answers[where][idx]
    c["ok"] = str(int(c["ok"]) - 1)
    c[field] = str(int(c[field]) + 1)
    track = 1 if where == "coverage" else 0
    integ, bars = arc.answers["integrity"][track], arc.answers["bars"][track]
    integ["ok_nonempty"] = str(int(integ["ok_nonempty"]) - 1)        # one name fewer has bars
    bars["names_with_bars"] = str(int(bars["names_with_bars"]) - 1)
    if field != "ok_empty":                                          # and, unless still accepted, one fetch fewer
        integ["ok_fetches"] = str(int(integ["ok_fetches"]) - 1)


# --------------------------------------------------------------------------- C1
def test_c1_the_report_holds_every_part_in_counts(arc):
    assert arc.go() == 0
    rep = arc.report()
    assert rep["list_id"] == LIST_ID and rep["list_captured_day"] == "2026-12-17" and rep["made_at"] == "2026-12-17T12:05:00Z"
    assert rep["snapshot_at"] == AT
    assert [c["tier"] + c["delisted"] for c in rep["coverage"]["stocks"]] == ["1false", "1true", "2false"]
    assert rep["coverage"]["stocks"][1] == {"tier": "1", "delisted": "true", "names": 8, "ok": 6, "ok_empty": 0,
                                           "no_data": 2, "unreadable": 0, "failed": 0, "other": 0, "not_read": 0}
    assert rep["coverage"]["funds"]["names"] == N_FUNDS
    assert rep["coverage"]["off_list"] == {"stock_off": 0, "stock_off_ok": 0, "stock_off_nonempty": 0, "fund_off_ok": 0,
                                           "fund_off_nonempty": 0}
    assert [r["track"] for r in rep["integrity"]] == ["fund", "stock"] and rep["integrity"][1]["bars_counted"] == 4000
    assert rep["bars"][1]["flat_zero_volume"] == 30 and rep["identity"]["renamed_bases_held_again"] == 1
    assert rep["splits"] == [{"tier": "1", "events": 4, "names": 3, "reverse_events": 2}]
    assert rep["dropped"][0]["dropped"] == 9
    assert rep["thresholds"] == {"split_up": 1.8, "split_down": 0.55, "adjusted_still": 0.15}
    assert re.fullmatch(r"[0-9a-f]{64}", rep["registry_sha256"]) and rep["script_version"] == rr.__version__
    assert set(arc.labels) == {"research-reconcile"}
    assert [kind_of(q) for q in arc.sql] == ["snapshot", "head", "coverage", "funds", "off", "integrity", "dropped",
                                             "bars", "identity", "splits"]


# --------------------------------------------------------------------------- C2
def test_c2_clean_has_no_open_item(arc):
    assert arc.go() == 0
    assert arc.report()["blocks"] == []


@pytest.mark.parametrize("where,field,block", [
    ("coverage", "not_read", "not_yet_read"),
    ("funds", "not_read", "not_yet_read"),
    ("coverage", "unreadable", "unreadable_or_failed"),
    ("coverage", "failed", "unreadable_or_failed"),
    ("coverage", "other", "unreadable_or_failed"),
    ("funds", "failed", "unreadable_or_failed"),
    ("coverage", "ok_empty", "integrity"),
])
def test_c2_each_coverage_item_opens_its_block(arc, where, field, block):
    move(arc, where, field)
    if field in ("unreadable", "failed") and where == "coverage":
        arc.answers["exceptions"].append({"kind": field, "key": "ZQX.US", "detail": '{"tier":1,"delisted":false}'})
    assert arc.go() == 0
    assert arc.report()["blocks"] == [block]


def test_c2_isin_groups_stay_open_until_linked(arc):
    arc.answers["identity"][0]["isin_groups"] = "2"
    move(arc, "coverage", "not_read", 2)
    assert arc.go() == 0
    assert arc.report()["blocks"] == ["not_yet_read", "isin_groups_unlinked"]


# --------------------------------------------------------------------------- C3
@pytest.mark.parametrize("field,opens", [
    ("recorded_not_stored", True), ("count_mismatch", True), ("duplicate_dates", True), ("span_mismatch", True),
    ("foreign_bars", True), ("duplicate_fetch_ids", True),
    ("orphan_bars", False), ("superseded_bars", False), ("bars_on_not_ok", False),
])
def test_c3_integrity_items(arc, field, opens):
    arc.answers["integrity"][1][field] = "5"
    assert arc.go() == 0
    rep = arc.report()
    assert rep["integrity"][1][field] == 5
    assert rep["blocks"] == (["integrity"] if opens else [])
    assert tuple(rr.INTEGRITY_BLOCKING) == ("recorded_not_stored", "count_mismatch", "duplicate_dates",
                                            "span_mismatch", "foreign_bars", "duplicate_fetch_ids")


# --------------------------------------------------------------------------- C4
def test_c4_the_queries_read_four_tables_and_change_nothing(arc):
    assert arc.go("--write") == 0
    tables = set()
    for sql in arc.sql:
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|DROP|CREATE|ALTER)\b", sql, re.I)
        tables |= set(re.findall(r"`project-2e3530e6-2311-4aa3-b36\.tfb_archive\.([a-z_]+)`", sql))
    assert tables == {"research_symbols", "research_fetches", "research_stock_bars", "research_fund_bars"}
    assert sum(LIST_ID in s for s in arc.sql) == 6


def test_c4_a_strange_list_id_or_code_or_name_is_refused():
    t = rr.Tables("p", "d", AT)
    for bad in ("x' OR '1'='1", "", "rl-2026"):
        with pytest.raises(RuntimeError, match="cannot read"):
            rr.sql_coverage(t, bad)
    with pytest.raises(ValueError):
        rr.sql_funds(t, ["SPY", "X'Y"])
    with pytest.raises(ValueError):
        rr.sql_funds(t, [])
    with pytest.raises(ValueError):
        rr.sql_bars(t, "2026-12-17' OR 1=1")
    for bad in ("p.d", "p`x", ""):
        with pytest.raises(ValueError):
            rr.Tables(bad, "d", AT)


def test_c4_a_strange_list_id_in_the_archive_stops_the_run(arc, capsys):
    arc.answers["head"] = [{"list_id": "x' OR '1'='1", "captured": "2026-12-17"}]
    assert arc.go() == 1
    assert "cannot read" in capsys.readouterr().err
    assert [kind_of(q) for q in arc.sql] == ["snapshot", "head"]


# --------------------------------------------------------------------------- C5
def test_c5_the_state_follows_the_collector_and_the_fetch_matches_its_name():
    t = rr.Tables("p", "d", AT)
    sql = rr.sql_coverage(t, LIST_ID)
    assert ("CASE WHEN LOGICAL_OR(fe.status = 'ok') THEN 'ok' WHEN LOGICAL_OR(fe.status = 'no_data') THEN 'no_data'"
            in sql)
    assert "ORDER BY fe.fetched_at DESC, fe.fetch_id DESC LIMIT 1)[OFFSET(0)]" in sql
    assert "COUNTIF(s.state IS NULL) AS not_read" in sql and "LEFT JOIN" in sql
    integ = rr.sql_integrity(t)
    assert "b.track = c.track AND b.symbol = c.symbol AND b.fetch_id = c.fetch_id" in integ
    assert "c.track = b.track AND c.symbol = b.symbol AND c.fetch_id = b.fetch_id" in integ
    assert "f.track != b.track OR f.symbol != b.symbol" in integ and "COUNTIF(fetch_rows > 1)" in integ
    assert integ.count("IS DISTINCT FROM") == 4
    for q in (rr.sql_bars(t, "2026-12-17"), rr.sql_splits(t, LIST_ID)):
        assert "symbol AND c.fetch_id = " in q
    drop = rr.sql_dropped(t, LIST_ID)
    assert "s.ok.bad_rows" in drop and "QUALIFY" not in drop      # the accepted fetch, not the latest one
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
    assert "exceptions" not in [kind_of(q) for q in arc.sql]
    assert "not recorded" in capsys.readouterr().err


# --------------------------------------------------------------------------- C7
def test_c7_write_appends_the_private_list_then_one_dated_row(arc):
    assert arc.go("--write") == 0
    assert [e[0] for e in arc.ensured] == ["research_reconcile_exceptions", "research_reconciliations"]
    assert arc.ensured[0][1] == rr.SPEC_EXC and arc.ensured[1][1] == rr.SPEC_RECON
    assert [ld["table"] for ld in arc.loads] == ["research_reconcile_exceptions", "research_reconciliations"]
    assert all(ld["day"] is None and ld["disposition"] == "WRITE_APPEND" for ld in arc.loads)
    exc, rec = arc.loads
    assert exc["schema"] == rr.SCHEMA_EXC and rec["schema"] == rr.SCHEMA_RECON and len(rec["rows"]) == 1
    row = rec["rows"][0]
    text = arc.out.read_text(encoding="utf-8").rstrip("\n")
    assert row["report"] == text and row["report_sha256"] == hashlib.sha256(text.encode("utf-8")).hexdigest()
    assert row["reconciled_at"] == "2026-12-17T12:05:00Z" and row["snapshot_at"] == "2026-12-17T12:04:59.123456Z"
    assert row["list_id"] == LIST_ID and row["blocks"] == ""
    assert row["run_id"] == "77" and row["code_commit"] == "abc123" and row["script_version"] == rr.__version__
    assert [f["name"] for f in rr.SCHEMA_RECON] == list(row)
    e = exc["rows"]
    assert e == [{"reconciled_at": "2026-12-17T12:05:00Z", "snapshot_at": "2026-12-17T12:04:59.123456Z",
                  "list_id": LIST_ID, "report_sha256": row["report_sha256"], "kind": "renamed_code", "key": "ZQOLD",
                  "detail": '{"renamed":["ZQOLD_old"],"held_again":true}', "script_version": rr.__version__,
                  "run_id": "77"}]
    assert [f["name"] for f in rr.SCHEMA_EXC] == list(e[0])


def test_c7_open_items_are_in_the_row(arc):
    move(arc, "coverage", "not_read")
    arc.answers["identity"][0]["isin_groups"] = "1"
    arc.answers["identity"][0]["isin_group_codes"] = "2"
    arc.answers["exceptions"].append({"kind": "isin_group", "key": "US0000000001", "detail": GROUP})
    assert arc.go("--write") == 0
    assert arc.loads[-1]["rows"][0]["blocks"] == "not_yet_read,isin_groups_unlinked"


# --------------------------------------------------------------------------- C8
def test_c8_no_symbol_anywhere_public(arc, capsys):
    arc.answers["exceptions"].append({"kind": "unreadable", "key": "ZQBAD.US", "detail": '{"tier":2,"delisted":true}'})
    move(arc, "coverage", "unreadable")
    assert arc.go("--write") == 0
    err = capsys.readouterr().err
    assert err.count(f"[research_reconcile v{rr.__version__}]") >= 10
    public = err + arc.out.read_text(encoding="utf-8")
    assert ".US" not in public and "ZQOLD" not in public and "ZQBAD" not in public
    assert "recorded: report" in err and "2 exception rows" in err


def test_c8_a_stop_says_where_and_names_no_symbol(arc, capsys):
    arc.answers["bars"] = RuntimeError("bad bar on ZQA.US and ZQB_old.US")
    assert arc.go("--write") == 1
    err = capsys.readouterr().err
    assert "ZQA" not in err and "ZQB" not in err and "<symbol>" in err
    assert "research_reconcile.py:" in err and "build_report" in err
    assert arc.loads == [] and not arc.out.exists()


# --------------------------------------------------------------------------- C9
@pytest.mark.parametrize("kind,answer", [
    ("snapshot", []), ("snapshot", [{"at": "yesterday"}]), ("head", []), ("funds", []), ("off", []),
    ("identity", []), ("integrity", [{"track": "stock", "ok_fetches": "1"}]),
])
def test_c9_a_short_answer_stops_the_run(arc, kind, answer):
    arc.answers[kind] = answer
    assert arc.go("--write") == 1
    assert arc.loads == [] and not arc.out.exists()


@pytest.mark.parametrize("kind,field", [("coverage", "not_read"), ("funds", "failed"), ("off", "fund_off_ok"),
                                        ("integrity", "foreign_bars"), ("bars", "flat_zero_volume"),
                                        ("identity", "renamed_bases"), ("splits", "reverse_events"),
                                        ("dropped", "kept"), ("coverage", "tier")])
def test_c9_a_missing_field_stops_the_run(arc, kind, field):
    del arc.answers[kind][0][field]
    assert arc.go("--write") == 1
    assert arc.loads == [] and not arc.out.exists()


# --------------------------------------------------------------------------- C10
def test_c10_pin_workflow_and_read_only_source():
    assert rr.__version__ == "1.0.1"
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("research_reconcile", "1.0.1",' in pins
    src = (ROOT / "scripts" / "research_reconcile.py").read_text(encoding="utf-8")
    assert src.count("asd.load(") == 2 and src.count('disposition="WRITE_APPEND"') == 2
    for word in ("WRITE_TRUNCATE", "DELETE ", "TRUNCATE TABLE", "DROP TABLE", "requests.delete"):
        assert word not in src
    wf = (ROOT / ".github" / "workflows" / "research_reconcile.yml").read_text(encoding="utf-8")
    yaml = pytest.importorskip("yaml")
    doc = yaml.safe_load(wf)
    on = doc.get("on", doc.get(True))
    assert [c["cron"] for c in on["schedule"]] == ["47 5 18-31 12 *", "47 3 1 1 *"]
    steps = doc["jobs"]["reconcile"]["steps"]
    assert steps[0]["id"] == "window"
    assert '"$(date -u +%Y)" != "2026" && "$(date -u +%F)" != "2027-01-01"' in steps[0]["run"]
    assert all(s["if"].startswith("steps.window.outputs.open == 'true'") for s in steps[1:])
    assert "scripts/research_reconcile.py" in wf and "contents: read" in wf and "contents: write" not in wf
    assert "TFB_RESEARCH_RECONCILE: ${{ vars.TFB_RESEARCH_RECONCILE || 'on' }}" in wf
    assert "actions/upload-artifact" in wf and "research_reconcile.json" in wf


# --------------------------------------------------------------------------- C11
def test_c11_every_table_is_read_at_the_snapshot(arc):
    assert arc.go("--write") == 0
    assert kind_of(arc.sql[0]) == "snapshot"
    for sql in arc.sql[1:]:
        refs = re.findall(r"`project-2e3530e6-2311-4aa3-b36\.tfb_archive\.[a-z_]+` AS [a-z0-9_]+ "
                          r"FOR SYSTEM_TIME AS OF TIMESTAMP '([^']+)'", sql)
        assert refs and set(refs) == {AT}
        assert len(refs) == sql.count("`project-2e3530e6-2311-4aa3-b36.tfb_archive.")


def test_c11_a_snapshot_that_is_not_a_utc_timestamp_is_refused():
    for bad in ("2026-12-17 12:00:00", "2026-12-17 12:00:00+03", "now", "2026-12-17 12:00:00+00' OR '1"):
        with pytest.raises(ValueError):
            rr.Tables("p", "d", bad)
    assert rr.Tables("p", "d", "2026-12-17 12:00:00+00").at == "2026-12-17 12:00:00+00"


# --------------------------------------------------------------------------- C12
def _bump(arc, kind, idx, field, by=1):
    arc.answers[kind][idx][field] = str(int(arc.answers[kind][idx][field]) + by)


@pytest.mark.parametrize("change,why", [
    (lambda a: _bump(a, "bars", 1, "bars", 500), "stock bars: 4000 counted, 4500 checked"),
    (lambda a: _bump(a, "bars", 0, "bars"), "fund bars"),
    (lambda a: _bump(a, "integrity", 1, "ok_fetches"), "stock accepted fetches"),
    (lambda a: _bump(a, "integrity", 0, "ok_fetches"), "fund accepted fetches"),
    (lambda a: _bump(a, "off", 0, "stock_off_ok"), "stock accepted fetches"),
    (lambda a: _bump(a, "identity", 0, "names", 5), "names: 28 by identity, 23 by coverage"),
    (lambda a: (_bump(a, "funds", 0, "names"), _bump(a, "funds", 0, "ok"), _bump(a, "integrity", 0, "ok_fetches")),
     "funds: "),
    (lambda a: _bump(a, "coverage", 0, "names"), "states do not add up"),
    (lambda a: a.answers["splits"].append({"tier": "3", "events": "1", "names": "1", "reverse_events": "0"}),
     "tier is not on the list"),
])
def test_c12_parts_that_disagree_publish_nothing(arc, capsys, change, why):
    change(arc)
    assert arc.go("--write") == 1
    assert why in capsys.readouterr().err
    assert arc.loads == [] and not arc.out.exists()


def test_c12_a_track_missing_from_the_bar_check_publishes_nothing(arc):
    arc.answers["bars"] = arc.answers["bars"][1:]
    assert arc.go() == 1 and not arc.out.exists()


# --------------------------------------------------------------------------- C13
def _group(i):
    return GROUP.replace("ZQG1", f"ZQG{i}A").replace("ZQG2", f"ZQG{i}B")


def _isin(a, n=1):
    a.answers["identity"][0]["isin_groups"] = str(n)
    a.answers["identity"][0]["isin_group_codes"] = str(2 * n)
    for i in range(n):
        a.answers["exceptions"].append({"kind": "isin_group", "key": f"US000000000{i}", "detail": _group(i)})


@pytest.mark.parametrize("change", [
    lambda a: a.answers["exceptions"].clear(),
    lambda a: a.answers["exceptions"].append({"kind": "isin_group", "key": "US0000000001", "detail": GROUP}),
    lambda a: a.answers["exceptions"].append({"kind": "secret", "key": "x", "detail": None}),
    lambda a: a.answers["exceptions"].append({"kind": "unreadable", "key": "", "detail": None}),
    # ChatGPT, 17 Dec: duplicate keys and missing details pass when only the counts are compared
    lambda a: (a.answers["exceptions"].append(dict(a.answers["exceptions"][0])),
               a.answers["identity"][0].update(renamed_bases="2", renamed_codes="2", renamed_bases_held_again="2")),
    lambda a: a.answers["exceptions"][0].update(detail=None),
    lambda a: a.answers["exceptions"][0].update(detail="not json"),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":[],"held_again":true}'),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["OTHER_old"],"held_again":true}'),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_old"],"held_again":"yes"}'),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_old"],"held_again":false}'),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_old","ZQOLD_old1"],"held_again":true}'),
    lambda a: (_isin(a), a.answers["exceptions"][-1].update(detail="[]")),
    lambda a: (_isin(a), a.answers["exceptions"][-1].update(key="not-an-isin")),
    lambda a: (_isin(a), a.answers["exceptions"][-1].update(detail=GROUP.replace("ZQG2", "ZQG1"))),
    lambda a: (_isin(a), a.answers["exceptions"][-1].update(detail=GROUP.replace('"tier":1', '"tier":3', 1))),
    lambda a: (_isin(a), a.answers["identity"][0].update(isin_group_codes="3")),
    # ChatGPT, 17 Dec (second recheck): a code twice in one renamed list, a code in two ISIN groups
    lambda a: (a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_old","ZQOLD_old"],"held_again":true}'),
               a.answers["identity"][0].update(renamed_codes="2")),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_older"],"held_again":true}'),
    lambda a: a.answers["exceptions"][0].update(detail='{"renamed":["ZQOLD_x"],"held_again":true}'),
    lambda a: (_isin(a, 2), a.answers["exceptions"][-1].update(detail=_group(0))),
    lambda a: (move(a, "coverage", "unreadable"),
               a.answers["exceptions"].append({"kind": "unreadable", "key": "ZQX.US", "detail": "{}"})),
    lambda a: (move(a, "coverage", "failed"),
               a.answers["exceptions"].append({"kind": "failed", "key": "ZQX", "detail": '{"tier":1,"delisted":false}'})),
])
def test_c13_a_list_that_does_not_match_the_counts_writes_nothing(arc, change):
    change(arc)
    assert arc.go("--write") == 1
    assert arc.loads == []


def test_c13_a_whole_list_is_written(arc):
    _isin(arc, 2)
    move(arc, "coverage", "failed")
    arc.answers["exceptions"].append({"kind": "failed", "key": "ZQF.US", "detail": '{"tier":1,"delisted":false}'})
    assert arc.go("--write") == 0
    assert sorted(r["kind"] for r in arc.loads[0]["rows"]) == ["failed", "isin_group", "isin_group", "renamed_code"]


def test_c13_the_list_is_read_only_when_written(arc):
    assert arc.go() == 0
    assert all(kind_of(q) != "exceptions" for q in arc.sql)
    sql = rr.sql_exceptions(rr.Tables("p", "d", AT), LIST_ID)
    assert "'isin_group' AS kind" in sql and "'renamed_code'" in sql and "IN ('unreadable', 'failed')" in sql


# --------------------------------------------------------------------------- C14
@pytest.mark.parametrize("change,why", [
    # ChatGPT, 17 Dec: 22 names carrying bars against 21 accepted fetches passed
    (lambda a: _bump(a, "bars", 1, "names_with_bars"), "stock names with bars: 22 checked, 21 accepted"),
    (lambda a: _bump(a, "bars", 0, "names_with_bars"), "fund names with bars"),
    (lambda a: (_bump(a, "integrity", 1, "ok_nonempty"), _bump(a, "bars", 1, "names_with_bars")),
     "stock accepted fetches with bars: 22 against 21"),
    (lambda a: (_bump(a, "integrity", 1, "ok_nonempty"), _bump(a, "bars", 1, "names_with_bars"),
                _bump(a, "off", 0, "stock_off_nonempty"), _bump(a, "off", 0, "stock_off_ok")),
     "stock accepted fetches: 21 against 22"),
    (lambda a: (_bump(a, "integrity", 0, "ok_nonempty"), _bump(a, "bars", 0, "names_with_bars")),
     "fund accepted fetches with bars differ"),
])
def test_c14_names_with_bars_must_match_the_accepted_fetches_with_bars(arc, capsys, change, why):
    change(arc)
    assert arc.go("--write") == 1
    assert why in capsys.readouterr().err
    assert arc.loads == [] and not arc.out.exists()


@pytest.mark.parametrize("track", [0, 1])
def test_c14_an_accepted_fetch_without_bars_off_the_list_is_an_integrity_item(arc, track):
    """ChatGPT, 17 Dec (second recheck): 22 accepted stock fetches, 21 with bars and one empty off the list, passed."""
    _bump(arc, "integrity", track, "ok_fetches")
    _bump(arc, "off", 0, "stock_off_ok" if track else "fund_off_ok")
    if track:
        _bump(arc, "off", 0, "stock_off")
    assert arc.go() == 0
    assert arc.report()["blocks"] == ["integrity"]


def test_c13_renamed_codes_of_the_provider_forms_are_accepted(arc):
    arc.answers["exceptions"][0]["detail"] = '{"renamed":["ZQOLD_old","ZQOLD_old1","ZQOLD_OLD2"],"held_again":true}'
    arc.answers["identity"][0]["renamed_codes"] = "3"
    assert arc.go("--write") == 0


def test_c14_an_off_list_name_with_bars_is_counted(arc):
    for k in ("ok_fetches", "ok_nonempty"):
        _bump(arc, "integrity", 1, k)
    _bump(arc, "bars", 1, "names_with_bars")
    for k in ("stock_off", "stock_off_ok", "stock_off_nonempty"):
        _bump(arc, "off", 0, k)
    assert arc.go() == 0


@pytest.mark.parametrize("kind,field", [("integrity", "foreign_bars"), ("off", "fund_off_nonempty"),
                                        ("identity", "isin_group_codes"), ("bars", "names_with_bars"),
                                        ("funds", "not_read")])
@pytest.mark.parametrize("bad", [None, "", "x", "-1", "1.5"])
def test_c14_a_null_or_broken_count_is_refused(arc, kind, field, bad):
    arc.answers[kind][0][field] = bad
    assert arc.go() == 1 and not arc.out.exists()


# --------------------------------------------------------------------------- 1.0.1
def test_snapshot_alias_is_quoted_because_at_is_a_bigquery_reserved_keyword():
    """18 Dec 2026 11:38Z: 'Syntax error: Unexpected keyword AT at [1:82]'. AT is reserved in BigQuery
    GoogleSQL, so a bare 'AS at' alias fails before any read; research_identity and research_volume
    share this query."""
    sql = rr.sql_snapshot()
    assert sql.endswith("AS `at`")
    assert not re.search(r"\bAS\s+at\b", sql, flags=re.IGNORECASE)
