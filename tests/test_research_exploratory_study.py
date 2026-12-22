"""scripts/research_exploratory_study.py 0.1.0 - study X, stage D: the check, the acceptance, the reservation and the one
run, on the synthetic market of test_research_exploratory_run (invented names) and tables held in memory.

S1 the check   S2 what is refused   S3 the one run   S4 faults around the reservation   S5 the queries
"""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "tests")]
import research_exploratory as rx  # noqa: E402
import research_exploratory_run as xr  # noqa: E402
import research_exploratory_study as st  # noqa: E402
import research_joint as rj  # noqa: E402
import research_reconcile as rr  # noqa: E402
import research_track_a as ta  # noqa: E402
import test_research_exploratory_run as tx  # noqa: E402

AT = "2026-12-23 08:00:00.000000+00"
RUN = "ri-20261222T000000Z-00000000"
LIST = "rl-20261217T072551Z-d20c92bb"
DATED = {"snapshot_at": AT, "volume_run": "rv-20261222T080000Z-00000000", "volume_report_sha256": "a" * 64,
         "volume_bound_sha256": "e" * 64, "volume_snapshot_at": "2026-12-22T07:40:00+00:00", "identity_run": RUN,
         "identity_report_sha256": "b" * 64, "identity_bound_sha256": "c" * 64, "reconcile": {"blocks": []}}


@pytest.fixture(scope="module")
def small():
    s = tx.Small()
    s.every = tx.Every(s)
    s.w = s.every.w._replace(bound=dict(DATED, eligibility_sha256="d" * 64, list_id=LIST))
    return s


@pytest.fixture(scope="module")
def measured(small):
    """The result of one real measurement, for the tests about what surrounds it."""
    return xr.measure(small.inputs(), small.reg, rj.block_index(30, draws=99))


class Bench:
    """The tables in memory, the archive's answers, and a market of 30 months in place of 263."""

    def __init__(self, small, monkeypatch, tmp_path):
        self.small, self.out, self.mp = small, tmp_path / "out.json", monkeypatch
        self.tables, self.reads, self.lines, self.on_load = {}, [], [], None
        self.accept = tmp_path / "accept.json"
        self.accept.write_text(json.dumps({"accepted": None}))
        self.rows_of_funds = [{"symbol": c + ".US", "date": r["date"], "close": float(r["close"]), "adj_close": float(r["adj_close"]), "volume": r["volume"],
                               "receipt_bars": len(f.rows), "receipt_first": str(f.rows[0]["date"]), "receipt_last": str(f.rows[-1]["date"])}
                              for c, f in small.funds.items() for r in f.rows]
        self.price = self.quiet = lambda rows: rows
        index = rj.block_index(30, draws=99)
        monkeypatch.setattr(rj, "block_index", lambda n: index)
        monkeypatch.setattr(rj, "DRAWS", 99)
        rep = ta.check_report(small.funds, small.bills, small.bills, small.reg, True, dt.datetime(2026, 12, 18), None)
        _, reg_sha, next_sha = ta.load_registries()
        rep.update(registry_sha256=reg_sha, registry_1_0_4_sha256=next_sha, code=ta.code_digests())
        text = json.dumps(rep, sort_keys=True)
        self.track_a = {"status": "pass", "report": text, "report_sha256": hashlib.sha256(text.encode()).hexdigest(), "registry_sha256": reg_sha,
                        "registry_1_0_4_sha256": next_sha, **{k + "_sha256": v for k, v in rep["digests"].items()}, **rep["code"]}
        monkeypatch.setattr(ta, "accepted_check", lambda a: self.track_a["report_sha256"])
        monkeypatch.setattr(rj, "INDEX_SHA256", hashlib.sha256(index.tobytes()).hexdigest())
        monkeypatch.setattr(st, "ACCEPT_PATH", self.accept)
        monkeypatch.setattr(st.rv, "bind_inputs", lambda query, p, d, present: (rr.Tables(p, d, AT), {}))
        monkeypatch.setattr(rx, "gather", lambda t, b, q, present, forms_override=None, second=False: small.w)
        real = st.prepare
        monkeypatch.setattr(st, "prepare", lambda *a: real(*a, reg=copy.deepcopy(small.reg), seats=tx.SEATS))
        import archive_symbol_deep as asd
        import capture_safety as cs
        monkeypatch.setattr(cs, "query_all", lambda session, project, location, sql, label=None: self.query(sql))
        monkeypatch.setattr(cs, "table_present", lambda session, project, dataset, table: table in self.tables or table == "research_track_a_checks")
        monkeypatch.setattr(asd, "ensure_table", lambda session, p, d, table, spec=None: self.tables.setdefault(table, []) and False)
        monkeypatch.setattr(asd, "load", self.load)
        monkeypatch.setattr(st, "_out", self.lines.append)
        monkeypatch.setenv("TFB_STUDY_X_TESTS", "passed")
        monkeypatch.setenv("GITHUB_RUN_ID", "77")

    def load(self, session, p, d, loc, table, day, rows, run_id, schema=None, disposition=None):
        assert disposition == "WRITE_APPEND" and [f["name"] for f in schema] and all(set(r) == {f["name"] for f in schema} for r in rows)
        if self.on_load:
            self.on_load(table, rows)
        self.tables[table] += [dict(r) for r in rows]

    def query(self, sql):
        self.reads.append(sql)
        m = re.search(r"SELECT \* FROM `[\w.-]+\.(\w+)` WHERE (.*)$", sql)
        if m:
            rows = [dict(r) for r in self.tables[m.group(1)]]
            for k, v in re.findall(r"(\w+) = '([^']*)'", m.group(2)):
                rows = [r for r in rows if r[k] == v]
            return rows
        if "research_fund_bars` AS b" in sql:
            return self.rows_of_funds
        if "research_bill_rates" in sql:
            return [{"date": d.isoformat(), "coupon": y} for d, y in self.small.bills.quotes.items()]
        if "research_track_a_checks` AS c" in sql:
            return [dict(self.track_a)]
        if "STRING_AGG(CONCAT(CAST(k AS STRING)" in sql:
            sids = re.findall(r"'(S\d+)'", sql)
            if "ep0 AS (" in sql:                                       # the other reading of the archive
                return self.quiet(self.small.every.rows(sids))
            return self.price(self.small.rows(sids))
        if "SELECT ls.symbol, ls.exchange" in sql:
            return [{"symbol": c, "exchange": "NYSE"} for c in self.small.code.values()]
        raise AssertionError("an unexpected query: " + sql[:120])

    def go(self, *args, hour=8):
        return st.main([*args, "--out", str(self.out)], session=object(), now_fn=lambda: dt.datetime(2026, 12, 23, hour, tzinfo=dt.timezone.utc))

    def accepted(self):
        assert self.go("check", "--write") == 0
        sha = self.tables[st.TABLE_CHECKS][-1]["report_sha256"]
        self.accept.write_text(json.dumps({"accepted": sha}))
        return sha

    def said(self, words):
        return any(words in x for x in self.lines)


@pytest.fixture
def bench(small, monkeypatch, tmp_path):
    return Bench(small, monkeypatch, tmp_path)


@pytest.fixture
def quick(bench, measured, monkeypatch):
    """The same bench with the measurement already made."""
    bench.calls = []

    def fake(x, reg, index, note):
        bench.calls.append([r["kind"] for r in bench.tables.get(st.TABLE_RESERVATIONS, [])])
        return copy.deepcopy(measured)
    monkeypatch.setattr(xr, "measure", fake)
    monkeypatch.setattr(xr, "impact", lambda *a: [c.append("impact") for c in bench.calls[-1:]] and {"counted": "elsewhere"} or {})      # its own tests are in R6
    return bench


# --------------------------------------------------------------------------- S1
def test_s1_the_check_counts_and_measures_nothing(bench, monkeypatch):
    monkeypatch.setattr(xr, "measure", lambda *a: pytest.fail("a check measures nothing"))
    assert bench.go("check", "--write") == 0
    row, text = bench.tables[st.TABLE_CHECKS][0], bench.out.read_text()
    rep = json.loads(text)
    assert hashlib.sha256(text.encode()).hexdigest() == row["report_sha256"] and row["report"] == text
    assert st._sha(st._text(rep["core"])) == rep["core_sha256"] == row["core_sha256"] and row["volume_run"] == DATED["volume_run"]
    assert "ZQ" not in text and "S0" not in text and "cagr" not in text and "excess" not in text and "verdict" not in text
    assert set(rep["dated"]) == set(st.DATED) and rep["core"]["content"] == {"eligibility_sha256": "d" * 64, "list_id": LIST}
    assert rep["core"]["bootstrap"] == {"draws": 99, "months": 30, "sha256": rj.INDEX_SHA256}
    seen = rep["core"]["observation_definition"]
    assert seen["eligibility_decisions_changed"]["WIDE"] == len(bench.small.every.changes) and len(seen["paths_sha256"]) == 64 and "rules" not in seen
    assert seen["paths_sha256"] != rep["core"]["inputs"]["paths_sha256"] and seen["paths"]["observations"] > rep["core"]["inputs"]["observations"]
    assert rep["core"]["track_a_report_sha256"] == bench.track_a["report_sha256"]
    assert rep["core"]["months"] == 30 and rep["core"]["securities"] == rep["core"]["inputs"]["securities"] and rep["peak_memory_mb"] > 0
    assert set(rep["core"]["code"]) == set(st.CODE) and "config/research_exploratory_acceptance_v1.json" not in st.CODE
    n = len(bench.reads)
    assert bench.go("check", "--write", "--once") == 0 and len(bench.tables[st.TABLE_CHECKS]) == 1 and len(bench.reads) == n + 1


@pytest.mark.parametrize("fault, words", [("no_price", "trade without a return price"), ("no_formation", "observations of the other reading")])
def test_s1_the_other_reading_is_checked_before_any_reservation(bench, fault, words):
    """ChatGPT on 2f16d284: a trade without a return price in the other membership passed and changed its counts."""
    k = bench.small.per.cal.index[bench.small.per.formations[5]] + 1
    sid = next(s for s in bench.small.chosen[(bench.small.forms[5], "WIDE", "proxy")] if s not in ("S010",))

    def quiet(rows):
        out = []
        for r in rows:
            parts = r["path"].split(" ")
            if r["security_id"] == sid:
                parts = [f"{k}:" if p.startswith(f"{k}:") else p for p in parts] if fault == "no_price" else [p for p in parts if not p.startswith(f"{k}:")]
            out.append(dict(r, n=len(parts), path=" ".join(parts)))
        return out
    bench.quiet = quiet
    assert bench.go("check", "--write") == 1 and bench.said(words) and st.TABLE_CHECKS not in bench.tables, bench.lines[-2:]


def test_s1_the_check_ranks_nothing(bench, monkeypatch):
    """ChatGPT on fa86cf98: registry 1.0.4 seals A4 until the joint run."""
    for mod, name in ((xr, "a4_scores"), (xr, "fund_targets"), (rj, "signal"), (rj, "simulate"), (ta, "simulate"), (ta, "a2_picks"), (xr, "impact")):
        monkeypatch.setattr(mod, name, lambda *a, _n=name, **k: pytest.fail("the check called " + _n))
    assert bench.go("check") == 0, bench.lines[-2:]


def test_s1_a_change_of_the_clearance_is_a_change_of_the_core(bench, small, monkeypatch):
    """ChatGPT on fa86cf98: a name that turned from unreadable to no data removed an open item unseen."""
    cells = [{"tier": 1, "names": 9, "unreadable": 1, "no_data": 0}]
    cores = []
    for change in ({}, {"unreadable": 0, "no_data": 1}):
        w = small.w._replace(bound=dict(small.w.bound, clearance={"open_items": ["unreadable_or_failed"][:1 - len(change)], "stocks": [dict(cells[0], **change)]}))
        monkeypatch.setattr(rx, "gather", lambda *a, _w=w, **k: _w)
        assert bench.go("check") == 0
        cores.append(json.loads(bench.out.read_text())["core_sha256"])
    assert cores[0] != cores[1]


def test_s1_another_day_gives_the_same_core(bench, small, monkeypatch):
    assert bench.go("check", "--write") == 0
    later = small.w._replace(bound=dict(small.w.bound, snapshot_at="2026-12-24 08:00:00.000000+00", volume_run="rv-20261223T080000Z-11111111",
                                        volume_report_sha256="9" * 64))
    monkeypatch.setattr(rx, "gather", lambda *a, **k: later)
    assert bench.go("check", "--write", hour=9) == 0
    a, b = bench.tables[st.TABLE_CHECKS]
    assert a["core_sha256"] == b["core_sha256"] and a["report_sha256"] != b["report_sha256"]


# --------------------------------------------------------------------------- S2
def test_s2_nothing_runs_unaccepted_untested_or_unrecorded(bench, monkeypatch):
    assert bench.go("run") == 1 and bench.said("without --write") and bench.reads == []
    assert bench.go("run", "--write") == 1 and bench.said("no check report is accepted") and bench.reads == []
    monkeypatch.setenv("TFB_STUDY_X_TESTS", "failed")
    assert bench.go("check") == 1 and bench.said("tests did not pass") and bench.reads == []
    monkeypatch.setenv("TFB_RESEARCH_EXPLORATORY", "off")
    assert bench.go("run", "--write") == 0 and bench.reads == [] and bench.tables == {}
    shipped = json.loads((ROOT / "config" / "research_exploratory_acceptance_v1.json").read_text())
    assert shipped["accepted"] is None or re.fullmatch(r"[0-9a-f]{64}", shipped["accepted"])


@pytest.mark.parametrize("fault, words", [
    ("price", "today's core is not the accepted one"), ("code", "today's core is not the accepted one"), ("absent", "0 stored reports"),
    ("twice", "2 stored reports"), ("text", "do not hash"), ("core", "core does not hash"), ("status", "not a pass"), ("funds", "funds digest differs"),
    ("empty_track_a", "do not hash"), ("track_a_code", "script digest differs")])
def test_s2_what_changed_since_the_acceptance_is_refused(quick, monkeypatch, fault, words):
    quick.accepted()
    row = quick.tables[st.TABLE_CHECKS][0]
    if fault == "price":
        quick.price = lambda rows: [dict(rows[0], path=re.sub(r"^(\d+):[\d.]+", r"\1:77.5", rows[0]["path"]))] + rows[1:]
    elif fault == "code":
        monkeypatch.setattr(st, "code_digests", lambda: {"scripts/x.py": "0" * 64})
    elif fault == "absent":
        quick.tables[st.TABLE_CHECKS].clear()
    elif fault == "twice":
        quick.tables[st.TABLE_CHECKS].append(dict(row))
    elif fault == "text":
        row["report"] += " "
    elif fault == "core":
        row["core_sha256"] = "0" * 64
    elif fault == "status":
        row["status"] = "fail"
    elif fault == "empty_track_a":                                                      # ChatGPT on fa86cf98: {} passed
        quick.track_a["report"] = "{}"
    elif fault == "track_a_code":
        monkeypatch.setattr(ta, "code_digests", lambda real=ta.code_digests(): dict(real, script_sha256="0" * 64))
    else:
        quick.rows_of_funds = [dict(quick.rows_of_funds[0], volume=5.0)] + quick.rows_of_funds[1:]
    assert quick.go("run", "--write") == 1 and quick.said(words), quick.lines[-2:]
    assert quick.calls == [] and st.TABLE_RESERVATIONS not in quick.tables


def test_s2_a_suspected_outage_is_resolved_by_name(quick, monkeypatch):
    """ChatGPT on e3b19ba8: the reservation waits while a thin session is unresolved."""
    day = {"date": "2006-03-08", "members_trading": 3, "mean_of_ten": 55.0, "share": 0.0545}
    monkeypatch.setattr(xr, "thin_sessions", lambda *a: [dict(day)])
    acc = quick.accepted()
    assert quick.said("to classify before the run: 2006-03-08")
    fine = {"class": "benign", "what": "a short session of the exchange", "evidence": "the exchange's published calendar of 2006"}
    for bad in (None, "verified feed outage", dict(fine, **{"class": "outage"}), dict(fine, **{"class": "suspension"}), dict(fine, evidence=" "), {"class": "benign"},
                dict(fine, evidence=[1, 2, 3, 4, 5, 6]), dict(fine, what={"a": "long enough"})):
        quick.accept.write_text(json.dumps({"accepted": acc, "resolved_sessions": {"2006-03-08": bad}}))
        assert quick.go("run", "--write") == 1 and quick.lines[-1].endswith("benign classification: 2006-03-08") and quick.calls == []
    quick.accept.write_text(json.dumps({"accepted": acc, "resolved_sessions": {"2006-03-08": fine}}))
    assert quick.go("run", "--write") == 0 and quick.calls == [["reserve", "impact"]]


# --------------------------------------------------------------------------- S3
def test_s3_the_one_run_from_check_to_completion(bench):
    acc = bench.accepted()
    assert bench.go("run", "--write", hour=10) == 0, bench.lines[-3:]
    res, claims = bench.tables[st.TABLE_RESULTS], bench.tables[st.TABLE_RESERVATIONS]
    assert sorted(r["rule"] for r in res) == sorted(st.RESULT_ROWS) and len(res) == 14 and {r["check_report_sha256"] for r in res} == {acc}
    assert [r["kind"] for r in claims] == ["reserve", "complete"] and claims[1]["results_sha256"] == st.results_digest(res)
    by = {r["rule"]: r for r in res}
    whole = json.loads(bench.out.read_text())                                       # everything measured is in the stored rows
    fig = {k: json.loads(r["figures"]) for k, r in by.items()}
    assert {k: fig[k] for k in whole["rules"]} == whole["rules"] and {k: fig[k] for k in ("SPY", "BILLS", "EW_UNIVERSE", "OBSERVATIONS")} == \
        {k: whole[k] for k in ("SPY", "BILLS", "EW_UNIVERSE", "OBSERVATIONS")}
    assert {"A2": fig["A2"]["comparator"], "A4": fig["A4"]["comparator"]} == whole["EW_SECTORS"] and fig["A2"]["A6_against_A2"] == whole["A6_AGAINST_A2"]
    assert set(whole) == {"SPY", "BILLS", "EW_UNIVERSE", "EW_SECTORS", "A6_AGAINST_A2", "OBSERVATIONS", "rules", "alternatives", "chosen_for_the_paper_trial"}
    assert set(fig["OBSERVATIONS"]["rules"]) == {"MAIN", "WIDE", "funds"}
    assert json.loads(by["B1"]["figures"])["verdict"] == by["B1"]["verdict"] in ("pass", "fail", "inconclusive")
    assert by["CHOICE"]["verdict"] == (",".join(json.loads(by["CHOICE"]["figures"])["chosen"]) or "none") and by["SPY"]["verdict"] is None
    assert "ZQ" not in json.dumps(res) and "ZQ" not in "".join(bench.lines)
    n = len(bench.reads)
    assert bench.go("run", "--write", hour=11) == 0 and bench.said("already run") and len(bench.reads) == n + 2 and len(res) == 14


def test_s3_the_reservation_comes_first(quick):
    quick.accepted()
    assert quick.go("run", "--write") == 0 and quick.calls == [["reserve", "impact"]]
    claim = quick.tables[st.TABLE_RESERVATIONS][0]
    assert json.loads(claim["provenance"])["dated"]["volume_run"] == DATED["volume_run"]


# --------------------------------------------------------------------------- S4
@pytest.mark.parametrize("fault, words, then", [
    ("results_load", "ConnectionError", "reserved without results"), ("claim_load", "ConnectionError", None),
    ("foreign_before", "not ours alone", "contested"), ("foreign_during", "another reservation appeared", "contested"),
    ("altered", "not what was measured", "results without a completion"), ("completion", "ConnectionError", "results without a completion")])
def test_s4_a_fault_is_never_measured_again(quick, measured, monkeypatch, fault, words, then):
    acc = quick.accepted()
    foreign = {"kind": "reserve", "reservation": "rx-other", "check_report_sha256": acc, "config_sha256": rx.CONFIG_SHA256, "reserved_at": "2026-12-23T07:00:00Z",
               "results_sha256": None, "script_version": "0", "code_commit": None, "run_id": "1"}

    def on_load(table, rows):
        if (fault == "results_load" and table == st.TABLE_RESULTS) or (fault == "claim_load" and table == st.TABLE_RESERVATIONS) \
                or (fault == "completion" and rows[0].get("kind") == "complete"):
            raise ConnectionError("the write is uncertain")
        if fault == "foreign_before" and table == st.TABLE_RESERVATIONS:
            quick.tables[table].append(dict(foreign))

    quick.on_load = on_load
    if fault == "foreign_during":
        def fake(*a):
            quick.tables[st.TABLE_RESERVATIONS].append(dict(foreign))
            return copy.deepcopy(measured)
        monkeypatch.setattr(xr, "measure", fake)
    if fault == "altered":
        before = quick.load

        def load(session, p, d, loc, table, day, rows, run_id, schema=None, disposition=None):
            if table == st.TABLE_RESULTS:
                rows = [dict(r, reason="altered in the store") if i == 3 else r for i, r in enumerate(rows)]
            before(session, p, d, loc, table, day, rows, run_id, schema=schema, disposition=disposition)
        monkeypatch.setattr(sys.modules["archive_symbol_deep"], "load", load)
    assert quick.go("run", "--write") == 1 and quick.said(words), quick.lines[-3:]
    quick.on_load = None
    n = len(quick.calls)
    if then:
        assert quick.go("run", "--write", hour=12) == 1 and quick.said(f"study X is {then}"), quick.lines[-2:]
        assert len(quick.calls) == n


def test_s4_the_states(quick):
    acc = quick.accepted()
    assert quick.go("run", "--write") == 0
    res, out = quick.tables[st.TABLE_RESERVATIONS], quick.tables[st.TABLE_RESULTS]
    assert st.state_of([], [], acc) == "empty" and st.state_of(res, out, acc) == "complete"
    assert st.state_of(res, out, "0" * 64) == "contested" and st.state_of(res + [dict(res[0])], out, acc) == "contested"
    assert st.state_of([], out, acc) == "contested" and st.state_of(res, out[1:], acc) == "partial"
    early = [dict(res[0], results_sha256=res[1]["results_sha256"]), res[1]]            # ChatGPT on fa86cf98
    assert st.state_of(early, out, acc) == "corrupted" and st.state_of(early[:1], [], acc) == "corrupted"
    for k, v in (("provenance", "{}"), ("provenance", res[0]["provenance"].replace("rv-", "rw-"))):       # ChatGPT on 2f16d284
        assert st.state_of([res[0], dict(res[1], **{k: v})], out, acc) == "corrupted" and st.state_of([dict(res[0], **{k: v}), dict(res[1], **{k: v})], out, acc) == \
            ("corrupted" if v == "{}" else "complete")
    for k in ("figures", "verdict", "run_id", "core_sha256"):
        assert st.state_of(res, [dict(out[0], **{k: "other"})] + out[1:], acc) == "corrupted", k
    stored = [dict(r, run_at=r["run_at"].replace("T", " ").replace("Z", " UTC")) for r in out]
    assert st.state_of(res, stored, acc) == "complete"                              # the server writes an instant its own way


# --------------------------------------------------------------------------- S5
def test_s5_the_queries_read_at_the_snapshot_and_delete_nothing(bench):
    t = rr.Tables("p-1", "d", AT)
    for sql in (st.sql_funds(t, ["SPY", "XLK"]), st.sql_bills(t, "bills_treasury", "treasury"), st.sql_track_a(t, "0" * 64), xr.sql_paths(t, RUN, ["S1"]),
                xr.sql_paths(t, RUN, ["S1"], stored=True)):
        assert sql.count("FOR SYSTEM_TIME AS OF") == sql.count("`p-1.d.") >= 1
    for bad in (lambda: st.sql_funds(t, ["SPY'"]), lambda: st.sql_bills(t, "bills_treasury", "provider"), lambda: st.sql_track_a(t, "")):
        with pytest.raises(rx.Stop):
            bad()
    said = st.masked(rx.Stop("no accepted bars for XLB, XLRE and ZQ1.US in SPY's calendar"))
    assert said == "no accepted bars for <fund>, <fund> and <symbol> in SPY's calendar"
    src = (ROOT / "scripts" / "research_exploratory_study.py").read_text(encoding="utf-8")
    assert "WRITE_TRUNCATE" not in src and "DELETE" not in src and "delisted" not in src
