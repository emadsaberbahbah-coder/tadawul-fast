"""Independent Track A workflow and publication probes. Synthetic data and memory-only storage."""
import copy
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / "scripts" / "research_track_a.py").is_file():
    ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "scripts"))
import archive_symbol_deep as asd  # noqa: E402
import capture_safety as cs  # noqa: E402
import research_track_a as ta  # noqa: E402


def test_run_step_receives_test_result():
    workflow = (ROOT / ".github/workflows/research_track_a.yml").read_text()
    step = next(s for s in workflow.split("      - name:") if "ARGS=(run " in s)
    assert "TFB_TRACK_A_TESTS: ${{ steps.tests.outputs.result }}" in step


def test_no_override_of_orphan_failure():
    workflow = (ROOT / ".github/workflows/research_track_a.yml").read_text()
    assert 'grep -q "it runs once"' not in workflow


@pytest.fixture
def archive(monkeypatch, tmp_path):
    reg = ta.load_registries()[0]["track_a"]
    codes = sorted(set(reg["sector_funds"]) | set(reg["asset_funds"]))
    dates = [f"{y}-{m:02d}-{d:02d}" for y in range(2003, 2027) for m in range(1, 13)
             for d in (2, 7, 14, 21, 28) if (y, m) <= (2026, 11)]
    bars = [{"symbol": c + ".US", "date": d, "close": 10, "adj_close": 10, "volume": 1000,
             "receipt_bars": len(dates), "receipt_first": dates[0], "receipt_last": dates[-1]}
            for c in codes for d in dates]
    bills = [{"date": d, "coupon": 1.0} for d in dates]
    tables = {k: [] for k in (ta.TABLE_RESULTS, ta.TABLE_RESERVATIONS, ta.TABLE_CHECKS)}
    state = {"measurements": 0, "case": "valid"}

    def query(session, project, location, sql, **kwargs):
        if "research_fund_bars" in sql:
            return bars
        if "research_bill_rates" in sql:
            return bills
        rows = next(tables[k] for k in tables if k in sql)
        return [{"n": len(rows)}] if "COUNT(*)" in sql else copy.deepcopy(rows)

    def load(session, project, dataset, location, table, day, rows, run_id, **kwargs):
        saved = copy.deepcopy(rows)
        if table == ta.TABLE_RESULTS:
            if state["case"] == "payload":
                saved[0]["figures"] = "{}"
            elif state["case"] == "metadata":
                saved[0]["registry_sha256"] = "0" * 64
        tables[table].extend(saved)
        return len(rows)

    def fake_rules(*args):
        state["measurements"] += 1
        if state["case"] == "late_claim":
            held = tables[ta.TABLE_RESERVATIONS]
            held.append(dict(held[0], reservation="ta-late"))
        rules = {k: {"name": k, "verdict": "fail", "reason": "drawdown",
                     "base": {"cagr": 0.0, "max_drawdown": 0.4},
                     "gate": {"drawdown_ratio": 0.8, "worst_years_beaten": []}}
                 for k in ta.PROTECTION if k != "A6" or state["case"] != "missing_A6"}
        return {"SPY": {"cagr": 0.01, "max_drawdown": 0.5}, "BILLS": {"cagr": 0.01},
                "EW_ASSETS": {}, "rules": rules}

    def invoke(mode):
        return ta.main([mode, "--write", "--out", str(tmp_path / mode)], session=object())

    monkeypatch.setenv("TFB_TRACK_A_TESTS", "passed")
    monkeypatch.setenv("TFB_RESEARCH_TRACK_A", "on")
    monkeypatch.setattr(ta, "ACCEPT_PATH", tmp_path / "accepted.json")
    monkeypatch.setattr(cs, "query_all", query)
    monkeypatch.setattr(cs, "table_present", lambda *a: bool(tables[a[-1]]))
    monkeypatch.setattr(asd, "ensure_table", lambda *a, **kw: None)
    monkeypatch.setattr(asd, "load", load)
    monkeypatch.setattr(ta, "run_rules", fake_rules)
    assert invoke("check") == 0
    ta.ACCEPT_PATH.write_text(json.dumps({"accepted": tables[ta.TABLE_CHECKS][0]["report_sha256"]}))
    return state, bars, invoke


def test_valid_control(archive, tmp_path):
    state, _, invoke = archive
    assert invoke("run") == 0 and state["measurements"] == 1 and (tmp_path / "run").exists()


def test_missing_receipt_does_not_disable_other_checks(archive):
    _, bars, invoke = archive
    bars[0]["receipt_bars"] = None
    bars[-1]["receipt_bars"] = 1
    assert invoke("check") != 0


def test_review_suite_bound_before_measurement(archive, monkeypatch):
    state, _, invoke = archive
    old = ta.sha_file
    monkeypatch.setattr(ta, "sha_file", lambda f: "f" * 64 if f.name == "test_track_a_review_1286.py" else old(f))
    assert invoke("run") != 0 and state["measurements"] == 0


@pytest.mark.parametrize("case", ["payload", "metadata", "missing_A6", "late_claim"])
def test_refuse_publication(archive, tmp_path, case):
    state, _, invoke = archive
    state["case"] = case
    rc = invoke("run")
    assert rc != 0 and not (tmp_path / "run").exists()
