"""Independent synthetic regression cases for TFB PR #1286 at 1652fa6e.

Run from the checkout root with python -m pytest -q /path/to/test_track_a_review_1286.py.
The assertions describe the requested corrected behavior. Failures on 1652fa6e
are intentional. No credentials, market observations or remote writes are used.
The simulated CLI uses local stubs and a sentinel in place of run_rules.
"""
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import hashlib
import json
import random
import sys

import pytest

ROOT = Path.cwd()
sys.path.insert(0, str(ROOT / "scripts"))
import research_track_a as ta
import archive_symbol_deep as storage
import capture_safety as safety

REG, OLD, CURRENT = ta.load_registries()
CODES = sorted(set(REG["track_a"]["sector_funds"] + REG["track_a"]["asset_funds"]))
DAYS = [x for i in range(9000) if (x := date(2003, 1, 1) + timedelta(days=i)).weekday() < 5]
CASH = ta.Bills({d: 0.0 for d in DAYS})
STAMP = datetime(2026, 12, 18, tzinfo=timezone.utc)


def bar(d, price=100.0, vol=1):
    return dict(date=d.isoformat(), volume=vol, close=price, adj_close=price)


def test_one_real_win_cannot_qualify():
    rng = random.Random(20)
    px = 100.0
    rows = []
    for d in DAYS:
        if d == date(2008, 9, 30):
            px *= 0.9
        elif d == date(2008, 10, 15):
            px *= 0.6
        else:
            px *= 1.0 + rng.random() * 0.0005
        rows.append(bar(d, px))
    funds = {c: ta.Fund(c, rows) for c in CODES}
    per = ta.Period(ta.Calendar(rows), CASH, "2005-01", "2026-11")
    out = ta.run_rules(funds, REG, per)
    a1 = out["rules"]["A1"]
    diff = {y: a1["base"]["annual"][str(y)] - out["SPY"]["annual"][str(y)]
            for y in a1["gate"]["worst_years_list"]}
    assert [y for y, v in diff.items() if v > 1e-12] == [2008]
    assert a1["verdict"] == "fail", diff
    assert a1["gate"]["worst_years_beaten"] == [2008]
    assert a1["stress"]["gate"]["worst_years_beaten"] == [2008]


def test_six_month_tie_at_third_slot_uses_twelve_month_return():
    cal = ta.Calendar([bar(d) for d in DAYS])
    per = ta.Period(cal, CASH, "2005-01", "2026-11")
    f = per.formations[0]
    pairs = {"XLB": (1, 1), "XLE": (1, 3), "XLF": (2, 2), "XLI": (3, 4), "XLK": (4, 5)}
    sectors = {c: ta.Fund(c, [bar(f, 100), bar(per.month_end_back(f, 6), 100 / (1 + r6/100)),
                             bar(per.month_end_back(f, 12), 100 / (1 + r12/100))])
               for c, (r6, r12) in pairs.items()}
    assert ta.a2_picks(sectors, per, f, 3) == ["XLK", "XLI", "XLE"]


def test_flat_spy_summary_does_not_format_none_as_decimal():
    obj = {"SPY": {"cagr": 0, "max_drawdown": 0}, "BILLS": {"cagr": 0},
           "rules": {"A1": {"name": "trend", "verdict": "fail", "reason": "bills",
                            "base": {"cagr": 0, "max_drawdown": 0},
                            "gate": {"drawdown_ratio": None, "worst_years_beaten": []}}}}
    assert ta.summary_run(obj)


@pytest.fixture(scope="module")
def flat():
    rows = [bar(d) for d in DAYS if d <= date(2026, 11, 30)]
    return {c: ta.Fund(c, rows) for c in CODES}


@pytest.mark.parametrize("defect", ["one_bar", "lost_last_spy_session", "invalid_spy_lookback", "nan_bill"])
def test_preflight_must_not_accept_bad_inputs(flat, defect):
    funds = flat.copy()
    bills = CASH
    if defect == "one_bar":
        funds["XLB"] = ta.Fund("XLB", [bar(date(2026, 11, 30))])
    elif defect == "lost_last_spy_session":
        funds["SPY"] = ta.Fund("SPY", flat["SPY"].rows[:-1])
    elif defect == "invalid_spy_lookback":
        funds["SPY"] = ta.Fund("SPY", [bar(d, vol=int(d != date(2004, 12, 15)))
                                         for d in DAYS if d <= date(2026, 11, 30)])
    try:
        if defect == "nan_bill":
            bills = ta.Bills({**CASH.quotes, date(2004, 12, 31): float("nan")})
        report = ta.check_report(funds, bills, CASH, REG, True, STAMP)
    except ta.Stop:
        return
    assert report["status"] != "pass", defect


@pytest.fixture
def stub(monkeypatch, tmp_path, flat):
    # Never contact a service. Prove whether measurement was reachable.
    # The double carries each fund's fetch receipt (registry 1.0.4 step 1; the production query returns it).
    rows = [dict(r, symbol=c+".US", receipt_bars=len(flat[c].rows), receipt_first=flat[c].rows[0]["date"],
                 receipt_last=flat[c].rows[-1]["date"]) for c in CODES for r in flat[c].rows]
    bills = [dict(date=d.isoformat(), coupon=0.0) for d in DAYS]
    ledger, attempts = {}, []
    def query(_s, _pr, _lo, sql, **kw):
        if "research_fund_bars" in sql:
            return rows
        if "research_bill_rates" in sql:
            return bills
        if "research_track_a_checks" in sql:
            return [ledger]
        raise AssertionError("Unexpected query")
    def save(*args, **kw):
        if args[4] == ta.TABLE_CHECKS:
            ledger.update(args[6][0])
            return 1
        raise TimeoutError("Synthetic indeterminate write")
    def sentinel(*args, **kw):
        attempts.append("entered")
        return {"SPY": {}, "BILLS": {}, "EW_ASSETS": {},
                "rules": {k: dict(verdict="demo", reason="demo") for k in ta.PROTECTION}}
    monkeypatch.setenv("TFB_RESEARCH_TRACK_A", "on")
    monkeypatch.setenv("TFB_TRACK_A_TESTS", "passed")
    monkeypatch.setattr(safety, "query_all", query)
    monkeypatch.setattr(safety, "table_present", lambda *a, **kw: False)
    monkeypatch.setattr(storage, "ensure_table", lambda *a, **kw: None)
    monkeypatch.setattr(storage, "load", save)
    monkeypatch.setattr(ta, "ACCEPT_PATH", tmp_path / "accept.json")
    monkeypatch.setattr(ta, "run_rules", sentinel)
    monkeypatch.setattr(ta, "summary_run", lambda out: ["SYNTHETIC_RESULT"])
    def call(mode, write):
        args = [mode, "--out", str(tmp_path / (mode+".json"))]
        return ta.main(args + (["--write"] if write else []), session=object(), now_fn=lambda: STAMP)
    assert call("check", True) == 0
    ta.ACCEPT_PATH.write_text(json.dumps({"accepted": ledger["report_sha256"]}))
    return ledger, attempts, call


def test_accepted_sha_matches_exact_download(stub, tmp_path):
    ledger, _, _ = stub
    assert hashlib.sha256((tmp_path/"check.json").read_bytes()).hexdigest() == ledger["report_sha256"]


def test_nonwriting_run_never_measures(stub):
    _, attempts, call = stub
    call("run", False)
    assert attempts == []


def test_mutated_report_cannot_authorize(stub):
    ledger, attempts, call = stub
    ledger["report"] = '{"status":"fail"}'
    ledger["registry_sha256"] = "0" * 64
    call("run", True)
    assert attempts == []


def test_unverified_write_has_no_public_result(stub, tmp_path, capsys):
    _, _, call = stub
    assert call("run", True) != 0
    assert not (tmp_path / "run.json").exists()
    assert "SYNTHETIC_RESULT" not in capsys.readouterr().out
