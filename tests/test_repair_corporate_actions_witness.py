"""repair_corporate_actions 1.2.0 [WITNESS-BASIS]: a finished outcome whose Target Date and Maturity stamp straddle a
split is no longer held when its own [OUTCOME-WITNESS v1] receipt names the quote session of the exit price (full audit
of 25 Nov 2026: one held Granite REIT row kept S-1 criterion 5 at "CA UNREPAIRED").

The fixture copies the shape of the live row (GRT-UN.TO 1W, recorded 14 Nov, target 21 Nov, witnessed session 23 Nov,
matured 24 Nov, split 3-for-1 effective 24 Nov) with invented record ids; no sheet, no network.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from core import corporate_actions as ca  # noqa: E402
from scripts import repair_corporate_actions as rca  # noqa: E402
from tests.test_repair_corporate_actions_seed import HDR, _book, rec  # noqa: E402

IDX = ca.build_adjustment_index(ca.parse_actions([ca.ACTIONS_HEADER,
                                                  ["GRT-UN.TO", "SPLIT", "2026-11-24", "3", "", "", "issuer", "", ""]]))


def witness(price, session="2026-11-23", extra=""):
    body = {"acquired_at": "2026-11-24T02:39:45+00:00", "price": price, "quote_session": session,
            "provider": "eodhd", "state": "MATURED"}
    return "[TFB_TARGET_SCHEMA {\"version\":2}] | [OUTCOME-WITNESS v1] " + json.dumps(body) + extra


def row(notes, cur="88.92", tdate="2026-11-21", maturity="2026-11-24 05:43:14"):
    return rec("w1", "GRT-UN.TO", "2026-11-14 00:39:27", "87.49", "88.11622", "matured", cur, "1.634472511", "WIN",
               maturity, notes=notes, tdate=tdate)


def plan_of(r):
    plan, _, _ = rca.plan_repairs([HDR, r], IDX)
    assert len(plan) == 1
    return plan[0]


def test_w1_the_live_shape_is_repaired_on_the_witnessed_session(monkeypatch):
    monkeypatch.delenv("TFB_CA_WITNESS_BASIS", raising=False)
    p = plan_of(row(witness(88.92)))
    assert "held" not in p and p["exit_basis"] == "witness 2026-11-23"
    assert p["entry_new"] == pytest.approx(87.49 / 3) and p["exit_new"] == pytest.approx(88.92 / 3)
    assert p["roi_new"] == pytest.approx(1.6345, abs=1e-3) and p["outcome_new"] == "WIN"   # the ROI stands


def test_w2_a_session_on_the_new_basis_keeps_the_exit_price(monkeypatch):
    monkeypatch.delenv("TFB_CA_WITNESS_BASIS", raising=False)
    p = plan_of(row(witness(30.58, "2026-11-24"), cur="30.58"))
    assert p["exit_basis"] == "witness 2026-11-24" and p["exit_new"] == pytest.approx(30.58)
    assert p["roi_new"] == pytest.approx((30.58 / (87.49 / 3) - 1) * 100, abs=1e-3)


@pytest.mark.parametrize("notes,why", [
    ("", "no receipt"),
    ("[OUTCOME-WITNESS v1] not json", "unreadable receipt"),
    (None, "receipt for another price"),
    ("WITNESS_OUTSIDE", "session outside the two ends"),
    ("[OUTCOME-WITNESS v1] {\"price\": 88.92}", "no session"),
])
def test_w3_anything_else_is_held_as_before(monkeypatch, notes, why):
    monkeypatch.delenv("TFB_CA_WITNESS_BASIS", raising=False)
    if notes is None:
        notes = witness(88.0)
    elif notes == "WITNESS_OUTSIDE":
        notes = witness(88.92, "2026-11-30")
    p = plan_of(row(notes))
    assert "ambiguous" in p["held"] and "roi_new" not in p and "exit_basis" not in p, why


@pytest.mark.parametrize("off", ["off", "0", "false", "no", " OFF "])
def test_w4_the_rollback_restores_the_hold(monkeypatch, off):
    monkeypatch.setenv("TFB_CA_WITNESS_BASIS", off)
    assert "ambiguous" in plan_of(row(witness(88.92)))["held"]


def test_w5_rows_with_one_basis_are_unchanged_by_the_receipt(monkeypatch):
    monkeypatch.delenv("TFB_CA_WITNESS_BASIS", raising=False)
    both_before = plan_of(row(witness(77.0, "2026-11-10"), cur="88.92", tdate="2026-11-20",
                              maturity="2026-11-21 05:00:00"))
    assert "exit_basis" not in both_before and both_before["exit_new"] == pytest.approx(88.92 / 3)


def test_w6_apply_writes_the_repair_and_the_scorer_check_reads_clean(monkeypatch, tmp_path, capsys):
    monkeypatch.delenv("TFB_CA_WITNESS_BASIS", raising=False)
    seed = tmp_path / "seed.json"
    seed.write_text(json.dumps({"actions": []}), encoding="utf-8")
    register = [ca.ACTIONS_HEADER, ["GRT-UN.TO", "SPLIT", "2026-11-24", "3", "", "", "issuer", "", ""]]
    b = _book([HDR, row(witness(88.92))], register)
    monkeypatch.setattr(rca, "_open_sheet", lambda cli: b)
    assert rca.main(["--apply", "--seed", str(seed)]) == 0
    out = capsys.readouterr().out
    assert "held=0" in out and "HELD row" not in out
    assert b.tabs["Performance_Log"].batches, "the repair is written"
    written = {u["range"]: u["values"] for u in b.tabs["Performance_Log"].batches}
    flat = json.dumps(written)
    assert "ca_adjusted" in flat and "29.64" in flat


def test_w7_version_and_ci():
    assert rca.SCRIPT_VERSION == "1.2.1"
    src = (ROOT / "scripts/repair_corporate_actions.py").read_text(encoding="utf-8")
    assert "VERSION 1.2.0" in src and "TFB_CA_WITNESS_BASIS" in src
    wf = (ROOT / ".github/workflows/corporate_actions.yml").read_text(encoding="utf-8")
    assert "TFB_CA_WITNESS_BASIS: ${{ vars.TFB_CA_WITNESS_BASIS }}" in wf


@pytest.fixture
def sheet_transport(monkeypatch, tmp_path):
    """Exercise the real retry class even in lean CI. Only the network boundary is fake."""
    from types import SimpleNamespace
    from scripts import sheets_backoff

    seen = {"calls": [], "waits": [], "answers": []}

    class HTTPClient:
        def request(self, method, endpoint):
            seen["calls"].append(method)
            if seen["answers"]:
                raise seen["answers"].pop(0)
            return "book"

    class Client:
        def open_by_key(self, key):
            seen["key"] = key
            return seen["http"].request("get", key)

    def authorize(creds, **kw):
        seen["kw"] = kw
        seen["http"] = kw.get("http_client", HTTPClient)()
        return Client()

    http = SimpleNamespace(HTTPClient=HTTPClient)
    creds = SimpleNamespace(from_service_account_file=lambda *a, **k: object())
    monkeypatch.setitem(sys.modules, "gspread", SimpleNamespace(authorize=authorize, http_client=http))
    monkeypatch.setitem(sys.modules, "gspread.http_client", http)
    monkeypatch.setitem(sys.modules, "google.oauth2.service_account", SimpleNamespace(Credentials=creds))
    monkeypatch.setattr(sheets_backoff, "_SLEEP", seen["waits"].append)
    monkeypatch.setattr(sheets_backoff, "_RANDOM", lambda: 0.0)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "fake.json"))
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "sheet-id-for-test")
    for key in ("TARGET_SHEET_ID", "TRACK_SHEET_ID", "TFB_SHEETS_BACKOFF", "TFB_SHEETS_READ_RETRY"):
        monkeypatch.delenv(key, raising=False)
    return seen


def _fault(status, message="busy"):
    from types import SimpleNamespace
    err = RuntimeError(message)
    if status is not None:
        err.response = SimpleNamespace(status_code=status)
    return err


@pytest.mark.parametrize("switch", ["on", "off"])
def test_w8_the_workbook_is_opened_with_the_quota_backoff_client(monkeypatch, sheet_transport, switch):
    seen = sheet_transport
    monkeypatch.setenv("TFB_SHEETS_BACKOFF", switch)
    seen["answers"].append(_fault(429))
    if switch == "on":
        assert rca._open_sheet(None) == "book"
        assert seen["calls"] == ["get", "get"] and seen["waits"] == [65]
    else:
        with pytest.raises(RuntimeError, match="busy"):
            rca._open_sheet(None)
        assert seen["kw"] == {} and seen["calls"] == ["get"] and not seen["waits"]
    assert seen["key"] == "sheet-id-for-test"


@pytest.mark.parametrize("code", [None, 409, 503, 429])
def test_w9_only_a_proven_429_retries_a_write(sheet_transport, code):
    seen = sheet_transport
    rca._open_sheet(None)
    seen["answers"].append(_fault(code, "upstream RESOURCE_EXHAUSTED"))
    if code == 429:
        assert seen["http"].request("post", "append") == "book"
        assert seen["calls"] == ["get", "post", "post"] and seen["waits"] == [65]
    else:
        with pytest.raises(RuntimeError, match="RESOURCE_EXHAUSTED"):
            seen["http"].request("post", "append")
        assert seen["calls"] == ["get", "post"] and not seen["waits"]


@pytest.mark.parametrize("mode,missing", [("--scan", True), ("--scan", False), ("--apply", False)])
def test_w10_no_tab_creation_on_scan_or_failed_read(monkeypatch, mode, missing):
    from types import SimpleNamespace
    from unittest.mock import Mock

    class Missing(Exception):
        pass

    monkeypatch.setitem(sys.modules, "gspread.exceptions", SimpleNamespace(WorksheetNotFound=Missing))
    book = _book([HDR])
    original = book.worksheet

    def worksheet(name):
        if name == ca.TAB_ACTIONS:
            raise Missing() if missing else _fault(429)
        return original(name)

    book.worksheet = worksheet
    book.add_worksheet = Mock(side_effect=AssertionError("attempted to write"))
    monkeypatch.setattr(rca, "_open_sheet", lambda cli: book)
    if missing:
        assert rca.main([mode]) == 0
    else:
        with pytest.raises(RuntimeError, match="busy"):
            rca.main([mode])
    book.add_worksheet.assert_not_called()


def _nine_repairs():
    return _book([HDR] + [rec(str(i), "RVS.US", "2026-09-24", "0.40", "0.50", "matured", "6.5",
                              "1525.0", "WIN", "2026-10-24 21:00:00") for i in range(9)],
                 [ca.ACTIONS_HEADER, ["RVS.US", "REVERSE_SPLIT", "2026-10-20", "20", "", "", "issuer", "", ""]])


@pytest.mark.parametrize("lost_ack", [False, True])
def test_w11_interrupted_batches_never_rebase_a_price_twice(monkeypatch, lost_ack):
    import re
    book = _nine_repairs()
    log = book.tabs["Performance_Log"]
    calls = []
    cols = {rca._col_letter(i): i for i in range(len(HDR))}

    def batch(cells):
        assert 0 < len(cells) <= 50
        calls.append(len(cells))
        if len(calls) == 2 and not lost_ack:
            raise TimeoutError("before commit")
        for cell in cells:
            col, row_no = re.fullmatch(r"([A-Z]+)([0-9]+)", cell["range"]).groups()
            log.values[int(row_no)-1][cols[col]] = cell["values"][0][0]
        if len(calls) == 2:
            raise TimeoutError("lost acknowledgment")

    log.batch_update = batch
    monkeypatch.setattr(rca, "_open_sheet", lambda cli: book)
    args = ["--apply", "--seed", "", "--retag", ""]
    with pytest.raises(TimeoutError):
        rca.main(args)
    assert rca.main(args) == 0
    assert [r[HDR.index("Entry Price")] for r in log.values[1:]] == [8.0] * 9
    assert all(r[HDR.index("Notes")].count(ca.APPLIED_TAG) == 1 for r in log.values[1:])
    assert len(calls) == (2 if lost_ack else 3)


def test_w12_no_repairs_without_a_notes_column(monkeypatch):
    book = _nine_repairs()
    log = book.tabs["Performance_Log"]
    log.values[0][-1] = "Other"
    monkeypatch.setattr(rca, "_open_sheet", lambda cli: book)
    assert rca.main(["--apply", "--seed", "", "--retag", ""]) != 0
    assert not log.batches
