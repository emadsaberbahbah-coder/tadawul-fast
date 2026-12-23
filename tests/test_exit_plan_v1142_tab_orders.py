"""
tests/test_exit_plan_v1142_tab_orders.py - exit_plan 1.14.2 [TAB-ORDERS-CAPTURE]

When the IBKR capture is missing or too old, the Exit Plan falls back to the
workbook's _IBKR_Account / _IBKR_Orders tabs. 1.14.1 dated that fallback by the
account tab alone, so orders of an older capture could read as today's working
stops. 1.14.2 counts the orders only when every order row carries the account
read's own as_of (joint review by ChatGPT and Claude, 17 Dec 2026).

T1  an orders tab with no capture time of its own is "broker orders unknown"
T2  orders of the account read's own capture count, cancelled ones still do not
T3  one order row of another capture (or with no time) makes the whole read unknown
T4  a stale account read is unknown whatever the orders say (unchanged)
T5  the switch: capture (default) | legacy = 1.14.1's reading
T6  version, workflow line and pin
T7  the switch reaches the run
T8  times compared with their zones, never in the future (ChatGPT recheck)
T9  the capture's exact status allowlist (ChatGPT recheck)
T10 no readable header is unknown (ChatGPT recheck)
Every symbol here is invented.
"""
import datetime as dt
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import exit_plan as ep  # noqa: E402

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 12, 17, 8, 0, tzinfo=UTC)           # 11:00 Riyadh
ACCT = [["key", "value"], ["as_of", "2026-12-17 09:30 Riyadh"]]
HEAD = ["symbol", "side", "type", "qty", "price", "status", "placed_utc", "as_of"]


def orders(*rows):
    return [HEAD] + [list(r) for r in rows]


def test_t1_an_orders_tab_without_its_own_capture_time_is_unknown():
    old = [HEAD[:7], ["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "2026-09-28 13:07Z"]]   # the tab as it stands
    stops, note = ep.read_broker_stops(ACCT, old, NOW)
    assert stops == {} and note.startswith("broker orders unknown (_IBKR_Orders carries no capture time")
    assert "2026-12-17 09:30" in note


def test_t2_orders_of_the_same_capture_count():
    got, note = ep.read_broker_stops(ACCT, orders(
        ["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "2026-12-10 14:00Z", "2026-12-17 09:30 Riyadh"],
        ["ZQA", "SELL", "LIMIT", 100, 14, "NEW", "2026-12-10 14:00Z", "2026-12-17 09:30 Riyadh"],
        ["ZQB", "SELL", "STOP", 40, 30.0, "CANCELLED", "2026-12-01 14:00Z", "2026-12-17 09:30 Riyadh"],
        ["", "", "", "", "", "", "", ""]), NOW)
    assert got == {"ZQA.US": 9.5} and note == "broker orders read 2026-12-17 09:30"


def test_t3_one_row_of_another_capture_makes_the_read_unknown():
    for other in ("2026-12-16 09:30 Riyadh", "", "not a time"):
        got, note = ep.read_broker_stops(ACCT, orders(
            ["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "2026-12-10 14:00Z", "2026-12-17 09:30 Riyadh"],
            ["ZQB", "SELL", "STOP", 40, 30.0, "NEW", "2026-09-28 13:07Z", other]), NOW)
        assert got == {} and "holds orders of another capture" in note, other


def test_t4_a_stale_account_read_is_unknown_whatever_the_orders_say():
    stale = [["as_of", "2026-12-15 09:30 Riyadh"]]
    got, note = ep.read_broker_stops(stale, orders(
        ["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "", "2026-12-15 09:30 Riyadh"]), NOW)
    assert got == {} and "unknown" in note and "h old" in note


def test_t5_the_switch(monkeypatch):
    old = [HEAD[:7], ["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "2026-09-28 13:07Z"]]
    assert ep.read_broker_stops(ACCT, old, NOW, same_capture=False)[0] == {"ZQA.US": 9.5}   # 1.14.1's reading
    for value, want in ((None, "capture"), ("capture", "capture"), ("legacy", "legacy"), ("LEGACY", "legacy"),
                        ("off", "capture")):
        if value is None:
            monkeypatch.delenv("TFB_EXIT_TAB_ORDERS", raising=False)
        else:
            monkeypatch.setenv("TFB_EXIT_TAB_ORDERS", value)
        assert ep.knobs()["tab_orders"] == want, value


def test_t6_version_workflow_and_pin():
    assert ep.__version__ in ("1.14.2", "1.15.0", "1.16.0", "1.17.0")
    doc = ep.__doc__ or ""
    assert "1.14.2 (17 Dec 2026)" in doc and "[TAB-ORDERS-CAPTURE]" in doc and "TFB_EXIT_TAB_ORDERS" in doc
    wf = (ROOT / ".github" / "workflows" / "exit_plan.yml").read_text(encoding="utf-8")
    assert "VERSION 1.14.2 (2026-12-17)" in wf and "Rollback: TFB_EXIT_TAB_ORDERS=legacy" in wf
    assert "TFB_EXIT_TAB_ORDERS: ${{ vars.TFB_EXIT_TAB_ORDERS || 'capture' }}" in wf
    yaml.safe_load(wf)
    vd = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("exit_plan", "%s", "exit plan")' % ep.__version__ in vd
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_exit_plan_v1142_tab_orders.py" in ci


def test_t7_the_run_reads_the_tabs_under_the_switch(monkeypatch):
    """The switch reaches the run: with the capture unusable, an undated orders tab is unknown by default and is
    read as 1.14.1 read it under legacy."""
    from tests import test_exit_plan as base
    from tests import test_exit_plan_v1130_stop_check as sc
    for name in list(__import__("os").environ):
        if name.startswith("TFB_EXIT_"):
            monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TFB_EXIT_PLAN", "on")
    monkeypatch.setattr(ep, "_SLEEP", lambda s: None)
    monkeypatch.setitem(base.SERIES, "QQA", [100.0] * 40)
    monkeypatch.setenv("TFB_EXIT_STOP_CHECK", "on")
    orders = [["symbol", "side", "type", "qty", "price", "status"], ["QQA", "SELL", "STOP", 10, 80.0, "Submitted"]]
    account = [["as_of", "2026-11-10 18:00"]]
    seen = {}
    for mode, want in ((None, "unknown"), ("legacy", "80.00")):
        if mode:
            monkeypatch.setenv("TFB_EXIT_TAB_ORDERS", mode)
        b = sc._book([("QQA.US", "10")], orders, account)
        assert ep.run(False, False, book=b, now=base.NOW, opener=base.opener,
                      capture={"ok": False, "reason": "none"}) == 0
        seen[mode] = sc._rows(b)["QQA.US"]["Broker stop"]
        assert seen[mode] == want, (mode, seen[mode])


def test_t8_times_are_compared_with_their_zones_and_never_in_the_future():
    """ChatGPT's recheck: 11:27 Riyadh and 11:27 UTC matched; a time in the future was accepted."""
    acct = [["as_of", "2026-12-17 09:30 Riyadh"]]
    same_instant = orders(["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "", "2026-12-17 06:30 UTC"])
    assert ep.read_broker_stops(acct, same_instant, NOW)[0] == {"ZQA.US": 9.5}
    same_clock = orders(["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "", "2026-12-17 09:30 UTC"])
    got, note = ep.read_broker_stops(acct, same_clock, NOW)
    assert got == {} and "another capture" in note
    assert ep.parse_stamp("2026-12-17 09:30 +03:00") == ep.parse_stamp("2026-12-17 06:30Z")
    assert ep.parse_stamp("2026-12-17 09:30 Mars") is None and ep.parse_stamp("2026-13-17 09:30") is None
    for bad in ("2026-12-17 09:30 +02:60", "2026-12-17 09:30 +24:00", "2026-12-17 09:30 -2400", "2026-12-17 24:30 UTC"):
        assert ep.parse_stamp(bad) is None, bad                      # ChatGPT: unknown, never an error or Riyadh
    assert ep.parse_stamp("2026-12-17 09:30 +14:00") is not None
    got, note = ep.read_broker_stops([["as_of", "2026-12-17 09:30 +24:00"]], same_instant, NOW)
    assert got == {} and note.startswith("broker orders unknown")
    later = [["as_of", "2026-12-17 12:30 Riyadh"]]                          # NOW is 11:00 Riyadh
    got, note = ep.read_broker_stops(later, orders(["ZQA", "SELL", "STOP", 100, 9.5, "NEW", "", "2026-12-17 12:30 Riyadh"]), NOW)
    assert got == {} and "dated in the future" in note
    assert ep.read_broker_stops([["as_of", "yesterday"]], same_instant, NOW)[1].startswith("broker orders unknown")


def test_t9_only_the_captures_working_statuses_count():
    """ChatGPT: PENDING_CANCEL, PENDING_SUBMIT, NOT_WORKING and blank statuses returned a workbook stop."""
    at = "2026-12-17 09:30 Riyadh"
    for status in ("PENDING_CANCEL", "PENDING_SUBMIT", "NOT_WORKING", "", "Not Submitted", "HELD"):
        got, _ = ep.read_broker_stops(ACCT, orders(["ZQA", "SELL", "STOP", 100, 9.5, status, "", at]), NOW)
        assert got == {}, status
    for status in ("Submitted", "PreSubmitted", "Partially Filled", "REPLACED", "new"):
        got, _ = ep.read_broker_stops(ACCT, orders(["ZQA", "SELL", "STOP", 100, 9.5, status, "", at]), NOW)
        assert got == {"ZQA.US": 9.5}, status


def test_t10_an_orders_tab_without_a_readable_header_is_unknown():
    for tab in ([], [["sym", "side"], ["ZQA", "SELL"]], [["", ""]]):
        got, note = ep.read_broker_stops(ACCT, tab, NOW)
        assert got == {} and note == "broker orders unknown (_IBKR_Orders has no readable header)"
    # 1.14.1's reading is kept for the rollback: no header there was "read" with no stop
    assert ep.read_broker_stops(ACCT, [], NOW, same_capture=False) == ({}, "broker orders read 2026-12-17 09:30")
