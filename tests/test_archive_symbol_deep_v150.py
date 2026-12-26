"""archive_symbol_deep 1.5.0 [OUTCOME-ALL]: bars for every called symbol of the last 400 days.

On 7 Dec 2026, 897 of the 1,829 symbols with a forecast record had no bars in symbol_bars_daily: the table is replaced
on every run and the outcome set held only active records and matured buy and sell calls.
"""
from __future__ import annotations

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import archive_symbol_deep as asd  # noqa: E402  (the script imports its neighbours by name)


def test_o1_the_switch(monkeypatch):
    monkeypatch.delenv("TFB_DEEP_OUTCOME_ALL", raising=False)
    assert asd.outcome_all_enabled() is False                                     # the code's default: v1.4.1
    for val, want in (("on", True), ("1", True), ("yes", True), ("off", False), ("", False), ("maybe", False)):
        monkeypatch.setenv("TFB_DEEP_OUTCOME_ALL", val)
        assert asd.outcome_all_enabled() is want, val


def test_o2_the_query_and_the_cap():
    ds = "p.d"
    for matured in (False, True):
        for wide in (False, True):
            for rebound in (False, True):
                base = asd.set_query(ds, matured, wide, rebound)
                assert asd.set_query(ds, matured, wide, rebound, False) == base      # off: v1.4.1, word for word
    q = asd.set_query(ds, True, False, False, True)
    add = ("UNION ALL SELECT DISTINCT symbol, 'outcome' FROM `p.d.v_performance_log` "
           "WHERE recorded_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 400 DAY)\n")
    assert q == asd.set_query(ds, True) + add                                     # after the matured calls
    assert "status" not in add and "entry_stance" not in add                     # any status, any stance
    assert asd.OUTCOME_CAP_ALL == 2000 and asd.OUTCOME_CAP == 1600 and asd.OUTCOME_TIME_S == 1500.0
    rows = [{"symbol": "AAA.US", "why": "outcome"}] + [{"symbol": "S%04d.US" % i, "why": "outcome"} for i in range(2100)]
    assert len(asd.build_outcome_set(rows, {}, asd.OUTCOME_CAP_ALL)) == 2000
    assert len(asd.build_outcome_set(rows, {})) == 1600


def test_o3_workflow_and_version():
    wf = yaml.safe_load((ROOT / ".github/workflows/bq_symbol_deep.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_DEEP_OUTCOME_ALL"] == "${{ vars.TFB_DEEP_OUTCOME_ALL || 'on' }}"
    assert "# VERSION 1.5.0 (2026-12-07)" in (ROOT / ".github/workflows/bq_symbol_deep.yml").read_text(encoding="utf-8")
    assert asd.__version__ in ("1.5.0", "1.5.1", "1.5.2", "1.5.3", "1.6.0") and "v1.5.0 (2026-12-07) - BARS FOR EVERY CALLED SYMBOL" in (asd.__doc__ or "")
