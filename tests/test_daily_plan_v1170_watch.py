"""daily_plan 1.17.0: three warnings on a pick, observe only - none changes a pick, a size or a reason.

Review of 30 Nov 2026: the S&P 500 rose while regional banks fell after the largest US bank failure in two years; the
plan bought a bank and a mortgage lender beside two banks already held, and nothing on the picks said so.

W1  regime_rule: a watched state the block list does not hold sets "watch"; a held state blocks and is not watched;
    calm, an unread regime and mode off watch nothing
W2  decide: every USD name carries the regime-watch label, a SAR name does not; the picks are the same as without it
W3  sector_watch_read: the latest gate row, within 36 h, with a sector-watch line, mapped to the GICS name
W4  group_strength: a sector fund behind SPY over both 5 and 20 sessions; ahead on either, or short history, no label
W5  a whole run: the labels land on the right picks, the run log counts them, the picks are unchanged; off reads
    neither the gate tab nor the funds
W6  knobs, the workflow, the version
"""
from __future__ import annotations

import datetime as dt

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    BLOCK, CALM, K, NOW, ROOT, STRESS, Sheet, _env, book, plan,
)

HELD = ["drawdown", "crash_day"]
WATCH = ["weak", "stress"]


# ----------------------------------------------------------------------------- W1
def test_w1_a_watched_state_that_is_not_held():
    r = dp.regime_rule(STRESS, "enforce", HELD, ["USD"], WATCH)
    assert not r["blocks"] and r["watch"] and r["words"] == ""
    assert r["watch_words"] == ("regime watch: the US market reads STRESS as of 2026-11-17 (S&P 500 fund -1.0% on the "
                                "day, 4.0% under its 50-day average, VIX 25.5); a watched state, not held "
                                "(TFB_PLAN_REGIME_BLOCK)")
    held = dp.regime_rule(STRESS, "enforce", BLOCK, ["USD"], WATCH)
    assert held["blocks"] and not held["watch"]                                     # held, so not merely watched
    assert not dp.regime_rule(CALM, "enforce", HELD, ["USD"], WATCH)["watch"]
    assert not dp.regime_rule(STRESS, "enforce", HELD, ["USD"])["watch"]            # no watch list: 1.16.0
    assert not dp.regime_rule(STRESS, "off", HELD, ["USD"], WATCH)["watch"]
    assert not dp.regime_rule({"ok": False, "why": "x"}, "enforce", HELD, ["USD"], WATCH)["watch"]


# ----------------------------------------------------------------------------- W2
def test_w2_the_label_rides_every_usd_name_and_changes_no_pick():
    base = plan()
    k = K(regime=dp.regime_rule(STRESS, "enforce", HELD, ["USD"], WATCH))
    p = plan(k=k)
    assert [c["symbol"] for c in p["picks"]] == [c["symbol"] for c in base["picks"]]
    assert [(c["symbol"], c["qty"]) for c in p["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]
    for c in p["picks"] + p["pipeline"]:
        has = any(x.startswith("[observe] regime watch: the US market reads STRESS") for x in c["labels"])
        assert has == (c["ccy"] == "USD"), c["symbol"]
    assert {c["symbol"]: c.get("waiting") for c in p["pipeline"]} == {c["symbol"]: c.get("waiting")
                                                                      for c in base["pipeline"]}


# ----------------------------------------------------------------------------- W3
LINE = "sector watch: Financials (banks) since 2026-11-08 - credit stress named by 3 independent sources: Bank shut"


def _gate(rows):
    return [["2026-11-09 08:00:00", "r0", "CAUTION", "scheduled: x"]] + rows


def test_w3_the_latest_gate_row_within_36_hours():
    got = dp.sector_watch_read(_gate([["2026-11-10 09:42:00", "r1", "CAUTION", LINE + " | macro: y"]]), NOW)
    assert got == {"sector": "Financials", "label": "[observe] " + LINE + " (News Gate 2026-11-10 09:42)"}
    energy = LINE.replace("Financials (banks)", "Energy (oil)")
    assert dp.sector_watch_read(_gate([["2026-11-10 09:42:00", "r1", "GO", energy]]), NOW)["sector"] == "Energy"
    # the newest row speaks: a later row without the line means no watch stands
    assert dp.sector_watch_read(_gate([["2026-11-10 08:42:00", "r1", "CAUTION", LINE],
                                       ["2026-11-10 09:42:00", "r2", "CAUTION", "macro: y"]]), NOW) is None
    assert dp.sector_watch_read(_gate([["2026-11-08 20:00:00", "r1", "CAUTION", LINE]]), NOW) is None   # 37 h
    assert dp.sector_watch_read(_gate([["2026-11-08 22:00:00", "r1", "CAUTION", LINE]]), NOW)["sector"] == "Financials"
    assert dp.sector_watch_read(_gate([["not a time", "r1", "CAUTION", LINE]]), NOW) is None
    assert dp.sector_watch_read([["x"], [], ["2026-11-10 09:42:00", "r1", "", LINE]], NOW) is None   # no verdict
    assert dp.sector_watch_read([], NOW) is None
    fs = LINE.replace("Financials (banks)", "Financial Services (banks)")
    assert dp.sector_watch_read(_gate([["2026-11-10 09:42:00", "r1", "GO", fs]]), NOW)["sector"] == "Financials"


# ----------------------------------------------------------------------------- W4
def _closes(r5, r20, n=30):
    """n closes ending at 100 whose 5- and 20-session returns are r5 and r20 percent."""
    c = [100.0] * n
    c[-21] = 100.0 / (1 + r20 / 100.0)
    c[-6] = 100.0 / (1 + r5 / 100.0)
    return c


def test_w4_a_sector_behind_the_market_on_both_horizons():
    spy = _closes(1.0, 3.0)
    assert dp.group_strength("Financials", "XLF", _closes(-1.5, -2.0), spy) == (
        "[observe] group strength: Financials (XLF) trails the S&P 500 fund by 2.5 points over 5 sessions and 5.0 "
        "over 20")
    assert dp.group_strength("Financials", "XLF", _closes(1.5, -2.0), spy) == ""     # ahead over 5
    assert dp.group_strength("Financials", "XLF", _closes(-1.5, 4.0), spy) == ""     # ahead over 20
    assert dp.group_strength("Financials", "XLF", _closes(1.0, 3.0), spy) == ""      # level is not behind
    assert dp.group_strength("Financials", "XLF", _closes(-1.5, -2.0)[-20:], spy) == ""   # 20 closes: too short
    assert dp.group_strength("Financials", "XLF", [], spy) == "" and dp.group_strength("X", "Y", spy, []) == ""
    zero = _closes(-1.5, -2.0)
    zero[-21] = 0.0
    assert dp.group_strength("Financials", "XLF", zero, spy) == ""
    assert dp.SECTOR_FUNDS["Financials"] == "XLF" and len(dp.SECTOR_FUNDS) == 11


# ----------------------------------------------------------------------------- W5
def test_w5_a_whole_run_labels_and_counts(monkeypatch, capsys):
    monkeypatch.setenv("TFB_PLAN_REGIME", "enforce")
    monkeypatch.setenv("TFB_PLAN_REGIME_BLOCK", "drawdown,crash_day")
    base_b = book()
    assert dp.main([], book=base_b, now=NOW, regime=STRESS, closes=lambda y: []) == 0
    base = [(d["Kind"], d["Symbol"], d["Qty"]) for d in dp.parse_ledger(base_b.tabs["_Daily_Plan"].values)]
    energy = LINE.replace("Financials (banks)", "Energy (oil)")
    asked = []

    def closes(ysym):
        asked.append(ysym)
        return {"SPY": _closes(1.0, 3.0), "XLE": _closes(-2.0, -1.0)}.get(ysym, _closes(2.0, 4.0))

    b = book(_News_Gate=Sheet([["Run At (Riyadh)", "Run ID", "Verdict", "Drivers"],
                               ["2026-11-10 09:42:00", "r1", "CAUTION", energy]]))
    capsys.readouterr()
    assert dp.main([], book=b, now=NOW, regime=STRESS, closes=closes) == 0
    out = capsys.readouterr().out
    assert "regime watch: 3 of 3 pick(s) labelled" in out
    assert "sector watch: Energy, 1 pick(s) and 0 pipeline name(s) labelled" in out
    assert "group strength: 1 of 3 pick sector(s) trail the S&P 500 fund" in out
    assert asked[0] == "SPY" and sorted(asked[1:]) == ["XLE", "XLI", "XLK"]          # one read a fund
    rows = dp.parse_ledger(b.tabs["_Daily_Plan"].values)
    assert [(d["Kind"], d["Symbol"], d["Qty"]) for d in rows] == base                # no pick or size moves
    picks = [d for d in rows if d["Kind"] == "PICK"]
    for d in picks:
        is_energy = d["Sector"] == "Energy"
        assert ("[observe] sector watch: Energy (oil) since 2026-11-08" in d["Labels"]) == is_energy
        assert ("[observe] group strength: Energy (XLE) trails the S&P 500 fund by 3.0 points over 5 sessions "
                "and 4.0 over 20" in d["Labels"]) == is_energy
        assert "[observe] regime watch: the US market reads STRESS" in d["Labels"]
    # off: the gate tab and the funds are not read, no label
    monkeypatch.setenv("TFB_PLAN_SECTOR_WATCH", "off")
    monkeypatch.setenv("TFB_PLAN_GROUP_STRENGTH", "off")
    monkeypatch.setenv("TFB_PLAN_REGIME_WATCH", "off")

    def boom(ysym):
        raise AssertionError("read while off")

    b2 = book(_News_Gate=Sheet([["Run At (Riyadh)", "Run ID", "Verdict", "Drivers"],
                                ["2026-11-10 09:42:00", "r1", "CAUTION", energy]]))
    capsys.readouterr()
    assert dp.main([], book=b2, now=NOW, regime=STRESS, closes=boom) == 0
    out2 = capsys.readouterr().out
    assert "sector watch:" not in out2 and "group strength:" not in out2 and "regime watch:" not in out2
    assert not any("[observe] sector watch" in d["Labels"] or "[observe] group strength" in d["Labels"]
                   or "regime watch" in d["Labels"] for d in dp.parse_ledger(b2.tabs["_Daily_Plan"].values))
    # a test book with no closes passed: the funds are never read from the network
    monkeypatch.setenv("TFB_PLAN_GROUP_STRENGTH", "observe")
    capsys.readouterr()
    assert dp.main([], book=book(), now=NOW, regime=STRESS) == 0
    assert "group strength:" not in capsys.readouterr().out
    monkeypatch.setenv("TFB_PLAN_GROUP_STRENGTH", "off")
    # a book without the gate tab: no watch, the cut goes on
    b3 = book()
    capsys.readouterr()
    monkeypatch.setenv("TFB_PLAN_SECTOR_WATCH", "observe")
    assert dp.main([], book=b3, now=NOW, regime=STRESS, closes=lambda y: []) == 0
    assert "sector watch: none standing" in capsys.readouterr().out


# ----------------------------------------------------------------------------- W6
def test_w6_knobs_workflow_and_version(monkeypatch):
    k = dp.knobs()
    assert k["regime_watch"] == ["weak", "stress"] and k["sector_watch"] == "observe"
    assert k["group_strength"] == "observe"
    monkeypatch.setenv("TFB_PLAN_REGIME_WATCH", "stress, calm, junk")
    monkeypatch.setenv("TFB_PLAN_SECTOR_WATCH", "OFF")
    monkeypatch.setenv("TFB_PLAN_GROUP_STRENGTH", "junk")
    k = dp.knobs()
    assert k["regime_watch"] == ["stress"] and k["sector_watch"] == "off" and k["group_strength"] == "observe"
    assert dp.__version__ >= "1.17.0"                       # 1.18.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.17.0 (2026-12-01): THREE WARNINGS ON A PICK" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    assert env["TFB_PLAN_REGIME_WATCH"] == "${{ vars.TFB_PLAN_REGIME_WATCH || 'weak,stress' }}"
    assert env["TFB_PLAN_SECTOR_WATCH"] == "${{ vars.TFB_PLAN_SECTOR_WATCH || 'observe' }}"
    assert env["TFB_PLAN_GROUP_STRENGTH"] == "${{ vars.TFB_PLAN_GROUP_STRENGTH || 'observe' }}"
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
