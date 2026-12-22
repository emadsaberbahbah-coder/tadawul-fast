"""today_action_plan 1.19.2 [NEWS-WORD] with news_macro_gate 1.16.0 [NAMES-RECORD]: what the news gate does not know is not a GO, and what it
knows about a company reaches the page whole. Invented symbols only.

  W1 a GO needs the latest row, a verdict, a real time that is past, and one inside the limit
  W2 every BLOCK reaches its own company alone, however many and however long the headlines; no text makes one
  W3 the tile, the pick and no decision
  W4 a record that is not whole, of another run, or missing: no company is known to be clear
  W5 the gate writes the record before its own row, looks at the plan's picks, and keeps the names out of the public report
"""
import datetime as dt
import json

import pytest

from scripts import news_macro_gate as gate
from scripts import today_action_plan as tap
from tests.test_today_action_plan import K, NOW, _env  # noqa: F401
from tests.test_news_macro_gate import _run, armed, workbook  # noqa: F401
from tests.test_tap_v1170_plan_caution import pick

HEAD, NAMES = gate.GATE_HEADER, gate.NAMES_HEADER


def report(ago_s=3600, verdict="GO", flags=None, scope=("QQB.US", "QQC.US"), filings=None, state="", run="7", failed=None):
    return {"gate": {"verdict": verdict, "drivers": ["a driver"], "scheduled": [], "market": {"spx_change_p": None, "vix": None}, "names": flags or {}},
            "run_id": run, "now": NOW - dt.timedelta(seconds=ago_s), "counts": {"new": 0, "classified": 0, "collected": 0}, "sources_ok": {}, "sources_failed": failed or {},
            "mode": "m", "scope": [{"symbol": s, "name": "", "role": "holding"} for s in scope], "filings_read": list(scope if filings is None else filings), "scope_state": state}


def read(rep, now=NOW):
    return tap.read_news_gate([HEAD, gate.gate_row(rep)], now, [NAMES, gate.names_record(rep)])


def checks(rep, symbol="QQB.US"):
    return tap.news_checks(read(rep), symbol, 24.0)


# ---------------------------------------------------------------- W1
@pytest.mark.parametrize("ago,said", [(3600, []), (0, []), (23.9 * 3600, []), (24.5 * 3600, ["24 h old"]), (90 * 3600, ["90 h old"]), (-1, ["dated after this run"]),
                                      (-180, ["dated after this run"]), (-30 * 3600, ["dated after this run"])])
def test_w1_the_time(ago, said):
    got = checks(report(ago))
    assert len(got) == len(said) and all(s in g for s, g in zip(said, got))


@pytest.mark.parametrize("column,value,said", [("Verdict", "", "no verdict"), ("Verdict", "MAYBE", "no verdict"), ("Run At (Riyadh)", "", "no usable time"),
                                               ("Run At (Riyadh)", "2026-02-30 10:00:00", "no usable time"), ("Run At (Riyadh)", "soon", "no usable time")])
def test_w1_the_latest_row_counts_whole_or_not(column, value, said):
    good, rep = report(7200, run="6"), report()
    bad = gate.gate_row(rep)
    bad[HEAD.index(column)] = value
    names = [NAMES, gate.names_record(good), gate.names_record(rep)]
    news = tap.read_news_gate([HEAD, gate.gate_row(good), bad, []], NOW, names)
    assert not tap.news_current(news, 24.0) and said in tap.news_checks(news, "QQB.US", 24.0)[0] and len(tap.news_checks(news, "QQB.US", 24.0)) == 1
    assert tap.news_checks(tap.read_news_gate([], NOW), "QQB.US", 24.0) == ["the news gate was not read"]


# ---------------------------------------------------------------- W2
def test_w2_fifteen_blocks_with_long_headlines_all_arrive():
    many = ["QQ%s.US" % chr(65 + n) for n in range(15)]
    flags = {s: [{"level": "BLOCK", "why": "bankruptcy grade A: " + "w" * 80}] for s in many}
    rep = report(flags=flags, scope=many + ["QQZ.US"])
    assert sum(1 for s in many if s + " BLOCK" in gate.gate_row(rep)[6]) < 15                             # the shortened cell loses some
    for s in many:
        assert checks(rep, s) == ["news gate BLOCK on this company: bankruptcy grade A: " + "w" * 80]
    assert checks(rep, "QQZ.US") == []


def test_w2_words_make_no_block_and_a_block_is_named_on_its_company_alone():
    rep = report(flags={"QQC.US": [{"level": "WATCH", "why": "a story; QQB.US BLOCK: example"}], "QQD.US": [{"level": "BLOCK", "why": "8-K item 4.02 (3d ago); restated"},
                                                                                                           {"level": "BLOCK", "why": "delisting"}]}, scope=("QQB.US", "QQC.US", "QQD.US"))
    assert checks(rep, "QQB.US") == [] and checks(rep, "QQC.US") == []
    for s in ("QQD.US", "QQD", "qqd.us"):
        assert checks(rep, s) == ["news gate BLOCK on this company: 8-K item 4.02 (3d ago); restated", "news gate BLOCK on this company: delisting"]
    assert checks(report(verdict="NO_NEW_ENTRY", flags={"QQB.US": [{"level": "BLOCK", "why": "a"}]})) == ["news gate NO NEW ENTRY", "news gate BLOCK on this company: a"]


def test_w2_what_the_gate_did_not_look_at_is_said():
    assert checks(report(), "QQZ.US") == ["the news gate did not look at this company"]
    assert checks(report(filings=["QQC.US"])) == ["the news gate did not read this company's SEC filings"]
    assert checks(report(state="HTTP 429", scope=())) == ["the news gate could not read its list of companies", "the news gate did not look at this company"]


def test_w2_the_record_never_drops_a_name():
    many = ["QQ%03d.US" % n for n in range(600)]
    rec = gate.names_record(report(flags={s: [{"level": "BLOCK", "why": "x" * 400}] * 3 for s in many}, scope=many))
    assert len(rec[2]) <= 45000 and set(json.loads(rec[2])["blocks"]) == set(many)


# ---------------------------------------------------------------- W3
def day(news):
    plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    return tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={
        "broker": {"used": True, "why": ""}, "cash": 9e9, "news": news})


@pytest.mark.parametrize("rep,tile,tone,clear", [
    (report(scope=(pick()["symbol"],)), "GO", "good", True), (report(40 * 3600), "NOT CURRENT", "warn", False), (report(-180), "NOT CURRENT", "warn", False),
    (report(verdict="NO_NEW_ENTRY"), "NO NEW ENTRY", "bad", False), (report(verdict=""), "not read", "warn", False), (report(state="HTTP 429"), "GO, MACRO ONLY", "warn", False),
    (report(scope=("QQC.US",)), "GO", "good", False)])
def test_w3_the_tile_and_the_pick_and_no_decision(rep, tile, tone, clear):
    d = day(read(rep))
    got = [t for t in tap.day_tiles(d, 0, [], []) if t[0] == "NEWS GATE"]
    assert (got[0][1], got[0][3]) == (tile, tone)
    assert (d["picks"][0]["paper"]["checks"] == "") is clear and tap._pick_decision(d["picks"][0])[0] == "WATCH"


# ---------------------------------------------------------------- W4
@pytest.mark.parametrize("change", ["none", "run", "time", "twice", "json", "format", "blocks", "list"])
def test_w4_a_record_that_is_not_whole_clears_no_company(change):
    rep = report()
    rec = gate.names_record(rep)
    d = json.loads(rec[2])
    rows = [rec]
    if change == "none":
        rows = []
    elif change == "run":
        rows = [[rec[0], "8", rec[2]]]
    elif change == "time":
        rows = [["2026-11-11 00:00:00", rec[1], rec[2]]]
    elif change == "twice":
        rows = [rec, rec]
    elif change == "json":
        rows = [[rec[0], rec[1], rec[2][:-3]]]
    else:
        rows = [[rec[0], rec[1], json.dumps(dict(d, **{"format": {"format": "2"}, "blocks": {"blocks": []}, "list": {"checked": "QQB.US"}}[change]))]]
    news = tap.read_news_gate([HEAD, gate.gate_row(rep)], NOW, [NAMES, *rows])
    assert news["companies"] is None and tap.news_checks(news, "QQB.US", 24.0) == ["the news gate left no whole record of the companies it checked"]
    assert [t[1] for t in tap.day_tiles(day(news), 0, [], []) if t[0] == "NEWS GATE"] == ["GO, MACRO ONLY"]


# ---------------------------------------------------------------- W5
def test_w5_the_gate_writes_the_record_first(armed):
    (rc, rep), sh = _run()
    assert rc == 0 and rep["wrote"]
    assert sh.tabs[gate.NAMES_TAB][0] == NAMES and len(sh.tabs[gate.NAMES_TAB]) == len(sh.tabs[gate.GATE_TAB]) == 2
    news = tap.read_news_gate(sh.tabs[gate.GATE_TAB], rep["now"], sh.tabs[gate.NAMES_TAB])
    assert set(news["companies"]["blocks"]) == {"BADCO"} and "BADCO" in news["companies"]["filings"] <= news["companies"]["checked"]
    pub = json.dumps(gate.public_report(rep), default=str)
    assert "BADCO" not in pub

    class Broken(type(sh)):
        def post(self, url, json=None, timeout=None):                                                     # noqa: A002
            if ":append" in url and "Names" in url:
                raise RuntimeError("no")
            return super().post(url, json=json, timeout=timeout)
    bad = Broken({k: v for k, v in sh.tabs.items() if k not in (gate.GATE_TAB, gate.NAMES_TAB)})
    (_rc, rep2), sh2 = _run(sheets=bad)
    assert not rep2["wrote"] and len(sh2.tabs.get(gate.GATE_TAB, [])) <= 1                                 # no gate row without its record


def test_w5_the_plans_picks_are_looked_at_after_the_holdings():
    sh = workbook()
    before = [x["symbol"] for x in gate.read_scope(sh, sh.SID, 15)]
    head = ["Plan Date", "Cut At (Riyadh)", "Source Render", "Cut Quality", "Kind", "Rank", "Symbol", "Name"]
    sh.tabs["_Daily_Plan"] = [head, ["2026-10-29", "", "", "", "PICK", 1, "QQA.US"], ["2026-10-30", "", "", "", "PICK", 1, "QQB.US"], ["2026-10-30", "", "", "", "PIPELINE", 2, "QQC.US"]]
    got = gate.read_scope(sh, sh.SID, 15)
    n = sum(1 for x in got if x["role"] == "holding")
    assert [x["symbol"] for x in got if x["role"] == "pick"] == ["QQB.US"] and got[n]["symbol"] == "QQB.US" and [x["symbol"] for x in got if x["role"] != "pick"] == before
