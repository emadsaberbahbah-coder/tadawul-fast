"""today_action_plan 1.20.1 [NEWS-WORD]: what the news gate does not know is not a GO, and a BLOCK on one company reaches the paper pick.
Invented symbols only."""
import datetime as dt

import pytest

from scripts import news_macro_gate as gate
from scripts import today_action_plan as tap
from tests.test_today_action_plan import K, NOW, _env  # noqa: F401
from tests.test_tap_v1170_plan_caution import pick

HEAD = gate.GATE_HEADER
RIYADH = dt.timezone(dt.timedelta(hours=3))


def sheet(ago_h, verdict="GO", flagged=""):
    at = (NOW - dt.timedelta(hours=ago_h)).astimezone(RIYADH).strftime("%Y-%m-%d %H:%M:%S") if ago_h is not None else ""
    return [HEAD, [at, "r", verdict, "a driver", "", "", flagged, "", "", "", "", ""]]


def checks(values, symbol="QQB.US"):
    return tap.news_checks(tap.read_news_gate(values, NOW), symbol, 24.0)


@pytest.mark.parametrize("ago,said", [(1, []), (23.9, []), (24.5, ["24 h old"]), (90, ["90 h old"]), (-0.05, []), (-0.2, ["no usable time"]), (-30, ["no usable time"]),
                                      (None, ["no usable time"])])
def test_w1_a_go_needs_a_time_that_is_known_past_and_recent(ago, said):
    got = checks(sheet(ago))
    assert len(got) == len(said) and all(s in g for s, g in zip(said, got))
    assert checks([]) == ["the news gate was not read"]


def test_w2_a_block_on_one_company_is_named_on_that_company_alone():
    rep = {"gate": {"verdict": "GO", "drivers": [], "scheduled": [], "market": {"spx_change_p": None, "vix": None}, "names": {
        "QQB.US": [{"level": "BLOCK", "why": "8-K item 4.02 (3d ago); restated"}, {"level": "INFO", "why": "x BLOCK: y"}], "QQC": [{"level": "WATCH", "why": "a denial"}],
        "QQD.US": [{"level": "BLOCK", "why": "bankruptcy grade A: words"}]}},
        "run_id": "r", "now": NOW, "counts": {"new": 0, "classified": 0, "collected": 0}, "sources_ok": {}, "sources_failed": {}, "mode": "m"}
    row = gate.gate_row(rep)                                                 # the writer's own cell
    news = tap.read_news_gate([HEAD, row], NOW)
    assert news["blocks"] == {"QQB.US": "8-K item 4.02 (3d ago); restated", "QQD.US": "bankruptcy grade A: words"} and news["names_read"]
    for name in ("QQB.US", "QQB", "qqb.us"):
        assert tap.news_checks(news, name, 24.0) == ["news gate BLOCK on this company: 8-K item 4.02 (3d ago); restated"]
    assert tap.news_checks(news, "QQC", 24.0) == [] and tap.news_checks(news, "QQ", 24.0) == []
    blind = tap.read_news_gate([HEAD, gate.gate_row(dict(rep, scope_state="HTTP 429"))], NOW)
    assert not blind["names_read"] and "could not check the companies" in " ".join(tap.news_checks(blind, "QQC", 24.0))
    assert checks(sheet(1, "NO_NEW_ENTRY", "QQB.US BLOCK: a")) == ["news gate NO NEW ENTRY", "news gate BLOCK on this company: a"]


@pytest.mark.parametrize("values,tile,tone", [(sheet(1), "GO", "good"), (sheet(40), "NOT CURRENT", "warn"), (sheet(-3), "NOT CURRENT", "warn"),
                                               (sheet(1, "NO_NEW_ENTRY"), "NO NEW ENTRY", "bad"), ([], "not read", "warn")])
def test_w3_the_tile_and_the_pick_and_no_decision(values, tile, tone):
    plan = {"picks": [pick(ccy="USD")], "pipeline": [], "date": NOW.date(), "is_today": True, "quality": "VERIFIED"}
    d = tap.build([], plan, {}, [], {"Exit_Plan": 0.1, "Daily_Plan": 0.1}, dict(K, paper=("paper", "")), extra={
        "broker": {"used": True, "why": ""}, "cash": 9e9, "news": tap.read_news_gate(values, NOW)})
    got = [t for t in tap.day_tiles(d, 0, [], []) if t[0] == "NEWS GATE"]
    assert (got[0][1], got[0][3]) == (tile, tone)
    assert (d["picks"][0]["paper"]["checks"] == "") is (tile == "GO") and tap._pick_decision(d["picks"][0])[0] == "WATCH"
