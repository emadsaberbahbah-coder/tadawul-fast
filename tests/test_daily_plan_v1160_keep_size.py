"""daily_plan 1.16.0 [KEEP-SIZE]: a pick kept from the previous plan keeps that plan's shares - observe first.

Owner, Mon 30 Nov 2026 13:13 Riyadh: that day's cut kept two picks whose DAY buys were already queued and added a third,
splitting the same budget three ways; both queued orders had to be changed by hand.
"""
from __future__ import annotations

import datetime as dt

import pytest

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, OK_LINE, ROOT, SRC, Sheet, _env, board, book, lots, plan, qrow,
)

Q3 = [qrow(1, "NMM.US", "Industrials", 30, ""), qrow(2, "ITRN.US", "Technology", 30, ""),
      qrow(3, "LADR.US", "Real Estate", 29, "")]
PX = {"NMM.US": 60.0 * 3.75, "ITRN.US": 51.82 * 3.75, "LADR.US": 11.0 * 3.75}


def _plan(mode, prior, picks=3, qual=Q3, **over):
    return plan(qual=qual, k=K(picks=picks, keep_size=mode, prior_sizes=prior, **over), prior=list(prior), mps=5)


def _p(symbol, ccy="USD"):
    return {"symbol": symbol, "ccy": ccy}


# ----------------------------------------------------------------------------- K1 pure
def test_k1_a_kept_pick_keeps_its_shares_and_the_new_picks_share_what_is_left():
    picks, ent = [_p("A"), _p("B"), _p("C")], {"A": 60.0, "B": 20.0, "C": 11.0}
    r = dp.keep_size_plan(picks, ent, {"A": 48, "B": 140}, 24000.0, 11200.0, 2000.0)
    left = 24000.0 - 48 * 60 * 3.75 - 140 * 20 * 3.75                                  # 2,700
    assert r["applies"] and r["kept"] == ["A", "B"] and r["wait"] == {}
    assert r["qty"] == {"A": 48, "B": 140, "C": int(left // (11 * 3.75))}
    grow = dp.keep_size_plan(picks[:2], ent, {"A": 10}, 24000.0, 11200.0, 2000.0)      # it does not grow either
    assert grow["qty"] == {"A": 10, "B": int(11200.0 // 75.0)}                         # the new pick: up to the cap


def test_k1_a_new_pick_under_the_minimum_waits_last_first():
    picks, ent = [_p("A"), _p("C"), _p("D")], {"A": 60.0, "C": 11.0, "D": 500.0}
    r = dp.keep_size_plan(picks, ent, {"A": 96}, 24000.0, 22000.0, 2000.0)             # 2,400 is left for two
    assert r["applies"] and r["wait"] == {"D": (1200.0, "one share")}                  # 1,200 buys no share of D
    assert r["qty"] == {"A": 96, "C": int(2400.0 // 41.25)}                            # then C takes the 2,400
    r = dp.keep_size_plan(picks[:2], ent, {"A": 98}, 24000.0, 22500.0, 2000.0)         # 1,950 is left
    assert r["wait"] == {"C": (1950.0, "the minimum ticket")} and r["qty"] == {"A": 98}


def test_k1_the_cap_and_the_cash_bound_the_kept_size():
    ent = {"A": 60.0, "B": 20.0}
    r = dp.keep_size_plan([_p("A"), _p("B")], ent, {"A": 60}, 24000.0, 11200.0, 2000.0)   # 13,500 is over the cap
    assert r["qty"]["A"] == int(11200.0 // 225.0) == 49
    r = dp.keep_size_plan([_p("A"), _p("B")], ent, {"A": 49, "B": 149}, 20000.0, 11200.0, 2000.0)
    assert not r["applies"] and r["why"] == "the cash no longer covers the kept sizes" and r["qty"] == {}
    r = dp.keep_size_plan([_p("A"), _p("B")], ent, {}, 24000.0, 11200.0, 2000.0)
    assert not r["applies"] and r["why"] == "no pick is kept from the previous plan"
    assert not dp.keep_size_plan([_p("A")], ent, {"A": "x", "Z": 5}, 24000.0, 11200.0, 2000.0)["applies"]
    sar = dp.keep_size_plan([{"symbol": "S", "ccy": "SAR"}], {"S": 100.0}, {"S": 50}, 24000.0, 11200.0, 2000.0)
    assert sar["qty"] == {"S": 50}                                                     # a SAR listing: 1 to 1


# ----------------------------------------------------------------------------- K2 the cut
def test_k2_off_is_1_15_0_and_observe_changes_no_size():
    prior = {"NMM.US": 48, "ITRN.US": 55}
    off, obs = _plan("off", prior), _plan("observe", prior)
    size = lambda p: [(c["symbol"], c["qty"], c["alloc_sar"], c["stop"]) for c in p["picks"]]   # noqa: E731
    assert size(off) == size(obs) and [c["symbol"] for c in off["picks"]] == ["NMM.US", "ITRN.US", "LADR.US"]
    split = {c["symbol"]: c["qty"] for c in off["picks"]}
    assert split == {s: int(off["per_pick"] // PX[s]) for s in PX} and split["NMM.US"] < 48    # the split shrinks them
    assert not [w for c in off["picks"] for w in c["labels"] if "keep-size" in w or "kept at" in w]
    assert off["keep_size"] == {"mode": "off", "applies": False, "why": "", "kept": 0, "changed": 0, "wait": 0}
    lab = {c["symbol"]: [w for w in c["labels"] if "keep-size" in w] for c in obs["picks"]}
    assert lab["NMM.US"] == ["[observe] keep-size: 48 share(s) as the previous plan sized it (today's split: %d)" % split["NMM.US"]]
    assert lab["ITRN.US"] == ["[observe] keep-size: 55 share(s) as the previous plan sized it (today's split: %d)" % split["ITRN.US"]]
    left = obs["deployable"] - 48 * PX["NMM.US"] - 55 * PX["ITRN.US"]
    assert lab["LADR.US"] == ["[observe] keep-size: %d share(s) from the cash the kept picks leave (today's split: %d)" % (
        int(left // PX["LADR.US"]), split["LADR.US"])]
    assert obs["keep_size"] == {"mode": "observe", "applies": True, "why": "", "kept": 2, "changed": 3, "wait": 0}


def test_k2_on_keeps_the_shares_and_sizes_the_new_pick_from_what_is_left():
    on = _plan("on", {"NMM.US": 48, "ITRN.US": 55})
    p = {c["symbol"]: c for c in on["picks"]}
    left = on["deployable"] - 48 * PX["NMM.US"] - 55 * PX["ITRN.US"]
    assert (p["NMM.US"]["qty"], p["ITRN.US"]["qty"], p["LADR.US"]["qty"]) == (48, 55, int(left // PX["LADR.US"]))
    assert p["NMM.US"]["alloc_sar"] == pytest.approx(48 * PX["NMM.US"]) and p["NMM.US"]["risk_sar"] == pytest.approx(
        48 * (60.0 - p["NMM.US"]["stop"]) * 3.75)
    assert "kept at the previous plan's 48 share(s)" in p["NMM.US"]["labels"]
    assert not [w for w in p["LADR.US"]["labels"] if "kept at" in w or "keep-size" in w]
    assert sum(c["alloc_sar"] for c in on["picks"]) <= on["deployable"] + 1e-6         # never over the deployable cash


def test_k2_on_a_new_pick_the_kept_sizes_leave_no_room_for_waits_in_the_pipeline():
    prior = {"NMM.US": 49, "ITRN.US": 57}                 # 11,025 + 11,077: about 2,084 SAR is left; the minimum is 2,500
    on, obs = _plan("on", prior, min_ticket=2500.0), _plan("observe", prior, min_ticket=2500.0)
    assert [c["symbol"] for c in on["picks"]] == ["NMM.US", "ITRN.US"]
    wait = {c["symbol"]: c["waiting"] for c in on["pipeline"]}["LADR.US"]
    assert wait == "cash: the kept picks hold their size; 2,084 SAR is left for a new pick, below the minimum ticket"
    assert on["keep_size"]["wait"] == 1 and [c["symbol"] for c in obs["picks"]] == ["NMM.US", "ITRN.US", "LADR.US"]
    lad = [c for c in obs["picks"] if c["symbol"] == "LADR.US"][0]
    assert "[observe] keep-size: would wait (%s)" % wait in lad["labels"] and lad["qty"] > 0   # observe still buys it


def test_k2_when_the_cash_does_not_cover_the_kept_sizes_the_plan_splits_as_before():
    prior = {"NMM.US": 49, "ITRN.US": 57, "LADR.US": 270}
    on, off = _plan("on", prior), _plan("off", prior)
    assert [(c["symbol"], c["qty"]) for c in on["picks"]] == [(c["symbol"], c["qty"]) for c in off["picks"]]
    assert on["keep_size"]["applies"] is False and on["keep_size"]["why"] == "the cash no longer covers the kept sizes"


# ----------------------------------------------------------------------------- K3 the run, the switch, the pin
def test_k3_the_run_reads_the_previous_plans_shares_from_the_ledger(capsys):
    b = book()
    assert dp.main([], book=b, now=NOW) == 0
    rows = b.tabs["_Daily_Plan"].values
    hdr = rows[0]
    day1 = {r[hdr.index("Symbol")]: r[hdr.index("Qty")] for r in rows[1:] if r[0] == "2026-11-10" and r[4] == "PICK"}
    assert len(day1) == 3 and all(float(q) > 0 for q in day1.values())
    # the next day two picks stay, a new name joins and there is more cash: the split would grow the kept picks
    line2 = OK_LINE.replace("2026-11-10", "2026-11-11")
    kept = sorted(day1)[:2]
    fresh = [x for x in ("LADR.US", "TEN.US", "NMM.US", "ITRN.US") if x not in day1][0]
    q2 = [qrow(1, kept[0], "Energy", 30, ""), qrow(2, kept[1], "Technology", 30, ""), qrow(3, fresh, "Financials", 25, "")]
    b.tabs["Top_10_Investments"] = Sheet(board(line=line2, qual=q2, cash="40,000 SAR"))
    capsys.readouterr()
    assert dp.main([], book=b, now=NOW + dt.timedelta(days=1)) == 0
    out = capsys.readouterr().out
    line = [w for w in out.splitlines() if w.startswith("keep-size observe")][0]
    assert line == "keep-size observe: 2 kept pick(s), 3 size(s) would differ, 0 new pick(s) would wait"   # counts only
    today = {r[hdr.index("Symbol")]: r for r in b.tabs["_Daily_Plan"].values[1:] if r[0] == "2026-11-11" and r[4] == "PICK"}
    for s in kept:
        lab = today[s][hdr.index("Labels")]
        assert "[observe] keep-size: %d share(s) as the previous plan sized it" % float(day1[s]) in lab
        assert float(today[s][hdr.index("Qty")]) != float(day1[s])                     # observe: the size is the split's


def test_k3_switch_pin_and_workflow(monkeypatch):
    assert dp.knobs()["keep_size"] == "observe" and dp.__version__ >= "1.16.0"
    for value, want in (("off", "off"), ("on", "on"), ("ON", "on"), ("enforce", "observe"), ("", "observe")):
        monkeypatch.setenv("TFB_PLAN_KEEP_SIZE", value)
        assert dp.knobs()["keep_size"] == want
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    assert "TFB_PLAN_KEEP_SIZE: ${{ vars.TFB_PLAN_KEEP_SIZE || 'on' }}" in raw


# ----------------------------------------------------------------------------- K4 before the cash filter (Codex P2)
def test_k4_a_kept_pick_the_equal_split_leaves_out_for_cash_stays_when_its_size_is_covered():
    prior = {"NMM.US": 40, "ITRN.US": 41, "LADR.US": 150}                 # 9,000 + 7,967 + 6,188: covered
    off = _plan("off", prior, min_ticket=8500.0)                          # three ways is 8,062 a pick: under the minimum
    assert [c["symbol"] for c in off["picks"]] == ["NMM.US", "ITRN.US"]
    gone = {c["symbol"]: c["waiting"] for c in off["pipeline"]}["LADR.US"]
    assert gone.startswith("cash: ") and gone.endswith("is below the minimum ticket")
    on = _plan("on", prior, min_ticket=8500.0)
    assert [(c["symbol"], c["qty"]) for c in on["picks"]] == [("NMM.US", 40), ("ITRN.US", 41), ("LADR.US", 150)]
    assert "LADR.US" not in [c["symbol"] for c in on["pipeline"]]         # neither twice nor waiting
    lad = [c for c in on["picks"] if c["symbol"] == "LADR.US"][0]
    assert "kept at the previous plan's 150 share(s)" in lad["labels"] and lad["alloc_sar"] == pytest.approx(150 * PX["LADR.US"])
    assert sum(c["alloc_sar"] for c in on["picks"]) <= on["deployable"] + 1e-6
    assert on["keep_size"] == {"mode": "on", "applies": True, "why": "", "kept": 3, "changed": 3, "wait": 0}
    obs = _plan("observe", prior, min_ticket=8500.0)                      # observe: the split's picks and sizes stand
    assert [(c["symbol"], c["qty"]) for c in obs["picks"]] == [(c["symbol"], c["qty"]) for c in off["picks"]]
    waiting = [c for c in obs["pipeline"] if c["symbol"] == "LADR.US"][0]
    assert waiting["waiting"] == gone and ("[observe] keep-size: would be bought, 150 share(s) as the previous plan "
                                           "sized it (today's split leaves it out)") in waiting["labels"]
    assert obs["keep_size"]["changed"] == 3


def test_k4_a_name_held_back_for_another_reason_still_waits_and_an_ex_dividend_label_is_written_once():
    q = Q3 + [qrow(4, "TEN.US", "Energy", 30, "")]
    on = _plan("on", {"NMM.US": 48, "ITRN.US": 55}, qual=q)               # picks = 3: the fourth name is "next in line"
    assert {c["symbol"]: c["waiting"] for c in on["pipeline"]}["TEN.US"] == "next in line (rank 4)"
    div = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], ["NMM.US", "", 0, 0.50, "USD"]]
    p = dp.decide(dp.read_qualified(board(qual=Q3)), dp.read_sources([__import__("tests.test_daily_plan", fromlist=["SRC"]).SRC]),
                  dp.read_calendar([], div), __import__("tests.test_daily_plan", fromlist=["lots"]).lots(), 33125.0, 5,
                  K(picks=3, keep_size="on", prior_sizes={"NMM.US": 48}, session_offset=0), prior_picks=["NMM.US"])
    nmm = [c for c in p["picks"] if c["symbol"] == "NMM.US"][0]
    assert nmm["entry"] == pytest.approx(59.5) and nmm["qty"] == 48
    assert len([w for w in nmm["labels"] if w.startswith("ex-dividend on the plan's session")]) == 1


# ----------------------------------------------------------------------------- K5 (1.40.4 [WHOLE-TICKET]): no pick without a share
Z3 = [qrow(1, "ZQA.US", "Industrials", 30, ""), qrow(2, "ZQB.US", "Technology", 30, ""), qrow(3, "ZQC.US", "Real Estate", 29, "")]      # invented


def _dear(price, prior, cap=10000.0, mode="on", qual=Z3, **over):
    """Three names, the first one at `price` dollars, with a size limit of `cap` SAR for each."""
    src = [SRC[0], ["ZQA.US", "", "USD", "Industrials", str(price), ""], ["ZQB.US", "", "USD", "Technology", "52.00", ""], ["ZQC.US", "", "USD", "Real Estate", "11.00", ""]]
    nav = plan(qual=qual, src=src, k=K(picks=3), mps=5)["nav"]
    return plan(qual=qual, src=src, k=K(picks=3, keep_size=mode, prior_sizes=prior, weight_pct=cap / nav * 100.0, risk_pct=100.0, **over), prior=list(prior), mps=5)


def test_k5_a_kept_pick_whose_limit_allows_no_share_waits_and_the_others_stand():
    """The reviewer's case on ef1a6536: a kept share repriced from 2,660 to 2,680 against 10,000 SAR was a PICK of 0."""
    ent = {"A": 2660.0, "B": 60.0}
    one = dp.keep_size_plan([_p("A"), _p("B")], ent, {"A": 1}, 24000.0, 10000.0, 2000.0)
    assert one["applies"] and one["qty"] == {"A": 1, "B": 44} and one["kept"] == ["A"] and not one["wait"]
    none = dp.keep_size_plan([_p("A"), _p("B")], dict(ent, A=2680.0), {"A": 1, "B": 30}, 24000.0, 10000.0, 2000.0)
    assert none["applies"] and none["qty"] == {"B": 30} and none["kept"] == ["B"] and none["wait"] == {"A": (10000.0, "one share")}
    gone = dp.keep_size_plan([_p("A"), _p("B")], dict(ent, A=2680.0), {"A": 1}, 24000.0, 10000.0, 2000.0)
    assert not gone["applies"] and gone["why"] == "no pick kept from the previous plan has room for one share" and not gone["wait"] and not gone["qty"]
    room = dp.keep_size_plan([_p("A"), _p("B")], ent, {"A": 1, "B": 200}, 24000.0, 10000.0, 2000.0, caps={"A": 9000.0, "B": 9000.0})
    assert room["qty"] == {"B": 40} and room["wait"] == {"A": (9000.0, "one share")}                       # its own limit, under the plan's


def test_k5_the_cut_publishes_no_pick_without_a_share():
    prior = {"ZQA.US": 1, "ZQB.US": 40}
    before, now = _dear(2660, prior), _dear(2680, prior)
    assert {c["symbol"]: c["qty"] for c in before["picks"]}["ZQA.US"] == 1
    said = {c["symbol"]: c["waiting"] for c in now["pipeline"]}
    assert said["ZQA.US"] == "cash: kept from the previous plan, but its size limit of 10,000 SAR is below one share"
    got = {c["symbol"]: c["qty"] for c in now["picks"]}
    assert "ZQA.US" not in got and got["ZQB.US"] == 40 and got["ZQC.US"] > 0 and min(got.values()) >= 1
    alone = _dear(2680, {"ZQA.US": 1})                                                    # no kept pick is left: the day's own split
    off = _dear(2680, {"ZQA.US": 1}, mode="off")
    assert {c["symbol"]: c["qty"] for c in alone["picks"]} == {c["symbol"]: c["qty"] for c in off["picks"]} and "ZQA.US" not in {c["symbol"] for c in alone["picks"]}
    assert [c["symbol"] for c in alone["pipeline"]].count("ZQA.US") == 1 and [c["symbol"] for c in now["pipeline"]].count("ZQA.US") == 1


@pytest.mark.parametrize("mode", ["off", "observe", "on"])
def test_k5_whatever_the_price_no_pick_has_no_share(mode):
    for price in (500, 1333, 2660, 2666.66, 2666.67, 2680, 5000, 9000):
        for prior in ({}, {"ZQA.US": 1}, {"ZQA.US": 3, "ZQB.US": 40}, {"ZQB.US": 40}):
            got = _dear(price, prior, mode=mode)
            assert all(c["qty"] >= 1 and (c["alloc_sar"] >= 2000.0 or c["symbol"] in prior) for c in got["picks"]), (price, prior)      # a kept size is its own


# ----------------------------------------------------------------------------- K6 (1.40.4, the review of 2e51f8e0)
def _split(prices, room, cap, prior=None, mode="on", div=None, **over):
    """The day of up to four names in as many sectors, at `prices` dollars, on exactly `room` SAR, each with a limit of `cap` SAR; div = {name: dollars less on the session}."""
    names, sectors = ["ZQA.US", "ZQB.US", "ZQC.US", "ZQD.US"][:len(prices)], ["Industrials", "Technology", "Real Estate", "Energy"]
    qual = [qrow(n + 1, s, sectors[n], 30, "") for n, s in enumerate(names)]
    src = [[SRC[0], *([s, "", "USD", sectors[n], str(prices[n]), ""] for n, s in enumerate(names))]]
    rows = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount", "Currency"], *([s, "", 0, off, "USD"] for s, off in (div or {}).items())] if div else []
    run_ = lambda k: dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources(src), dp.read_calendar([], rows), lots(), room, 5, k, prior_picks=list(prior or {}))  # noqa: E731
    base = dict(dict(picks=3, session_offset=0, floor_pct=0.0, exdiv_pct=50.0, div_tax=False, keep_size=mode, prior_sizes=dict(prior or {}), risk_pct=1000.0, weight_pct=100.0), **over)
    nav = run_(K(**base))["nav"]
    assert nav > room
    got = run_(K(**dict(base, weight_pct=cap / nav * 100.0)))
    return {c["symbol"]: c["qty"] for c in got["picks"]}, {c["symbol"]: c["waiting"] for c in got["pipeline"]}, got


def test_k6_a_kept_pick_that_can_buy_no_share_costs_no_other_its_place():
    """The reviewer's case: 4,100 SAR for three; the kept share of 10,050 is over its limit of 10,000. The other two are 2,050 each, six shares."""
    got, waits, _ = _split((2680, 90, 90), 4100.0, 10000.0, {"ZQA.US": 1})
    assert got == {"ZQB.US": 6, "ZQC.US": 6} and waits == {"ZQA.US": "cash: kept from the previous plan, but its size limit of 10,000 SAR is below one share"}
    held = _split((2680, 90, 90), 4100.0, 10000.0, {"ZQA.US": 1, "ZQB.US": 6})                       # the same with one that does keep its shares
    assert held[0] == got and held[1] == waits
    fits = _split((2660, 90, 90), 14100.0, 10000.0, {"ZQA.US": 1})                                    # one share inside its limit is a pick as before
    assert fits[0] == {"ZQA.US": 1, "ZQB.US": 6, "ZQC.US": 6}


def test_k6_no_name_outside_the_admitted_ones_comes_in():
    got, waits, _ = _split((2680, 90, 90, 90), 6100.0, 10000.0, {"ZQA.US": 1})
    assert got == {"ZQB.US": 9, "ZQC.US": 9} and waits["ZQD.US"].startswith("next in line")           # 3,050 each: the third seat stays empty


@pytest.mark.parametrize("mode,prior", [("off", {"ZQA.US": 1}), ("observe", {"ZQA.US": 1}), ("on", {}), ("on", {"ZQB.US": 0})])
def test_k6_only_a_kept_pick_under_the_rule_leaves_the_split(mode, prior):
    """Without the rule, or for a new name, the split is the one of 1.40.3."""
    got, waits, _ = _split((2680, 90, 90), 4100.0, 10000.0, prior, mode)
    assert got == {"ZQB.US": 12} and set(waits) == {"ZQA.US", "ZQC.US"}


def test_k6_both_orders_leave_it_out():
    """One rule for the plan's order and for the observed one: they differ by the order alone."""
    _g, _w, day = _split((2680, 90, 90), 4100.0, 10000.0, {"ZQA.US": 1}, ranker="observe")
    assert sorted((a["symbol"], a["qty"]) for a in day["ranker"]["arm"]) == [("ZQB.US", 6), ("ZQC.US", 6)]


@pytest.mark.parametrize("sar,price,n", [(2007.0, 267.6 * 3.75, 2), (2006.99, 267.6 * 3.75, 1), (2007.01, 267.6 * 3.75, 2), (2000.0, 2000.0, 1), (1999.99, 2000.0, 0), (0.0, 10.0, 0),
                                         (-50.0, 10.0, 0), (100.0, 0.0, 0), (100.0, -5.0, 0), (0.3, 0.1, 3), (29.7, 9.9, 3)])
def test_k6_a_sum_that_pays_for_its_shares_buys_them(sar, price, n):
    assert dp.whole_shares(sar, price) == n


def test_k6_an_exactly_affordable_ticket_keeps_its_last_share():
    """Two shares at 267.60 dollars are 2,007.00 SAR: new, new after a dividend, new beside a kept purchase, and kept but cut to its own limit."""
    for room, want in ((2006.99, {}), (2007.0, {"ZQA.US": 2}), (2007.01, {"ZQA.US": 2})):
        for mode in ("off", "on"):
            assert _split((267.6,), room, 9000.0, mode=mode)[0] == want, room
            assert _split((268,), room, 9000.0, mode=mode, div={"ZQA.US": 0.4})[0] == want, room
        assert _split((90, 267.6), 2700.0 + room, 9000.0, {"ZQA.US": 8})[0] == dict({"ZQA.US": 8}, **({"ZQB.US": 2} if want else {}))
    assert _split((267.6,), 9000.0, 2007.0, {"ZQA.US": 3})[0] == {"ZQA.US": 2} and _split((267.6,), 9000.0, 2006.99, {"ZQA.US": 3})[0] == {"ZQA.US": 1}      # a kept one may be under the minimum


def test_k6_the_whole_plan_never_spends_more_than_it_has():
    for cents in range(1000, 1040):
        for prior in ({}, {"ZQA.US": 7}, {"ZQA.US": 7, "ZQB.US": 9}):
            got = _split((cents / 10.0, 267.6, 53.52), 9031.5, 4014.0, prior)[2]["picks"]
            assert sum(c["alloc_sar"] for c in got) <= 9031.5 + 0.02 and all(c["qty"] >= 1 and c["alloc_sar"] <= 4014.0 + 0.01 for c in got)


@pytest.mark.parametrize("cost", ["off", "observe"])
@pytest.mark.parametrize("price,off,room,main,arm", [(536, 2, 2003.0, 1, None), (140, 4, 2050.0, 4, None), (140, 4, 2100.0, 4, 4), (140, 0, 2100.0, 4, 4), (108, 2, 2250.0, None, 5)])
def test_k6_the_observed_order_is_tested_at_the_price_it_is_recorded_at(cost, price, off, room, main, arm):
    """With the commission test off or observed, the arm is recorded at the source page's price: 0 shares at 536 and 3 at 140 (1,575 SAR) were on record."""
    got, _w, day = _split((price,), room, 9000.0, mode="off", div={"ZQA.US": off} if off else None, ranker="observe", cost=cost)
    assert got == ({"ZQA.US": main} if main else {})
    assert [(a["qty"], a["entry"]) for a in day["ranker"]["arm"]] == ([(arm, price)] if arm else [])
    on = _split((price,), room, 9000.0, mode="off", div={"ZQA.US": off} if off else None, ranker="observe", cost="on", cost_max_pct=100.0)
    assert [(a["qty"], a["entry"]) for a in on[2]["ranker"]["arm"]] == ([(main, price - off)] if main else [])
