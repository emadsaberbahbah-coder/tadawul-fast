"""daily_plan 1.25.0 [COST]: a ticket whose round-trip commission is too large a share of it waits.

Owner, 3 Dec 2026 09:29 Riyadh, after the external audit of that day. The broker's fills give the fee: USD 0.0199 a
share, USD 1.99 at least an order, plus 15 % VAT. TFB_PLAN_COST = off (the code) | observe (the workflow) | on.
Synthetic names and figures only.

F1  the fee: round_trip_fee, fee_over, fee_share_pct - the minimum, the per-share part, the VAT, the limit's edge
F2  observe: every USD pick says its commission; what on would do is said on each name; nothing else changes
F3  on: the lowest-placed pick over the limit gives way and the rest is sized anew; the published tickets pass
F4  a share under the per-share floor waits at any size; another reason is kept; another currency is not read
F5  keep-size on: a kept size over the limit sets keep-size aside for the cut
F6  the group cap on: the preview of observe equals what on does
F7  the entry price, not the source price, sizes the tested ticket (an ex-dividend entry); with the limit on the
    upside arm records that ticket (Codex P2 on #1146), and off and observe record it as before
F8  off = the plan as it was
F9  over random cases what observe says on would do is what on does, and no published ticket is over the limit
W1  a whole run: counts and the limit in the run log, no symbol; the labels reach the ledger
K1  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import random
import re

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, ROOT, Sheet, _env, board, book, qrow,
)
from tests.test_daily_plan_v1180_confirm_group import CAL, DAY, QUAL, SRC, labels, lots_of, syms, waiting
from tests.test_daily_plan_v1230_seat_wait import today_rows

PLAIN = (("HL3.US", "100,000"),)                              # one holding in no group: 100,000 SAR
VAT = 1.15


def knobs(**kn):
    return K(plan_date=DAY, **kn)


def run(cash=40000.0, qual=QUAL, src=SRC, cal=CAL, lots=PLAIN, prior=(), div=(), **kn):
    k = knobs(**kn)
    return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([src]), dp.read_calendar(cal, list(div)),
                     lots_of(*lots), cash, 2, k, prior_picks=prior)


def cost_said(p, sym):
    return [x for x in labels(p, sym) if "commission" in x or "cost" in x]


def tickets(p):
    return [(c["symbol"], c["qty"]) for c in p["picks"]]


def cash_for(deployable, holdings=100000.0, floor=0.10):
    """The cash that leaves `deployable` SAR plus one (clear of the float's edge) after the 10 % floor on the account
    (holdings + cash)."""
    return (deployable + 1 + floor * holdings) / (1 - floor)


# ----------------------------------------------------------------------------- F1
def test_f1_the_fee():
    k = knobs()
    assert (k["fee_share"], k["fee_min"], k["fee_vat_pct"], k["cost_max_pct"]) == (0.0199, 1.99, 15.0, 0.35)
    usd, pct = dp.round_trip_fee(60, 30.0, k)                                       # under 100 shares: the minimum
    assert usd == pytest.approx(2 * 1.99 * VAT) and pct == pytest.approx(100 * 2 * 1.99 * VAT / (60 * 30.0))
    usd, pct = dp.round_trip_fee(150, 12.0, k)                                      # over 100 shares: per share
    assert usd == pytest.approx(2 * 0.0199 * 150 * VAT) and pct == pytest.approx(0.3814, abs=1e-4)
    assert dp.round_trip_fee(100, 20.0, k)[0] == pytest.approx(2 * 1.99 * VAT)      # the two meet at 100 shares
    assert dp.round_trip_fee(101, 20.0, k)[0] == pytest.approx(2 * 0.0199 * 101 * VAT)
    assert dp.round_trip_fee(99, 20.0, k)[0] == pytest.approx(2 * 1.99 * VAT)
    for qty, price in ((0, 20.0), (-3, 20.0), (10, 0), (10, None), (None, 20.0)):
        assert dp.round_trip_fee(qty, price, k) == (0.0, 0.0)
    assert dp.round_trip_fee(60, 30.0, dict(k, fee_vat_pct=0.0))[0] == pytest.approx(3.98)
    assert dp.round_trip_fee(60, 30.0, dict(k, fee_min=5.0))[0] == pytest.approx(2 * 5.0 * VAT)
    assert dp.round_trip_fee(200, 30.0, dict(k, fee_share=0.05))[0] == pytest.approx(2 * 0.05 * 200 * VAT)
    # over the limit: USD only, some shares, and strictly above it
    assert dp.fee_over(8, 96.0, "USD", k) is True                                   # 0.60 % of USD 768
    assert dp.fee_over(60, 30.0, "USD", k) is False                                 # 0.25 % of USD 1,800
    assert dp.fee_over(8, 96.0, "SAR", k) is False and dp.fee_over(8, 96.0, "", k) is False
    assert dp.fee_over(0, 96.0, "USD", k) is False and dp.fee_over(None, 96.0, "USD", k) is False
    edge = dp.round_trip_fee(50, 26.0, k)[1]
    assert dp.fee_over(50, 26.0, "USD", dict(k, cost_max_pct=edge)) is False        # at the limit is not over it
    assert dp.fee_over(50, 26.0, "USD", dict(k, cost_max_pct=edge - 0.001)) is True
    # the least any ticket costs: the per-share fee against the price
    assert dp.fee_share_pct(10.0, k) == pytest.approx(100 * 2 * 0.0199 * VAT / 10.0)
    assert dp.fee_share_pct(13.08, k) < 0.35 < dp.fee_share_pct(13.07, k)
    assert dp.fee_share_pct(0, k) == 0.0 and dp.fee_share_pct(None, k) == 0.0
    assert dp.fee_share_pct(10.0, dict(k, fee_vat_pct=0.0)) == pytest.approx(0.398)


# ----------------------------------------------------------------------------- F2
def test_f2_observe_says_and_changes_nothing():
    cash = cash_for(9000.0)                                                         # 3,000 SAR a pick: USD 800
    off = run(cash=cash)
    assert tickets(off) == [("AAA.US", 16), ("BBB.US", 80), ("CCC.US", 20)]
    p = run(cash=cash, cost="observe")
    assert tickets(p) == tickets(off) and syms(p, "pipeline") == syms(off, "pipeline")
    assert [c["waiting"] for c in p["pipeline"]] == [c["waiting"] for c in off["pipeline"]]
    # AAA would be the one pick left, with the whole cash; BBB is under the per-share floor; CCC gives way
    assert cost_said(p, "AAA.US") == [
        "[observe] cost: would be 48 share(s) (today's split: 16) once the picks over the commission limit give way",
        "[observe] round-trip commission 0.57% of the ticket (limit 0.35%)"]
    assert cost_said(p, "BBB.US") == [
        "[observe] cost: a share at 10.00 costs 0.46% of a ticket of any size in round-trip commission (limit 0.35%) "
        "- would wait",
        "[observe] round-trip commission 0.57% of the ticket (limit 0.35%)"]
    assert cost_said(p, "CCC.US") == [
        "[observe] cost: would wait - the round-trip commission would be 0.38% of a 30-share ticket (limit 0.35%)",
        "[observe] round-trip commission 0.57% of the ticket (limit 0.35%)"]
    assert cost_said(p, "DDD.US") == []                                             # on would not buy it either
    assert p["cost"] == {"mode": "observe", "limit": 0.35, "picks": 3, "over": 2, "price_low": 1, "unread": 0}
    # the upside arm (the ranker observed) is paid for as the plan is: untouched by observe, under the limit by on
    arm = [(a["symbol"], a["qty"]) for a in run(cash=cash, ranker="observe")["ranker"]["arm"]]
    assert arm == [("DDD.US", 8), ("BBB.US", 80), ("CCC.US", 20)]
    assert [(a["symbol"], a["qty"]) for a in run(cash=cash, ranker="observe", cost="observe")["ranker"]["arm"]] == arm
    assert [(a["symbol"], a["qty"]) for a in run(cash=cash, ranker="observe", cost="on")["ranker"]["arm"]] == [
        ("DDD.US", 24)]
    # nothing over the limit: one closing line a pick and no other word
    big = run(cost="observe", qual=[QUAL[0], QUAL[2], QUAL[3]])
    assert [cost_said(big, s) for s in syms(big)] == [
        ["[observe] round-trip commission 0.20% of the ticket (limit 0.35%)"]] * 3
    assert big["cost"] == {"mode": "observe", "limit": 0.35, "picks": 3, "over": 0, "price_low": 0, "unread": 0}


# ----------------------------------------------------------------------------- F3
def test_f3_on_the_lowest_placed_pick_over_the_limit_gives_way():
    cash = cash_for(9000.0)
    obs = run(cash=cash, cost="observe")
    p = run(cash=cash, cost="on")
    assert tickets(p) == [("AAA.US", 48)]                                           # 9,000 SAR = USD 2,400
    assert cost_said(p, "AAA.US") == ["round-trip commission 0.19% of the ticket (limit 0.35%)"]
    assert waiting(p, "BBB.US") == ("cost: a share at 10.00 costs 0.46% of a ticket of any size in round-trip "
                                    "commission (limit 0.35%)")
    # DDD took BBB's place in the split, then gave way first (3,000 SAR = 8 shares), then CCC (4,500 SAR = 30)
    assert waiting(p, "DDD.US") == "cost: the round-trip commission would be 0.57% of a 8-share ticket (limit 0.35%)"
    assert waiting(p, "CCC.US") == "cost: the round-trip commission would be 0.38% of a 30-share ticket (limit 0.35%)"
    assert p["cost"] == {"mode": "on", "limit": 0.35, "picks": 1, "over": 2, "price_low": 1, "unread": 0}
    for c in p["picks"]:                                                            # what is published passes
        assert not dp.fee_over(c["qty"], c["entry"], c["ccy"], knobs())
    # observe said exactly this: who would wait, who would be bought, with what shares
    would_wait = {c["symbol"] for c in obs["picks"] if any("would wait" in x for x in c["labels"])}
    assert would_wait == set(syms(obs)) - set(syms(p))
    assert "would be 48 share(s)" in cost_said(obs, "AAA.US")[0]
    # the limit moves it: at 0.60 % the three-way split of USD 800 passes for every name above the per-share floor
    loose = run(cash=cash, cost="on", cost_max_pct=0.60)
    assert tickets(loose) == [("AAA.US", 16), ("BBB.US", 80), ("CCC.US", 20)]
    # no cash for a ticket under the limit: nobody is bought, and each says why
    none = run(cash=cash_for(4000.0), cost="on", qual=[QUAL[0], QUAL[2]])
    assert tickets(none) == []
    # CCC's 13 whole shares are under the minimum ticket (its own test comes first); AAA alone is then over the limit
    assert waiting(none, "CCC.US") == "cash: 2,000 SAR per pick is below the minimum ticket in whole shares"
    assert waiting(none, "AAA.US") == "cost: the round-trip commission would be 0.44% of a 21-share ticket (limit 0.35%)"
    assert none["cost"]["over"] == 1


# ----------------------------------------------------------------------------- F4
def test_f4_the_per_share_floor_and_what_is_not_read():
    # the floor is the price at which the per-share fee alone meets the limit: 2 x 0.0199 x 1.15 / 0.35 % = 13.08
    src = [list(r) for r in SRC]
    src[2][5] = "13.08"                                                             # BBB.US
    at = run(cost="on", src=src)
    assert "BBB.US" in syms(at)
    src[2][5] = "13.07"
    under = run(cost="on", src=src)
    assert waiting(under, "BBB.US").startswith("cost: a share at 13.07 costs 0.35% of a ticket of any size")
    assert under["cost"]["price_low"] == 1 and "DDD.US" in syms(under)              # the next name takes its place
    # another reason is kept: the cost is not said over it
    cal = [list(r) for r in CAL]
    cal[2][2] = 2                                                                    # BBB.US: earnings in 2 days
    other = run(cost="on", cal=cal)
    assert waiting(other, "BBB.US") == "earnings in 2 day(s)" and other["cost"]["price_low"] == 1
    obs = run(cost="observe", cal=cal)
    assert waiting(obs, "BBB.US") == "earnings in 2 day(s)" and any("[observe] cost: a share at" in x
                                                                    for x in labels(obs, "BBB.US"))
    # another currency: no fee model - not read, never held
    sar = [list(r) for r in SRC]
    sar[1][2], sar[2][2] = "SAR", "SAR"                                              # AAA at 50 SAR, BBB at 10 SAR
    off = run(cash=cash_for(9000.0), src=sar)
    assert tickets(off) == [("AAA.US", 60), ("BBB.US", 300), ("CCC.US", 20)]         # 3,000 SAR each
    p = run(cash=cash_for(9000.0), cost="on", src=sar)
    assert tickets(p) == [("AAA.US", 90), ("BBB.US", 450)]                           # the USD pick gave way: 4,500 each
    assert waiting(p, "CCC.US") == "cost: the round-trip commission would be 0.57% of a 20-share ticket (limit 0.35%)"
    assert cost_said(p, "AAA.US") == cost_said(p, "BBB.US") == ["cost: not read - no fee model for SAR"]
    assert p["cost"] == {"mode": "on", "limit": 0.35, "picks": 0, "over": 1, "price_low": 0, "unread": 2}
    o = run(cash=cash_for(9000.0), cost="observe", src=sar)
    assert tickets(o) == tickets(off)
    assert cost_said(o, "BBB.US") == [
        "[observe] cost: would be 450 share(s) (today's split: 300) once the picks over the commission limit give way",
        "[observe] cost: not read - no fee model for SAR"]
    assert o["cost"] == {"mode": "observe", "limit": 0.35, "picks": 1, "over": 1, "price_low": 0, "unread": 2}


# ----------------------------------------------------------------------------- F5
def test_f5_keep_size_on_a_kept_size_over_the_limit():
    cash = cash_for(9000.0)
    two = [QUAL[0], QUAL[2]]                                                        # AAA and CCC: 4,500 SAR each
    kept = run(cash=cash, qual=two, prior=("AAA.US",), prior_sizes={"AAA.US": 5}, keep_size="on")
    assert ("AAA.US", 5) in tickets(kept)                                           # the kept size: USD 250
    assert kept["keep_size"]["applies"] is True
    p = run(cash=cash, qual=two, prior=("AAA.US",), prior_sizes={"AAA.US": 5}, keep_size="on", cost="on")
    assert p["keep_size"]["applies"] is False
    assert p["keep_size"]["why"] == "a size it keeps is over the commission limit"
    assert tickets(p) == [("AAA.US", 48)]                                           # the equal split under the limit
    assert not any(dp.fee_over(c["qty"], c["entry"], c["ccy"], knobs()) for c in p["picks"])
    assert syms(p, "pipeline") == ["CCC.US"] and len({c["symbol"] for c in p["picks"] + p["pipeline"]}) == 2
    # a kept size under the limit is kept as before
    fine = run(cash=cash, qual=two, prior=("AAA.US",), prior_sizes={"AAA.US": 40}, keep_size="on", cost="on")
    assert fine["keep_size"]["applies"] is True and tickets(fine) == [("AAA.US", 40)]
    # the name the split had left out for the commission is keep-size's to place: listed once, with its reason
    assert syms(fine, "pipeline") == ["CCC.US"]
    assert waiting(fine, "CCC.US") == ("cash: the kept picks hold their size; 1,501 SAR is left for a new pick, below "
                                       "the minimum ticket")
    # observe: keep-size is left as it is today, and the preview says what on would do
    o = run(cash=cash, qual=two, prior=("AAA.US",), prior_sizes={"AAA.US": 5}, keep_size="on", cost="observe")
    assert o["keep_size"]["applies"] is True and ("AAA.US", 5) in tickets(o)
    assert any("[observe] cost: would be 48 share(s) (today's split: 5)" in x for x in labels(o, "AAA.US"))


# ----------------------------------------------------------------------------- F6
def test_f6_the_group_cap_on_and_the_preview():
    # AAA (a bank) and BBB (a mortgage trust) share a group with HL1; a group over 30 % of the account takes no name
    lots = (("HL1.US", "30,000"), ("HL3.US", "70,000"))
    for cash in (cash_for(9000.0), 40000.0):
        on = run(cash=cash, lots=lots, group_cap="on", cost="on")
        obs = run(cash=cash, lots=lots, group_cap="on", cost="observe")
        would = {c["symbol"] for c in obs["picks"] + obs["pipeline"]
                 if any("would be bought" in x for x in c["labels"])}
        wait = {c["symbol"] for c in obs["picks"] if any("would wait" in x for x in c["labels"])}
        assert (set(syms(obs)) - wait) | would == set(syms(on)), cash
        for c in on["picks"]:
            assert not dp.fee_over(c["qty"], c["entry"], c["ccy"], knobs())
    # the small split: on leaves CCC alone with the whole cash; AAA's larger ticket would cross the group cap
    on = run(cash=cash_for(9000.0), lots=lots, group_cap="on", cost="on")
    obs = run(cash=cash_for(9000.0), lots=lots, group_cap="on", cost="observe")
    assert tickets(on) == [("CCC.US", 60)] and tickets(obs) == [("AAA.US", 16), ("BBB.US", 80), ("CCC.US", 20)]
    assert waiting(on, "AAA.US").startswith("group cap: lenders and property would be 32.2% of the account")
    assert cost_said(obs, "AAA.US")[0] == (
        "[observe] cost: would wait - with the picks over the commission limit out, its larger ticket would carry "
        "lenders and property to 32.2% of the account (group cap 30%)")
    assert cost_said(obs, "CCC.US")[0] == (
        "[observe] cost: would be 60 share(s) (today's split: 20) once the picks over the commission limit give way")
    # a name the group cap holds today comes back once a cheaper share of its group is out: the preview starts from
    # the candidates as they stood before the group cap took any out
    src = [list(r) for r in SRC]
    src[1][5], src[2][5] = "8.00", "20.00"                                          # AAA under the floor, BBB above it
    today = run(cash=40000.0, lots=lots, src=src, group_cap="on", cost="observe")
    assert syms(today) == ["AAA.US", "CCC.US", "DDD.US"]
    assert waiting(today, "BBB.US").startswith("group cap: lenders and property would be 33.8%")
    assert cost_said(today, "BBB.US") == [
        "[observe] cost: would be bought, 115 share(s), in place of a pick over the commission limit"]
    assert tickets(run(cash=40000.0, lots=lots, src=src, group_cap="on", cost="on")) == [
        ("BBB.US", 115), ("CCC.US", 57), ("DDD.US", 23)]
    # with the group cap only observed, on does not take AAA out, and the preview does not either
    loose = run(cash=cash_for(9000.0), lots=lots, group_cap="observe", cost="observe")
    assert "would be 48 share(s)" in cost_said(loose, "AAA.US")[0]
    assert tickets(run(cash=cash_for(9000.0), lots=lots, group_cap="observe", cost="on")) == [("AAA.US", 48)]


# ----------------------------------------------------------------------------- F7
def test_f7_the_entry_price_sizes_the_tested_ticket():
    # an ex-dividend on the plan's own session: the entry is the price less the dividend, so the same cash buys more
    # shares of it, and the commission is read on that ticket
    cal = [list(r) for r in CAL]
    cal[1][3], cal[1][4] = DAY.isoformat(), 0                                        # AAA.US goes ex today
    div = [["Symbol", "Ex-Div Date", "Days To ExDiv", "Amount"], ["AAA.US", DAY.isoformat(), 0, 10.0]]
    one = [QUAL[0]]
    cash = cash_for(5000.0)                                                         # 5,001 SAR: USD 1,333.60
    plain = run(cash=cash, qual=one, cost="on", exdiv_shift=False)
    assert tickets(plain) == []                                                     # 26 shares at 50 = 1,300: 0.352 %
    assert waiting(plain, "AAA.US") == ("cost: the round-trip commission would be 0.35% of a 26-share ticket "
                                        "(limit 0.35%)")
    shifted = run(cash=cash, qual=one, cal=cal, div=div, cost="on", exdiv_shift=True)
    assert tickets(shifted) == [("AAA.US", 33)]                                     # 33 shares at 40 = 1,320: 0.347 %
    assert shifted["picks"][0]["entry"] == 40.0
    assert cost_said(shifted, "AAA.US") == ["round-trip commission 0.35% of the ticket (limit 0.35%)"]
    # a little less cash: 32 shares at the entry are over the limit, and the reason counts those shares
    less = run(cash=cash_for(4900.0), qual=one, cal=cal, div=div, cost="on", exdiv_shift=True)
    assert waiting(less, "AAA.US") == ("cost: the round-trip commission would be 0.36% of a 32-share ticket "
                                       "(limit 0.35%)")
    # the upside arm (Codex P2 on #1146): with the test on it records the ticket the test read, 33 shares at the
    # entry, not 26 at the source price (0.352 %, a ticket the test would have refused); no recorded ticket is over
    arm_on = run(cash=cash, qual=one, cal=cal, div=div, cost="on", exdiv_shift=True, ranker="observe")
    assert arm_on["ranker"]["arm"] == [{"symbol": "AAA.US", "qty": 33, "entry": 40.0}]
    assert "[observe] upside arm: 33 share(s) at 40.00 (the plan's cash, sector and holdings checks)" in labels(
        arm_on, "AAA.US")
    k = knobs(cost="on")
    assert not any(dp.fee_over(a["qty"], a["entry"], "USD", k) for a in arm_on["ranker"]["arm"])
    assert dp.fee_over(26, 50.0, "USD", k)
    # off and observe record the arm as 1.13.0 did: at the source price
    for word in ("off", "observe"):
        arm = run(cash=cash, qual=one, cal=cal, div=div, cost=word, exdiv_shift=True, ranker="observe")
        assert arm["ranker"]["arm"] == [{"symbol": "AAA.US", "qty": 26, "entry": 50.0}], word
        assert "[observe] upside arm: 26 share(s) at 50.00 (the plan's cash, sector and holdings checks)" in labels(
            arm, "AAA.US")


# ----------------------------------------------------------------------------- F8
def test_f8_off_is_the_plan_as_it_was():
    assert dp.knobs()["cost"] == "off"
    for cash in (cash_for(9000.0), 40000.0, 3000.0):
        a, b = run(cash=cash), run(cash=cash, cost="off")
        assert tickets(a) == tickets(b) and a["cost"] == b["cost"] == {
            "mode": "off", "limit": 0.35, "picks": 0, "over": 0, "price_low": 0, "unread": 0}
        assert not any("commission" in x or "cost" in x for c in a["picks"] + a["pipeline"] for x in c["labels"])
        assert not any(c["waiting"].startswith("cost:") for c in a["pipeline"])


# ----------------------------------------------------------------------------- F9
def test_f9_the_preview_is_what_on_does_over_random_cases():
    rnd = random.Random(31)
    names_all = [r[0] for r in SRC[1:7]]
    sect = {"AAA.US": "Financials", "BBB.US": "Real Estate", "CCC.US": "Energy", "DDD.US": "Technology",
            "EEE.US": "Consumer Defensive", "FFF.US": "Utilities"}
    moved = 0
    for case in range(400):
        names = rnd.sample(names_all, rnd.randint(1, 6))
        qual = [qrow(i + 1, s, sect[s], round(rnd.uniform(5, 40), 1), "") for i, s in enumerate(names)]
        src = [list(r) for r in SRC]
        for r in src[1:7]:
            r[5] = str(rnd.choice([8.0, 12.5, 13.5, 20.0, 40.0, 50.0, 100.0, 700.0]))
            r[2] = rnd.choice(["USD", "USD", "USD", "SAR"])
        lots = tuple((s, "{:,}".format(rnd.choice([20000, 40000, 60000])))
                     for s in rnd.sample(["HL1.US", "HL2.US", "HL3.US"], rnd.randint(1, 3)))
        cash = rnd.choice([9000.0, 12000.0, 15000.0, 18000.0, 22000.0, 30000.0, 60000.0])
        prior = tuple(rnd.sample(names, rnd.randint(0, min(2, len(names)))))
        kn = {"group_cap": rnd.choice(["off", "observe", "on"]), "keep_size": rnd.choice(["off", "observe", "on"]),
              "prior_sizes": {s: rnd.choice([3, 10, 40, 120]) for s in prior}, "picks": rnd.choice([1, 2, 3]),
              "cost_max_pct": rnd.choice([0.25, 0.35, 0.5]), "min_ticket": rnd.choice([0.0, 2000.0, 5000.0])}
        off, obs, on = (run(cash=cash, qual=qual, src=src, lots=lots, prior=prior, cost=m, **kn)
                        for m in ("off", "observe", "on"))
        assert tickets(obs) == tickets(off), case                                   # observe moves nothing
        would = {}
        for c in obs["picks"] + obs["pipeline"]:
            said = [x for x in c["labels"] if x.startswith("[observe] cost:")]
            if any("would wait" in x for x in said):
                continue
            m = next((re.search(r"would be bought, (\d+) share", x) or re.search(r"would be (\d+) share\(s\) \(today", x)
                      for x in said if "would be" in x), None)
            if m:
                would[c["symbol"]] = int(m.group(1))
            elif c in obs["picks"]:
                would[c["symbol"]] = c["qty"]
        assert would == dict(tickets(on)), case
        assert obs["cost"]["over"] == len([s for s in syms(obs) if s not in would]), case
        k = knobs(cost="on", **kn)
        assert not [c["symbol"] for c in on["picks"] if dp.fee_over(c["qty"], c["entry"], c["ccy"], k)], case
        listed = syms(on) + syms(on, "pipeline")
        assert len(listed) == len(set(listed)), case                                # each name once
        moved += tickets(on) != tickets(off)
    assert moved > 100                                                              # the cases do exercise the rule


# ----------------------------------------------------------------------------- W1
def test_w1_a_whole_run_says_counts_only(monkeypatch, capsys):
    b0 = book()
    assert dp.main([], book=b0, now=NOW) == 0
    out0 = capsys.readouterr().out
    rows0 = today_rows(b0)
    assert not [x for x in out0.splitlines() if x.startswith("cost ")]
    assert not any("commission" in r["Labels"] for r in rows0)
    monkeypatch.setenv("TFB_PLAN_COST", "observe")
    b1 = book()
    assert dp.main([], book=b1, now=NOW) == 0
    out1 = capsys.readouterr().out
    rows1 = today_rows(b1)
    assert [(r["Symbol"], r["Kind"], r["Qty"]) for r in rows1] == [(r["Symbol"], r["Kind"], r["Qty"]) for r in rows0]
    line = [x for x in out1.splitlines() if x.startswith("cost ")]
    assert line == ["cost observe: 3 pick(s) read against the 0.35% round-trip commission limit; 0 would wait; 1 "
                    "qualified name(s) priced under the per-share floor; 0 pick(s) not read"]
    assert ".US" not in line[0] and ".SR" not in line[0] and "SAR" not in line[0] and "USD" not in line[0]
    picks = [r for r in rows1 if r["Kind"] == "PICK"]
    assert picks and all("[observe] round-trip commission 0.22% of the ticket (limit 0.35%)" in r["Labels"]
                         for r in picks)
    low = [r for r in rows1 if "[observe] cost: a share at" in r["Labels"]]
    assert len(low) == 1 and low[0]["Kind"] == "PIPELINE"
    monkeypatch.setenv("TFB_PLAN_COST", "on")
    b2 = book()
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    rows2 = today_rows(b2)
    assert [x for x in out2.splitlines() if x.startswith("cost ")] == [
        "cost on: 3 pick(s) read against the 0.35% round-trip commission limit; 0 left out by it; 1 qualified name(s) "
        "priced under the per-share floor; 0 pick(s) not read"]
    assert next(r["Waiting For"] for r in rows2 if r["Symbol"] == low[0]["Symbol"]).startswith("cost: a share at ")
    assert [(r["Symbol"], r["Qty"]) for r in rows2 if r["Kind"] == "PICK"] == [
        (r["Symbol"], r["Qty"]) for r in rows0 if r["Kind"] == "PICK"]


# ----------------------------------------------------------------------------- K1
def test_k1_knobs_workflow_pin_lane_version(monkeypatch):
    assert dp.__version__ in ("1.25.0", "1.26.0", "1.27.0", "1.28.0", "1.29.0", "1.30.0", "1.31.0", "1.32.0", "1.33.0") and dp.FEE_CCY == "USD"
    for word, want in (("observe", "observe"), ("on", "on"), ("off", "off"), ("", "off"), ("junk", "off")):
        monkeypatch.setenv("TFB_PLAN_COST", word)
        assert dp.knobs()["cost"] == want
    for name, key, val in (("TFB_PLAN_COST_MAX_PCT", "cost_max_pct", 0.5), ("TFB_PLAN_FEE_PER_SHARE_USD", "fee_share", 0.01),
                           ("TFB_PLAN_FEE_MIN_USD", "fee_min", 1.0), ("TFB_PLAN_FEE_VAT_PCT", "fee_vat_pct", 5.0)):
        monkeypatch.setenv(name, str(val))
        assert dp.knobs()[key] == val
    wf = yaml.safe_load(open(ROOT / ".github" / "workflows" / "daily_plan.yml", encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_COST"] == "${{ vars.TFB_PLAN_COST || 'observe' }}"
    assert env["TFB_PLAN_COST_MAX_PCT"] == "${{ vars.TFB_PLAN_COST_MAX_PCT || '0.35' }}"
    assert env["TFB_PLAN_FEE_PER_SHARE_USD"] == "${{ vars.TFB_PLAN_FEE_PER_SHARE_USD || '0.0199' }}"
    assert env["TFB_PLAN_FEE_MIN_USD"] == "${{ vars.TFB_PLAN_FEE_MIN_USD || '1.99' }}"
    assert env["TFB_PLAN_FEE_VAT_PCT"] == "${{ vars.TFB_PLAN_FEE_VAT_PCT || '15' }}"
    pins = open(ROOT / "scripts" / "verify_deployment.py", encoding="utf-8").read()
    assert '("daily_plan", "1.25.0"' in pins or '("daily_plan", "1.26.0"' in pins or '("daily_plan", "1.27.0"' in pins or '("daily_plan", "1.28.0"' in pins or '("daily_plan", "1.29.0"' in pins or '("daily_plan", "1.30.0"' in pins or '("daily_plan", "1.31.0"' in pins or '("daily_plan", "1.32.0"' in pins or '("daily_plan", "1.33.0"' in pins
    ci = open(ROOT / ".github" / "workflows" / "ci.yml", encoding="utf-8").read()
    assert "tests/test_daily_plan_v1250_cost.py" in ci
    src = open(ROOT / "scripts" / "daily_plan.py", encoding="utf-8").read()
    line = src[src.index('_out("cost %s: '):]
    line = line[:line.index("\n                ls = ")]
    assert "symbol" not in line.replace("no symbol", "") and "alloc" not in line and "qty" not in line
