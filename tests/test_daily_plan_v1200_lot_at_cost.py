"""daily_plan 1.20.0 [LOT-AT-COST]: a holding the ledger lists and has not priced yet counts at its cost.

Full review of 2 Dec 2026: on the morning after a buy the ledger lists the new holdings as Active before its own
refresh has priced them. The plan read their empty market value as zero, so the account value, the cash floor taken
from it and the group shares were all too low, and the day's pick was sized on cash the floor should have kept. The
rule is off in the code and observe in the workflow. Synthetic names and figures only.

A1  read_ledger_lots: what counts as "no market value", how a lot is costed, and what is never guessed; the values
    the reader always returned are unchanged
A2  lot_rate: the ledger's own rate, then the plan's rate for the currency, then the listing's; else none
A3  in the decision, off = the plan as it was: the two new keys are read by no rule
A4  observe: the same account value, cash, picks and sizes as off; each pick says the two account values and the two
    amounts of cash to spend
A5  on: the account value holds the cost, the floor is taken from it, the picks are sized on what is left; after
    the buys the cash is still at or above the floor, which off does not keep
A6  on: the holding is in its economic group, so the group cap sees a name bought the session before
A7  a lot that cannot be costed is counted and said, never guessed; no label when every lot is priced
A8  a whole run: counts in the run log and no figure or symbol; the labels reach the ledger; off prints nothing
A9  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, ROOT, Sheet, _env, board, book,
)
from tests.test_daily_plan_v1180_confirm_group import CAL, DAY, QUAL, SRC, labels, syms, waiting

HEAD = ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares", "Buy Fees", "Sell Date", "Sell Price",
        "Sell Fees", "Dividends Recv", "Notes", "Cost Basis", "Current Price", "FX→SAR", "Market Value SAR"]


def lot(sym, mv="", price=10.0, shares=100, ccy="USD", fx=3.75, status="Active", buy="2026-11-09", sold=""):
    """One ledger row: 100 shares at 10.00 dollars cost 3,750 SAR unless told otherwise."""
    return [sym, sym, ccy, status, buy, price, shares, 1, sold, "", "", "", "", "", "", fx, mv]


def grid(*rows):
    return [["_Portfolio_CostBasis"], ["Status:"], ["legend"], HEAD] + list(rows)


def read(*rows):
    return dp.read_ledger_lots(grid(*rows), DAY, 10)


# one old holding in no group, priced, and three bought the session before: 30,000 SAR each, not priced yet
OLD = lot("HL3.US", mv="60,000", buy="2026-10-01")
NEW3 = (lot("NW1.US", price=20, shares=400), lot("NW2.US", price=50, shares=160), lot("NW3.US", price=8, shares=1000))
MORNING_AFTER = grid(OLD, *NEW3)


def run(g=MORNING_AFTER, cash=20000.0, qual=QUAL, **kn):
    k = K(plan_date=DAY, **kn)
    return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([SRC]), dp.read_calendar(CAL, []),
                     dp.read_ledger_lots(g, DAY, 10), cash, 2, k)


def sizes(p):
    return [(c["symbol"], c["qty"], c["alloc_sar"]) for c in p["picks"]]


def said(p, sym):
    return [x for x in labels(p, sym) if "account value" in x]


# ----------------------------------------------------------------------------- A1
def test_a1_a_priced_ledger_reads_as_it_always_did():
    r = read(OLD, lot("HL1.US", mv="12,500.50"), lot("OUT.US", status="Inactive", sold="2026-11-05"))
    assert r["mv_sar"] == pytest.approx(72500.5) and r["mv_by"] == {"HL3.US": 60000.0, "HL1.US": 12500.5}
    assert r["unvalued"] == {} and r["replaced"] == {} and r["unpriced"] == 0 and r["found"] is True
    assert set(r["held"]) == {"HL3.US", "HL1.US"} and r["recent"] == {"OUT.US": 5}


@pytest.mark.parametrize("empty", ["", None, "0", 0, 0.0, "—", "n/a", "-", "-250", -1.0, "#N/A"])
def test_a1_what_counts_as_no_market_value(empty):
    r = read(OLD, lot("NW1.US", mv=empty, price=20, shares=400))
    assert r["unvalued"] == {"NW1.US": pytest.approx(30000.0)} and r["unpriced"] == 0
    assert set(r["held"]) == {"HL3.US", "NW1.US"}                       # held all the same
    assert r["mv_sar"] == pytest.approx(60000.0 + min(0.0, dp.num(empty) or 0.0))   # the old reading, to the cent


@pytest.mark.parametrize("valued", ["1", 0.01, "7,087.01", 30000])
def test_a1_any_market_value_above_zero_is_kept_as_it_is(valued):
    r = read(lot("NW1.US", mv=valued, price=20, shares=400))
    assert r["unvalued"] == {} and r["unpriced"] == 0 and r["mv_sar"] == pytest.approx(dp.num(valued))


def test_a1_how_a_lot_is_costed():
    # shares x buy price x the row's own rate; the buy fees are not in it
    assert read(lot("NW1.US", price=12.5, shares=80, fx=3.75))["unvalued"] == {"NW1.US": pytest.approx(3750.0)}
    assert read(lot("NW1.US", price="1,250.50", shares="2", fx="3.75"))["unvalued"] == {"NW1.US": pytest.approx(9378.75)}
    # a riyal lot, and a lot in a currency the plan does not fund whose row carries its own rate
    assert read(lot("9999.SR", ccy="SAR", fx=1, price=25, shares=40))["unvalued"] == {"9999.SR": pytest.approx(1000.0)}
    assert read(lot("FGN.L", ccy="GBX", fx=0.05, price=150, shares=200))["unvalued"] == {"FGN.L": pytest.approx(1500.0)}
    # two lots of one name, one priced and one not: the priced part stays in mv_by, the other is costed
    r = read(lot("TWO.US", mv="5,000"), lot("TWO.US", price=20, shares=100))
    assert r["mv_by"] == {"TWO.US": 5000.0} and r["unvalued"] == {"TWO.US": pytest.approx(7500.0)}
    # two unpriced lots of one name add up
    assert read(lot("TWO.US", price=20, shares=100), lot("TWO.US", price=10, shares=100))["unvalued"] == {
        "TWO.US": pytest.approx(11250.0)}
    # a sold lot is never costed
    r = read(lot("OUT.US", status="Inactive", sold="2026-11-05"))
    assert r["unvalued"] == {} and r["unpriced"] == 0


@pytest.mark.parametrize("row", [
    lot("NW1.US", shares=""), lot("NW1.US", shares=0), lot("NW1.US", shares=-5), lot("NW1.US", price=""),
    lot("NW1.US", price=0), lot("NW1.US", price="n/a"), lot("FGN.L", ccy="GBX", fx=""), lot("FGN.L", ccy="", fx=""),
    lot("NW1.US", ccy="EUR", fx=0), lot("NW1.US", ccy="EUR", fx="-1"),
])
def test_a1_a_lot_that_cannot_be_costed_is_counted_and_never_guessed(row):
    r = read(OLD, row)
    assert r["unvalued"] == {} and r["unpriced"] == 1 and r["mv_sar"] == pytest.approx(60000.0)


def test_a1_older_ledger_shapes_and_no_ledger():
    # a ledger with no Shares / Buy Price / rate columns: an empty value cannot be costed
    short = [["_Portfolio_CostBasis"], ["Status:"], ["legend"],
             ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Sell Date", "Market Value SAR"],
             ["HL3.US", "x", "USD", "Active", "2026-10-01", "", "60,000"], ["NW1.US", "x", "USD", "Active", "2026-11-09", "", ""]]
    r = dp.read_ledger_lots(short, DAY, 10)
    assert r["unvalued"] == {} and r["unpriced"] == 1 and r["mv_sar"] == 60000.0
    # no header at all: both keys are there and empty
    r = dp.read_ledger_lots([["nothing"]], DAY, 10)
    assert r == {"held": {}, "recent": {}, "mv_sar": 0.0, "found": False, "mv_by": {}, "mv_ccy": {}, "ccy_by": {}, "unvalued": {}, "replaced": {},
                 "unpriced": 0, "sold": {}, "last_trip": {}}            # 1.21.0 added 'sold', 1.22.0 'last_trip'
    # the rate column is found by its own name, whatever its place
    moved = [HEAD[:15] + ["Market Value SAR", "FX→SAR"], ["FGN.L", "x", "GBX", "Active", "2026-11-09", 150, 200] + [""] * 8 + ["", 0.05]]
    assert dp.read_ledger_lots(moved, DAY, 10)["unvalued"] == {"FGN.L": pytest.approx(1500.0)}


def test_a1_a_below_zero_figure_is_kept_aside_for_the_cost_to_replace():
    """Codex P2 on #1138: a lot that carries a below-zero figure is costed, and the figure is what the cost replaces."""
    r = read(OLD, lot("NW1.US", mv="-30,000", price=20, shares=400))
    assert r["unvalued"] == {"NW1.US": pytest.approx(30000.0)} and r["replaced"] == {"NW1.US": -30000.0}
    assert r["mv_sar"] == 30000.0 and r["mv_by"] == {"HL3.US": 60000.0, "NW1.US": -30000.0}      # as 1.19.0 read them
    # an empty or zero cell replaces nothing; two below-zero lots of one name add up; a priced lot is never replaced
    assert read(lot("NW1.US", mv=""), lot("NW2.US", mv=0))["replaced"] == {}
    r = read(lot("TWO.US", mv="5,000"), lot("TWO.US", mv=-100), lot("TWO.US", mv="-50.5"))
    assert r["replaced"] == {"TWO.US": pytest.approx(-150.5)} and r["mv_by"] == {"TWO.US": pytest.approx(4849.5)}
    # a below-zero lot that cannot be costed is replaced by nothing: it stays as it was read
    r = read(OLD, lot("NW9.US", mv=-500, shares=""))
    assert r["replaced"] == {} and r["unvalued"] == {} and r["unpriced"] == 1 and r["mv_sar"] == 59500.0


# ----------------------------------------------------------------------------- A2
def test_a2_the_rate_of_a_lot():
    assert dp.lot_rate("NW1.US", "USD", 3.75) == 3.75 and dp.lot_rate("NW1.US", "USD", "3.7512") == 3.7512
    assert dp.lot_rate("FGN.L", "GBX", "0.05") == 0.05                  # the row's own rate comes first
    assert dp.lot_rate("NW1.US", "USD", "") == dp.FX_TO_SAR["USD"] and dp.lot_rate("9999.SR", "sar", None) == 1.0
    assert dp.lot_rate("NW1.US", " usd ", 0) == 3.75 and dp.lot_rate("NW1.US", "USD", -2) == 3.75
    assert dp.lot_rate("NW1.US", "", "") == 3.75 and dp.lot_rate("9999.sr", "", "") == 1.0   # by the listing
    assert dp.lot_rate("FGN.L", "", "") is None and dp.lot_rate("", "", "") is None
    assert dp.lot_rate("NW1.US", "GBX", "") is None                     # a stated currency is not overruled by a suffix
    assert dp.lot_rate("FGN.L", "EUR", "n/a") is None


# ----------------------------------------------------------------------------- A3
def test_a3_off_is_the_plan_as_it_was():
    p = run()
    assert p["lot_at_cost"] == {"mode": "off", "lots": 0, "unpriced": 0, "nav_seen": 80000.0, "nav_cost": 80000.0,
                                "spend_seen": 12000.0, "spend_cost": 12000.0}
    assert p["nav"] == 80000.0 and p["deployable"] == 12000.0
    assert sizes(p) == [("AAA.US", 21, 3937.5), ("BBB.US", 106, 3975.0), ("CCC.US", 26, 3900.0)]
    assert not any(said(p, s) for s in syms(p) + syms(p, "pipeline"))
    # the two new keys are read by no rule: a ledger read without them decides the same, to the last label
    k = K(plan_date=DAY)
    args = (dp.read_qualified(board(qual=QUAL)), dp.read_sources([SRC]), dp.read_calendar(CAL, []))
    lots = dp.read_ledger_lots(MORNING_AFTER, DAY, 10)
    bare = {x: v for x, v in lots.items() if x not in ("unvalued", "replaced", "unpriced")}
    a, b = dp.decide(*args, lots, 20000.0, 2, k), dp.decide(*args, bare, 20000.0, 2, K(plan_date=DAY))
    a.pop("ranker"), b.pop("ranker")                                    # holds the candidates by identity
    assert a == b
    # and with the group cap on, off does not put the unpriced holdings into any group
    g = grid(OLD, lot("HL1.US", price=40, shares=400))                  # a bank bought the session before: 60,000 at cost
    assert syms(run(g, group_cap="on")) == ["AAA.US", "BBB.US", "CCC.US"]


# ----------------------------------------------------------------------------- A4
def test_a4_observe_changes_no_figure_and_says_both():
    off, obs = run(), run(lot_at_cost="observe")
    assert (obs["nav"], obs["deployable"], obs["per_pick"]) == (off["nav"], off["deployable"], off["per_pick"])
    assert sizes(obs) == sizes(off) and syms(obs, "pipeline") == syms(off, "pipeline")
    assert obs["lot_at_cost"] == {"mode": "observe", "lots": 3, "unpriced": 0, "nav_seen": 80000.0,
                                  "nav_cost": 170000.0, "spend_seen": 12000.0, "spend_cost": 3000.0}
    words = ("[observe] account value: 3 holding(s) had no market value at the cut; at cost the account is 170,000 SAR, "
             "not 80,000, and the cash to spend 3,000 SAR, not 12,000 - this size may be too large")
    assert all(said(obs, s) == [words] for s in syms(obs))
    assert not any(said(obs, s) for s in syms(obs, "pipeline"))         # a name that is not bought needs no warning
    # every other label of every pick is the one off wrote
    for s in syms(obs):
        assert [x for x in labels(obs, s) if x != words] == labels(off, s)
    # the floor never goes below nothing to spend
    tight = run(cash=9000.0, lot_at_cost="observe")["lot_at_cost"]
    assert (tight["spend_seen"], tight["spend_cost"]) == (pytest.approx(2100.0), 0.0)


# ----------------------------------------------------------------------------- A5
def test_a5_on_sizes_the_picks_on_the_whole_account():
    off, on = run(), run(lot_at_cost="on")
    assert on["nav"] == 170000.0 and on["deployable"] == pytest.approx(3000.0)
    assert sizes(on) == [("AAA.US", 16, 3000.0)]                        # one pick of what the floor leaves
    assert waiting(on, "BBB.US").startswith("cash:") and waiting(on, "CCC.US").startswith("cash:")
    assert said(on, "AAA.US") == ["account value: 3 holding(s) with no market value at the cut counted at cost"]
    assert on["lot_at_cost"]["mode"] == "on" and on["lot_at_cost"]["lots"] == 3
    # the point of the rule: after every buy the cash is still at or above the 10 % floor of the whole account
    whole = 170000.0
    spent_on, spent_off = sum(a for _, _, a in sizes(on)), sum(a for _, _, a in sizes(off))
    assert 20000.0 - spent_on >= 0.10 * whole - 1e-6
    assert 20000.0 - spent_off < 0.10 * whole                           # what off does on the same morning
    # the per-pick caps are taken from the whole account too: with ample cash the weight cap is 15 % of it
    rich_off, rich_on = run(cash=200000.0, risk_pct=5.0), run(cash=200000.0, risk_pct=5.0, lot_at_cost="on")
    assert rich_off["per_pick"] == pytest.approx(0.15 * 260000.0) and rich_on["per_pick"] == pytest.approx(0.15 * 350000.0)
    # a priced ledger: on changes nothing and says nothing
    priced = grid(OLD, lot("NW1.US", mv="30,000"), lot("NW2.US", mv="30,000"), lot("NW3.US", mv="30,000"))
    a, b = run(priced), run(priced, lot_at_cost="on")
    assert sizes(a) == sizes(b) and a["nav"] == b["nav"] == 170000.0
    assert b["lot_at_cost"]["lots"] == 0 and not any(said(b, s) for s in syms(b))


def test_a5_the_cost_replaces_a_below_zero_figure_it_is_not_added_to_it():
    """Codex P2 on #1138, its own case: 60,000 priced, a lot that reads -30,000 and cost 30,000, 20,000 cash."""
    g = grid(OLD, lot("NW1.US", mv="-30,000", price=20, shares=400))
    off, obs, on = run(g), run(g, lot_at_cost="observe"), run(g, lot_at_cost="on")
    assert off["nav"] == 50000.0 and off["deployable"] == pytest.approx(15000.0)        # as 1.19.0 read it
    assert off["lot_at_cost"]["nav_cost"] == 50000.0 and off["lot_at_cost"]["spend_cost"] == pytest.approx(15000.0)
    assert on["nav"] == 110000.0 and on["deployable"] == pytest.approx(9000.0)          # 60,000 + 30,000 + 20,000
    assert 20000.0 - sum(a for _, _, a in sizes(on)) >= 0.10 * 110000.0 - 1e-6           # the floor is kept
    assert (obs["nav"], obs["deployable"]) == (off["nav"], off["deployable"]) and sizes(obs) == sizes(off)
    assert obs["lot_at_cost"]["nav_cost"] == 110000.0 and obs["lot_at_cost"]["spend_cost"] == pytest.approx(9000.0)
    assert said(obs, syms(obs)[0]) == [
        "[observe] account value: 1 holding(s) had no market value at the cut; at cost the account is 110,000 SAR, "
        "not 50,000, and the cash to spend 9,000 SAR, not 15,000 - this size may be too large"]
    # a lot partly priced: only the below-zero part is replaced
    g2 = grid(OLD, lot("NW1.US", mv="10,000"), lot("NW1.US", mv="-4,000", price=20, shares=400))
    assert run(g2, lot_at_cost="on")["nav"] == 60000.0 + 10000.0 + 30000.0 + 20000.0
    # the figure of a lot that cannot be costed is not taken out: nothing replaces it
    g3 = grid(OLD, lot("NW9.US", mv="-4,000", shares=""))
    assert run(g3, lot_at_cost="on")["nav"] == run(g3)["nav"] == 56000.0 + 20000.0
    # the ledger's total is never read below nothing, as before: -5,000 that cannot be costed, and 30,000 at cost
    g6 = grid(lot("NW9.US", mv="-5,000", shares=""), lot("NW1.US", price=20, shares=400))
    assert run(g6)["nav"] == 20000.0 and run(g6, lot_at_cost="on")["nav"] == 20000.0 + 30000.0
    # in its group too: a bank that reads -20,000 and cost 60,000 is 60 of 140, not 40 of 140
    g4 = grid(OLD, lot("HL1.US", mv="-20,000", price=40, shares=400))
    assert waiting(run(g4, group_cap="on", lot_at_cost="on"), "AAA.US") == (
        "group limit: lenders and property is 42.9% of the account (limit 30%)")
    g5 = grid(OLD, lot("HL1.US", mv="45,000"), lot("HL1.US", mv="-5,000", price=10, shares=400))   # 45 + 15 of 140
    assert waiting(run(g5, group_cap="on", lot_at_cost="on"), "AAA.US") == (
        "group limit: lenders and property is 42.9% of the account (limit 30%)")


# ----------------------------------------------------------------------------- A6
def test_a6_on_puts_the_new_holding_into_its_group():
    # a bank bought the session before, 60,000 SAR at cost, not priced yet: lenders and property is 60 of 140 = 42.9 %
    g = grid(OLD, lot("HL1.US", price=40, shares=400))
    seen = run(g, group_cap="on")                                       # the cap alone reads the bank as zero
    assert "AAA.US" in syms(seen) and "BBB.US" in syms(seen)
    both = run(g, group_cap="on", lot_at_cost="on")
    assert "AAA.US" not in syms(both) and "BBB.US" not in syms(both)
    assert waiting(both, "AAA.US") == "group limit: lenders and property is 42.9% of the account (limit 30%)"
    assert waiting(both, "BBB.US") == waiting(both, "AAA.US") and "CCC.US" in syms(both)
    # observe on the account value leaves the group's reading as it was
    watch = run(g, group_cap="on", lot_at_cost="observe")
    assert syms(watch) == syms(seen) and said(watch, "AAA.US")[0].startswith("[observe] account value: 1 holding(s)")
    # a holding partly priced and partly not is in its group with both parts
    g2 = grid(OLD, lot("HL1.US", mv="20,000"), lot("HL1.US", price=40, shares=200))     # 20,000 + 30,000 of 130,000
    assert waiting(run(g2, group_cap="on", lot_at_cost="on"), "AAA.US") == (
        "group limit: lenders and property is 38.5% of the account (limit 30%)")


# ----------------------------------------------------------------------------- A7
def test_a7_a_lot_that_cannot_be_costed_is_said():
    g = grid(OLD, NEW3[0], lot("NW9.US", shares=""), lot("FGN.L", ccy="GBX", fx=""))
    for mode in ("observe", "on"):
        p = run(g, lot_at_cost=mode)
        assert p["lot_at_cost"]["lots"] == 1 and p["lot_at_cost"]["unpriced"] == 2
        for s in syms(p):
            assert said(p, s)[-1] == ("account value: 2 holding(s) could not be valued (no market value, and no shares, "
                                      "price or rate to cost them) - the account value may be understated")
            assert len(said(p, s)) == 2
    assert run(g, lot_at_cost="on")["nav"] == 60000.0 + 30000.0 + 20000.0          # the two are not guessed in
    # only lots that cannot be costed: one sentence, in either mode
    g2 = grid(OLD, lot("NW9.US", price=0))
    for mode in ("observe", "on"):
        p = run(g2, lot_at_cost=mode)
        assert [len(said(p, s)) for s in syms(p)] == [1] * len(syms(p)) and "could not be valued" in said(p, syms(p)[0])[0]
    # off counts nothing
    assert run(g)["lot_at_cost"]["unpriced"] == 0 and not any(said(run(g), s) for s in syms(run(g)))
    # every lot priced: nothing to say in any mode
    for mode in ("observe", "on"):
        p = run(grid(OLD), lot_at_cost=mode)
        assert p["lot_at_cost"]["lots"] == 0 and not any(said(p, s) for s in syms(p))


# ----------------------------------------------------------------------------- A8
def after_a_buy():
    """The workbook of the whole-run fixtures with two more holdings, listed and not priced yet."""
    from tests.test_daily_plan import LOTS
    head = list(LOTS[3]) + ["Buy Price", "Shares", "FX→SAR"]
    old = [list(r) + ["", "", ""] for r in LOTS[4:]]
    new = [["NEWA.US", "x", "USD", "Active", "2026-11-09", "", "", 20, 100, 3.75],
           ["NEWB.US", "x", "USD", "Active", "2026-11-09", "", "", 10, 100, ""]]
    return Sheet(LOTS[:3] + [head] + old + new)


def today_rows(b):
    return [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]


def test_a8_a_whole_run_says_counts_only(monkeypatch, capsys):
    # off: nothing is printed and nothing is labelled
    b0 = book(_Portfolio_CostBasis=after_a_buy())
    assert dp.main([], book=b0, now=NOW) == 0
    out0 = capsys.readouterr().out
    assert "lot at cost" not in out0 and not any("account value" in r["Labels"] for r in today_rows(b0))
    picks0 = [(r["Symbol"], r["Qty"]) for r in today_rows(b0) if r["Kind"] == "PICK"]
    assert picks0
    # observe: one line with two counts, the same picks at the same sizes, the label on each pick
    monkeypatch.setenv("TFB_PLAN_LOT_AT_COST", "observe")
    b1 = book(_Portfolio_CostBasis=after_a_buy())
    assert dp.main([], book=b1, now=NOW) == 0
    out1 = capsys.readouterr().out
    line = [x for x in out1.splitlines() if x.startswith("lot at cost")]
    assert line == ["lot at cost observe: 2 holding(s) with no market value at the cut; 0 could not be valued"]
    assert "NEWA" not in out1 and "NEWB" not in out1 and "account value" not in out1 and "at cost the account" not in out1
    assert sum(ch.isdigit() for ch in line[0]) == 2, "two counts and no figure in the public log"
    rows1 = today_rows(b1)
    assert [(r["Symbol"], r["Qty"]) for r in rows1 if r["Kind"] == "PICK"] == picks0
    assert all("[observe] account value: 2 holding(s) had no market value at the cut; at cost the account is"
               in r["Labels"] for r in rows1 if r["Kind"] == "PICK")
    assert not any("account value" in r["Labels"] for r in rows1 if r["Kind"] != "PICK")
    # on: the line says so, and the plan spends less than off did
    monkeypatch.setenv("TFB_PLAN_LOT_AT_COST", "on")
    b2 = book(_Portfolio_CostBasis=after_a_buy())
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    assert "lot at cost on: 2 holding(s) with no market value at the cut counted at cost; 0 could not be valued" in out2
    rows2 = today_rows(b2)

    def spent(rows):
        return sum(dp.num(r["Alloc SAR"]) or 0.0 for r in rows if r["Kind"] == "PICK")
    assert 0 < spent(rows2) < spent(today_rows(b0))
    assert all("account value: 2 holding(s) with no market value at the cut counted at cost" in r["Labels"]
               for r in rows2 if r["Kind"] == "PICK")
    # a priced ledger with the rule armed: the line reads nought and the plan is the plan of off
    b3 = book()
    assert dp.main([], book=b3, now=NOW) == 0
    assert "lot at cost on: 0 holding(s) with no market value at the cut counted at cost; 0 could not be valued" in capsys.readouterr().out
    monkeypatch.delenv("TFB_PLAN_LOT_AT_COST")
    b4 = book()
    assert dp.main([], book=b4, now=NOW) == 0
    capsys.readouterr()
    assert [(r["Kind"], r["Symbol"], r["Qty"], r["Labels"]) for r in today_rows(b3)] == [
        (r["Kind"], r["Symbol"], r["Qty"], r["Labels"]) for r in today_rows(b4)]


# ----------------------------------------------------------------------------- A9
def test_a9_knobs_workflow_pin_and_lane(monkeypatch):
    assert dp.knobs()["lot_at_cost"] == "off"
    for raw, want in ((" ON ", "on"), ("observe", "observe"), ("Observe", "observe"), ("off", "off"), ("yes", "off"),
                      ("1", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_LOT_AT_COST", raw)
        assert dp.knobs()["lot_at_cost"] == want, raw
    assert dp.__version__ >= "1.20.0"                       # 1.21.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.20.0 (2026-12-02): A HOLDING WITH NO MARKET VALUE YET COUNTS AT ITS COST" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    assert env["TFB_PLAN_LOT_AT_COST"] == "${{ vars.TFB_PLAN_LOT_AT_COST || 'observe' }}"
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1190_loss_limit.py \\\n            tests/test_daily_plan_v1200_lot_at_cost.py \\\n" in ci
