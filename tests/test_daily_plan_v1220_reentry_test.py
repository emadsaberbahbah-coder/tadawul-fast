"""daily_plan 1.22.0 [RE-ENTRY-TEST]: a name back after a loss has to pass a test before it is bought again.

Owner, 2 Dec 2026: buying again a share the account lost on is allowed, but it has to be more attractive than before
and the account must not fall into the same trap. The record gives one difference that has counted: a name called
again below the price of its earlier call rose less often than one called again above it. Off in the code, observe in
the workflow; on makes a name that did not pass wait. Synthetic names and figures only.

T1  read_ledger_lots: 'last_trip' - the price paid for the lots of the latest sale, and the losing sales in a row
T2  the label: passed, not passed (the level, the sales in a row), not read; and the names it never speaks about
T3  on: a name that did not pass waits; what still wins over the test, and what the test wins over
T4  off = the plan as it was; observe changes nothing but the label; the counts
W1  a whole run: counts in the run log and no symbol or price; the label reaches the ledger; on moves the pick
K1  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, LOTS, NOW, ROOT, SRC as BASE_SRC, Sheet, _env, board, book, qrow,
)
from tests.test_daily_plan_v1180_confirm_group import DAY, labels, syms, waiting
from tests.test_daily_plan_v1210_choice_reentry import CAL2, QUAL6, SRC2, ago, grid, held, said

OBS, ON = {"reentry_test": "observe"}, {"reentry_test": "on"}
WORD = "re-entry test:"


def lot(sym, days, result="", paid=10, shares=100):
    return [sym, sym, "USD", "Inactive", ago(days + 20), paid, shares, 1, ago(days), 9, 1, "", "", "", "", 3.75, "",
            "", "", result]


def trip(*rows):
    return dp.read_ledger_lots(grid(*rows), DAY, 10)["last_trip"]


def run(*rows, qual=QUAL6, cash=40000.0, drop=(), **kn):
    k = K(plan_date=DAY, **kn)
    for name in drop:
        k.pop(name)
    return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
                     dp.read_ledger_lots(grid(held("HL3.US"), *rows), DAY, 10), cash, 2, k)


def verdict(p, sym):
    return said(p, sym, WORD)


# ----------------------------------------------------------------------------- T1
def test_t1_last_trip_is_the_price_paid_and_the_losing_sales_in_a_row():
    assert trip(lot("AAA.US", 21, "-650.5", paid=55)) == {"AAA.US": {"bought": pytest.approx(55.0), "losses": 1}}
    assert trip(lot("AAA.US", 21, "120", paid=55))["AAA.US"] == {"bought": pytest.approx(55.0), "losses": 0}
    assert trip(lot("AAA.US", 21, "", paid=55))["AAA.US"]["losses"] == 0            # no result is not a loss
    assert trip(lot("AAA.US", 21, "0", paid=55))["AAA.US"]["losses"] == 0           # nor is break-even
    # lots sold the same day are one sale: its price is weighted by shares, its result is their sum
    two = trip(lot("AAA.US", 21, "-100", paid=60, shares=300), lot("AAA.US", 21, "40", paid=40, shares=100))
    assert two["AAA.US"] == {"bought": pytest.approx(55.0), "losses": 1}
    gain = trip(lot("AAA.US", 21, "-100", paid=60), lot("AAA.US", 21, "140", paid=40))
    assert gain["AAA.US"]["losses"] == 0                                            # the day's sum is a gain
    # the latest sale gives the price; the row order does not matter
    for rows in ((lot("AAA.US", 90, "-5", paid=70), lot("AAA.US", 21, "-9", paid=55)),
                 (lot("AAA.US", 21, "-9", paid=55), lot("AAA.US", 90, "-5", paid=70))):
        assert trip(*rows)["AAA.US"] == {"bought": pytest.approx(55.0), "losses": 2}
    # the run of losses stops at the first sale that is not one, counting back from the latest
    back = trip(lot("AAA.US", 200, "-1"), lot("AAA.US", 150, "50"), lot("AAA.US", 90, "-5"), lot("AAA.US", 21, "-9"))
    assert back["AAA.US"]["losses"] == 2
    assert trip(lot("AAA.US", 90, "-5"), lot("AAA.US", 21, "30"))["AAA.US"]["losses"] == 0
    assert trip(lot("AAA.US", 90, ""), lot("AAA.US", 50, "-5"), lot("AAA.US", 21, "-9"))["AAA.US"]["losses"] == 2
    assert trip(lot("AAA.US", 200, "-1"), lot("AAA.US", 90, ""), lot("AAA.US", 21, "-9"))["AAA.US"]["losses"] == 1
    # a lot of the latest sale with no shares or no buy price: the price is not given, the count still is
    for bad in (lot("AAA.US", 21, "-9", paid=""), lot("AAA.US", 21, "-9", shares=""), lot("AAA.US", 21, "-9", paid=0),
                lot("AAA.US", 21, "-9", shares=0), lot("AAA.US", 21, "-9", paid=-5)):
        assert trip(bad)["AAA.US"] == {"bought": None, "losses": 1}
        assert trip(bad, lot("AAA.US", 21, "-1", paid=55))["AAA.US"]["bought"] is None
        assert trip(lot("AAA.US", 21, "-9", paid=55), lot("AAA.US", 90, *bad[19:], paid=bad[5], shares=bad[6])
                    )["AAA.US"]["bought"] == pytest.approx(55.0)                    # an older sale does not matter
    # what is never a sale: a lot still held, a sale dated after today, a lot with no sale date
    future = lot("BBB.US", -3, "-10")
    undated = lot("CCC.US", 5, "-10")
    undated[8] = ""
    assert trip(held("HL3.US"), future, undated) == {}
    # each name on its own; a ledger with no table gives the empty key
    both = trip(lot("AAA.US", 21, "-9", paid=55), lot("DDD.US", 30, "8", paid=90))
    assert both == {"AAA.US": {"bought": pytest.approx(55.0), "losses": 1},
                    "DDD.US": {"bought": pytest.approx(90.0), "losses": 0}}
    assert dp.read_ledger_lots([["nothing"]], DAY, 10)["last_trip"] == {}
    assert dp.last_trips({}) == {}


# ----------------------------------------------------------------------------- T2
def test_t2_the_label_says_passed_not_passed_or_not_read():
    below = run(lot("AAA.US", 21, "-650.5", paid=55), **OBS)                        # AAA.US is 50.00 today
    assert verdict(below, "AAA.US") == [
        "[observe] re-entry test: not passed - still at or below the price it was last bought at (50.00 against 55.00)"]
    at = run(lot("AAA.US", 21, "-650.5", paid=50), **OBS)
    assert verdict(at, "AAA.US") == [
        "[observe] re-entry test: not passed - still at or below the price it was last bought at (50.00 against 50.00)"]
    above = run(lot("AAA.US", 21, "-650.5", paid=49.99), **OBS)
    assert verdict(above, "AAA.US") == [
        "[observe] re-entry test: passed - above the price it was last bought at (50.00 against 49.99)"]
    # two losing sales in a row close the name whatever its price; the count is a setting
    twice = (lot("AAA.US", 90, "-5", paid=70), lot("AAA.US", 21, "-9", paid=45))
    assert verdict(run(*twice, **OBS), "AAA.US") == [
        "[observe] re-entry test: not passed - its last 2 sale(s) in a row closed at a loss"]
    assert verdict(run(*twice, drop=("reentry_losses",), **OBS), "AAA.US") == [       # the setting's default is two
        "[observe] re-entry test: not passed - its last 2 sale(s) in a row closed at a loss"]
    assert verdict(run(*twice, reentry_losses=3, **OBS), "AAA.US") == [
        "[observe] re-entry test: passed - above the price it was last bought at (50.00 against 45.00)"]
    assert verdict(run(lot("AAA.US", 21, "-9", paid=45), reentry_losses=1, **OBS), "AAA.US") == [
        "[observe] re-entry test: not passed - its last 1 sale(s) in a row closed at a loss"]
    # the sales in a row need no price: a missing buy price does not open a way around them (Codex P2 on #1140)
    noprice = (lot("AAA.US", 90, "-5", paid=70), lot("AAA.US", 21, "-9", paid=""))
    assert verdict(run(*noprice, **OBS), "AAA.US") == [
        "[observe] re-entry test: not passed - its last 2 sale(s) in a row closed at a loss"]
    assert run(*noprice, **OBS)["reentry_test"]["failed"] == 1 and run(*noprice, **OBS)["reentry_test"]["unread"] == 0
    assert waiting(run(*noprice, **ON), "AAA.US") == "re-entry test: its last 2 sale(s) in a row closed at a loss"
    # not read: the ledger does not give the price, or the name has no price today
    assert verdict(run(lot("AAA.US", 21, "-9", paid=""), **OBS), "AAA.US") == [
        "[observe] re-entry test: not read - the ledger does not give the price it was last bought at"]
    qual7 = QUAL6 + [qrow(7, "ZZZ.US", "Energy", 18.0, "")]
    nopx = run(lot("ZZZ.US", 21, "-9", paid=45), qual=qual7, **OBS)
    assert verdict(nopx, "ZZZ.US") == ["[observe] re-entry test: not read - no price today"]
    assert waiting(nopx, "ZZZ.US") == "no price on its source page"
    # never: a last sale at a gain, at break-even or with no result; a held name; a name inside its cool-down
    for rows in ((lot("AAA.US", 21, "120", paid=55),), (lot("AAA.US", 21, "0", paid=55),),
                 (lot("AAA.US", 21, "", paid=55),), (lot("AAA.US", 21, "-9", paid=55), held("AAA.US")),
                 (lot("AAA.US", 5, "-9", paid=55),), (lot("AAA.US", 10, "-9", paid=55),)):
        p = run(*rows, **OBS)
        assert verdict(p, "AAA.US") == [] and p["reentry_test"]["names"] == 0, rows
    assert verdict(run(lot("AAA.US", 11, "-9", paid=55), **OBS), "AAA.US") != []    # the first day past the cool-down
    # a name of the pipeline is tested too, and the others are left alone
    far = run(lot("FFF.US", 30, "-9", paid=25), **OBS)                              # earnings in three days
    assert verdict(far, "FFF.US") and waiting(far, "FFF.US").startswith("earnings in ")
    assert all(verdict(far, s) == [] for s in syms(far) + syms(far, "pipeline") if s != "FFF.US")


# ----------------------------------------------------------------------------- T3
def test_t3_on_makes_a_name_that_did_not_pass_wait():
    rows = (lot("AAA.US", 21, "-650.5", paid=55),)
    obs, on = run(*rows, **OBS), run(*rows, **ON)
    assert "AAA.US" in syms(obs) and "AAA.US" not in syms(on)
    assert waiting(on, "AAA.US") == ("re-entry test: still at or below the price it was last bought at "
                                     "(50.00 against 55.00)")
    assert verdict(on, "AAA.US") == [
        "re-entry test: not passed - still at or below the price it was last bought at (50.00 against 55.00)"]
    assert len(syms(on)) == len(syms(obs)) and set(syms(on)) - set(syms(obs))       # the next name takes the place
    twice = run(lot("AAA.US", 90, "-5", paid=70), lot("AAA.US", 21, "-9", paid=45), **ON)
    assert waiting(twice, "AAA.US") == "re-entry test: its last 2 sale(s) in a row closed at a loss"
    # passed and not read are never held by the test
    ok = run(lot("AAA.US", 21, "-9", paid=45), **ON)
    assert "AAA.US" in syms(ok) and verdict(ok, "AAA.US") == [
        "re-entry test: passed - above the price it was last bought at (50.00 against 45.00)"]
    unread = run(lot("AAA.US", 21, "-9", paid=""), **ON)
    assert "AAA.US" in syms(unread) and verdict(unread, "AAA.US")[0].startswith("re-entry test: not read - ")
    # what wins over the test: the currency the account does not fund; what the test wins over: an earnings date
    pence = run(lot("GGG.L", 30, "-9", paid=200), **ON)                             # 150 pence today
    assert waiting(pence, "GGG.L").startswith("currency GBX is not fundable")
    assert verdict(pence, "GGG.L")[0].startswith("re-entry test: not passed - ")
    soon = run(lot("FFF.US", 30, "-9", paid=25), **ON)
    assert waiting(soon, "FFF.US") == ("re-entry test: still at or below the price it was last bought at "
                                       "(20.00 against 25.00)")
    assert waiting(run(lot("FFF.US", 30, "-9", paid=15), **ON), "FFF.US").startswith("earnings in ")


# ----------------------------------------------------------------------------- T4
def test_t4_off_is_the_plan_as_it_was_and_the_counts():
    rows = (lot("AAA.US", 21, "-650.5", paid=55), lot("DDD.US", 40, "-3", paid=90),
            lot("FFF.US", 30, "-9", paid=""), lot("BBB.US", 60, "77", paid=20), lot("CCC.US", 40, "-3", paid=30))
    off, obs = run(*rows), run(*rows, **OBS)
    assert off["reentry_test"] == {"mode": "off", "names": 0, "passed": 0, "failed": 0, "unread": 0,
                                   "picks_failed": 0}
    assert not any(c.get("retest") for c in off["picks"] + off["pipeline"])
    assert all(verdict(off, s) == [] for s in syms(off) + syms(off, "pipeline"))

    def shape(p):
        return ([(c["symbol"], c["qty"], c["alloc_sar"], c["stop"]) for c in p["picks"]],
                [(c["symbol"], c["waiting"]) for c in p["pipeline"]], p["nav"], p["deployable"], p["per_pick"])
    assert shape(obs) == shape(off)
    for s in syms(obs) + syms(obs, "pipeline"):
        assert [x for x in labels(obs, s) if WORD not in x] == labels(off, s)
    assert "AAA.US" in syms(obs)
    assert obs["reentry_test"] == {"mode": "observe", "names": 4, "passed": 2, "failed": 1, "unread": 1,
                                   "picks_failed": 1}
    on = run(*rows, **ON)
    assert on["reentry_test"] == {"mode": "on", "names": 4, "passed": 2, "failed": 1, "unread": 1, "picks_failed": 0}
    # a ledger read without the new key decides the same, and with the test armed it tests nothing
    lots = dp.read_ledger_lots(grid(held("HL3.US"), *rows), DAY, 10)
    bare = {x: v for x, v in lots.items() if x != "last_trip"}
    args = (dp.read_qualified(board(qual=QUAL6)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []))
    a, b = dp.decide(*args, lots, 40000.0, 2, K(plan_date=DAY)), dp.decide(*args, bare, 40000.0, 2, K(plan_date=DAY))
    a.pop("ranker"), b.pop("ranker")
    assert a == b
    assert dp.decide(*args, bare, 40000.0, 2, K(plan_date=DAY, **ON))["reentry_test"]["names"] == 0
    nosale = dict(lots, sold={})
    assert dp.decide(*args, nosale, 40000.0, 2, K(plan_date=DAY, **ON))["reentry_test"]["names"] == 0


# ----------------------------------------------------------------------------- W1
def today_rows(b):
    return [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]


def test_w1_a_whole_run_says_counts_only(monkeypatch, capsys):
    b0 = book()
    assert dp.main([], book=b0, now=NOW) == 0
    out0 = capsys.readouterr().out
    rows0 = today_rows(b0)
    picks0 = [r["Symbol"] for r in rows0 if r["Kind"] == "PICK"]
    assert picks0 and "re-entry test" not in out0 and not any(WORD in r["Labels"] for r in rows0)
    first = picks0[0]
    price = dp.read_sources([BASE_SRC])[first]["price"]
    head = list(LOTS[3]) + ["Realized G/L SAR", "Buy Price", "Shares"]
    ledger = Sheet(LOTS[:3] + [head] + [list(r) + ["", "", ""] for r in LOTS[4:]]
                   + [[first, "x", "USD", "Inactive", "2026-09-20", "2026-10-11", "", "-321.5", price * 1.25, 40]])
    monkeypatch.setenv("TFB_PLAN_REENTRY_TEST", "observe")
    b1 = book(_Portfolio_CostBasis=ledger)
    assert dp.main([], book=b1, now=NOW) == 0
    out1 = capsys.readouterr().out
    rows1 = today_rows(b1)
    assert [(r["Symbol"], r["Qty"]) for r in rows1 if r["Kind"] == "PICK"] == [
        (r["Symbol"], r["Qty"]) for r in rows0 if r["Kind"] == "PICK"]
    line = [x for x in out1.splitlines() if x.startswith("re-entry test ")]
    assert line == ["re-entry test observe: 1 name(s) back after a loss; 0 passed, 1 not passed, 0 not read; "
                    "1 pick(s) today did not pass"]
    assert ".US" not in line[0] and ".SR" not in line[0] and "321" not in line[0] and dp.fmt(price) not in line[0]
    lab = next(r["Labels"] for r in rows1 if r["Symbol"] == first)
    assert ("[observe] re-entry test: not passed - still at or below the price it was last bought at (%s against %s)"
            % (dp.fmt(price), dp.fmt(price * 1.25))) in lab
    assert sum(WORD in r["Labels"] for r in rows1) == 1
    # on: the name waits, and the run log says no pick failed
    monkeypatch.setenv("TFB_PLAN_REENTRY_TEST", "on")
    b2 = book(_Portfolio_CostBasis=ledger)
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    rows2 = today_rows(b2)
    assert first not in [r["Symbol"] for r in rows2 if r["Kind"] == "PICK"]
    assert next(r["Waiting For"] for r in rows2 if r["Symbol"] == first).startswith("re-entry test: still at or below ")
    assert [x for x in out2.splitlines() if x.startswith("re-entry test ")] == [
        "re-entry test on: 1 name(s) back after a loss; 0 passed, 1 not passed, 0 not read; "
        "0 pick(s) today did not pass"]


# ----------------------------------------------------------------------------- K1
def test_k1_knobs_workflow_pin_and_lane(monkeypatch):
    k = dp.knobs()
    assert (k["reentry_test"], k["reentry_losses"]) == ("off", 2)
    for raw, want in ((" Observe ", "observe"), ("on", "on"), (" ON ", "on"), ("off", "off"), ("1", "off"),
                      ("yes", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_REENTRY_TEST", raw)
        assert dp.knobs()["reentry_test"] == want, raw
    for raw, want in (("3", 3), ("1", 1), ("9", 9), ("0", 2), ("10", 2), ("x", 2), ("", 2)):   # outside 1..9
        monkeypatch.setenv("TFB_PLAN_REENTRY_LOSSES", raw)
        assert dp.knobs()["reentry_losses"] == want, raw
    monkeypatch.setenv("TFB_PLAN_REENTRY", "observe")
    monkeypatch.setenv("TFB_PLAN_REENTRY_TEST", "off")
    assert (dp.knobs()["reentry"], dp.knobs()["reentry_test"]) == ("observe", "off")   # the label is its own switch
    assert dp.__version__ >= "1.22.0"                       # 1.23.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.22.0 (2026-12-02): A NAME BACK AFTER A LOSS HAS TO PASS A RE-ENTRY TEST" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    assert env["TFB_PLAN_REENTRY_TEST"] == "${{ vars.TFB_PLAN_REENTRY_TEST || 'observe' }}"
    assert env["TFB_PLAN_REENTRY_LOSSES"] == "${{ vars.TFB_PLAN_REENTRY_LOSSES || '2' }}"
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert ("tests/test_daily_plan_v1210_choice_reentry.py \\\n            "
            "tests/test_daily_plan_v1220_reentry_test.py \\\n") in ci
