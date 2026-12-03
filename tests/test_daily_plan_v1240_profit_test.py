"""daily_plan 1.24.0 [PROFIT-TEST]: the re-entry test asks for a higher chance of profit, not only a higher price.

Owner, 2 Dec 2026 16:27 Riyadh: "more attractive" means a higher credibility of making a profit, not only the price;
profit is what matters. TFB_PLAN_REENTRY_BASIS = price (the code's default, 1.22.0) | profit. Synthetic names and
figures only.

P1  entry_reads: the one-month reading of the newest bought pick of each name, from the ledger's labels
P2  profit_test: the record now, the record at the losing entry, the main page, and the price as one factor
P3  decide under profit: the labels, what on holds, and what is never held (not read)
P4  price basis = 1.23.0 value for value; the counts and the basis key
W1  a whole run: the run log names the basis and gives counts only
K1  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import re

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, ROOT, _env, board,
)
from tests.test_daily_plan_v1180_confirm_group import DAY, labels, syms, waiting
from tests.test_daily_plan_v1210_choice_reentry import CAL2, QUAL6, SRC2, grid, held, said
from tests.test_daily_plan_v1220_reentry_test import lot

PROFIT = {"reentry_test": "observe", "reentry_basis": "profit"}
ON = {"reentry_test": "on", "reentry_basis": "profit"}
WORD = "re-entry test:"


def rec(rose=72.0, beat=71.0, calls=120, delivered=3.3, index="SPY", reading="made money"):
    """A Forecast_Record read with one 'all' row of US one-month buy calls."""
    return {"rows": {("US", "1M", "all"): {"calls": calls, "delivered": delivered, "rose": rose, "beat": beat,
                                            "index": index, "reading": reading, "promised": 5.0}},
            "cuts": {}, "suffix": {"US": "US"}, "through": "2026-11-30"}


def now_read(rose=72.0, beat=71.0, calls=120):
    return {"h": "1M", "market": "US", "promise": 10.0, "honest": 3.3, "band": "all",
            "row": {"calls": calls, "rose": rose, "beat": beat, "index": "SPY", "reading": "made money"}, "why": ""}


def ledger_row(day, sym, status="EXECUTED", kind="PICK", lab=""):
    return {"Plan Date": day, "Symbol": sym, "Kind": kind, "Status": status, "Labels": lab}


def honest(rose, beat, calls):
    return ("[observe] honest 1M +3.3%% vs page +5.6%% (US buy calls like it: %d%% rose, %d%% beat SPY, %d calls)"
            % (rose, beat, calls))


def run(*rows, fp=None, record=None, entries=None, qual=QUAL6, **kn):
    k = K(plan_date=DAY, **kn)
    if record is not None:
        k["record"] = record
    if entries is not None:
        k["entry_reads"] = entries
    src = dp.read_sources([SRC2])
    for sym, v in (fp or {}).items():
        src[sym]["fp1m"] = v
    return dp.decide(dp.read_qualified(board(qual=qual)), src, dp.read_calendar(CAL2, []),
                     dp.read_ledger_lots(grid(held("HL3.US"), *rows), DAY, 10), 40000.0, 2, k)


def verdict(p, sym):
    return said(p, sym, WORD)


# ----------------------------------------------------------------------------- P1
def test_p1_entry_reads_take_the_newest_bought_pick():
    rows = [ledger_row("2026-11-02", "AAA.US", lab="x · " + honest(60, 58, 90) + " · y"),
            ledger_row("2026-11-12", "AAA.US", lab=honest(64, 61, 100)),
            ledger_row("2026-11-20", "AAA.US", status="OPEN", lab=honest(80, 80, 140)),     # not bought
            ledger_row("2026-11-21", "AAA.US", kind="PIPELINE", status="EXECUTED", lab=honest(81, 81, 141)),
            ledger_row("2026-11-05", "bbb.us", lab=honest(52.5, 49, 33)),
            ledger_row("2026-11-15", "CCC.US", lab="[observe] honest 1M: not measured (too few)"),
            ledger_row("2026-11-01", "CCC.US", lab=honest(70, 70, 70)),                      # older: not the entry
            ledger_row("", "DDD.US", lab=honest(70, 70, 70)),
            ledger_row("2026-11-03", "", lab=honest(70, 70, 70))]
    got = dp.entry_reads(rows)
    assert got == {"AAA.US": {"date": "2026-11-12", "rose": 64.0, "beat": 61.0, "calls": 100},
                   "BBB.US": {"date": "2026-11-05", "rose": 52.0, "beat": 49.0, "calls": 33}}   # the symbol upper-cased
    assert "CCC.US" not in got and "DDD.US" not in got                # the newest bought pick has no reading
    assert dp.entry_reads([]) == {}
    # the 3M label is not the 1M reading
    three = ledger_row("2026-11-12", "EEE.US", lab=honest(60, 60, 60).replace("1M", "3M"))
    assert dp.entry_reads([three]) == {}
    # a decimal share reads as written
    dec = ledger_row("2026-11-12", "FFF.US", lab=honest(60, 60, 60).replace("60% rose", "60.5% rose"))
    assert dp.entry_reads([dec])["FFF.US"]["rose"] == 60.5


# ----------------------------------------------------------------------------- P2
def test_p2_profit_test_reads_the_chance_of_profit():
    k = K(**PROFIT)
    ok = dp.profit_test(now_read(), {"date": "2026-11-12", "rose": 60.0, "beat": 55.0, "calls": 90}, 52.0, 50.0, "", k)
    assert ok == ("PASS", "72% of 120 buy calls like it rose and 71% beat SPY, against 60% at the losing entry of "
                          "2026-11-12; above the price it was last bought at (52.00 against 50.00)")
    # 1. the record now: rose and beat floors, and the settings move them
    assert dp.profit_test(now_read(rose=54.9), None, 52.0, 50.0, "", k)[1].startswith(
        "only 55% of buy calls like it rose (needs 55%)")
    assert dp.profit_test(now_read(rose=55.0), None, 52.0, 50.0, "", k)[0] == "PASS"
    assert dp.profit_test(now_read(rose=54.9), None, 52.0, 50.0, "", dict(k, reentry_rose_min=54.0))[0] == "PASS"
    assert dp.profit_test(now_read(beat=49.9), None, 52.0, 50.0, "", k)[1].startswith("only 50% beat SPY (needs 50%)")
    assert dp.profit_test(now_read(beat=50.0), None, 52.0, 50.0, "", k)[0] == "PASS"
    # 2. the record then: clearly higher now, by the margin
    then = {"date": "2026-11-12", "rose": 67.0, "beat": 60.0, "calls": 90}
    assert dp.profit_test(now_read(rose=72.0), then, 52.0, 50.0, "", k)[0] == "PASS"            # +5 exactly
    v, w = dp.profit_test(now_read(rose=71.9), then, 52.0, 50.0, "", k)
    assert v == "FAIL" and w.startswith("72% rose now against 67% at the losing entry of 2026-11-12 - not 5 points higher")
    assert dp.profit_test(now_read(rose=71.9), then, 52.0, 50.0, "", dict(k, reentry_margin=4.0))[0] == "PASS"
    # 5. the price is one factor: at or below the last buy, the margin is doubled
    low = dp.profit_test(now_read(rose=72.0), then, 50.0, 50.0, "", k)
    assert low[0] == "FAIL" and "not 10 points higher" in low[1]
    assert low[1].endswith("at or below the price it was last bought at (50.00 against 50.00), so the margin is doubled")
    assert dp.profit_test(now_read(rose=77.0), then, 45.0, 50.0, "", k)[0] == "PASS"            # +10 below the buy
    below_pass = dp.profit_test(now_read(rose=77.0), then, 45.0, 50.0, "", k)[1]
    assert below_pass.endswith("at or below the price it was last bought at (45.00 against 50.00), so the margin is doubled")
    # with no reading at the entry, a price at or below the buy raises the floor by the doubled margin (65%)
    assert dp.profit_test(now_read(rose=65.0), None, 45.0, 50.0, "", k)[0] == "PASS"
    assert "no reading kept from the losing entry" in dp.profit_test(now_read(), None, 45.0, 50.0, "", k)[1]
    assert dp.profit_test(now_read(rose=64.9), None, 45.0, 50.0, "", k)[1].startswith(
        "only 65% of buy calls like it rose (needs 65%)")
    assert dp.profit_test(now_read(rose=64.9), None, 50.01, 50.0, "", k)[0] == "PASS"           # above: 55% floor
    old = {"date": "2026-11-12", "rose": 50.0, "beat": 50.0, "calls": 90}             # a reading: the floor stays 55%
    assert dp.profit_test(now_read(rose=60.0), old, 45.0, 50.0, "", k)[0] == "PASS"
    assert dp.profit_test(now_read(), None, None, 50.0, "", k)[1].endswith("no price to set against the last buy")
    assert dp.profit_test(now_read(), None, 52.0, None, "", k)[1].endswith("no price to set against the last buy")
    # 4. the main page: a seat it has not sized
    v, w = dp.profit_test(now_read(), None, 52.0, 50.0, "fast-track (sizing suspended)", k)
    assert v == "FAIL" and "the main page has not sized its seat (fast-track (sizing suspended))" in w
    # every failure is named, in order
    v, w = dp.profit_test(now_read(rose=40.0, beat=30.0), then, 52.0, 50.0, "fast-track (sizing suspended)", k)
    assert v == "FAIL" and [x.split(" ")[0] for x in w.split("; ")[:4]] == ["only", "only", "40%", "the"]
    # not read: no reading now, too few calls
    assert dp.profit_test(None, None, 52.0, 50.0, "", k)[0] == "UNREAD"
    nr = dict(now_read(), honest=None, why="no 1M forecast price on its source page")
    assert dp.profit_test(nr, None, 52.0, 50.0, "", k) == (
        "UNREAD", "the record does not measure buy calls like it at one month (no 1M forecast price on its source page)")
    assert dp.profit_test(now_read(calls=19), None, 52.0, 50.0, "", k) == (
        "UNREAD", "the record holds only 19 buy call(s) like it (needs 20)")
    assert dp.profit_test(now_read(calls=20), None, 52.0, 50.0, "", k)[0] == "PASS"
    assert dp.profit_test(now_read(calls=19), None, 52.0, 50.0, "", dict(k, reentry_min_calls=19))[0] == "PASS"


# ----------------------------------------------------------------------------- P3
def test_p3_decide_under_profit():
    sale = lot("AAA.US", 21, "-650.5", paid=55)                                    # AAA.US is 50.00 today
    # measured, no entry reading: passes below the old price - the price is no longer the whole test
    p = run(sale, fp={"AAA.US": 55.0}, record=rec(), entries={}, **PROFIT)
    assert verdict(p, "AAA.US") == [
        "[observe] re-entry test: passed - 72% of 120 buy calls like it rose and 71% beat SPY, no reading kept from the "
        "losing entry; at or below the price it was last bought at (50.00 against 55.00), so the margin is doubled"]
    assert p["reentry_test"] == {"mode": "observe", "names": 1, "passed": 1, "failed": 0, "unread": 0,
                                 "picks_failed": 0, "basis": "profit"}
    # an entry reading close to now: not clearly higher, and the price below the buy doubles the margin
    entries = {"AAA.US": {"date": "2026-11-12", "rose": 65.0, "beat": 60.0, "calls": 90}}
    f = run(sale, fp={"AAA.US": 55.0}, record=rec(), entries=entries, **PROFIT)
    assert verdict(f, "AAA.US") == [
        "[observe] re-entry test: not passed - the chance of profit is not clearly higher - 72% rose now against 65% at "
        "the losing entry of 2026-11-12 - not 10 points higher; at or below the price it was last bought at (50.00 "
        "against 55.00), so the margin is doubled"]
    assert "AAA.US" in syms(f)                                                     # observe holds nothing
    on = run(sale, fp={"AAA.US": 55.0}, record=rec(), entries=entries, **ON)
    assert "AAA.US" not in syms(on)
    assert waiting(on, "AAA.US").startswith("re-entry test: the chance of profit is not clearly higher - 72% rose now")
    # a weak record holds it under on, whatever the price
    weak = run(lot("AAA.US", 21, "-9", paid=45), fp={"AAA.US": 55.0}, record=rec(rose=48.0), entries={}, **ON)
    assert waiting(weak, "AAA.US").startswith("re-entry test: the chance of profit is not clearly higher - only 48%")
    # not read is never held: no record, no forecast, too few calls
    for kw in ({"record": None}, {"record": rec(), "fp": {}}, {"record": rec(calls=5), "fp": {"AAA.US": 55.0}}):
        u = run(sale, entries={}, **kw, **ON)
        assert "AAA.US" in syms(u) and verdict(u, "AAA.US")[0].startswith("re-entry test: not read - ")
        assert u["reentry_test"]["unread"] == 1
    # the losing streak still closes it first, with no record needed
    two = run(lot("AAA.US", 90, "-5", paid=70), lot("AAA.US", 21, "-9", paid=45), record=None, **ON)
    assert waiting(two, "AAA.US") == "re-entry test: its last 2 sale(s) in a row closed at a loss"
    # names the test never reads are left alone
    gain = run(lot("AAA.US", 21, "120", paid=55), fp={"AAA.US": 55.0}, record=rec(), entries={}, **PROFIT)
    assert verdict(gain, "AAA.US") == [] and gain["reentry_test"]["names"] == 0


# ----------------------------------------------------------------------------- P4
def test_p4_price_basis_is_the_plan_as_it_was():
    rows = (lot("AAA.US", 21, "-650.5", paid=55), lot("DDD.US", 40, "-3", paid=90), lot("FFF.US", 30, "-9", paid=""))
    base = run(*rows, reentry_test="observe")
    same = run(*rows, fp={"AAA.US": 55.0}, record=rec(), entries={"AAA.US": {"date": "2026-11-12", "rose": 1.0,
                                                                            "beat": 1.0, "calls": 9}},
               reentry_test="observe", reentry_basis="price")
    assert base["reentry_test"] == same["reentry_test"] and "basis" not in base["reentry_test"]
    for s in syms(base) + syms(base, "pipeline"):
        assert labels(base, s) == [x for x in labels(same, s) if not x.startswith("[observe] honest")]
    assert dp.knobs()["reentry_basis"] == "price"


# ----------------------------------------------------------------------------- W1
def test_w1_the_run_log_names_the_basis_and_counts_only():
    src = open(ROOT / "scripts" / "daily_plan.py", encoding="utf-8").read()
    line = re.search(r'_out\("re-entry test %s%s: .*?\)\)', src, re.S).group(0)
    assert "symbol" not in line and "price" not in line.replace("rt[", "")
    assert '" (chance of profit)" if rt.get("basis") == "profit"' in line
    assert 'k["entry_reads"] = entry_reads(older)' in src
    assert 'if k.get("honest", "off") != "off" or profit_needs_record(k):' in src


def test_w2_the_record_is_read_for_the_test_with_honest_off():
    """Codex P2 on #1144: the profit test reads the record whether or not the honest labels are on."""
    assert dp.profit_needs_record({"reentry_test": "on", "reentry_basis": "profit", "honest": "off"}) is True
    assert dp.profit_needs_record({"reentry_test": "observe", "reentry_basis": "profit"}) is True
    assert dp.profit_needs_record({"reentry_test": "off", "reentry_basis": "profit"}) is False
    assert dp.profit_needs_record({"reentry_test": "on", "reentry_basis": "price"}) is False
    assert dp.profit_needs_record({}) is False
    # with honest off and the record read, the test holds a weak name and no honest label is written
    sale = lot("AAA.US", 21, "-9", paid=45)
    p = run(sale, fp={"AAA.US": 55.0}, record=rec(rose=48.0), entries={}, honest="off", **ON)
    assert waiting(p, "AAA.US").startswith("re-entry test: the chance of profit is not clearly higher - only 48%")
    assert not any(x.startswith("[observe] honest") or x.startswith("honest") for x in labels(p, "AAA.US"))


# ----------------------------------------------------------------------------- K1
def test_k1_knobs_workflow_pin_lane_version(monkeypatch):
    assert dp.__version__ >= "1.24.0"                       # 1.25.0 bumped it
    for word, want in (("profit", "profit"), ("PROFIT", "profit"), ("price", "price"), ("on", "price"), ("", "price")):
        monkeypatch.setenv("TFB_PLAN_REENTRY_BASIS", word)
        assert dp.knobs()["reentry_basis"] == want
    k = dp.knobs()
    assert (k["reentry_rose_min"], k["reentry_beat_min"], k["reentry_margin"], k["reentry_min_calls"]) == (55, 50, 5, 20)
    monkeypatch.setenv("TFB_PLAN_REENTRY_ROSE_MIN", "60")
    monkeypatch.setenv("TFB_PLAN_REENTRY_MARGIN", "8")
    assert (dp.knobs()["reentry_rose_min"], dp.knobs()["reentry_margin"]) == (60, 8)
    wf = yaml.safe_load(open(ROOT / ".github" / "workflows" / "daily_plan.yml", encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for st in job.get("steps", []):
            env.update(st.get("env") or {})
    assert env["TFB_PLAN_REENTRY_BASIS"] == "${{ vars.TFB_PLAN_REENTRY_BASIS || 'profit' }}"
    assert env["TFB_PLAN_REENTRY_TEST"] == "${{ vars.TFB_PLAN_REENTRY_TEST || 'observe' }}"
    pins = open(ROOT / "scripts" / "verify_deployment.py", encoding="utf-8").read()
    assert '("daily_plan", "1.2' in pins                    # the pin moves with each version (1.25.0 now)
    ci = open(ROOT / ".github" / "workflows" / "ci.yml", encoding="utf-8").read()
    assert "tests/test_daily_plan_v1240_profit_test.py" in ci
