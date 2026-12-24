"""daily_plan 1.18.0: confirmed in market sessions, counted by economic group, ready or not.

Full review of 1 Dec 2026: two names bought on a Monday had first read INVESTABLE on the Saturday, carried one
unchanged score over the weekend and lost the label on the Tuesday; and the sector limit saw neither of the two
economic groups that held about 64% of the stock value. Each rule is off in the code and observe in the workflow.

G1  off (the code's default): no label, no reason, the same picks and sizes as before; the three reports say off
G2  confirm_read: only sessions of the name's own market count (a weekend plan confirms nothing); counted back from
    the newest and stopped at the first miss; the plan's own day and later days are not read; short history is said
G3  [CONFIRM] in the decision: observe labels the unconfirmed names and changes no pick; on keeps them in the
    pipeline and the next names take their place; the previous plan's pick is not asked again
G4  econ_group: lenders and property from the industry or the Real Estate sector, shipping from the industry or the
    company name, the owner's map first, nothing for the rest
G5  [GROUP-CAP] a group at the limit takes no new name: observe labels, on moves the name to the pipeline
G6  [GROUP-CAP] a buy that would carry its group over the limit: observe labels, on lets the next name in; the
    quantity the plan publishes is the one counted, a kept pick's own size included (G6b)
G7  [READY] one closing line per pick; the analyst target stands in for a blank forecast (said in observe, applied in
    on); on keeps a name with no target of any kind in the pipeline
G8  a whole run: counts in the run log and no symbol in them; the labels reach the ledger; off prints nothing; the
    group is read through the workbook's own column reader (G8b)
G9  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import datetime as dt

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, NOW, ROOT, Sheet, _env, board, book, qrow,
)

DAY = dt.date(2026, 11, 10)                                  # a Tuesday
SRC = [["Symbol", "Name", "Currency", "Sector", "Industry", "Current Price", "Warnings", "Risk Score", "Target Price"],
       ["AAA.US", "Alpha Bank Corp", "USD", "Financial Services", "Banks - Regional", "50.00", "", "25", "60"],
       ["BBB.US", "Beta Mortgage Trust", "USD", "Real Estate", "REIT - Mortgage", "10.00", "", "25", "12.5"],
       ["CCC.US", "Gamma Tankers Inc", "USD", "Energy", "Oil & Gas Midstream", "40.00", "", "25", "50"],
       ["DDD.US", "Delta Software", "USD", "Technology", "Software - Application", "100.00", "", "25", "130"],
       ["EEE.US", "Epsilon Foods", "USD", "Consumer Defensive", "Packaged Foods", "20.00", "", "25", ""],
       ["FFF.US", "Phi Utilities", "USD", "Utilities", "Utilities - Regulated", "20.00", "", "25", "26"],
       ["HL1.US", "Held Bank One", "USD", "Financial Services", "Banks - Regional", "30.00", "", "25", ""],
       ["HL2.US", "Held Ship Lease Co", "USD", "Industrials", "Marine Shipping", "30.00", "", "25", ""],
       ["HL3.US", "Held Pharma", "USD", "Healthcare", "Drug Manufacturers", "30.00", "", "25", ""]]
CAL = [["Symbol", "Next Earnings Date", "Days To Earnings", "Next Ex-Div Date", "Days To ExDiv"]] + [
    [s, "2027-01-20", 71, "", ""] for s in ("AAA.US", "BBB.US", "CCC.US", "DDD.US", "EEE.US", "FFF.US")]
QUAL = [qrow(1, "AAA.US", "Financials", 30.0, ""), qrow(2, "BBB.US", "Real Estate", 28.0, ""),
        qrow(3, "CCC.US", "Energy", 26.0, ""), qrow(4, "DDD.US", "Technology", 24.0, "")]   # the board's names: 'X Inc'

NO_ROI = [5, "EEE.US", "Epsilon Foods", "NYSE/NASDAQ", "Consumer Defensive", "", "", "", "", 71.5, 100, "Low", 75, "No", ""]
ANALYST_ONLY = [6, "FFF.US", "Phi Utilities", "NYSE/NASDAQ", "Utilities", "", "", "", "", 71.5, 100, "Low", 74, "No", ""]


def lots_of(*pairs):
    rows = [["_Portfolio_CostBasis"], ["Status:"], ["legend"],
            ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Sell Date", "Market Value SAR"]]
    rows += [[s, s, "USD", "Active", "2026-10-01", "", v] for s, v in pairs]
    return dp.read_ledger_lots(rows, DAY, 10)


PLAIN = (("HL3.US", "100,000"),)                              # one holding in no group


def run(qual=QUAL, lots=PLAIN, cash=40000.0, prior=(), **kn):
    k = K(plan_date=DAY, **kn)
    return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([SRC]), dp.read_calendar(CAL, []),
                     lots_of(*lots), cash, 2, k, prior_picks=prior)


def syms(p, part="picks"):
    return [c["symbol"] for c in p[part]]


def labels(p, sym):
    return next(c for c in p["picks"] + p["pipeline"] if c["symbol"] == sym)["labels"]


def waiting(p, sym):
    return next(c for c in p["pipeline"] if c["symbol"] == sym)["waiting"]


HIST = {"2026-11-06": ["BBB.US", "DDD.US"],                   # Friday
        "2026-11-07": ["AAA.US", "BBB.US"],                   # Saturday
        "2026-11-08": ["AAA.US", "BBB.US"],                   # Sunday
        "2026-11-09": ["AAA.US", "BBB.US", "DDD.US", "EEE.US"]}  # Monday


# ----------------------------------------------------------------------------- G1
def test_g1_off_is_the_plan_as_it_was():
    p = run()
    assert syms(p) == ["AAA.US", "BBB.US", "CCC.US"] and syms(p, "pipeline") == ["DDD.US"]
    assert (p["confirm"]["mode"], p["group_cap"]["mode"], p["ready"]["mode"]) == ("off", "off", "off")
    for c in p["picks"] + p["pipeline"]:
        assert not any(w in x for x in c["labels"] for w in ("confirmation:", "group", "readiness", "analyst target ("))
        assert "group" not in c and "unconfirmed" not in c
    assert waiting(p, "DDD.US") == "next in line (rank 4)"
    # a history, a full group and a blank forecast change nothing while the three rules are off
    q = run(lots=(("HL1.US", "90,000"), ("HL3.US", "10,000")), confirm_history={})
    assert [(c["symbol"], c["qty"], c["stop"], c["tp1"]) for c in q["picks"]] == [
        (c["symbol"], c["qty"], c["stop"], c["tp1"]) for c in p["picks"]]


# ----------------------------------------------------------------------------- G2
def test_g2_only_sessions_of_the_names_own_market_count():
    # US: the sessions before Tue 10 Nov are Mon 9 and Fri 6; Saturday and Sunday confirm nothing
    assert dp.confirm_read("AAA.US", "USD", HIST, DAY, 2) == (1, 2)        # Sat, Sun, Mon: one session
    assert dp.confirm_read("BBB.US", "USD", HIST, DAY, 2) == (2, 2)
    assert dp.confirm_read("DDD.US", "USD", HIST, DAY, 2) == (2, 2)
    assert dp.confirm_read("EEE.US", "USD", HIST, DAY, 2) == (1, 2)
    assert dp.confirm_read("CCC.US", "USD", HIST, DAY, 2) == (0, 2)
    assert dp.confirm_read("bbb.us", "USD", HIST, DAY, 1) == (1, 1)        # case; one session asked
    assert dp.confirm_read("BBB.US", "USD", HIST, DAY, 3) == (2, 2)        # the ledger holds two sessions only
    # Tadawul: Sunday to Thursday - Mon 9 and Sun 8 are its last two sessions
    sa = {"2026-11-05": ["1111.SR"], "2026-11-07": ["1111.SR", "2222.SR"], "2026-11-08": ["1111.SR", "2222.SR"],
          "2026-11-09": ["1111.SR", "2222.SR"]}
    assert dp.confirm_read("2222.SR", "SAR", sa, DAY, 2) == (2, 2)
    assert dp.confirm_read("2222.SR", "SAR", sa, DAY, 3) == (2, 3)         # Thu 5 lacks it: the count stops there
    assert dp.confirm_read("1111.SR", "SAR", sa, DAY, 3) == (3, 3)
    assert dp.confirm_read("AAA.US", "USD", {"2026-11-08": ["AAA.US"], "2026-11-09": ["AAA.US"]}, DAY, 2) == (1, 1)


def test_g2_a_session_that_the_ledger_does_not_hold_breaks_the_count():
    """1.40.2 [CONFIRM-SESSIONS], ChatGPT's P2-1 of a66133c9: "two-session confirmation; QQA qualified 10 Nov, empty or technical 11 Nov, pipeline
    12 Nov, qualified again 13 Nov: the rule counts 10 and 12 and permits BUY." With an unrelated row on the 11th it was one of two already."""
    day = dt.date(2026, 11, 13)
    for middle in ({}, {"2026-11-11": []}, {"2026-11-11": ["ZZZ.US"]}):       # no plan at all, a cut that left no row, another name's row
        hist = dict({"2026-11-10": ["AAA.US"], "2026-11-12": ["AAA.US"]}, **middle)
        assert dp.confirm_read("AAA.US", "USD", hist, day, 2) == (1, 1 + bool(middle)), middle
    assert dp.confirm_read("AAA.US", "USD", {"2026-11-10": ["AAA.US"], "2026-11-11": ["AAA.US"]}, day, 2) == (0, 1)      # the newest session is the one without it
    assert dp.confirm_read("AAA.US", "USD", {"2026-12-23": ["AAA.US"], "2026-12-24": ["AAA.US"]}, dt.date(2026, 12, 28), 2) == (2, 2)      # a closed day is no gap
    assert dp.confirm_read("AAA.US", "USD", {"2026-10-01": ["AAA.US"]}, day, 5) == (0, 0)


def test_g2_the_count_stops_at_the_first_miss_and_reads_no_later_day():
    gap = {"2026-11-05": ["AAA.US"], "2026-11-06": [], "2026-11-09": ["AAA.US"]}
    assert dp.confirm_read("AAA.US", "USD", gap, DAY, 3) == (1, 3)         # Mon yes, Fri no: Thu is not reached
    late = {"2026-11-09": ["AAA.US"], "2026-11-10": ["AAA.US"], "2026-11-11": ["AAA.US"]}
    assert dp.confirm_read("AAA.US", "USD", late, DAY, 2) == (1, 1)        # the plan's own day and after: not read
    for hist, day, need in (({}, DAY, 2), (None, DAY, 2), (HIST, None, 2), (HIST, DAY, 0)):
        assert dp.confirm_read("AAA.US", "USD", hist, day, need) == (0, 0)
    assert dp.confirm_read("AAA.US", "USD", {"junk": ["AAA.US"], "2026-11-09": ["AAA.US"]}, DAY, 2) == (1, 1)


# ----------------------------------------------------------------------------- G3
SHORT1 = "confirmation: qualified on 1 of the last 2 market session(s)"
SHORT0 = "confirmation: qualified on 0 of the last 2 market session(s)"


def test_g3_observe_labels_and_changes_no_pick():
    base = run()
    p = run(confirm="observe", confirm_history=HIST)
    assert [(c["symbol"], c["qty"]) for c in p["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]
    assert "[observe] %s - would wait" % SHORT1 in labels(p, "AAA.US")
    assert "[observe] %s - would wait" % SHORT0 in labels(p, "CCC.US")
    assert not any("confirmation:" in x for x in labels(p, "BBB.US") + labels(p, "DDD.US"))
    assert p["confirm"] == {"mode": "observe", "need": 2, "short": 2, "of": 4}


def test_g3_on_keeps_the_unconfirmed_in_the_pipeline():
    p = run(confirm="on", confirm_history=HIST)
    assert syms(p) == ["BBB.US", "DDD.US"]
    assert waiting(p, "AAA.US") == "awaiting " + SHORT1 and waiting(p, "CCC.US") == "awaiting " + SHORT0
    assert p["confirm"]["short"] == 2
    # the previous plan's unexecuted pick is not asked again, and keeps its place
    kept = run(confirm="on", confirm_history=HIST, prior=("CCC.US",))
    assert syms(kept) == ["CCC.US", "BBB.US", "DDD.US"] and kept["confirm"] == {"mode": "on", "need": 2, "short": 1, "of": 3}
    # one session asked: Monday alone confirms
    one = run(confirm="on", confirm_history=HIST, confirm_n=1)
    assert syms(one) == ["AAA.US", "BBB.US", "DDD.US"]
    # a ledger with one session only says so
    thin = run(confirm="on", confirm_history={"2026-11-09": ["AAA.US"]})
    assert waiting(thin, "AAA.US") == "awaiting %s (the plan's ledger holds 1)" % SHORT1 and syms(thin) == []


# ----------------------------------------------------------------------------- G4
def test_g4_the_economic_group_of_a_name():
    g = dp.econ_group
    assert g("X.US", "Financial Services", "Banks - Regional") == "lenders and property"
    assert g("X.US", "Real Estate", "REIT - Mortgage") == "lenders and property"
    assert g("X.US", "Real Estate", "") == "lenders and property"
    assert g("X.US", "Financials", "Credit Services") == "lenders and property"
    assert g("X.US", "Financials", "Mortgage Finance") == "lenders and property"
    assert g("X.US", "Financial Services", "Insurance - Diversified") == ""          # an insurer is not a lender
    assert g("X.US", "Industrials", "Marine Shipping") == "shipping"
    assert g("X.US", "Energy", "Oil & Gas Midstream", "Gamma Tankers Inc") == "shipping"
    assert g("X.US", "Industrials", "Rental & Leasing Services", "Some Ship Lease, Inc.") == "shipping"
    assert g("X.US", "Energy", "Oil & Gas Midstream", "Gamma Pipelines") == ""
    assert g("X.US", "Technology", "Software") == "" and g("", "", "") == ""
    assert g("X.US", "Real Estate", "REIT - Industrial", "Harbor Shipping Centers REIT") == "shipping"   # shipping first
    over = dp.group_map(" x.us = Shipping ; Y.US= ;junk; =lost")
    assert over == {"X.US": "shipping", "Y.US": ""}
    assert g("x.us", "Technology", "Software", "", over) == "shipping"
    assert g("Y.US", "Financial Services", "Banks - Regional", "", over) == ""         # the owner's reading wins
    assert dp.group_map("") == {} and dp.group_map(None) == {}


# ----------------------------------------------------------------------------- G5
FULL = (("HL1.US", "42,000"), ("HL2.US", "20,000"), ("HL3.US", "38,000"))   # of 140,000 with the cash: lenders 30.0%
LIMIT = "group limit: lenders and property is 30.0% of the account (limit 30%)"


def test_g5_a_group_at_the_limit_takes_no_new_name():
    base = run(lots=FULL)
    obs = run(lots=FULL, group_cap="observe")
    assert [(c["symbol"], c["qty"]) for c in obs["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]
    for s in ("AAA.US", "BBB.US"):
        assert "[observe] %s - would wait" % LIMIT in labels(obs, s)
    assert not any("group" in x for x in labels(obs, "CCC.US") + labels(obs, "DDD.US"))
    assert obs["group_cap"] == {"mode": "observe", "over": 2}
    on = run(lots=FULL, group_cap="on")
    assert syms(on) == ["CCC.US", "DDD.US"] and waiting(on, "AAA.US") == LIMIT and waiting(on, "BBB.US") == LIMIT
    # with room for the buys the group takes both names; a higher limit lets both in as well
    under = run(lots=(("HL1.US", "20,000"), ("HL2.US", "20,000"), ("HL3.US", "60,000")), group_cap="on")
    assert syms(under) == ["AAA.US", "BBB.US", "CCC.US"]
    assert syms(run(lots=FULL, group_cap="on", group_max=45.0)) == ["AAA.US", "BBB.US", "CCC.US"]
    # the owner's map takes a name out of the group
    mapped = run(lots=FULL, group_cap="on", group_map={"AAA.US": ""})
    assert syms(mapped) == ["AAA.US", "CCC.US", "DDD.US"]
    # no holdings: the buys are measured against the cash they come from, and two names of one group fit
    assert syms(run(lots=(), group_cap="on")) == ["AAA.US", "BBB.US", "CCC.US"]
    # a limit the two buys of one group pass together: the lower-placed one waits, the next name takes its place
    tight = run(lots=(), group_cap="on", group_max=20.0)
    assert syms(tight) == ["AAA.US", "CCC.US", "DDD.US"]
    assert waiting(tight, "BBB.US") == ("group cap: lenders and property would be 24.7% of the account with this buy "
                                        "(limit 20%)")


# ----------------------------------------------------------------------------- G6
SHIP = (("HL2.US", "34,000"), ("HL3.US", "66,000"))                         # shipping 24.3% of the account before
CAP = "group cap: shipping would be 30.4% of the account with this buy (limit 30%)"


def test_g6_a_buy_that_carries_its_group_over_the_limit():
    base = run(lots=SHIP)
    assert syms(base) == ["AAA.US", "BBB.US", "CCC.US"]
    obs = run(lots=SHIP, group_cap="observe")
    assert [(c["symbol"], c["qty"]) for c in obs["picks"]] == [(c["symbol"], c["qty"]) for c in base["picks"]]
    assert "[observe] %s - would wait" % CAP in labels(obs, "CCC.US") and obs["group_cap"]["over"] == 1
    assert not any("group" in x for x in labels(obs, "AAA.US") + labels(obs, "BBB.US"))
    on = run(lots=SHIP, group_cap="on")
    assert syms(on) == ["AAA.US", "BBB.US", "DDD.US"] and waiting(on, "CCC.US") == CAP     # the next name takes its place
    assert sorted(syms(on, "pipeline")) == ["CCC.US"]
    assert all(c["qty"] > 0 and c["stop"] < c["entry"] for c in on["picks"])
    # a little less held and the same buy fits
    fits = run(lots=(("HL2.US", "33,000"), ("HL3.US", "67,000")), group_cap="on")
    assert syms(fits) == ["AAA.US", "BBB.US", "CCC.US"]


def test_g6b_a_kept_picks_own_size_counts(monkeypatch):
    """Codex P2 on #1134: with keep-size on, a kept pick is published at the previous plan's size, which can be
    larger than today's equal split - the limit is tested on the quantity the plan publishes."""
    held = (("HL2.US", "33,000"), ("HL3.US", "67,000"))                 # shipping 23.6% of the account before
    kw = dict(lots=held, prior=("CCC.US",), keep_size="on", prior_sizes={"CCC.US": 80})
    free = run(**kw)                                                    # the cap off: the kept pick keeps 80 shares
    ccc = next(c for c in free["picks"] if c["symbol"] == "CCC.US")
    assert ccc["qty"] == 80 and ccc["alloc_sar"] == 12000.0
    words = "group cap: shipping would be 32.1% of the account with this buy (limit 30%)"
    obs = run(group_cap="observe", **kw)
    assert [(c["symbol"], c["qty"]) for c in obs["picks"]] == [(c["symbol"], c["qty"]) for c in free["picks"]]
    assert "[observe] %s - would wait" % words in labels(obs, "CCC.US") and obs["group_cap"]["over"] == 1
    on = run(group_cap="on", **kw)
    assert "CCC.US" not in syms(on) and waiting(on, "CCC.US") == words
    assert syms(on) == ["AAA.US", "BBB.US", "DDD.US"]                   # the next name takes its place
    # at the equal split (57 shares) the same pick fits: it is the kept size that crosses the limit
    split = run(group_cap="on", lots=held, prior=("CCC.US",), keep_size="off")
    assert "CCC.US" in syms(split)


# ----------------------------------------------------------------------------- G7
def test_g7_one_closing_line_per_pick():
    held = "Held target (analyst_lkg:1h) — no new money until the provider leg returns"
    qual = [qrow(1, "AAA.US", "Financials", 30.0, held), qrow(2, "BBB.US", "Real Estate", 28.0, ""),
            qrow(3, "CCC.US", "Energy", 26.0, "")]
    p = run(qual=qual, lots=SHIP, ready="observe", confirm="observe", confirm_history=HIST, group_cap="observe")
    assert labels(p, "BBB.US")[-1] == "[observe] readiness: READY"
    assert labels(p, "AAA.US")[-1] == ("[observe] readiness: NOT READY - %s; analyst target held 1h: the target is a "
                                       "copy from an earlier sync" % SHORT1)
    assert labels(p, "CCC.US")[-1] == "[observe] readiness: NOT READY - %s; %s" % (SHORT0, CAP)
    assert p["ready"] == {"mode": "observe", "picks": 3, "not_ready": 2}
    # the line is the pick's own: a pipeline name carries none
    assert not any("readiness" in x for c in run(ready="observe")["pipeline"] for x in c["labels"])
    assert all(c["labels"][-1] == "[observe] readiness: READY" for c in run(ready="observe")["picks"])


def test_g7_the_analyst_target_stands_in_for_a_blank_forecast():
    qual = [NO_ROI, ANALYST_ONLY]
    off = run(qual=qual)
    assert syms(off) == ["EEE.US", "FFF.US"] and all(c["tp1"] is None and c["tp2"] is None for c in off["picks"])
    obs = run(qual=qual, ready="observe")
    f = next(c for c in obs["picks"] if c["symbol"] == "FFF.US")
    assert f["tp1"] is None and "[observe] target: the analyst target (+30%) would set TP1 and TP2" in f["labels"]
    assert f["labels"][-1] == "[observe] readiness: READY"
    e = next(c for c in obs["picks"] if c["symbol"] == "EEE.US")
    assert e["labels"][-1] == ("[observe] readiness: NOT READY - no target: no 12-month forecast and no analyst "
                               "target above the price")
    on = run(qual=qual, ready="on")
    assert syms(on) == ["FFF.US"]
    assert waiting(on, "EEE.US") == "not ready: no 12-month forecast and no analyst target above the price"
    f = on["picks"][0]
    assert f["tp1"] == round(f["entry"] * 1.15, 4) and f["tp2"] == round(f["entry"] * 1.30, 4)
    assert "targets from the analyst target (+30%)" in f["labels"] and f["labels"][-1] == "readiness: READY"
    assert "no 12-month target" in f["labels"]                                # the forecast is still said to be blank


# ----------------------------------------------------------------------------- G8
def _ledger(history):
    rows = [list(dp.LEDGER_HEADERS)]
    for day, names in history.items():
        for i, s in enumerate(names):
            r = [""] * len(dp.LEDGER_HEADERS)
            r[0], r[4], r[5], r[6] = day, "PIPELINE", i + 1, s
            rows.append(r)
    return rows


def test_g8_a_whole_run_counts_in_the_log_and_labels_in_the_ledger(monkeypatch, capsys):
    for name in ("TFB_PLAN_CONFIRM", "TFB_PLAN_GROUP_CAP", "TFB_PLAN_READY"):
        monkeypatch.setenv(name, "observe")
    hist = {"2026-11-06": ["TEN.US"], "2026-11-09": ["TEN.US", "ITRN.US"]}
    b = book(_Daily_Plan=Sheet(_ledger(hist)))
    assert dp.main([], book=b, now=NOW) == 0
    out = capsys.readouterr().out
    lines = [x for x in out.splitlines() if x.startswith(("confirm observe:", "group cap observe:", "ready observe:"))]
    assert len(lines) == 3 and not any(".US" in x or ".SR" in x for x in lines)
    assert "short of 2 market session(s); the ledger holds 2 plan day(s)" in lines[0]
    today = [d for d in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if d["Plan Date"] == "2026-11-10"]
    picks = [d for d in today if d["Kind"] == "PICK"]
    assert picks and all("[observe] readiness: " in d["Labels"] for d in picks)
    ten = next(d for d in today if d["Symbol"] == "TEN.US")
    assert "confirmation:" not in ten["Labels"]                                 # Friday and Monday: confirmed
    itrn = next(d for d in today if d["Symbol"] == "ITRN.US")
    assert "[observe] %s - would wait" % SHORT1 in itrn["Labels"]
    # off: nothing is printed and nothing is labelled, with the same history in the ledger
    for name in ("TFB_PLAN_CONFIRM", "TFB_PLAN_GROUP_CAP", "TFB_PLAN_READY"):
        monkeypatch.delenv(name)
    b2 = book(_Daily_Plan=Sheet(_ledger(hist)))
    capsys.readouterr()
    assert dp.main([], book=b2, now=NOW) == 0
    out2 = capsys.readouterr().out
    assert "confirm " not in out2 and "group cap " not in out2 and "ready " not in out2
    t2 = [d for d in dp.parse_ledger(b2.tabs["_Daily_Plan"].values) if d["Plan Date"] == "2026-11-10"]
    assert [(d["Kind"], d["Symbol"], d["Qty"]) for d in t2] == [(d["Kind"], d["Symbol"], d["Qty"]) for d in today]
    assert not any(w in d["Labels"] for d in t2 for w in ("confirmation:", "readiness", "group limit", "group cap"))


def test_g8b_the_group_is_read_through_the_workbook_reader(monkeypatch, capsys):
    """Codex P1 on #1134: a live run reads the source pages through read_source_page, which fetches only the columns
    it names - Name and Industry must be among them, or every holding and candidate is in no group."""
    monkeypatch.setenv("TFB_PLAN_GROUP_CAP", "observe")
    lots_rows = [["_Portfolio_CostBasis"], ["Status:"], ["legend"],
                 ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Sell Date", "Market Value SAR"],
                 ["HL1.US", "x", "USD", "Active", "2026-10-01", "", "60,000"],
                 ["HL3.US", "x", "USD", "Active", "2026-10-01", "", "20,000"]]
    b = book(Top_10_Investments=Sheet(board(qual=QUAL)), Global_Markets=Sheet(SRC), Calendar_Events=Sheet(CAL),
             _Portfolio_CostBasis=Sheet(lots_rows))
    got = dp.read_sources([dp.read_source_page(b, "Global_Markets")])
    assert got["HL1.US"]["industry"] == "Banks - Regional" and got["CCC.US"]["name"] == "Gamma Tankers Inc"
    assert dp.main([], book=b, now=NOW) == 0
    out = capsys.readouterr().out
    assert "group cap observe: 2 name(s) at or over the 30% limit" in out
    today = {d["Symbol"]: d["Labels"] for d in dp.parse_ledger(b.tabs["_Daily_Plan"].values)}
    for sym in ("AAA.US", "BBB.US"):
        assert "[observe] group limit: lenders and property is 53.0% of the account (limit 30%) - would wait" in today[sym]
    assert "group" not in today["CCC.US"] and "group" not in today["DDD.US"]


# ----------------------------------------------------------------------------- G9
def test_g9_knobs_workflow_pin_and_lane(monkeypatch):
    k = dp.knobs()
    assert (k["confirm"], k["group_cap"], k["ready"], k["confirm_n"], k["group_max"], k["group_map"]) == (
        "off", "off", "off", 2, 30, {})
    monkeypatch.setenv("TFB_PLAN_CONFIRM", " ON ")
    monkeypatch.setenv("TFB_PLAN_GROUP_CAP", "Observe")
    monkeypatch.setenv("TFB_PLAN_READY", "junk")
    monkeypatch.setenv("TFB_PLAN_CONFIRM_SESSIONS", "9")
    monkeypatch.setenv("TFB_PLAN_GROUP_MAX_PCT", "1")
    monkeypatch.setenv("TFB_PLAN_GROUP_MAP", "AAA.US=shipping")
    k = dp.knobs()
    assert (k["confirm"], k["group_cap"], k["ready"]) == ("on", "observe", "off")
    assert k["confirm_n"] == 2 and k["group_max"] == 30 and k["group_map"] == {"AAA.US": "shipping"}   # out of range
    monkeypatch.setenv("TFB_PLAN_CONFIRM_SESSIONS", "3")
    monkeypatch.setenv("TFB_PLAN_GROUP_MAX_PCT", "40")
    assert dp.knobs()["confirm_n"] == 3 and dp.knobs()["group_max"] == 40
    assert dp.__version__ >= "1.18.0"
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.18.0 (2026-12-01): CONFIRMED IN MARKET SESSIONS, COUNTED BY ECONOMIC GROUP, READY OR NOT" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    for name, default in (("TFB_PLAN_CONFIRM", "observe"), ("TFB_PLAN_CONFIRM_SESSIONS", "2"),
                          ("TFB_PLAN_GROUP_CAP", "observe"), ("TFB_PLAN_GROUP_MAX_PCT", "30"),
                          ("TFB_PLAN_GROUP_MAP", ""), ("TFB_PLAN_READY", "observe")):
        assert env[name] == "${{ vars.%s || '%s' }}" % (name, default)
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1180_confirm_group.py \\\n" in ci
