"""daily_plan 1.21.0 [CHOICE][RE-ENTRY]: how many names the pick was chosen from, and whether it is a re-entry.

Full review of 2 Dec 2026, lessons 2 and 3: the day's pick was the only qualified name the account could buy, and it
had been stopped out twelve days before. The ticket said neither. Two labels, off in the code and observe in the
workflow; no pick, size or reason changes. Synthetic names and figures only.

S1  read_ledger_lots: each closed name's latest sale - its age and the ledger's realised result; what is never a sale
R1  the re-entry label: at a loss, at a gain, or neither; never on a held name or inside the cool-down; on a name
    still in the pipeline too
C1  the choice label: the counts, what "could be bought" holds, and when it says there was no other name
C2  off = the plan as it was; observe changes nothing but the labels
W1  a whole run: counts in the run log and no symbol; the labels reach the ledger; off prints nothing
K1  knobs, the workflow, the manifest pin, the CI lane, the version
"""
from __future__ import annotations

import datetime as dt

import pytest
import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import (  # noqa: F401  (_env: the autouse env fixture)
    K, LOTS, NOW, ROOT, Sheet, _env, board, book, qrow,
)
from tests.test_daily_plan_v1180_confirm_group import CAL, DAY, SRC, labels, syms, waiting

HEAD = ["Symbol", "Name", "Ccy", "Status", "Buy Date", "Buy Price", "Shares", "Buy Fees", "Sell Date", "Sell Price",
        "Sell Fees", "Dividends Recv", "Notes", "Cost Basis", "Current Price", "FX→SAR", "Market Value SAR",
        "Unrealized G/L SAR", "Sell Proceeds", "Realized G/L SAR"]


def ago(n):
    return (DAY - dt.timedelta(days=n)).isoformat()


def held(sym, mv="60,000"):
    return [sym, sym, "USD", "Active", ago(40), 10, 100, 1, "", "", "", "", "", "", "", 3.75, mv, "", "", ""]


def sold(sym, days, result=""):
    return [sym, sym, "USD", "Inactive", ago(days + 20), 10, 100, 1, ago(days), 9, 1, "", "", "", "", 3.75, "", "", "",
            result]


def grid(*rows):
    return [["_Portfolio_CostBasis"], ["Status:"], ["legend"], HEAD] + list(rows)


def read(*rows):
    return dp.read_ledger_lots(grid(*rows), DAY, 10)


# six qualified names: two free, one held, one inside its cool-down, one in pence, one with earnings in three days
SRC2 = SRC + [["GGG.L", "Gamma Property Plc", "GBX", "Real Estate", "REIT - Industrial", "150.00", "", "25", "180"]]
CAL2 = [r for r in CAL if r[0] != "FFF.US"] + [["FFF.US", ago(-3), 3, "", ""]]
QUAL6 = [qrow(1, "AAA.US", "Financials", 30.0, ""), qrow(2, "BBB.US", "Real Estate", 28.0, ""),
         qrow(3, "CCC.US", "Energy", 26.0, ""), qrow(4, "DDD.US", "Technology", 24.0, ""),
         qrow(5, "GGG.L", "Real Estate", 22.0, ""), qrow(6, "FFF.US", "Utilities", 20.0, "")]
BOOK6 = grid(held("HL3.US"), held("BBB.US"), sold("CCC.US", 5, "120"), sold("AAA.US", 21, "-650.5"))


def run(g=BOOK6, qual=QUAL6, cash=40000.0, **kn):
    k = K(plan_date=DAY, **kn)
    return dp.decide(dp.read_qualified(board(qual=qual)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
                     dp.read_ledger_lots(g, DAY, 10), cash, 2, k)


def said(p, sym, word):
    return [x for x in labels(p, sym) if word in x]


BOTH = {"choice": "observe", "reentry": "observe"}


# ----------------------------------------------------------------------------- S1
def test_s1_the_latest_sale_of_each_closed_name():
    r = read(held("HL3.US"), sold("AAA.US", 21, "-650.5"), sold("CCC.US", 5, "120"), sold("DDD.US", 70))
    assert r["sold"] == {"AAA.US": {"days": 21, "result": -650.5}, "CCC.US": {"days": 5, "result": 120.0},
                         "DDD.US": {"days": 70, "result": None}}
    assert r["recent"] == {"CCC.US": 5} and set(r["held"]) == {"HL3.US"}          # as they always were
    # the latest of several sales, whatever the order of the rows
    for rows in ((sold("AAA.US", 90, "500"), sold("AAA.US", 21, "-650.5")), (sold("AAA.US", 21, "-650.5"), sold("AAA.US", 90, "500"))):
        assert read(*rows)["sold"] == {"AAA.US": {"days": 21, "result": -650.5}}
    # lots sold the same day are one sale: their results add up; a lot with no result adds nothing
    assert read(sold("AAA.US", 21, "-650.5"), sold("AAA.US", 21, "150.5"))["sold"]["AAA.US"] == {"days": 21, "result": -500.0}
    assert read(sold("AAA.US", 21, ""), sold("AAA.US", 21, "-40"))["sold"]["AAA.US"] == {"days": 21, "result": -40.0}
    assert read(sold("AAA.US", 21, "-40"), sold("AAA.US", 21, ""))["sold"]["AAA.US"] == {"days": 21, "result": -40.0}
    # sold today is a sale; a sell date after the plan's day, or none, is not
    assert read(sold("AAA.US", 0, "-1"))["sold"] == {"AAA.US": {"days": 0, "result": -1.0}}
    assert read(sold("AAA.US", -2, "-1"))["sold"] == {}
    gone = sold("AAA.US", 5, "-1"); gone[8] = ""
    assert read(gone)["sold"] == {}
    # a held lot is never a sale, even with a result in its row
    live = held("AAA.US"); live[19] = "-75"
    assert read(live)["sold"] == {}
    odd = held("AAA.US"); odd[8], odd[19] = ago(5), "-75"                          # Active, with a sell date typed in
    assert read(odd)["sold"] == {} and set(read(odd)["held"]) == {"AAA.US"}
    # an older ledger shape with no result column, and no ledger at all
    short = LOTS[:4] + [["OLD.US", "x", "USD", "Inactive", ago(60), ago(30), ""]]
    assert dp.read_ledger_lots(short, DAY, 10)["sold"] == {"OLD.US": {"days": 30, "result": None}}
    assert dp.read_ledger_lots([["nothing"]], DAY, 10)["sold"] == {}


# ----------------------------------------------------------------------------- R1
def test_r1_the_re_entry_label():
    p = run(**BOTH)
    assert syms(p) == ["AAA.US", "DDD.US"]
    assert said(p, "AAA.US", "re-entry") == ["[observe] re-entry: last sold 21 day(s) ago at a loss"]
    assert said(p, "DDD.US", "re-entry") == []                                    # never held
    assert said(p, "BBB.US", "re-entry") == []                                    # held now
    assert said(p, "CCC.US", "re-entry") == [] and waiting(p, "CCC.US").startswith("sold 5 day(s) ago")   # its reason says it
    assert p["reentry"] == {"mode": "observe", "picks": 1, "names": 1}
    # at a gain, and neither when the ledger holds no result or a result of nothing
    for result, tail in (("650.5", " at a gain"), ("", ""), ("0", ""), ("n/a", "")):
        q = run(grid(held("HL3.US"), sold("AAA.US", 21, result)), **BOTH)
        assert said(q, "AAA.US", "re-entry") == ["[observe] re-entry: last sold 21 day(s) ago" + tail], result
    # the first day after the cool-down is a re-entry; the last day inside it is not labelled
    assert said(run(grid(sold("AAA.US", 11, "-5")), **BOTH), "AAA.US", "re-entry") == [
        "[observe] re-entry: last sold 11 day(s) ago at a loss"]
    inside = run(grid(sold("AAA.US", 10, "-5")), **BOTH)
    assert said(inside, "AAA.US", "re-entry") == [] and waiting(inside, "AAA.US") == "sold 10 day(s) ago (cool-down 10 days)"
    # sold once and held again: held is the reason, no label
    again = run(grid(sold("AAA.US", 40, "-5"), held("AAA.US")), **BOTH)
    assert waiting(again, "AAA.US") == "already held" and said(again, "AAA.US", "re-entry") == []
    # a re-entry that is not picked is labelled in the pipeline and counted among the names, not the picks
    one = run(grid(held("HL3.US"), sold("DDD.US", 30, "-9")), qual=QUAL6[:1] + QUAL6[3:4], picks=1, **BOTH)
    assert syms(one) == ["AAA.US"] and waiting(one, "DDD.US").startswith("next in line")
    assert said(one, "DDD.US", "re-entry") == ["[observe] re-entry: last sold 30 day(s) ago at a loss"]
    assert one["reentry"] == {"mode": "observe", "picks": 0, "names": 1}
    # the rule alone, without the choice label
    alone = run(reentry="observe")
    assert said(alone, "AAA.US", "re-entry") and not said(alone, "AAA.US", "choice")
    assert alone["reentry"]["mode"] == "observe" and alone["choice"]["mode"] == "off"


# ----------------------------------------------------------------------------- C1
def test_c1_the_choice_label():
    p = run(**BOTH)
    assert p["choice"] == {"mode": "observe", "qualified": 6, "picked": 2, "could": 2, "held": 1, "cooldown": 1,
                           "currency": 1, "other": 1}
    words = ("[observe] choice: 2 of 6 qualified name(s) could be bought today (1 already held, 1 sold inside the "
             "cool-down, 1 in a currency the account does not fund, 1 held by another rule) - no other name to choose from")
    assert said(p, "AAA.US", "choice") == [words] and said(p, "DDD.US", "choice") == [words]
    assert not any(said(p, s, "choice") for s in syms(p, "pipeline"))             # said on the picks only
    assert waiting(p, "GGG.L").startswith("currency GBX") and waiting(p, "FFF.US").startswith("earnings in 3 day(s)")
    # a name left only for its place in line could have been bought: the pick was chosen from two
    one = run(picks=1, **BOTH)
    assert syms(one) == ["AAA.US"] and waiting(one, "DDD.US").startswith("next in line")
    assert one["choice"]["could"] == 2 and one["choice"]["picked"] == 1 and one["choice"]["other"] == 1
    assert said(one, "AAA.US", "choice") == [words.replace(" - no other name to choose from", "")]
    # a name left for cash could have been bought too
    tight = run(cash=16700.0, **BOTH)                                             # the floor leaves one ticket
    assert len(syms(tight)) == 1 and waiting(tight, "DDD.US").startswith("cash:")
    assert tight["choice"]["could"] == 2 and "no other name" not in said(tight, "AAA.US", "choice")[0]
    # a name the sector cap leaves out is held by another rule
    twins = [qrow(1, "AAA.US", "Financials", 30.0, ""), qrow(2, "HL1.US", "Financials", 28.0, "")]
    cap = dp.decide(dp.read_qualified(board(qual=twins)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
                    read(held("HL3.US")), 40000.0, 1, K(plan_date=DAY, **BOTH))
    assert syms(cap) == ["AAA.US"] and waiting(cap, "HL1.US").startswith("sector cap")
    assert (cap["choice"]["could"], cap["choice"]["other"]) == (1, 1)
    assert said(cap, "AAA.US", "choice")[0].endswith("1 held by another rule) - no other name to choose from")
    # Codex P2 on #1139: "next in line" is said before any sector is read. A name next in line that the sector limit
    # with holdings would keep out even if it stood first was never a choice
    pair = [qrow(1, "DDD.US", "Technology", 30.0, ""), qrow(2, "AAA.US", "Financials", 28.0, "")]

    def two(lots_rows, **kn):
        return dp.decide(dp.read_qualified(board(qual=pair)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []),
                         read(*lots_rows), 40000.0, 2, K(plan_date=DAY, picks=1, **BOTH, **kn))
    blocked = two([held("HL3.US"), held("HL1.US")], sector_held_max=1)             # a bank is held; the limit is one
    assert syms(blocked) == ["DDD.US"] and waiting(blocked, "AAA.US").startswith("next in line")
    assert (blocked["choice"]["could"], blocked["choice"]["other"]) == (1, 1)
    assert said(blocked, "DDD.US", "choice")[0].endswith("1 held by another rule) - no other name to choose from")
    free = two([held("HL3.US"), held("HL1.US")], sector_held_max=2)                # the limit leaves room for one more
    assert (free["choice"]["could"], free["choice"]["other"]) == (2, 0)
    assert "no other name" not in said(free, "DDD.US", "choice")[0]
    unset = two([held("HL3.US"), held("HL1.US")])                                  # no limit with holdings at all
    assert (unset["choice"]["could"], unset["choice"]["other"]) == (2, 0)
    elsewhere = two([held("HL3.US")], sector_held_max=1)                           # the held name is in another sector
    assert (elsewhere["choice"]["could"], elsewhere["choice"]["other"]) == (2, 0)
    # no pick at all: nothing to label, and the counts are still there for the run log
    none = run(grid(held("AAA.US"), held("BBB.US"), held("CCC.US"), held("DDD.US")), **BOTH)
    assert syms(none) == [] and none["choice"]["could"] == 0 and none["choice"]["held"] == 4
    assert (none["choice"]["cooldown"], none["choice"]["currency"], none["choice"]["other"]) == (0, 1, 1)
    # each count is its own: two inside the cool-down and none held; then one in pence and none in the cool-down
    two = run(grid(held("HL3.US"), sold("AAA.US", 3, "-5"), sold("BBB.US", 9, "7")), **BOTH)["choice"]
    assert (two["held"], two["cooldown"], two["currency"], two["could"]) == (0, 2, 1, 2)
    pence = run(grid(held("HL3.US")), **BOTH)["choice"]
    assert (pence["held"], pence["cooldown"], pence["currency"], pence["could"], pence["other"]) == (0, 0, 1, 4, 1)
    # the rule alone, without the re-entry label
    alone = run(choice="observe")
    assert said(alone, "AAA.US", "choice") == [words] and not said(alone, "AAA.US", "re-entry")
    assert alone["choice"]["mode"] == "observe" and alone["reentry"]["mode"] == "off"


# ----------------------------------------------------------------------------- C2
def test_c2_off_is_the_plan_as_it_was_and_observe_only_labels():
    off, obs = run(), run(**BOTH)
    assert off["choice"]["mode"] == "off" and off["reentry"] == {"mode": "off", "picks": 0, "names": 0}
    for s in syms(off) + syms(off, "pipeline"):
        assert not said(off, s, "choice") and not said(off, s, "re-entry")
    assert not any(c.get("reentry") for c in off["picks"] + off["pipeline"])

    def shape(p):
        return ([(c["symbol"], c["qty"], c["alloc_sar"], c["stop"]) for c in p["picks"]],
                [(c["symbol"], c["waiting"]) for c in p["pipeline"]], p["nav"], p["deployable"], p["per_pick"])
    assert shape(obs) == shape(off)
    for s in syms(obs) + syms(obs, "pipeline"):
        assert [x for x in labels(obs, s) if "choice:" not in x and "re-entry:" not in x] == labels(off, s)
    # a ledger read without the new key decides the same
    lots = dp.read_ledger_lots(BOOK6, DAY, 10)
    bare = {x: v for x, v in lots.items() if x != "sold"}
    args = (dp.read_qualified(board(qual=QUAL6)), dp.read_sources([SRC2]), dp.read_calendar(CAL2, []))
    a, b = dp.decide(*args, lots, 40000.0, 2, K(plan_date=DAY)), dp.decide(*args, bare, 40000.0, 2, K(plan_date=DAY))
    a.pop("ranker"), b.pop("ranker")
    assert a == b
    # and with the label armed, a ledger with no 'sold' key labels nothing and fails nothing
    assert dp.decide(*args, bare, 40000.0, 2, K(plan_date=DAY, **BOTH))["reentry"]["names"] == 0


# ----------------------------------------------------------------------------- W1
def today_rows(b):
    return [r for r in dp.parse_ledger(b.tabs["_Daily_Plan"].values) if r["Plan Date"] == "2026-11-10"]


def test_w1_a_whole_run_says_counts_only(monkeypatch, capsys):
    b0 = book()
    assert dp.main([], book=b0, now=NOW) == 0
    out0 = capsys.readouterr().out
    rows0 = today_rows(b0)
    picks0 = [(r["Symbol"], r["Qty"]) for r in rows0 if r["Kind"] == "PICK"]
    assert picks0 and "choice " not in out0 and "re-entry " not in out0
    assert not any("choice:" in r["Labels"] or "re-entry:" in r["Labels"] for r in rows0)
    # the first pick was held and sold thirty days before, at a loss; a name of the pipeline forty days before
    first = picks0[0][0]
    other = next(r["Symbol"] for r in rows0 if r["Kind"] != "PICK"
                 and not r["Waiting For"].startswith(("already held", "sold ")))
    ledger = Sheet(LOTS[:3] + [list(LOTS[3]) + ["Realized G/L SAR"]] + [list(r) + [""] for r in LOTS[4:]]
                   + [[first, "x", "USD", "Inactive", "2026-09-20", "2026-10-11", "", "-321.5"],
                      [other, "x", "USD", "Inactive", "2026-09-01", "2026-10-01", "", "55"]])
    monkeypatch.setenv("TFB_PLAN_CHOICE", "observe")
    monkeypatch.setenv("TFB_PLAN_REENTRY", "observe")
    b1 = book(_Portfolio_CostBasis=ledger)
    assert dp.main([], book=b1, now=NOW) == 0
    out1 = capsys.readouterr().out
    rows1 = today_rows(b1)
    assert [(r["Symbol"], r["Qty"]) for r in rows1 if r["Kind"] == "PICK"] == picks0
    assert [(r["Symbol"], r["Waiting For"]) for r in rows1 if r["Kind"] != "PICK"] == [
        (r["Symbol"], r["Waiting For"]) for r in rows0 if r["Kind"] != "PICK"]
    n = len(picks0)
    line_c = [x for x in out1.splitlines() if x.startswith("choice observe:")]
    line_r = [x for x in out1.splitlines() if x.startswith("re-entry observe:")]
    assert len(line_c) == 1 and line_c[0].startswith("choice observe: ") and " qualified name(s) could be bought today; " in line_c[0]
    assert line_r == ["re-entry observe: 1 of %d pick(s) were held and sold before; 2 qualified name(s) in all" % n]
    assert "[observe] re-entry: last sold 40 day(s) ago at a gain" in next(r["Labels"] for r in rows1 if r["Symbol"] == other)
    for line in line_c + line_r:
        assert ".US" not in line and ".SR" not in line and ".L" not in line and "321" not in line
    lab = {r["Symbol"]: r["Labels"] for r in rows1 if r["Kind"] == "PICK"}
    assert "[observe] re-entry: last sold 30 day(s) ago at a loss" in lab[first]
    assert all("[observe] choice: " in v and " qualified name(s) could be bought today (" in v for v in lab.values())
    assert sum("re-entry:" in v for v in lab.values()) == 1
    # the counts of the line are the counts of the label
    could, total = line_c[0].split(": ")[1].split(" qualified")[0].split(" of ")
    assert "[observe] choice: %s of %s qualified name(s) could be bought today (" % (could, total) in lab[first]


# ----------------------------------------------------------------------------- K1
def test_k1_knobs_workflow_pin_and_lane(monkeypatch):
    k = dp.knobs()
    assert (k["choice"], k["reentry"]) == ("off", "off")
    for raw, want in ((" Observe ", "observe"), ("observe", "observe"), ("on", "observe"), (" ON ", "observe"),
                      ("off", "off"), ("1", "off"), ("yes", "off"), ("", "off")):   # 'on' means the label
        monkeypatch.setenv("TFB_PLAN_CHOICE", raw)
        monkeypatch.setenv("TFB_PLAN_REENTRY", raw)
        k = dp.knobs()
        assert (k["choice"], k["reentry"]) == (want, want), raw
    monkeypatch.setenv("TFB_PLAN_CHOICE", "observe")
    monkeypatch.setenv("TFB_PLAN_REENTRY", "off")
    assert (dp.knobs()["choice"], dp.knobs()["reentry"]) == ("observe", "off")   # two switches, not one
    assert dp.__version__ >= "1.21.0"                       # 1.22.0 bumped it
    src = (ROOT / "scripts/daily_plan.py").read_text(encoding="utf-8")
    assert "1.21.0 (2026-12-02): HOW MANY NAMES THE PICK WAS CHOSEN FROM, AND WHETHER IT IS A RE-ENTRY" in src
    wf = yaml.safe_load((ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8"))
    env = {}
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            env.update(step.get("env") or {})
    for name in ("TFB_PLAN_CHOICE", "TFB_PLAN_REENTRY"):
        assert env[name] == "${{ vars.%s || 'observe' }}" % name
    manifest = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in manifest
    ci = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1200_lot_at_cost.py \\\n            tests/test_daily_plan_v1210_choice_reentry.py \\\n" in ci
