"""daily_plan 1.31.0 [REBOUND]: a second source of names in a weak or shocked market - the rebound list.

Owner, Mon 7 Dec 2026 15:06 Riyadh (in Arabic): apply every required and proposed update to the live system now,
measure, and correct the live system where it is wrong; no purchase or sale without a review first. At an analyst
upside of 30 % and a risk score under 30 the engine's own list gives the plan almost no name while the market falls.

R1  read_rebound: the list's cut day and its rows, in the list's order; a page with no list is no row
R2  rebound_rows: the re-check on today's price - the fall range, the earnings window, the engine's list, the sector
R3  second_source says why it does not read: off, the state, the deep-fall guard, an old list, no seat
R4  a pick from the list: through decide(), half the size, rank 900 + its place, its first label, its targets
R5  beside the engine's own picks: the cash they took is gone, their sectors are full
R6  a whole run: the page is read after the cut; a page that cannot be read changes nothing; off reads nothing
R7  the knobs, the workflow's default, the version, the pins
"""
from __future__ import annotations

import datetime as dt

import yaml

from scripts import daily_plan as dp
from tests.test_daily_plan import K, NOW, ROOT, Sheet, _env, board, book, lots, qrow  # noqa: F401  (_env: autouse)
from tests.test_daily_plan_v1270_state import CALM, DEEP, FALLING, QUAL3, RISING, SRC3, WEAK

TODAY = dt.date(2026, 11, 10)
HEAD = ["List", "Symbol", "Name", "Sector", "Price USD", "52W high", "Under high %", "Analyst target", "Upside %",
        "Mkt cap B USD", "Engine says", "Next earnings", "Arm E (paper)", "Paper shares", "Paper limit", "Paper stop"]


def prow(n, sym, sector, price, high, target, engine, earn=""):
    return [n, sym, sym + " Inc", sector, "%.2f" % price, "%.2f" % high, "%.1f" % ((1 - price / high) * 100),
            "%.2f" % target, "%.1f" % ((target / price - 1) * 100), "5.0", engine, earn, "", "", "", ""]


def page(cut="2026-11-09", rows=None):
    rows = ROWS if rows is None else rows
    return ([["REBOUND WATCH - US names 20-50 % under their 52-week high that analysts still see 25 % or more above"],
             ["Cut %s 07:20 Riyadh (for the US session of %s) | rebound_watch 1.0.1 | Arm E of the Paper_Book" % (cut, cut)],
             ["Funnel: 5000 read | on the list %d" % len(rows)], ["Earnings check: checked"], [], HEAD] + rows + [[], ["How to read: ..."]])


ROWS = [prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL", "2026-12-20"),
        prow(2, "FALB.US", "Energy", 20, 30, 27, "REDUCE", "2026-11-14"),        # earnings in 4 days
        prow(3, "FALC.US", "Health Care", 40, 60, 50, "HOLD", "2027-01-15"),     # upside +25 %: under the plan's 30
        prow(4, "FALD.US", "Industrials", 70, 100, 98, "SELL", "2027-01-20"),    # 85 today: 15 % under its high
        prow(5, "LOW1.US", "Technology", 50, 80, 70, "BUY", "2027-01-25"),       # on the engine's list
        prow(6, "FALF.US", "Utilities", 10, 15, 14, "HOLD")]                     # past the first five; no earnings date
SRC = SRC3 + [["FALA.US", "", "USD", "Technology", "30", "", "55", "45"],
              ["FALB.US", "", "USD", "Energy", "20", "", "60", "27"],
              ["FALC.US", "", "USD", "Health Care", "40", "", "48", "50"],
              ["FALD.US", "", "USD", "Industrials", "85", "", "52", "98"],
              ["FALF.US", "", "USD", "Utilities", "10", "", "44", "14"]]


def setup(regime, qual=QUAL3, cash=33125.0, mps=1, **over):
    """The engine's cut under `regime`, and what second_source needs to add to it."""
    k = K(**over)
    k["state"] = dp.state_rule(regime, "enforce", ["USD"])
    sources = dp.read_sources([SRC])
    plan = dp.decide(dp.read_qualified(board(qual=qual)), sources, {}, lots(), cash, mps, k)
    return plan, sources, k


def add(plan, sources, k, reb=None, cash=33125.0, mps=1, stops=None):
    return dp.second_source(plan, dp.read_rebound(page()) if reb is None else reb, sources, {}, lots(), cash, mps, k,
                            TODAY, stops)


def syms(p):
    return [c["symbol"] for c in p["picks"]]


def on(monkeypatch, upside="30"):
    monkeypatch.setenv("TFB_PLAN_REBOUND", "on")
    monkeypatch.setenv("TFB_PLAN_EVIDENCE", "on")
    monkeypatch.setenv("TFB_PLAN_EV_UPSIDE_MIN", upside)


# ----------------------------------------------------------------------------- R1
def test_r1_the_page_is_read_as_a_cut_day_and_rows():
    reb = dp.read_rebound(page())
    assert reb["cut"] == dt.date(2026, 11, 9)
    assert [(r["list"], r["symbol"], r["sector"], r["high52"], r["engine"]) for r in reb["rows"]][:2] == [
        (1, "FALA.US", "Technology", 50.0, "SELL"), (2, "FALB.US", "Energy", 30.0, "REDUCE")]
    assert [r["earn"] for r in reb["rows"]][:2] == [dt.date(2026, 12, 20), dt.date(2026, 11, 14)]
    assert reb["rows"][5]["earn"] is None
    assert len(reb["rows"]) == 6                                                # the list ends at the first blank row
    none = dp.read_rebound(page(rows=[["No name passed every check today."]]))
    assert none == {"cut": dt.date(2026, 11, 9), "rows": []}
    assert dp.read_rebound([]) == {"cut": None, "rows": []}
    assert dp.read_rebound([["REBOUND WATCH"], ["Rebound Watch is switched off"]]) == {"cut": None, "rows": []}


# ----------------------------------------------------------------------------- R2
def test_r2_the_recheck_on_todays_price():
    k, sources = K(), dp.read_sources([SRC])
    rows, left = dp.rebound_rows(dp.read_rebound(page()), sources, TODAY, k, ["LOW1.US"], {}, 1)
    assert [(r["rank"], r["symbol"], r["selected"], r["roi12"]) for r in rows] == [
        (901, "FALA.US", True, None), (903, "FALC.US", True, None)]
    assert rows[0]["rebound"] == {"list": 1, "under": 40.0, "engine": "SELL", "earn": dt.date(2026, 12, 20),
                                  "earn_last": None}
    assert left == {"earnings inside the window": 1, "no longer 20-50% under its high": 1, "on the engine's list": 1}
    # the day's picks fill Technology: the list's Technology name waits for the sector cap
    rows, left = dp.rebound_rows(dp.read_rebound(page()), sources, TODAY, k, [], {dp.sector_key("Technology"): 1}, 1)
    assert [r["symbol"] for r in rows] == ["FALC.US"] and left["sector cap"] == 2        # FALA.US and LOW1.US
    # a name with no price today, and the count of names read
    bare = dp.read_sources([SRC[:1]])
    assert dp.rebound_rows(dp.read_rebound(page()), bare, TODAY, k, [], {}, 1) == (
        [], {"no price today or no 52-week high": 5})
    k["rebound_top"] = 1
    assert [r["symbol"] for r in dp.rebound_rows(dp.read_rebound(page()), sources, TODAY, k, [], {}, 1)[0]] == ["FALA.US"]
    # a name whose next earnings date the list does not carry - none, or a day that has passed - is not bought:
    # its window cannot be checked. TFB_PLAN_REBOUND_NEED_EARN=off lets it through, said on the pick
    for earn in ("", "2026-11-01"):
        bare_row = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL", earn)]))
        assert dp.rebound_rows(bare_row, sources, TODAY, K(), [], {}, 1) == ([], {"no earnings date ahead on the list": 1})
        assert [r["symbol"] for r in dp.rebound_rows(bare_row, sources, TODAY, K(rebound_need_earn=False), [], {}, 1)[0]
                ] == ["FALA.US"]


# ----------------------------------------------------------------------------- R3
def test_r3_it_says_why_it_does_not_read(monkeypatch):
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])                           # off: the code's default
    before = syms(plan)
    off = add(plan, sources, k)
    assert (off["mode"], off["picked"], off["line"]) == ("off", 0, "rebound source off: not read - switched off")
    assert syms(plan) == before and "second_source" not in plan
    on(monkeypatch)
    for regime, why in ((CALM, "the US market reads calm: the list is bought only while it is weak or in a shock"),
                        (DEEP, "the deep-fall guard holds every new US buy")):
        plan, sources, k = setup(regime, qual=QUAL3[1:])
        got = add(plan, sources, k)
        assert got["line"] == "rebound source on: not read - " + why and got["picked"] == 0, regime["label"]
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])
    k["state"] = dp.state_rule(FALLING, "observe", ["USD"])                     # the state rule only observed
    assert add(plan, sources, k)["why"] == "the state rule is not enforced or the market's state was not read"
    k["state"] = dp.state_rule({"ok": False, "why": "URLError"}, "enforce", ["USD"])
    assert add(plan, sources, k)["why"] == "the state rule is not enforced or the market's state was not read"
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])
    assert add(plan, sources, k, reb=dp.read_rebound(page(cut="2026-11-05")))["why"] == (
        "the list is 5 day(s) old (limit 4 day(s))")
    assert add(plan, sources, k, reb=dp.read_rebound(page(cut="2026-11-11")))["why"] == (
        "the list is -1 day(s) old (limit 4 day(s))")
    assert add(plan, sources, k, reb={"cut": None, "rows": []})["why"] == "the list carries no cut date (limit 4 day(s))"
    assert add(plan, sources, k, reb={"cut": None, "rows": [], "why": "the tab was not read"})["why"] == (
        "the tab was not read")
    assert add(plan, sources, k, reb=dp.read_rebound(page(rows=[])))["why"] == "the list is empty"
    assert plan["picks"] == []
    # a falling shock buys one name a cut: the engine's own pick holds the seat
    plan, sources, k = setup(FALLING)
    assert syms(plan) == ["LOW1.US"]
    assert add(plan, sources, k)["line"] == "rebound source on: not read - the plan's own pick(s) hold the day's seat(s)"
    assert syms(plan) == ["LOW1.US"]


# ----------------------------------------------------------------------------- R4
def test_r4_a_pick_from_the_list_goes_through_the_plans_rules(monkeypatch):
    on(monkeypatch)
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])                           # risk 35 and 45: no engine pick at 30
    assert plan["picks"] == [] and len(plan["pipeline"]) == 2
    got = add(plan, sources, k)
    assert got["line"] == ("rebound source on: 5 name(s) read, 3 through the re-check, 1 bought | left out: 1 earnings "
                           "inside the window; 1 evidence rule not met; 1 next in line; 1 no longer 20-50% under its "
                           "high")
    assert (got["read"], got["tried"], got["picked"]) == (5, 3, 1)
    assert len(plan["pipeline"]) == 2                                           # the list's waiting names are not written
    p = plan["picks"][0]
    assert (p["symbol"], p["rank"], p["entry"], p["ccy"], p["sector"]) == ("FALA.US", 901, 30.0, "USD", "Technology")
    assert p["labels"][0] == ("SECOND SOURCE - the rebound list of 2026-11-09, place 1: 40.0% under its 52-week high; "
                              "the engine's own call on it is SELL; next earnings 2026-12-20. 50% of the usual size. "
                              "Review it before any order")
    assert "evidence rule PASS (risk 55.0, analyst upside +50%)" in p["labels"]       # the risk limit alone is lifted
    assert ("state rule: the second source (the rebound list) buys 50% of the usual size, 1 name(s) a cut; the list's "
            "own screen stands in for the risk limit") in p["labels"]
    assert "targets from the analyst target (+50%)" in p["labels"]
    assert (p["tp1"], p["tp2"]) == (37.5, 45.0) and p["stop"] == 27.6           # TFB_PLAN_STOP_PCT 8 %: no stop read
    # half the size the plan gives the same name on the engine's list
    usual = dp.decide(dp.read_qualified(board(qual=[qrow(1, "FALA.US", "Technology", 30, "")])), sources, {}, lots(),
                      33125.0, 1, K(ev_mode="off"))["picks"][0]
    assert (usual["qty"], p["qty"]) == (99, 49) and dp.ticket_fault(p["qty"], p["zone_low"], p["zone_high"], p["stop"]) == ""
    assert plan["second_source"] == {"mode": "on", "picked": 1, "tried": 3}
    # the Exit Plan's stop, when the cut reads it, sizes and tickets the name as it does every other
    plan, sources, k = setup(FALLING, qual=QUAL3[1:], stop_match="on", stop_by={})
    seen = []

    def stops(rows):
        seen.extend(r["symbol"] for r in rows)
        return {"FALA.US": {"init": 3.0, "lo": 8.0, "hi": 12.0, "wide": False, "atr": 1.2, "pct": 12.0, "read": True}}

    add(plan, sources, k, stops=stops)
    q = plan["picks"][0]
    assert seen == ["FALA.US", "FALC.US", "LOW1.US"]                            # the names through the re-check
    assert q["stop"] == 26.4 and q["qty"] < p["qty"]                            # 12 % under the entry: a smaller size
    assert any(x.startswith("stop 12.0% under the entry: the Exit Plan's first stop") for x in q["labels"])

    def broken(rows):
        raise RuntimeError("bars")

    plan, sources, k = setup(FALLING, qual=QUAL3[1:])
    assert add(plan, sources, k, stops=broken)["picked"] == 1                   # a read that fails is the default stop
    # a size knob under the state's cut is the smaller of the two; over it, the state's cut stands
    for pct, want in ((25, 24), (80, 49)):
        plan, sources, k = setup(FALLING, qual=QUAL3[1:], rebound_size_pct=pct)
        add(plan, sources, k)
        assert plan["picks"][0]["qty"] == want, pct
    # a name that reported lately has no next date yet: its last report, 60 days old or less, clears it
    lately = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL", "reported 2026-11-03")]))
    assert (lately["rows"][0]["earn"], lately["rows"][0]["earn_last"]) == (None, dt.date(2026, 11, 3))
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])
    assert add(plan, sources, k, reb=lately)["picked"] == 1
    assert "; last reported 2026-11-03. 50% of the usual size" in plan["picks"][0]["labels"][0]
    for cell_, days in (("reported 2026-09-01", 60), ("reported 2026-11-03", 5), ("reported 2026-11-12", 60)):
        stale = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL", cell_)]))
        plan, sources, k = setup(FALLING, qual=QUAL3[1:], rebound_earn_clear_d=days)
        assert add(plan, sources, k, reb=stale)["left"] == {"no earnings date ahead on the list": 1}, cell_
    # with the earnings rule off, a name with no date on the list is bought, and its first label says so
    nodate = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL")]))
    plan, sources, k = setup(FALLING, qual=QUAL3[1:])
    assert add(plan, sources, k, reb=nodate)["left"] == {"no earnings date ahead on the list": 1} and plan["picks"] == []
    plan, sources, k = setup(FALLING, qual=QUAL3[1:], rebound_need_earn=False)
    add(plan, sources, k, reb=nodate)
    assert "no earnings date on the list" in plan["picks"][0]["labels"][0]
    # every other rule holds a list name as it holds an engine name: the regime rule's block list
    plan, sources, k = setup(WEAK, qual=QUAL3[1:])
    k["regime"] = dp.regime_rule(WEAK, "enforce", ["weak"], ["USD"])
    got = add(plan, sources, k)
    assert got["picked"] == 0 and plan["picks"] == [] and got["left"]["US market is WEAK as of 2026-12-04"] == 2


# ----------------------------------------------------------------------------- R5
def test_r4_the_forecast_cap_is_the_main_lists_rule_alone(monkeypatch):
    """1.40.3 [CAP-BLANK]: a name of the rebound list has no figure of the main page, and its source row now says one; its cap stays off."""
    on(monkeypatch)
    k = K(roi_cap="on")
    k["state"] = dp.state_rule(FALLING, "enforce", ["USD"])
    head = SRC[0] + ["Forecast Price 12M"]
    grid = [head] + [r + [""] * (len(SRC[0]) - len(r)) + [str(float(r[4]) * 1.4)] for r in SRC[1:]]
    sources = dp.read_sources([grid])
    assert dp.cap_reading({}, sources["FALA.US"], 34)["roi12"] == 40.0
    main = [dict(q, roi12=None, roi12_cell="") for q in dp.read_qualified(board(qual=QUAL3))]
    plan = dp.decide(main, sources, {}, lots(), 33125.0, 1, k)
    waits = {c["symbol"]: c["waiting"] for c in plan["pipeline"]}
    assert plan["picks"] == [] and waits["LOW1.US"].startswith("12-month forecast 40.0% is at the cap (34%+)")       # the others fail another rule first
    out = add(plan, sources, k)
    assert out["picked"] and syms(plan) == ["FALA.US"] and not any("at the cap" in x for x in plan["picks"][0]["labels"])


def test_r5_beside_the_engines_own_picks(monkeypatch):
    on(monkeypatch)
    plan, sources, k = setup(RISING)                                            # a rising shock: the usual count
    assert syms(plan) == ["LOW1.US", "MID1.US"]                                 # Technology and Energy (risk limit 40)
    got = add(plan, sources, k)
    assert got["picked"] == 0 and got["left"]["sector cap"] == 1                # the list's Technology name
    assert got["left"]["evidence rule not met"] == 1                            # +25 %: under the plan's 30
    monkeypatch.setenv("TFB_PLAN_EV_UPSIDE_MIN", "25")
    # the second pass spends what the first left: after the engine's two picks and the cash floor, no ticket is left
    plan, sources, k = setup(RISING)
    got = add(plan, sources, k)
    assert syms(plan) == ["LOW1.US", "MID1.US"] and got["left"]["cash"] == 1
    # with the cash for it, the list's name is the third pick
    plan, sources, k = setup(RISING, cash=60000.0)
    got = add(plan, sources, k, cash=60000.0)
    assert syms(plan) == ["LOW1.US", "MID1.US", "FALC.US"] and got["picked"] == 1
    third = plan["picks"][2]
    assert third["rank"] == 903 and third["labels"][0].startswith("SECOND SOURCE - the rebound list of 2026-11-09, place 3")
    assert "next earnings 2027-01-15" in third["labels"][0]
    # two names a cut when the knob says so, one a sector
    plan, sources, k = setup(RISING, qual=[], cash=60000.0, rebound_picks=2)
    add(plan, sources, k, cash=60000.0)
    assert syms(plan) == ["FALA.US", "FALC.US"]
    # the day's sector cap counts both passes (Codex P2 on #1206): a cap of two, one Technology pick of the engine's,
    # two Technology names on the list - one is bought, the other waits for the cap
    tech = dp.read_rebound(page(rows=[prow(1, "FALA.US", "Technology", 30, 50, 45, "SELL", "2026-12-20"),
                                      prow(2, "FALT.US", "Technology", 30, 50, 45, "SELL", "2026-12-20")]))
    src2 = SRC + [["FALT.US", "", "USD", "Technology", "30", "", "50", "45"]]
    k = K(rebound_picks=2, sector_held_max=3)
    k["state"] = dp.state_rule(RISING, "enforce", ["USD"])
    sources = dp.read_sources([src2])
    plan = dp.decide(dp.read_qualified(board(qual=QUAL3[:1])), sources, {}, lots(), 90000.0, 2, k)
    assert syms(plan) == ["LOW1.US"]
    got = dp.second_source(plan, tech, sources, {}, lots(), 90000.0, 2, k, TODAY)
    assert syms(plan) == ["LOW1.US", "FALA.US"] and got["left"] == {"sector cap": 1}
    # the group cap reads the first pass's buy (Codex P2 on #1206): with the cap enforced, a list name of the same
    # group waits when the two buys together would pass the limit
    k = K(rebound_picks=1, group_cap="on", group_max=15.0, group_map=dp.group_map("LOW1.US=chips;FALC.US=chips"))
    k["state"] = dp.state_rule(RISING, "enforce", ["USD"])
    one = dp.read_rebound(page(rows=[prow(1, "FALC.US", "Health Care", 40, 60, 60, "HOLD", "2027-01-15")]))
    src3 = SRC[:-3] + [["FALC.US", "", "USD", "Health Care", "40", "", "48", "60"]]
    sources = dp.read_sources([src3])
    plan = dp.decide(dp.read_qualified(board(qual=QUAL3[:1])), sources, {}, lots(), 90000.0, 2, k)
    assert syms(plan) == ["LOW1.US"] and plan["picks"][0]["group"] == "chips"
    got = dp.second_source(plan, one, sources, {}, lots(), 90000.0, 2, k, TODAY)
    assert syms(plan) == ["LOW1.US"] and got["picked"] == 0 and got["left"] == {"group cap": 1}    # 12.4 % + 6.2 %
    k["group_max"] = 30.0
    plan = dp.decide(dp.read_qualified(board(qual=QUAL3[:1])), sources, {}, lots(), 90000.0, 2, k)
    assert dp.second_source(plan, one, sources, {}, lots(), 90000.0, 2, k, TODAY)["picked"] == 1   # under the limit


# ----------------------------------------------------------------------------- R6
def test_r6_a_whole_run(monkeypatch, capsys):
    assert dp.main([], book=book(Global_Markets=Sheet(SRC), Rebound_Watch=Sheet(page())), now=NOW, regime=FALLING) == 0
    assert "rebound source" not in capsys.readouterr().out                      # off: no read, no line
    on(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_STATE", "enforce")
    b = book(Top_10_Investments=Sheet(board(qual=QUAL3[1:])), Global_Markets=Sheet(SRC), Rebound_Watch=Sheet(page()))
    assert dp.main([], book=b, now=NOW, regime=FALLING) == 0
    out = capsys.readouterr().out
    assert "rebound source on: 5 name(s) read, 3 through the re-check, 1 bought" in out
    assert "| rebound list: on" in out
    assert not any("FAL" in ln for ln in out.splitlines() if ln.startswith("rebound source"))   # counts, no symbol
    led = [r for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"]
    assert [(r[5], r[6]) for r in led] == [(901, "FALA.US")] and led[0][22].startswith("SECOND SOURCE - the rebound list")
    assert sum(1 for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PIPELINE") == 2      # the engine's names only
    # a page that is not there: said, and the cut goes on
    b = book(Top_10_Investments=Sheet(board(qual=QUAL3[1:])), Global_Markets=Sheet(SRC))
    assert dp.main([], book=b, now=NOW, regime=FALLING) == 0
    out = capsys.readouterr().out
    assert "rebound source on: not read - the list carries no cut date (limit 4 day(s))" in out
    assert [r for r in b.tabs["_Daily_Plan"].values[1:] if r[4] == "PICK"] == []
    # a fault inside the second source never costs the engine's own plan
    def boom(*a, **kw):
        raise KeyError("x")

    monkeypatch.setattr(dp, "second_source", boom)
    b = book(Top_10_Investments=Sheet(board(qual=QUAL3[1:])), Global_Markets=Sheet(SRC), Rebound_Watch=Sheet(page()))
    assert dp.main([], book=b, now=NOW, regime=FALLING) == 0
    out = capsys.readouterr().out
    assert "rebound source on: failed (KeyError) - the plan is cut without it" in out and "CUT 2026-11-10" in out


# ----------------------------------------------------------------------------- R7
def test_r7_knobs_workflow_and_pins(monkeypatch):
    k = dp.knobs()
    assert (k["rebound"], k["rebound_top"], k["rebound_picks"], k["rebound_size_pct"], k["rebound_max_age_d"],
            k["rebound_fall_min"], k["rebound_fall_max"], k["rebound_need_earn"], k["rebound_earn_clear_d"]) == (
        "off", 5, 1, 50, 4, 20, 50, True, 60)
    monkeypatch.setenv("TFB_PLAN_REBOUND_NEED_EARN", "off")
    assert dp.knobs()["rebound_need_earn"] is False
    for word, want in (("on", "on"), (" ON ", "on"), ("observe", "off"), ("1", "off"), ("", "off")):
        monkeypatch.setenv("TFB_PLAN_REBOUND", word)
        assert dp.rebound_mode() == want, word
    assert dp.rules_line({"rebound": "on"}, 1).endswith("| rebound list: on")
    assert "rebound" not in dp.rules_line({}, 1)
    raw = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    env = [s for s in yaml.safe_load(raw)["jobs"]["daily_plan"]["steps"] if "daily_plan.py" in str(s.get("run", ""))][0]["env"]
    assert env["TFB_PLAN_REBOUND"] == "${{ vars.TFB_PLAN_REBOUND || 'on' }}"
    assert env["TFB_PLAN_REBOUND_NEED_EARN"] == "${{ vars.TFB_PLAN_REBOUND_NEED_EARN || 'on' }}"
    assert "# VERSION 1.28.0 (2026-12-07)" in raw
    assert dp.__version__ in ("1.31.0", "1.32.0", "1.33.0", "1.34.0", "1.35.0", "1.35.1", "1.35.2", "1.36.0", "1.36.1", "1.37.0", "1.38.0", "1.39.0", "1.40.0", "1.40.1", "1.40.2", "1.40.3", "1.40.4") and "1.31.0 (2026-12-07): A SECOND SOURCE OF NAMES" in (dp.__doc__ or "")
    assert '("daily_plan", "%s", "daily plan")' % dp.__version__ in (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert "tests/test_daily_plan_v1310_rebound.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
