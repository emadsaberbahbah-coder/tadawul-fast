"""scripts/decision_receipt.py 1.0.0: one decision a session, sealed before the open, never written twice, never filled in later.
Invented symbols only.

  D1 when a receipt is due: the hours before the open of a session of the calendar, half days and closed days included
  D2 what it says: each source by itself, the plan's rows word for word, the holdings, the settings, the files, the registry
  D3 economic or technical: each fault of the evidence alone makes the day technical; an empty cut is a decision
  D4 the six words: PASS only on evidence; missing evidence is UNKNOWN; the broker compared both ways
  D5 one seal a session: repeated runs, a write cut short at every step, a late clock, a burnt or a running job, a second writer
  D6 a technical receipt yields to a whole one; a body without a seal, a damaged body or a late seal does not count
  D7 the public log names no symbol and no amount; off writes nothing
  D8 the action plan leaves the run; the workflow gives every setting with its own expression; pins and CI
"""
from __future__ import annotations

import copy
import datetime as dt
import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from scripts import daily_plan as dp
from scripts import decision_receipt as R
from scripts import plan_publication as pp
from tests.test_plan_publication import RAN, div_said
from tests.test_tap_v1170_plan_caution import DAY, HDR, OPEN, book, capture, lrow  # noqa: F401
from tests.test_today_action_plan import NOW as TAP_NOW, _env  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
DAY1 = dt.date(2027, 1, 4)
NOW = dt.datetime(2027, 1, 4, 13, 0, tzinfo=UTC)                         # 08:00 New York, 90 minutes before the open
OPENS = dt.datetime(2027, 1, 4, 14, 30, tzinfo=UTC)


def row(sym="QQA.US", kind="PICK", status="OPEN", labels="", **kw):
    pick = kind == "PICK"
    base = {"Plan Date": "2027-01-04", "Cut At (Riyadh)": "2027-01-04 11:20", "Source Render": "2027-01-04 10:50", "Cut Quality": "VERIFIED", "Kind": kind, "Rank": 1,
            "Symbol": sym, "Status": status, "Labels": labels, "Waiting For": "" if pick else "the risk limit"}
    base.update({"Qty": 20, "Entry": 50.0, "Zone Low": 48.5, "Zone High": 50.5, "Stop": 46.0} if pick else {})
    return dict(dict.fromkeys(dp.LEDGER_HEADERS_1350, ""), **dict(base, **kw))


def grid_of(rows):
    return [list(dp.LEDGER_HEADERS_1350)] + [[r[h] for h in dp.LEDGER_HEADERS_1350] for r in rows]


TABLES = {t: {"missing": [], "rows": 3, "unnamed": 0, "whole": True} for t in pp.TABLES}
WHOLE = {"titles": 1, "declared": 2, "header": True, "read": 2, "whole": True}
CLEARED = {"state": "CLEAR", "eligible": True, "failed": False, "needed": True, "answer": "answered", "days": [], "on": "2027-01-04", "within": 10}      # daily_plan 1.40.0
CAL_PAGE = [["Symbol", "Next Earnings Date"], ["QQA.US", "2027-02-10"]]       # the calendar as the cut read it, and the record of the run that wrote it
CAL_RUN = pp.read_producer(pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, dt.datetime(2027, 1, 3, 12, 17, tzinfo=UTC), CAL_PAGE,
                                              {"harvest": {"at": "2027-01-03 15:16", "pages": {"Top_10_Investments": 2}, "symbols": 2, "keys": "ab" * 32, "reports": True, "dividends": div_said("%s.US" % x for x in ("QQA", "QQB", "QQF", "QQZ"))}, "attempt": RAN}), "calendar_sync")
BEGUN = pp.read_attempt(pp.attempt_cells(dt.datetime(2027, 1, 3, 12, 16, tzinfo=UTC), None, RAN))      # the mark of that run (plan_publication 1.1.2)
EVIDENCE = {"forecast_record": {"mode": "enforce", "profit_test": True, "required": {"primary": True, "rebound_list": True}, "read": True, "whole": True, "why": "", "faults": [],
                                "built": "2027-01-04T00:28:00Z", "through": "2026-12-31", "sha256": "cd" * 32, "rows": 8, "markets": 1, "applied": {}},
            "calendar": {"said": True, "rows": 3, "failed": 0, "newest": "2027-01-03 15:16", "page": "Top_10_Investments", "page_sha256": pp.page_sha(CAL_PAGE, "calendar_sync"),
                         "producer": dict(CAL_RUN, begun=BEGUN), "begun": BEGUN, "earn_days": 7, "complete": True, "complete_why": ""},      # 1.0.2: what the rules of the cut rested on - and whose work the calendar page was
            "retention": {"session": "2026-12-31", "class": "rehearsal", "source": "primary", "receipt_id": None, "sha256": None,      # and which picks it kept, by what:
                          "why": "the session before left no proved decision", "rights": {}, "names": {}, "dropped": {}, "ledger_differs": []}}      # 4 Jan 2027 follows the session of 31 Dec


def record(rows, cut=None, status=None, no_cut=False, **top):
    """The plan's record of a day that was cut at 11:20 Riyadh and looked at last at 15:40."""
    grid = grid_of(rows)
    mine = pp.day_rows(grid, "2027-01-04")
    names = {r["Symbol"]: {"quote_at": "2027-01-04T07:55:00Z", "earn_days": 40, "exdiv_days": None, "price": 50.0} for r in rows}
    made = dict({"sources": {"primary": dict(WHOLE), "rebound_list": {"mode": "on", "whole": True, "why": ""}}, "original": pp.original(pp.head_of(grid), mine),
                 "sizing": {"names": copy.deepcopy(names), "quote_max_h": 96, "cash": {"from": "IBKR capture", "sar": 1000.0, "capture_as_of": "2027-01-04T07:00:00Z", "snapshot_day": None}},
                 "state": "cut" if rows else "empty", "at": "2027-01-04T08:20:00Z", "cut_at": "2027-01-04 11:20", "render": "2027-01-04 10:50", "quality": "VERIFIED",
                 "commit": "c0ffee", "settings": {"TFB_PLAN_PICKS": "3"}, "files": pp.files(ROOT), "render_at": "2027-01-04 10:50:07", "tables": TABLES,
                 "evidence": copy.deepcopy(EVIDENCE)}, **(cut or {}))
    chain, kept = [], []                                                     # the day's earlier empty cuts, each with the looks up to its own
    for e in [*top.get("earlier", []), *([top["stood"]] if top.get("stood") else [])]:
        chain = [*chain, *e["looks"]]
        kept.append(dict(e, looks=list(chain)))
    if kept:
        top = dict(top, **({"stood": kept[-1], "earlier": kept[:-1]} if top.get("stood") else {"earlier": kept}))
        if "at" not in (cut or {}):
            made["at"] = "2027-01-04T12:30:00Z"
    look = {"at": (status or {}).get("at", "2027-01-04T12:40:00Z"), "made": True, "tables_fault": "", "settings_sha256": pp._sha(made["settings"]), "files_sha256": pp._sha(made["files"])}
    return dict({"format": "1", "plan_date": "2027-01-04", "cut": None if no_cut else made, "earlier": [], "stood": None, "broken": "", "looks": [*chain, look],
                 "transitions": [{"row": n, "symbol": x["Symbol"], "from": "", "to": x["Status"], "at": look["at"], "price": 50.0, "quote_at": "2027-01-04T12:39:00Z"} for n, x in enumerate(rows) if x["Status"]],
                 "status": dict({"at": "2027-01-04T12:40:00Z", "rows": len(rows), "rows_sha256": pp.digest(mine), "names": names, "board": dict(WHOLE), "made": True}, **(status or {}))}, **top)


def publication(rows, **kw):
    return pp.cells(record(rows, **kw))


def later(rows, was=None, at="2027-01-04T12:50:00Z", **kw):
    """The plan's record one look after record(was): the same cut and the same first look, and what the plan says of the rows now."""
    was = [dict(r, Status="OPEN", **{"Status Reason": ""}) if r["Kind"] == "PICK" else r for r in rows] if was is None else was
    old, grid = record(was, **kw), grid_of(rows)
    more = [{"row": n, "symbol": x["Symbol"], "from": y["Status"], "to": x["Status"], "at": at, "price": 45.0, "quote_at": "2027-01-04T12:45:00Z"}
            for n, (y, x) in enumerate(zip(was, rows)) if y["Status"] != x["Status"]]
    old["status"]["made"] = False
    return pp.cells(dict(old, looks=[*old["looks"], dict(old["looks"][0], at=at, made=False)], transitions=[*old["transitions"], *more],
                         status=dict(old["status"], at=at, rows_sha256=pp.digest(pp.day_rows(grid, "2027-01-04")))))


EXIT_PAGE = [["EXIT PLAN"], ["Symbol", "Qty"], ["QQH.US", "10"]]
CAPTURE = {"ok": True, "as_of": "2027-01-04T12:30:00+00:00", "positions": {"QQH.US": 10.0}, "stops": {"QQH.US": [[9.0, 10.0]]}, "limits": {}, "buys": {}, "stops_unsure": {},
           "unread": [], "sha256": "ab" * 32}


def holding(**kw):
    return dict({"symbol": "QQH.US", "action": "HOLD", "qty": 10.0, "stop": 9.0, "broker_stop": 9.0, "broker_cover": 10.0, "broker_qty": 10.0,
                 "at_broker": True}, **kw)


def run(rows=None, holdings=None, capture=None, pub=None, **d):
    data = dict({"missing": [], "ages": {"Daily_Plan": 0.2, "Exit_Plan": 0.4}, "broker": {"used": True, "at": "2027-01-04 15:00", "unread": []},
                 "holdings": [holding()] if holdings is None else holdings, "picks": [{"symbol": "QQA.US", "placed": []}], "paper": True,
                 "final": [{"symbol": "QQA.US", "decision": "WATCH", "do": "PAPER BUY"}, {"symbol": "QQH.US", "decision": "SELL HALF", "do": "Sell half", "qty": 4}],
                 "agree": [{"symbol": "QQA.US", "reading": "AGREE"}], "news": {"read": True, "verdict": "GO"}}, **d)
    rows = [row(), row("QQP.US", "PIPELINE", "")] if rows is None else rows
    return {"at": NOW.isoformat(), "d": data, "ledger_grid": grid_of(rows), "producers": {"exit_plan": pp.producer_record("exit_plan", {"TFB_EXIT_A": "1"}, ROOT, NOW - dt.timedelta(minutes=20), EXIT_PAGE)},
            "exit_page_sha256": pp.page_sha(EXIT_PAGE, "exit_plan"), "publication": publication(rows) if pub is None else pub,
            "capture": dict(CAPTURE, **(capture or {}))}


def receipt(r=None, **env):
    return R.build(run() if r is None else r, DAY1, NOW, dict({"GITHUB_SHA": "c0ffee"}, **env))


GONE = [row(status="INVALIDATED", **{"Status Reason": "at the stop"}), row("QQP.US", "PIPELINE", "")]


def gone(rows=None, **kw):
    """The run that finds the pick withdrawn at the look after the sealed one."""
    rows = GONE if rows is None else rows
    return receipt(run(rows, pub=later(rows, **kw)))


def said(s, day="2027-01-04", rehearsal=True):
    """The session's decision without the parts it was put together from."""
    got = R.decision_of(s.data, day, rehearsal)
    return got and {k: v for k, v in got.items() if k != "parts"}


def of_record(r=None):
    """The same receipt as it would be under a frozen registry."""
    return dict(receipt(r), **{"class": "of record", "rehearsal_because": []})


class Store:
    """BigQuery as the receipt sees it: rows, a clock of its own, and job names taken once. `cut` stops at a step."""

    def __init__(self, now=NOW, cut=None, clock=None):
        self.data, self.names, self.now, self.cut, self.clock, self.step = [], {}, now, cut, clock or {}, 0

    def _step(self, what):
        self.step += 1
        self.now = self.clock.get(self.step, self.now)
        if self.cut == (self.step, "before"):
            raise ConnectionError(what)

    def add(self, r, job_id):
        self._step("add")
        if job_id in self.names:
            return False
        lost = self.cut == (self.step, "lost")
        self.names[job_id] = "failed" if lost else "done"
        if not lost:
            self.data.append(copy.deepcopy(dict(r, written_at=dt.datetime.strptime(r["written_at"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC))))
        if self.cut in ((self.step, "after"), (self.step, "lost")):
            raise ConnectionError("no answer after the add")
        return True

    def job(self, job_id):
        return self.names.get(job_id, "unknown")

    def rows(self, day):
        self._step("rows")
        return [copy.deepcopy(r) for r in self.data if r["session"] == day], self.now, "job-%d" % self.step

    def kinds(self):
        return [r["row_kind"] for r in self.data]

    def seals(self):
        return [r for r in self.data if r["row_kind"] == "seal"]


# ---------------------------------------------------------------- D1
@pytest.mark.parametrize("at,said", [
    ("2027-01-04T10:30:00", DAY1), ("2027-01-04T14:29:59", DAY1), ("2027-01-04T14:30:00", "has begun"), ("2027-01-04T10:29:59", "more than 4 hours"),
    ("2027-01-01T13:00:00", "no US session"), ("2027-01-03T13:00:00", "no US session"), ("2026-12-25T13:00:00", "no US session"),
    ("2026-12-24T13:00:00", dt.date(2026, 12, 24)), ("2027-07-06T13:29:00", dt.date(2027, 7, 6)), ("2027-07-06T13:30:00", "has begun"),
    ("2028-01-03T13:00:00", "calendar ends")])
def test_d1_when_a_receipt_is_due(at, said):
    day, why = R.due(dt.datetime.fromisoformat(at).replace(tzinfo=UTC))
    assert (day == said and why == "") if isinstance(said, dt.date) else (day is None and said in why)


# ---------------------------------------------------------------- D2
def test_d2_each_source_by_itself_and_every_row_word_for_word():
    second = row("QQS.US", labels="SKILL-UNPROVEN · SECOND SOURCE - the rebound list of 2027-01-03, place 1")      # 1.0.5: a name of its own - two lists that buy one security decide nothing (test_a11)
    rows = [row(), row("QQB.US", status="INVALIDATED", **{"Status Reason": "at the stop"}), row("QQP.US", "PIPELINE", ""), second]
    got = receipt(run(rows))
    p, b = got["sources"]["primary"], got["sources"]["rebound_list"]
    assert got["kind"] == "economic" and [(x["symbol"], x["decision"]) for x in p["decisions"]] == [("QQA.US", "BUY"), ("QQB.US", "NO BUY"), ("QQP.US", "NO BUY")]
    assert [x["symbol"] for x in b["decisions"]] == ["QQS.US"] and b["day"] == p["day"] == "BUY" and p["bought"] == 1
    assert [x["ledger_row"] for x in p["decisions"]] == [{k: str(v) for k, v in x.items()} for x in rows[:3]] and p["decisions"][1]["waits_for"] == "at the stop"
    assert p["decisions"][0]["pages"]["reading"] == "AGREE" and p["decisions"][0]["said_on_the_page"] == "PAPER BUY"
    h = got["holdings"][0]
    assert h["decision"] == "SELL HALF" and h["lots"][0]["broker_stop"] == 9.0 and (h["quantity_touched"], h["quantity_remaining"]) == (4, 6.0) and got["mode"] == "paper"
    assert p["decisions"][0]["recommended"]["Qty"] == "20" == p["decisions"][0]["original"]["Qty"] and p["decisions"][0]["status_now"] == "OPEN" and p["decisions"][2]["recommended"] is None
    assert got["code"]["commit"] == "c0ffee" and all(re.fullmatch("[0-9a-f]{64}", v) for v in got["code"]["files"].values())
    held = receipt(run([row(status="WAIT"), row("QQB.US", status="EXECUTED"), row("QQC.US", status="INVALIDATED")]))
    assert held["kind"] == "economic" and [x["decision"] for x in held["sources"]["primary"]["decisions"]] == ["WAIT", "EXECUTED", "NO BUY"], held["faults"]
    assert held["sources"]["primary"]["bought"] == 0 and held["sources"]["primary"]["day"] == "NO BUY"
    empty = receipt(run([row("QQP.US", "PIPELINE", "")]))["sources"]
    assert empty["primary"]["day"] == "NO BUY" and empty["primary"]["faults"] == [] and empty["rebound_list"]["day"] == "NO BUY" and empty["rebound_list"]["decisions"] == []


def test_d2_settings_are_the_named_ones_and_the_body_is_one_text():
    got = receipt(RECEIPT_SETTINGS="TFB_PLAN_PICKS TFB_PLAN_COST OTHER", TFB_PLAN_PICKS="3", TFB_PLAN_COST="observe", OTHER="x", TFB_SECRET="s")
    assert got["settings_now"] == {"TFB_PLAN_COST": "observe", "TFB_PLAN_PICKS": "3"} and got["settings_changed_since_the_cut"] == []
    assert receipt(RECEIPT_SETTINGS="TFB_PLAN_PICKS", TFB_PLAN_PICKS="2")["settings_changed_since_the_cut"] == ["TFB_PLAN_PICKS"]
    assert got["evidence"]["publication"]["cut"]["settings"] == {"TFB_PLAN_PICKS": "3"} and got["evidence"]["broker_capture"]["sha256"] == "ab" * 32
    assert R.canonical(json.loads(R.canonical(got))) == R.canonical(got) and "NaN" not in R.canonical({"a": float("nan")}).replace('"nan"', "")


# ---------------------------------------------------------------- D3
def sizing(price=50.0, quote="2027-01-04T07:55:00Z", **cash):
    return {"sizing": {"names": {"QQA.US": {"price": price, "quote_at": quote}}, "quote_max_h": 96,
                       "cash": dict({"from": "IBKR capture", "sar": 1.0, "capture_as_of": "2027-01-04T07:00:00Z", "snapshot_day": None}, **cash)}}


OTHER = pp._sha({"TFB_PLAN_PICKS": "4"})
SAME = pp._sha({"TFB_PLAN_PICKS": "3"})
# what makes both sources technical, one change each
CUTS = {"no commit": {"commit": None}, "a file less": {"files": {"scripts/daily_plan.py": "1" * 64}}, "no price time": sizing(quote=None), "no price": sizing(price=None),
        "a later price": sizing(quote="2027-01-04T08:21:00Z"), "an old price": sizing(quote="2020-01-04T07:55:00Z"), "a price of five days": sizing(quote="2026-12-30T07:55:00Z"),
        "no sizing": {"sizing": None}, "a later capture": sizing(capture_as_of="2027-01-04T09:00:00Z"), "no capture time": sizing(capture_as_of=None), "blank cash": sizing(sar=None),
        "a snapshot of tomorrow": sizing(**{"from": "snapshot", "snapshot_day": "2027-01-05"}), "a snapshot without a day": sizing(**{"from": "snapshot", "snapshot_day": ""}),
        "not verified": {"quality": "UNVERIFIED"}, "not cut": {"state": "no"}, "future cut": {"at": "2027-01-04T14:00:00Z"}, "no cut time": {"at": None}, "another cut": {"cut_at": "2027-01-04 08:25"},
        "empty but rows": {"state": "empty"}}
TOPS = {"broken chain": {"broken": "the day's rows were changed between two looks"}, "other settings at a look": {"looks": [{"at": "2027-01-04T%s:00Z" % h, "settings_sha256": x} for h, x in (("08:20", SAME), ("09:20", OTHER), ("12:40", SAME))]},
        "no looks": {"looks": []}, "record of another day": {"plan_date": "2027-01-03"}, "a status of its own": {"transitions": []}}
LOOKS = {"a price to come": {"names": {"QQA.US": {"price": 50.0, "quote_at": "2027-01-04T12:41:00Z"}}}, "old status": {"at": "2027-01-04T09:30:00Z"}, "rows of another look": {"rows_sha256": "0" * 64}}
STATUS = {"check": "CHECK", "blank status": "", "unknown status": "MAYBE"}
TICKET = {"no shares": {"Qty": -1}, "part of a share": {"Qty": 1.5}, "a hair more than whole": {"Qty": "21.000000001"}, "no quantity": {"Qty": ""}, "no stop": {"Stop": ""}, "stop over the zone": {"Stop": 49.0},
          "no limit": {"Zone High": ""}, "no rank": {"Rank": ""}, "a rank of nothing": {"Rank": 0}, "a waiting pick without a ticket": {"Status": "WAIT", "Qty": 0},
          "bought, and no ticket": {"Status": "EXECUTED", "Qty": -1}, "withdrawn, and no ticket": {"Status": "INVALIDATED", "Qty": -1}}


def broken(name):
    two = [row(), row("QQP.US", "PIPELINE", "")]
    runs = {"no run": None, "old run": dict(run(), at=(NOW - dt.timedelta(minutes=120)).isoformat()), "future run": dict(run(), at=(NOW + dt.timedelta(minutes=30)).isoformat()),
            "no zone": dict(run(), at="2027-01-04T13:00:00"), "page missing": run(missing=["_Daily_Plan"]), "no record": run(two, pub=[]), "half a record": run(two, pub=publication(two)[:1]),
            "rows changed since": run(two, pub=publication([row(Qty=21), two[1]])), "a row less": run(two, pub=publication(two[:1])), "cut without a record": run(two, pub=publication(two, no_cut=True)),
            "one name twice": run([row(), row()]), "no name": run([row(), row("", "PIPELINE", "")]), "a name that is none": run([row(), row("QQ P", "PIPELINE", "")]),
            "swapped columns": dict(run(two), ledger_grid=[[{"Qty": "Rank", "Rank": "Qty"}.get(h, h) for h in grid_of(two)[0]]] + grid_of(two)[1:]),
            "no plan at all": run([], pub=publication([], cut={"state": "no"}))}
    if name in runs:
        return runs[name]
    return (run(two, pub=publication(two, cut=CUTS[name])) if name in CUTS else run(two, pub=publication(two, **TOPS[name])) if name in TOPS else
            run(two, pub=publication(two, status=LOOKS[name])))


OF_ITS_SOURCE = ("no price time", "no price", "a later price", "an old price", "a price of five days", "a price to come")
BOTH = ["no run", "old run", "future run", "no zone", "page missing", "no record", "half a record", "rows changed since", "a row less", "cut without a record", "one name twice", "no name",
        "a name that is none", "swapped columns", "no plan at all", *CUTS, *TOPS, *LOOKS]


@pytest.mark.parametrize("name", BOTH)
def test_d3_each_fault_of_the_day_makes_both_sources_technical(name):
    assert R.faults(run(), DAY1, NOW) == {"primary": [], "rebound_list": []}
    got = R.build(broken(name), DAY1, NOW, {})
    assert got["kind"] == "technical" and 1 <= len(got["faults"]) <= 3, got["faults"]
    if name in OF_ITS_SOURCE:                                                 # the price of a name of the main list says nothing of the other list (P1-1 of 3f265a87)
        assert {k: v["day"] for k, v in got["sources"].items()} == {"primary": "technical", "rebound_list": "NO BUY"}
        return
    assert all(s["day"] == "technical" and s["faults"] for s in got["sources"].values()) and got["readiness"]["evidence"]["word"] == "BLOCK"
    if name == "old status":                                                  # a look of hours ago authorizes nothing, and shows all the same that a stop was crossed (P1-3 of ef43203f)
        assert all(v["withdraws_on"] == "a stop" for v in got["sources"].values())
        return
    assert all(x["original"] is None and x["recommended"] is None for v in got["sources"].values() for x in v["decisions"])


@pytest.mark.parametrize("kw", [*({"Status": v} for v in STATUS.values()), *TICKET.values()])
def test_d3_a_ticket_or_a_status_that_is_not_whole_is_its_own_sources_fault(kw):
    mark = "SKILL-UNPROVEN · SECOND SOURCE - the rebound list of 2027-01-03, place 1"
    for labels, bad, good in (("", "primary", "rebound_list"), (mark, "rebound_list", "primary")):
        other = row("QQB.US", labels=mark if not labels else "", Rank=2)
        got = R.build(run([dict(row(labels=labels), **kw), other]), DAY1, NOW, {})
        assert got["kind"] == "technical" and got["sources"][bad]["day"] == "technical" and got["sources"][good]["day"] == "BUY", got["faults"]
        assert got["sources"][good]["decisions"][0]["original"]["Qty"] == "20"


def test_d3_the_sources_are_apart():
    """ChatGPT P1-7 of 1df5c93c: what one source could not read is no decision of the other, and a missing page is no NO BUY."""
    two = [row(), row("QQP.US", "PIPELINE", "")]
    def day(**sources):
        cut = {"sources": dict({"primary": dict(WHOLE), "rebound_list": {"mode": "on", "whole": True}}, **sources)}
        got = R.build(run(two, pub=publication(two, cut=cut)), DAY1, NOW, {})
        return got["kind"], got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]
    assert day() == ("economic", "BUY", "NO BUY") and day(rebound_list={"mode": "off"}) == ("economic", "BUY", "OFF")
    assert day(rebound_list={"mode": "on", "whole": False, "why": "its page was not read"}) == ("technical", "BUY", "technical")
    assert day(primary=dict(WHOLE, whole=False)) == ("technical", "technical", "NO BUY") and day(primary=None) == ("technical", "technical", "NO BUY")


def test_d3_the_decisions_come_from_the_verified_rows_alone():
    """ChatGPT P1-4 of 1df5c93c: another copy of the ledger said 999 shares, or nothing."""
    for other in ([dict(row(), Qty=999)], []):
        assert receipt(dict(run(), ledger=other))["sources"] == receipt()["sources"]


def test_d3_a_genuine_zero_of_cash_is_evidence():
    assert R.build(run(pub=publication([row(), row("QQP.US", "PIPELINE", "")], cut=sizing(sar=0.0))), DAY1, NOW, {})["kind"] == "economic"


def test_d3_a_verified_page_without_a_name_is_a_decision():
    got = receipt(run([]))
    assert got["kind"] == "economic" and got["sources"]["primary"] == {"decisions": [], "bought": 0, "day": "NO BUY", "faults": [], "settled_by": None}
    blind = receipt(run([], pub=publication([], status={"board": dict(WHOLE, whole=False)})))                       # and the last look must have seen it too
    assert blind["sources"]["primary"]["day"] == "technical"


def test_d3_a_missing_broker_does_not_make_the_day_technical():
    got = receipt(run(broker={"used": False, "why": "the newest capture is 40 h old"}, capture={"ok": False, "sha256": None}))
    assert got["kind"] == "economic" and got["readiness"]["broker"]["word"] == "UNKNOWN" and got["rehearsal_because"] == receipt()["rehearsal_because"]


def frozen_root(tmp_path, change=None):
    import hashlib
    files = sorted({*R.FILES, *pp.FILES, *(f for x in pp.PRODUCERS.values() for f in x)})
    for f in files:
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f).write_bytes((ROOT / f).read_bytes())
    reg = {"id": "O1", "version": "1.0.0", "status": "frozen", "starts": {"first_session": "2027-01-04"}, "settings": {"daily_plan": {"TFB_PLAN_PICKS": "3"}, "exit_plan": {"TFB_EXIT_A": "1"}, "rebound_watch": {"TFB_REBOUND_A": "1"}, "today_action_plan": {"TFB_TAP_A": "1"}, "calendar_sync": {"TFB_CALENDAR_ENABLED": "1"}},
           "parents": {f: hashlib.sha256((ROOT / f).read_bytes()).hexdigest() for f in files}}
    (tmp_path / "config").mkdir(exist_ok=True)
    (tmp_path / R.REGISTRY).write_text(json.dumps(dict(reg, **(change or {}))))
    return tmp_path


REB_PAGE = [["REBOUND WATCH"], ["Funnel | on the list 1"], list(pp.REBOUND_COLUMNS), ["1", "QQR.US"]]
AT_CUT = dt.datetime(2027, 1, 4, 8, 20, tzinfo=UTC)


def listed(env=None, at=AT_CUT - dt.timedelta(hours=1), page=REB_PAGE, **change):
    """The rebound list as the cut has it: whole, its page read, with the record of the run that made the page."""
    said_ = pp.read_producer(pp.producer_record("rebound_watch", env or {"TFB_REBOUND_A": "1"}, ROOT, at, page), "rebound_watch")
    return dict({"mode": "on", "whole": True, "why": "", "read": 1, "page_sha256": pp.page_sha(REB_PAGE, "rebound_watch"), "producer": dict(said_, **change)})


def ofr(cut=None):
    """A cut of a day of record: what it kept, it kept by a decision of record (a rehearsal's proved decision gives such a day nothing)."""
    return dict({"evidence": dict(EVIDENCE, retention=dict(EVIDENCE["retention"], **{"class": "of record"}))}, **(cut or {}))


def bound(rows=None, cut=None, reb=None, **kw):
    """A run whose producers have left their records."""
    rows = [row(), row("QQP.US", "PIPELINE", "")] if rows is None else rows
    return run(rows, pub=kw.pop("pub", None) or publication(rows, cut=dict({"sources": {"primary": dict(WHOLE), "rebound_list": listed() if reb is None else reb}}, **(cut or {}))), **kw)


ENV = {"RECEIPT_SETTINGS": "TFB_TAP_A", "TFB_TAP_A": "1"}


def test_d3_a_receipt_is_a_rehearsal_until_the_registry_binds_everything(tmp_path):
    assert receipt()["class"] == "rehearsal" and "the operating registry is not frozen" in receipt()["rehearsal_because"]
    got = R.build(bound(cut=ofr()), DAY1, NOW, ENV, frozen_root(tmp_path))
    assert got["holdings_faults"] == [] and got["faults"] == []
    assert "another class of decision" in R.build(bound(), DAY1, NOW, ENV, frozen_root(tmp_path))["faults"][0]      # a day of record that kept by a rehearsal's word
    assert (got["class"], got["rehearsal_because"], got["kind"], got["registry"]["version"]) == ("of record", [], "economic", "1.0.0") and "parents" not in got["registry"]
    good = json.loads((tmp_path / R.REGISTRY).read_text())["parents"]
    for change, why in ((dict(status="draft"), "not frozen"), (dict(parents={k: v for k, v in good.items() if k != "scripts/exit_plan.py"}), "every file"),
                        (dict(parents=dict(good, **{"scripts/exit_plan.py": None})), "every file"), (dict(parents=dict(good, **{"scripts/exit_plan.py": "0" * 64})), "a parent"),
                        (dict(settings={}), "settings of every"), (dict(settings={"daily_plan": {"TFB_PLAN_PICKS": "3"}}), "settings of every")):
        got = R.build(bound(), DAY1, NOW, {}, frozen_root(tmp_path, change))
        assert got["class"] == "rehearsal" and why in got["rehearsal_because"][0], got["rehearsal_because"]
    nothing = R.build(None, DAY1, NOW, {}, frozen_root(tmp_path))
    assert (nothing["class"], nothing["kind"]) == ("of record", "technical")                        # a failed day of record, no rehearsal


def test_d3_under_the_registry_each_producer_is_held_to_its_code_and_settings(tmp_path):
    """ChatGPT P1-6 of 1df5c93c."""
    root, rows = frozen_root(tmp_path), [row(), row("QQP.US", "PIPELINE", "")]
    for cut, why in (({"settings": {"TFB_PLAN_PICKS": "4"}}, "other settings"), ({"settings": {"TFB_PLAN_PICKS": "3", "TFB_PLAN_NEW": "1"}}, "other settings"),
                     ({"files": dict(pp.files(ROOT), **{"scripts/daily_plan.py": "1" * 64})}, "other code")):
        got = R.build(bound(pub=publication(rows, cut=ofr(cut))), DAY1, NOW, ENV, root)
        assert got["kind"] == "technical" and got["class"] == "of record" and len(got["faults"]) == 1 and why in got["faults"][0]
    later = [dict(x) for x in record(rows)["looks"]] + [{"at": "2027-01-04T12:40:00Z", "tables_fault": "", "settings_sha256": SAME, "files_sha256": "0" * 64}]
    assert "other code" in R.build(bound(pub=publication(rows, looks=later, cut=ofr())), DAY1, NOW, ENV, root)["faults"][0]
    good = bound(cut=ofr())
    assert R.build(good, DAY1, NOW, ENV, root)["kind"] == "economic"
    got = R.build(bound(reb=listed({"TFB_REBOUND_A": "2"}), cut=ofr()), DAY1, NOW, ENV, root)
    assert (got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]) == ("BUY", "technical") and "other settings" in got["faults"][0]
    got = R.build(dict(good, producers=dict(good["producers"], exit_plan=[])), DAY1, NOW, dict(ENV, TFB_TAP_A="2"), root)
    assert got["kind"] == "economic" and len(got["holdings_faults"]) == 2                          # the holdings' producers are no evidence of a pick


def test_d3_a_producers_record_is_of_the_page_that_was_read():
    """ChatGPT P1-6 of def76202: records of 900 days before and of tomorrow, and one that named no file, gave an economic BUY."""
    whole = pp.files(ROOT)
    days = dt.timedelta(days=1)
    for reb, why in ((listed(at=AT_CUT - 900 * days), "made later than it was read, or too long before"), (listed(at=AT_CUT + days), "made later"), (listed(at=AT_CUT - 6 * days), "too long before"),
                     (listed(files={}), "are not known"), (listed(files={"scripts/rebound_watch.py": whole["scripts/rebound_watch.py"]}), "are not known"), (listed(settings={}), "are not known"),
                     (listed(page=REB_PAGE[:3]), "not the one that its record speaks of"), (dict(listed(), producer=None), "is not known"), (listed(at="soon") if False else dict(listed(), producer=dict(listed()["producer"], at="soon")), "made later")):
        got = R.build(bound(reb=reb), DAY1, NOW, {})
        assert (got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]) == ("BUY", "technical") and why in got["faults"][0], (why, got["faults"])
    assert R.build(bound(reb=listed(at=AT_CUT - 4 * days)), DAY1, NOW, {})["kind"] == "economic" and receipt()["holdings_faults"] == []
    for change in ({"exit_page_sha256": "0" * 64}, {"exit_page_sha256": ""}, {"producers": {}}, {"producers": {"exit_plan": pp.producer_record("exit_plan", {"TFB_EXIT_A": "1"}, ROOT, NOW - dt.timedelta(hours=4), EXIT_PAGE)}}):
        got = receipt(dict(run(), **change))
        assert got["kind"] == "economic" and len(got["holdings_faults"]) == 1, change


@pytest.mark.parametrize("cash", [{"sar": None}, {"from": "snapshot", "snapshot_day": "2027-01-05"}, {"from": ""}, {"capture_as_of": "2027-01-04T09:00:00Z"}])
def test_d3_cash_that_is_not_known_turns_no_candidate_away(cash):
    """ChatGPT P1-5 of def76202: with a blank cell for cash the pick fell into the pipeline and the day read NO BUY."""
    rows = [row("QQP.US", "PIPELINE", "", **{"Waiting For": "cash: nothing is left"})]
    assert R.build(run(rows, pub=publication(rows, cut=sizing(**cash))), DAY1, NOW, {})["kind"] == "technical" and R.build(run(rows, pub=publication(rows, cut=sizing(sar=0.0))), DAY1, NOW, {})["kind"] == "economic"
    none = lambda **k: R.build(run([], pub=publication([], cut=dict(sizing(**k), sources={"primary": dict(WHOLE, declared=0, read=0), "rebound_list": listed()}))), DAY1, NOW, {})["kind"]  # noqa: E731
    assert none(**cash) == "technical" and none() == "economic"              # the list's names were sized on it as well


def test_d3_a_status_of_a_price_to_come_is_invalid_for_good():
    """ChatGPT P1-4 of def76202: a price of 12:14 withdrew the pick at 12:10, a clean price at 12:20 followed, and the receipt said NO BUY."""
    old = record([row(), GONE[1]])
    assert old["looks"][0]["made"]
    for quote, price, kind in (("2027-01-04T12:41:00Z", 10.0, "technical"), (None, 10.0, "technical"), ("2027-01-04T12:39:00Z", 10.0, "economic"), (None, None, "economic")):
        bad = dict(old["transitions"][0], to="INVALIDATED", price=price, quote_at=quote)
        rows = [row(status="INVALIDATED"), GONE[1]]
        looks = [*old["looks"], dict(old["looks"][0], at="2027-01-04T12:50:00Z", made=False)]
        got = receipt(run(rows, pub=publication(rows, transitions=[bad], looks=looks, status={"at": "2027-01-04T12:50:00Z"})))
        assert got["sources"]["primary"]["day"] == ("technical" if kind == "technical" else "NO BUY") and got["sources"]["rebound_list"]["day"] == "NO BUY", quote
    assert "without a price" in R.transition_fault({"to": "OPEN", "at": "2027-01-04T12:41:00Z", "price": None}) and R.transition_fault({"to": "OPEN", "price": 1.0}) == "a change of a status has no time"
    assert R.transition_fault({"to": "OPEN", "at": "2027-01-04T12:41:00Z", "used_at": "2027-01-04T12:30:00Z", "price": 1.0, "quote_at": "2027-01-04T12:31:00Z"})      # the moment of use, not of writing


def stood(at="2027-01-04T10:40:00Z", look="2027-01-04T10:41:00Z", cut=None, status=None):
    """An empty cut that stood in the window, as the record keeps it."""
    old = record([], cut=dict({"at": at, "sources": {"primary": dict(WHOLE, declared=0, read=0), "rebound_list": listed(at=AT_CUT)}}, **(cut or {})), status=dict({"at": look}, **(status or {})))
    return {"cut": old["cut"], "status": old["status"], "looks": [dict(old["looks"][0], at=look)]}


def test_d3_a_source_that_has_decided_no_name_stays_so():
    """ChatGPT P1-2 of def76202 and of 7353ffd9: the empty cut was the day's NO BUY and a later cut gave a BUY; and one that no receipt would have taken put a purchase out."""
    second = row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)
    rows = [row(), second]
    day = lambda *earlier: (lambda got: (got["kind"], {k: (v["day"], [x["symbol"] for x in v["decisions"]], v.get("cut_after_its_no_buy")) for k, v in got["sources"].items()}))(  # noqa: E731
        receipt(run(rows, pub=publication(rows, earlier=list(earlier)))))
    buys = {"primary": ("BUY", ["QQA.US"], None), "rebound_list": ("BUY", ["QQR.US"], None)}
    none = {"primary": ("NO BUY", [], 1), "rebound_list": ("NO BUY", [], 1)}
    assert day() == ("economic", buys) and day(stood()) == ("economic", none)
    no_maker = stood(cut={"sources": {"primary": dict(WHOLE, declared=0, read=0), "rebound_list": dict(listed(), producer=None)}})
    assert day(no_maker) == ("economic", dict(none, rebound_list=buys["rebound_list"])) and day(no_maker, stood(at="2027-01-04T10:50:00Z", look="2027-01-04T10:51:00Z")) == ("economic", none)
    for bad in (stood(cut=sizing(sar=None)), stood(cut={"quality": "UNVERIFIED"}), stood(cut={"commit": None}), stood(status={"rows": 3}), stood(at="2027-01-04T10:45:00Z", look="2027-01-04T10:41:00Z"), stood(cut={"at": None})):
        assert day(bad) == ("economic", buys)
    assert day(stood(status={"board": dict(WHOLE, whole=False)}))[1]["primary"] == buys["primary"]


def test_d3_every_candidate_was_judged_at_the_cut():
    """ChatGPT P1-3 of 7353ffd9: a price of tomorrow turned one name away, and the next one was a clean BUY of record."""
    ok = {"price": 49.0, "quote_at": "2027-01-04T08:00:00Z", "dividend": CLEARED, "earn": "CLEAR", "earn_seen": "2027-01-03 15:16"}
    for source, other in (("primary", "rebound_list"), ("rebound_list", "primary")):
        for x, fine in ((ok, True), (dict(ok, quote_at="2027-01-05T07:00:00Z"), False), (dict(ok, quote_at=None), False), (dict(ok, quote_at="2026-12-20T07:00:00Z"), False), ({"price": None, "quote_at": None, "earn": "UNKNOWN", "earn_needed": False, "dividend": {"state": "UNKNOWN", "failed": True, "needed": False, "decided": False}}, True)):      # a name without a price was turned away before its report was asked about
            two = [row(), GONE[1]]
            got = receipt(run(two, pub=publication(two, cut={"sources": {"primary": dict(WHOLE), "rebound_list": dict(listed(), read=0)}, "considered": {source: {"QQZ.US": x}, other: {"QQA.US": ok}}})))
            assert (got["sources"][source]["day"] != "technical") is fine and got["sources"][other]["day"] != "technical", (source, x)


def test_d3_a_page_that_is_not_there_is_a_fault_of_what_reads_it():
    got = receipt(run(missing=["Exit_Plan"]))
    assert got["kind"] == "economic" and "not read: Exit_Plan" in got["holdings_faults"] and got["readiness"]["protection"]["word"] == "UNKNOWN"
    assert receipt(run(missing=["Evidence_Board"]))["readiness"]["protection"]["word"] == "PASS"


# ---------------------------------------------------------------- D4
def words(**k):
    return {a: b["word"] for a, b in receipt(run(**k))["readiness"].items()}


def why(what, **k):
    return receipt(run(**k))["readiness"][what]["why"]


def test_d4_the_words():
    w = words
    assert w() == {"evidence": "PASS", "broker": "PASS", "protection": "PASS", "calendar": "PASS", "funding": "BLOCK"}
    lots = [holding(qty=4.0), holding(qty=6.0)]
    assert w(holdings=lots)["broker"] == "PASS" and w(holdings=[holding(), holding(symbol="5555.SR")])["broker"] == "PASS"         # another broker's
    for h in (dict(qty=9.0), dict(qty=None), dict(symbol="QQZ.US")):
        assert w(holdings=[holding(**h)])["broker"] == "BLOCK", h
    more = {"positions": {"QQH.US": 10.0, "QQX.US": 12.0}}                    # twelve shares that only the broker knows
    assert w(capture=more)["broker"] == w(capture=more)["protection"] == "BLOCK" and w(capture={"positions": {}})["broker"] == "BLOCK"
    for part, name in (("stops", "QQX.US"), ("limits", "QQX.US"), ("stops_unsure", "QQX.US"), ("buys", "QQX.US")):
        assert w(capture={part: dict(CAPTURE[part], **{name: [[9.0, 5.0]]})})["broker"] == "BLOCK", part
    assert w(capture={"unread": [1]})["broker"] == w(capture={"unread": [1]})["protection"] == "UNKNOWN"
    assert w(holdings=[], capture={"positions": {}, "stops": {}})["protection"] == "PASS"
    none = w(broker={"used": False, "why": "old"})
    assert none["broker"] == none["protection"] == "UNKNOWN" and w(broker={})["broker"] == "UNKNOWN" and w(capture={"ok": False})["broker"] == "UNKNOWN"
    assert w(ages={"Daily_Plan": 0.1, "Exit_Plan": None})["protection"] == "UNKNOWN" and w(paper=False)["funding"] == "UNKNOWN"
    assert all(v["word"] in ("BLOCK", "UNKNOWN") for k, v in R.build(None, DAY1, NOW, {})["readiness"].items() if k not in ("calendar",))


def test_d4_protection_says_what_is_wrong_and_what_is_not_known():
    """ChatGPT's ruling of 23 Dec 2026: a raise that was not carried out is a BLOCK with a word of its own; a certain defect stays visible."""
    stops = lambda *x: {"stops": {"QQH.US": [list(y) for y in x]}}  # noqa: E731
    for x, word in (((), "SHARES_WITHOUT_A_STOP"), (((9.0, 5.0),), "SHARES_WITHOUT_A_STOP"), (((9.0, 20.0),), "STOPS_ON_MORE_SHARES"), (((9.0, 10.0), (9.0, 10.0)), "STOPS_ON_MORE_SHARES"),
                    (((8.9, 10.0),), "STOP_RAISE_PENDING"), (((9.0, 5.0), (8.0, 5.0)), "STOP_RAISE_PENDING")):
        assert words(capture=stops(*x))["protection"] == "BLOCK" and word in why("protection", capture=stops(*x)), x
    for x in ((9.0, None), (None, 10.0), ("x", 10.0), (0, 10.0), (9.0,)):
        assert words(capture=stops(x))["protection"] == "UNKNOWN", x        # what cannot be read is no protection and no gap
    assert words(capture=stops((9.0, 5.0), (9.5, 5.0)))["protection"] == "PASS" and words(holdings=[holding(stop=None)])["protection"] == "UNKNOWN"
    assert words(capture={"stops": {}, "stops_unsure": {"QQH.US": [[9.0, 10.0, "x"]]}})["protection"] == "UNKNOWN"
    both = why("protection", capture=dict(stops((9.0, 20.0)), unread=[1]))
    assert "STOPS_ON_MORE_SHARES" in both and "could not be read" in both and words(capture=dict(stops((8.0, 10.0), ("x", 1))))["protection"] == "BLOCK"


def test_d4_a_stop_at_the_state_rules_floor_is_no_raise_pending():
    """ChatGPT P2 of 23 Dec 2026: the exit plan holds a first stop of 91 above the price under its state rule, down to 85, and reads the
    broker's stop at 85 as ALIGNED; the receipt read STOP_RAISE_PENDING against 91."""
    said = "close 90.00 is under the first stop 91.00; the state rule does not sell it while the close stays above 85.00 (the market is in a shock and still falling)"
    held, at = holding(stop=91.0, why=said), (lambda px: {"stops": {"QQH.US": [[px, 10.0]]}})
    assert words(holdings=[held], capture=at(85.0))["protection"] == "PASS" and words(holdings=[held], capture=at(91.0))["protection"] == "PASS"
    assert words(holdings=[held], capture=at(84.0))["protection"] == "BLOCK" and "STOP_RAISE_PENDING" in why("protection", holdings=[held], capture=at(84.0))
    assert words(holdings=[holding(stop=91.0)], capture=at(85.0))["protection"] == "BLOCK"                 # without the rule's sentence the first stop is the level
    seen = "[observe] the state rule: a first stop would not be sold while the close stays above 85.00"
    assert words(holdings=[holding(stop=91.0, why=seen)], capture=at(85.0))["protection"] == "BLOCK"       # the rule only watching holds nothing
    two = [holding(qty=4.0, stop=91.0, why=said), holding(qty=6.0, stop=88.0)]                             # two lots of one name: the higher of their levels
    assert words(holdings=two, capture=at(88.0))["protection"] == "PASS" and words(holdings=two, capture=at(85.0))["protection"] == "BLOCK"
    assert R._level({"stop": 9.0}) == 9.0 and R._level({"stop": 9.0, "why": said}) == 85.0 and R._level({"why": said.replace("85.00", "1,085.50")}) == 1085.5
    from scripts import today_action_plan as tap
    assert R.STATE_PAUSE.pattern == tap.STATE_PAUSE.pattern and tap.state_pause_floor({"why": said}) == "85.00"


def test_d4_a_working_purchase_is_the_plans_own_or_a_defect():
    """ChatGPT P1-9 of 1df5c93c: 500 shares at 90 beside a plan of 20 at 50.50 read PASS."""
    buy = lambda *x, name="QQA.US": words(capture={"buys": {name: [list(y) for y in x]}})["broker"]  # noqa: E731
    assert buy((50.5, 20.0)) == buy((49.0, 12.0), (50.0, 8.0)) == "PASS"
    assert {buy((90.0, 500.0)), buy((50.0, 5.0)), buy((50.51, 20.0)), buy((48.0, 20.0)), buy((50.5, 20.0), name="QQP.US")} == {"BLOCK"}
    assert buy((None, 20.0)) == buy((50.0,)) == buy((50.0, 5.0), (None, 15.0)) == "UNKNOWN"
    # ChatGPT P1-8 of def76202: a pick that waits authorizes nothing; two sales of seven of ten; a price over the zone beside an order that cannot be read
    held = receipt(run([row(status="WAIT"), GONE[1]], capture={"buys": {"QQA.US": [[50.0, 20.0]]}}))["readiness"]["broker"]
    assert held["word"] == "BLOCK" and "no open ticket" in held["why"]
    for x in (((90.0, 5.0), (None, 5.0)), ((50.0, 21.0), (50.0,))):
        assert buy(*x) == "BLOCK"
    seven = why("broker", capture={"limits": {"QQH.US": [[12.0, 7.0], [13.0, 7.0], ["x", 1.0]]}})
    assert "more shares than are held" in seven and "could not be read" in seven and words(capture={"limits": {"QQH.US": [[12.0, 5.0], [13.0, 5.0]]}})["broker"] == "PASS"
    assert words(capture={"limits": {"QQH.US": [[12.0, 11.0]]}})["broker"] == "BLOCK" and words(capture={"limits": {"QQH.US": [[12.0, 10.0]]}})["broker"] == "PASS"
    for cap in ({"sha256": None}, {"as_of": "2027-01-04T13:01:00+00:00"}, {"as_of": None}, {"as_of": "2027-01-03T06:59:00+00:00"}):
        got = words(capture=cap)
        assert got["broker"] == got["protection"] == "UNKNOWN", cap
    assert receipt(run(capture={"sha256": None}))["kind"] == "economic"


def test_d4_only_a_sale_lowers_what_remains():
    def left(decision, qty, held=10.0):
        h = receipt(run(holdings=[holding(qty=held)], final=[{"symbol": "QQH.US", "decision": decision, "do": "x", "qty": qty}]))["holdings"][0]
        return h["quantity_touched"], h["quantity_remaining"]
    assert left("SELL", 11.0) == (None, None)
    assert left("HOLD", 10.0) == (0, 10.0) and left("SELL", 5.0) == (5.0, 5.0) and left("SELL", 10.0) == (10.0, 0.0) and left("SELL", None) == (None, None)


@pytest.mark.parametrize("acts,want", [(("SELL", "SELL"), ("SELL", 10.0, 0.0)), (("TAKE PROFIT", "TAKE PROFIT"), ("SELL", 5.0, 5.0)), (("SELL", "HOLD"), ("SELL", 4.0, 6.0)),
                                       (("HOLD", "SELL"), ("SELL", 6.0, 4.0)), (("HOLD", "HOLD"), ("HOLD", 0, 10.0))])
def test_d4_two_lots_are_one_position_on_the_page_and_on_the_receipt(acts, want):
    """ChatGPT P1-7 of def76202: the page said sell 6 and the receipt 10; the half was 3 on one and 5 on the other."""
    from scripts import today_action_plan as tap
    lots = [holding(qty=4.0, action=acts[0], stop=9.0), holding(qty=6.0, action=acts[1], stop=9.5)]
    final = [r for r in tap.final_decisions({"holdings": lots, "picks": [], "pipeline": [], "steps": []}) if r["symbol"] == "QQH.US"]
    assert len(final) == 1 and final[0]["decision"] == want[0] and final[0]["stop"] == 9.5 and final[0]["qty"] == (want[1] or 10.0)
    h = receipt(run(holdings=lots, final=final))["holdings"]
    assert len(h) == 1 and (h[0]["quantity_touched"], h[0]["quantity_remaining"], h[0]["qty"], len(h[0]["lots"])) == (want[1], want[2], 10.0, 2)


def test_d4_the_decision_of_the_receipt_authorizes_and_a_day_order_ends_with_its_session():
    """ChatGPT P1-7 of 7353ffd9."""
    two, buys = [row(), GONE[1]], {"buys": {"QQA.US": [[50.0, 20.0]]}}
    word = lambda got: got["readiness"]["broker"]["word"]  # noqa: E731
    assert word(receipt(run(two, capture=buys))) == "PASS" and word(receipt(run(two, capture=buys, pub=publication(two, earlier=[stood()])))) == "BLOCK"      # it has decided NO BUY
    bad = receipt(run(two, capture=buys, pub=publication(two, cut={"sources": {"primary": dict(WHOLE, whole=False), "rebound_list": {"mode": "on", "whole": True}}})))
    assert word(bad) == "UNKNOWN"                                            # its source is technical: not authorized, not refuted
    old = {"as_of": "2027-01-04T12:30:00+00:00"}
    before = "2026-12-31T20:55:00+00:00"                                     # five minutes before the last close
    for day_part, as_of, said_ in ((20.0, old["as_of"], "PASS"), (0.0, old["as_of"], "PASS")):
        assert word(receipt(run(two, capture=dict(buys, as_of=as_of, day_buys={"QQA.US": day_part})))) == said_
    late = dt.datetime(2027, 1, 5, 13, 0, tzinfo=UTC)
    assert R.closed_since(dt.datetime(2027, 1, 4, 20, 55, tzinfo=UTC), late) and not R.closed_since(dt.datetime(2027, 1, 4, 21, 0, tzinfo=UTC), late)
    assert not R.closed_since(dt.datetime.fromisoformat(before) + dt.timedelta(minutes=6), NOW) and R.closed_since(dt.datetime.fromisoformat(before), NOW)
    def after(day_part, orders):
        got = run(two, capture={"as_of": "2027-01-04T12:30:00+00:00", "buys": {"QQA.US": orders}, "day_buys": {"QQA.US": day_part}})
        src = receipt(got)["sources"]
        got["at"], got["capture"]["as_of"] = "2027-01-05T12:00:00+00:00", "2027-01-04T20:55:00+00:00"
        return R.readiness(got, {"primary": []}, dt.date(2027, 1, 5), src, R.securities_of(got["d"]))["broker"]
    assert after(20.0, [[50.0, 20.0]])["word"] == after(10.0, [[50.0, 10.0], [50.0, 10.0]])["word"] == "UNKNOWN" and "to be verified" in after(20.0, [[50.0, 20.0]])["why"]
    assert after(0.0, [[50.0, 20.0]])["word"] == "PASS" and after(10.0, [[90.0, 10.0], [50.0, 10.0]])["word"] == "BLOCK" and after(5.0, [[50.0, 26.0]])["word"] == "BLOCK"


def test_d4_no_protection_without_the_exit_plans_own_record():
    """ChatGPT P1-8 of 7353ffd9."""
    old = {"exit_plan": pp.producer_record("exit_plan", {"TFB_EXIT_A": "1"}, ROOT, NOW - dt.timedelta(hours=3, seconds=1), EXIT_PAGE)}
    for change in ({"producers": {}}, {"producers": old}, {"exit_page_sha256": "0" * 64}):
        assert receipt(dict(run(), **change))["readiness"]["protection"]["word"] == "UNKNOWN", change
        low = receipt(dict(run(capture={"stops": {"QQH.US": [[8.9, 10.0]]}}), **change))["readiness"]["protection"]
        assert low["word"] == "BLOCK" and "STOP_RAISE_PENDING" in low["why"]


@pytest.mark.parametrize("lots,broker", [([(5.0, "SELL", 9.0), (5.0, "TAKE PROFIT", 9.0)], 5.0), ([(4.0, "SELL", 9.0), (6.0, "SELL", 9.0)], 10.0), ([(4.0, "SELL", 9.0), (6.0, "HOLD", 9.0)], 10.0),
                                         ([(4.0, "HOLD", 9.5), (6.0, "HOLD", 9.0)], 10.0), ([(4.0, "TAKE PROFIT", 9.0), (6.0, "TAKE PROFIT", 9.5)], 10.0)])
@pytest.mark.parametrize("age", [0.1, 7.5])
def test_d4_a_security_on_two_rows_gives_no_order_for_a_part(lots, broker, age, _env):  # noqa: F811
    """ChatGPT P1-1 and P1-2 of 4e3a0559 and of da0d4ce1: sales of seven of five shares, a stop for two shares where eight remained, a HOLD with its control OK on an
    old page, and an owner's hold that did not see a loss of 22 %. The Exit Plan gives one row a security: more than one is verified."""
    from scripts import today_action_plan as tap
    from tests.test_today_action_plan import K
    made = [dict(holding(qty=q, action=a, stop=x, broker_qty=broker, broker_cover=broker, broker_stop=9.5), entry=100.0 + n * 5, last=80.0, pl_pct="-22.3", why="w") for n, (q, a, x) in enumerate(lots)]
    owner = {"QQH.US": {"decided": DAY1 - dt.timedelta(days=1), "review": DAY1 + dt.timedelta(days=9), "reason": "mine", "price": 100.0}}
    for x in ({}, {"owner": owner, "owner_mode": "on", "today": DAY1}):
        d = tap.build([dict(h) for h in made], {"picks": [], "pipeline": [], "date": None, "is_today": False, "quality": ""}, {}, [], {"Exit_Plan": age, "Daily_Plan": 0.1}, dict(K),
                      extra=dict({"broker": {"used": True, "why": "", "shut": True}, "exit_shut": True, "exit_quiet": True}, **x))
        final = [r for r in tap.final_decisions(d) if r["symbol"] == "QQH.US"]
        assert len(final) == 1 and final[0]["decision"] == "HOLD" and final[0]["control"].startswith("VERIFY") and "stands on 2 rows" in final[0]["control"] and "Sell " not in final[0]["do"]
        assert {y["kind"] for y in d["steps"] if y["symbol"] == "QQH.US"} <= {"verify"} and not any((h.get("owner") or {}).get("state") == "active" for h in d["holdings"])
        got = receipt(run(holdings=d["holdings"], final=final, capture={"positions": {"QQH.US": broker}, "stops": {"QQH.US": [[9.5, broker]]}}))
        assert got["holdings"][0]["quantity_touched"] == 0 and got["readiness"]["broker"]["word"] == ("PASS" if broker == 10.0 else "BLOCK")


def test_d3_the_moments_of_a_record_follow_each_other():
    """ChatGPT P1-5 of 4e3a0559: a price of after the open, used at a look of before it, by clocks that agreed with nobody."""
    base = record([row(), GONE[1]])
    assert R.order_fault(base, OPENS) == ""
    def made(**kw):
        return dict(json.loads(R.canonical(base)), **kw)
    look, move = base["looks"][0], base["transitions"][0]
    end = "2027-01-04T14:29:58Z"
    late = made(looks=[dict(look, at=end)], status=dict(base["status"], at=end, used_at="2027-01-04T14:30:01Z"), transitions=[dict(move, at=end, used_at="2027-01-04T14:30:01Z", quote_at="2027-01-04T14:30:00Z")])
    assert R.transition_fault(late["transitions"][0]) == "" and "follow each other" in R.order_fault(late, OPENS)
    between = made(looks=[look, dict(look, at="2027-01-04T14:30:01Z"), dict(look, at=end)], status=dict(base["status"], at=end),
                   transitions=[move, dict(move, **{"from": "OPEN", "to": "WAIT", "at": "2027-01-04T14:30:01Z"}), dict(move, **{"from": "WAIT", "to": "INVALIDATED", "at": end})])
    assert "follow each other" in R.order_fault(between, OPENS)
    after = "2027-01-04T14:30:00Z"
    assert "after the open" in R.order_fault(made(looks=[dict(look, at=after)], status=dict(base["status"], at=after), transitions=[dict(move, at=after)]), OPENS)
    for bad in (made(looks=[dict(look, at=None)]), made(status=dict(base["status"], at="2027-01-04T12:41:00Z")), made(transitions=[dict(move, at="2027-01-04T12:39:00Z")]), made(transitions=[dict(move, at=None)])):
        assert R.order_fault(bad, OPENS)
    first, then = receipt(), json.loads(R.canonical(gone()))
    pub = then["evidence"]["publication"]
    pub["looks"].insert(1, dict(look, at="2027-01-04T14:30:01Z"))
    assert R.withdrawn_since(first, then, "primary", OPENS) == []


def test_d3_an_empty_cut_must_still_be_good_when_the_window_opens():
    """ChatGPT P1-4 of 4e3a0559: looked at at 07:29:59 and never again, technical at 10:30, and it put the purchases of 12:39 out."""
    rows = [row(), GONE[1]]
    for look, day in (("2027-01-04T07:29:59Z", "BUY"), ("2027-01-04T07:30:00Z", "NO BUY")):
        old = stood(at="2027-01-04T07:20:00Z", look=look, cut={"render": "2027-01-04 10:10", "render_at": "2027-01-04 10:10:00", "sources": {"primary": dict(WHOLE, declared=0, read=0), "rebound_list": {"mode": "on", "whole": True}}, "sizing": None})
        assert receipt(run(rows, pub=publication(rows, earlier=[old])))["sources"]["primary"]["day"] == day, look
    # the other way about: what was decided at noon stays when a later look loses the rebound page
    got = receipt(run([], pub=publication([], cut={"sources": {"primary": dict(WHOLE, declared=0, read=0), "rebound_list": {"mode": "on", "whole": False, "why": "its page was not read"}}}, earlier=[stood()])))
    assert got["kind"] == "economic" and {x["day"] for x in got["sources"].values()} == {"NO BUY"}


def test_d3_the_seats_that_a_damaged_list_left_buy_nothing():
    """ChatGPT P1-6 and P1-7 of 4e3a0559."""
    second = row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)
    old = {"price": 49.0, "quote_at": "2027-01-04T03:20:00Z"}                # five hours before the cut
    def days(rebound=None, primary=None, hours=96, **cut):
        size = dict(sizing()["sizing"], quote_max_h=hours, names={"QQR.US": {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z"}})
        got = receipt(run([second], pub=publication([second], cut=dict({"sources": {"primary": primary or dict(WHOLE), "rebound_list": rebound or listed()}, "sizing": size}, **cut))))
        return got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]
    assert days() == ("NO BUY", "BUY") and days(primary=dict(WHOLE, whole=False)) == ("technical", "technical")
    assert days(considered={"primary": {"QQZ.US": dict(old, quote_at="2026-12-20T00:00:00Z")}}) == ("technical", "technical")
    apart = dict(listed(), read=0)                                            # a list without a name, and a market that does not ask for it, need no seat
    two = [row(), GONE[1]]
    for reb in (apart, {"mode": "on", "whole": True}):
        got = receipt(run(two, pub=publication(two, cut={"sources": {"primary": dict(WHOLE, whole=False), "rebound_list": reb}})))
        assert (got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]) == ("technical", "NO BUY")
    turned = {"considered": {"rebound_list": {"QQF.US": old, "QQR.US": {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z"}}}}
    assert days(hours=96, **turned) == ("NO BUY", "BUY") and days(hours=4, **turned) == ("NO BUY", "technical")      # the plan's own limit, for the one turned away too
    calm = receipt(run(two, pub=publication(two, cut={"considered": {"rebound_list": {"QQF.US": dict(old, quote_at="2027-01-05T07:00:00Z")}}})))
    assert calm["sources"]["rebound_list"]["day"] == "NO BUY"                # nobody asked for the list


def test_d4_shares_that_are_known_break_a_limit_whatever_their_price():
    """ChatGPT P1-8 of 4e3a0559."""
    assert words(capture={"limits": {"QQH.US": [[12.0, 7.0], [None, 7.0]]}})["broker"] == "BLOCK" == words(capture={"buys": {"QQA.US": [[50.0, 15.0], [None, 10.0]]}})["broker"]
    assert words(capture={"limits": {"QQH.US": [[12.0, 3.0], [None, 7.0]]}})["broker"] == "UNKNOWN" == words(capture={"buys": {"QQA.US": [[50.0, 10.0], [None, 10.0]]}})["broker"]
    assert receipt(run(capture={"day_buys": {"QQA.US": 5.0}}))["evidence"]["broker_capture"]["day_buys"] == {"QQA.US": 5.0}


# ---------------------------------------------------------------- D5
def test_d5_sealed_once_and_a_repeated_run_writes_nothing():
    s = Store()
    first = receipt()
    assert R.record(s, first, "1") == "sealed" and s.kinds() == ["body", "seal", "seal", "proof", "proof"] and said(s) == json.loads(R.canonical(first))
    other = receipt(run([row(Qty=21)]))
    for again in (first, other):
        assert R.record(s, again, "2").startswith("already sealed") and len(s.data) == 5


@pytest.mark.parametrize("step", range(1, 10))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_d5_a_write_cut_short_anywhere_leaves_one_decision_after_the_next_run(step, how):
    """The next run finds the purchase withdrawn. A proof that stood before it has decided the session (the withdrawal follows); a seal without
    one has not, and is not proved by a run that no longer stands by the purchase (P1-2 of ChatGPT's review of eaf15b1a: it was, until
    1.0.5's last correction). A run that stands by it again proves it: one decision, and never the later one beside it."""
    s = Store(cut=(step, how))
    first, late = receipt(), gone()
    try:
        R.record(s, first, "1")
    except (ConnectionError, RuntimeError):
        pass
    seal, proof = ({r["kind"] for r in s.data if r["row_kind"] == what} for what in ("seal", "proof"))
    s.cut = None
    word = R.record(s, late, "2")
    end = R.decision_of(s.data, "2027-01-04", True)
    left = "rehearsal-primary" in seal - proof
    for source in R.SOURCES:                                                 # each source by itself; the list without a name to buy says the same in both
        if source == "primary" and left:
            assert end["sources"][source]["day"] == "technical" and end["sources"][source]["bought"] == 0 and source not in end["parts"], word
            continue
        mine = first if "rehearsal-" + source in seal else late
        assert end["sources"][source] == json.loads(R.canonical(mine))["sources"][source] and end["parts"][source]["built_at"] == mine["built_at"], word
    assert len(s.seals()) == 2 and end["kind"] == ("technical" if left else "economic")
    R.record(s, first, "3")
    end = R.decision_of(s.data, "2027-01-04", True)
    assert end["kind"] == "economic" and end["sources"]["primary"] == json.loads(R.canonical(first if "rehearsal-primary" in seal else late))["sources"]["primary"] and len(s.seals()) == 2


def test_d5_the_clock_of_the_store_rules():
    """ChatGPT P1-2: a seal written or read back after the open must not count, whoever asks and whenever."""
    want = {1: [], 2: ["body"], 3: ["body"], 4: ["body", "seal", "seal"], 5: ["body", "seal", "seal"], 6: ["body", "seal", "seal"]}
    for step, kinds in want.items():
        s = Store(clock={step: OPENS})
        assert R.record(s, receipt(), "1").startswith("too late"), step
        assert s.kinds() == kinds and R.decision_of(s.data, "2027-01-04", True) is None and R.record(s, receipt(), "2").startswith("too late") and s.kinds() == kinds
    for step in (7, 8, 9):                                                   # the seal was seen before the open; its proof may land later
        s = Store(clock={step: OPENS + dt.timedelta(minutes=3)})
        assert R.record(s, receipt(), "1") == "sealed" and R.decision_of(s.data, "2027-01-04", True)
    for hours, said in ((-5, "too early"), (1, "too late")):
        s = Store(now=OPENS + dt.timedelta(hours=hours))
        assert R.record(s, receipt(), "1") == said + ": nothing written" and s.data == []


def test_d5_a_burnt_name_takes_the_next():
    s = Store()
    s.names["tfb_receipt_seal_20270104_rehearsal-primary_1"] = "failed"
    assert R.record(s, receipt(), "1") == "sealed" and len(s.seals()) == 2
    s = Store()
    s.names.update({"tfb_receipt_seal_20270104_rehearsal-primary_%d" % n: "failed" for n in (1, 2, 3)})
    with pytest.raises(RuntimeError, match="has failed"):
        R.record(s, receipt(), "1")


@pytest.mark.parametrize("what", ["running", "unknown"])
def test_d5_a_job_that_runs_is_waited_for_and_never_written_beside(what):
    """ChatGPT P1-3: writer B met A's name in flight, wrote a second seal, and A's then landed too."""
    s, a, b = Store(), receipt(), receipt(run([row(status="INVALIDATED")]))
    name = "tfb_receipt_seal_20270104_rehearsal-primary_1"
    s.names[name] = what
    with pytest.raises(R.Pending):
        R.record(s, b, "2")
    assert s.seals() == [] and R.decision_of(s.data, "2027-01-04", True) is None
    body = R.canonical(a)
    base = {"session": "2027-01-04", "kind": "rehearsal-primary", "sha256": R.digest(body), "receipt_id": R.receipt_id("2027-01-04", R.digest(body)), "written_at": NOW, "run_id": "1"}
    s.data += [dict(base, kind="rehearsal-economic", row_kind="body", body=body), dict(base, row_kind="seal", body=None)]                    # A lands
    s.names[name] = "done"
    assert R.record(s, b, "3") == "sealed" and len(s.seals()) == 2            # b no longer stands by A's purchase: the other list alone has its decision
    end = R.decision_of(s.data, "2027-01-04", True)
    assert (end["sources"]["primary"]["day"], end["sources"]["primary"]["bought"], end["sources"]["rebound_list"]["day"]) == ("technical", 0, "NO BUY")
    assert R.record(s, receipt(), "4") == "sealed" and len(s.seals()) == 2      # A's own receipt once more: it stands by the purchase
    end = R.decision_of(s.data, "2027-01-04", True)
    assert end["sources"]["primary"] == json.loads(body)["sources"]["primary"] and end["parts"]["primary"]["receipt_id"] != end["parts"]["rebound_list"]["receipt_id"]


def test_d5_two_seals_on_two_receipts_are_a_conflict_and_no_decision():
    s, t = Store(), Store()
    R.record(s, receipt(), "1")
    R.record(t, receipt(run([row(status="INVALIDATED")])), "2")
    with pytest.raises(R.Conflict):
        R.decision_of(s.data + t.data, "2027-01-04", True)
    s.data += t.seals()
    with pytest.raises(R.Conflict):
        R.record(s, receipt(), "3")
    assert R.decision_of([*t.data, *t.data], "2027-01-04", True)                     # the same rows twice are one


def test_d5_a_body_that_does_not_come_back_whole_is_not_sealed():
    s = Store()
    rows = s.rows

    def torn(day):
        got, now, job = rows(day)
        return [dict(r, body=(r["body"] or "")[:-3]) for r in got], now, job
    s.rows = torn
    with pytest.raises(RuntimeError, match="not read back whole"):
        R.record(s, receipt(), "1")
    assert s.seals() == []


# ---------------------------------------------------------------- D6
def test_d6_a_technical_receipt_yields_to_a_whole_one():
    s = Store()
    tech = R.build(None, DAY1, NOW, {})
    assert R.record(s, tech, "1") == "sealed" and R.decision_of(s.data, "2027-01-04", True)["kind"] == "technical"
    assert R.record(s, tech, "2").startswith("already") and R.record(s, receipt(), "3") == "sealed"
    assert R.decision_of(s.data, "2027-01-04", True)["kind"] == "economic" and R.record(s, tech, "4").startswith("already") and len(s.seals()) == 3


def test_d6_what_does_not_count():
    s = Store()
    R.record(s, receipt(), "1")
    body, seal, other_seal, proof, other_proof = s.data
    day = "2027-01-04"
    assert R.decision_of([body, seal, proof], day, True)["sources"]["rebound_list"]["day"] == "technical"      # its own seal is not there
    assert R.decision_of([body, seal, other_proof], day, True) is None and R.decision_of([body, other_seal, other_proof], day, True)["sources"]["primary"]["day"] == "technical"
    for rows in ([body], [seal], [], [body, seal], [body, proof], [seal, proof], [dict(body, body=body["body"].replace("QQA", "QQZ")), seal, proof],
                 [body, dict(seal, kind="rehearsal-technical"), proof], [body, seal, dict(proof, kind="rehearsal-technical")], [body, seal, dict(proof, receipt_id="x")],
                 [body, seal, dict(proof, sha256="0" * 64)]):
        assert R.decision_of(rows, day, True) is None
    for when in (OPENS, OPENS + dt.timedelta(hours=1), OPENS - dt.timedelta(hours=5), None):
        said = json.dumps({"read_at": when.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if when else None, "job": "j"})
        assert R.decision_of([body, seal, dict(proof, body=said)], day, True) is None, when
    assert R.decision_of([body, seal, dict(proof, body="{")], day, True) is None and R.decision_of([body, seal, proof], "2027-01-05", True) is None
    assert R.missing_sessions([day], dt.date(2026, 12, 31), dt.date(2027, 1, 6)) == ["2026-12-31", "2027-01-05", "2027-01-06"]


def test_d6_one_digest_one_session_and_one_order_over_the_three_rows():
    s = Store()
    R.record(s, receipt(), "1")
    body, seal, _s, proof, _p = s.data
    day, other, m = "2027-01-04", "f" * 64, dt.timedelta(minutes=1)
    get = lambda *rows: R.decision_of(rows, day, True)  # noqa: E731
    assert get(body, seal, proof)
    for rows in ((body, dict(seal, sha256=other), dict(proof, sha256=other)), (dict(body, sha256=other), dict(seal, sha256=other), dict(proof, sha256=other)),      # ChatGPT P1-3
                 (dict(body, session="2027-01-05"), seal, proof), (body, dict(seal, session="2027-01-05"), proof), (body, seal, dict(proof, session="2027-01-05")),
                 (dict(body, written_at=seal["written_at"] + m), seal, proof), (body, dict(seal, written_at=proof["written_at"] + m), proof),
                 (body, seal, dict(proof, written_at=proof["written_at"] - m)), (body, seal, dict(proof, body=proof["body"].replace("job-", "").replace('"job":"6"', '"job":""')))):
        assert get(*rows) is None, rows


def test_d6_a_rehearsal_and_a_decision_of_record_are_apart():
    """ChatGPT P1-5: a rehearsal took the session's seal and a whole official receipt came too late."""
    s, day = Store(), "2027-01-04"
    assert R.record(s, receipt(), "1") == "sealed" and R.decision_of(s.data, day) is None and R.decision_of(s.data, day, True)["class"] == "rehearsal"
    assert R.record(s, of_record(), "2") == "sealed" and R.decision_of(s.data, day)["class"] == "of record" and R.decision_of(s.data, day, True)["class"] == "rehearsal"
    t = Store()
    R.record(t, of_record(), "1")
    relabelled = [dict(x, kind=x["kind"].replace("rehearsal-", "")) for x in s.data[:5]]
    assert R.decision_of(relabelled, day) is None                            # a rehearsal under an official name is none


def test_d6_a_purchase_that_the_plan_withdraws_before_the_open():
    day, key = "2027-01-04", ("primary", "QQA.US")
    s = Store()
    R.record(s, receipt(), "1")
    before = R.decision_of(s.data, day, True)
    assert R.withdrawals_of(s.data, day, True) == {} and R.record(s, receipt(), "2") == "already sealed: nothing written"
    s.now = OPENS - dt.timedelta(seconds=1)
    assert R.record(s, gone(), "3") == "already sealed: 1 purchase(s) withdrawn since"
    kept = json.loads([r for r in s.data if r["row_kind"] == "withdrawal"][0]["body"])["evidence"]
    assert kept["transitions"][-1]["to"] == "INVALIDATED" and kept["look"]["at"] == "2027-01-04T12:50:00Z" and len(kept["publication_sha256"]) == 64      # what it rests on
    assert list(R.withdrawals_of(s.data, day, True)) == [key] and R.withdrawals_of(s.data, day) == {} and R.decision_of(s.data, day, True) == before
    n = len(s.data)
    assert R.record(s, gone(), "4") == "already sealed: nothing written" and len(s.data) == n
    technical = R.build(dict(run(GONE, pub=later(GONE)), at=(NOW - dt.timedelta(hours=3)).isoformat()), DAY1, NOW, {})
    other = gone([row(status="INVALIDATED", Qty=21)])
    for then in (technical, other):                                         # evidence that is not whole, or another ticket, withdraws nothing
        t = Store()
        R.record(t, receipt(), "1")
        assert "withdrawn" not in R.record(t, then, "2") and R.withdrawals_of(t.data, day, True) == {}


@pytest.mark.parametrize("step,counts", [(1, False), (3, False), (5, True)])
def test_d6_a_withdrawal_read_back_after_the_open_does_not_count(step, counts):
    s = Store()
    R.record(s, receipt(), "1")
    s.step, s.clock = 0, {step: OPENS + dt.timedelta(seconds=1)}
    R.record(s, gone(), "2")
    assert bool(R.withdrawals_of(s.data, "2027-01-04", True)) is counts


def test_d6_a_seal_without_a_proof_is_not_proved_by_the_run_that_withdraws_its_purchase():
    """ChatGPT P1-1 of 1df5c93c: the last run before the open proved an earlier seal and lost the withdrawal that it had in hand. And P1-2 of
    eaf15b1a: between that proof and the withdrawal's own the purchase was one of record. It has none of the two now: nothing to withdraw."""
    s, day = Store(cut=(7, "before")), "2027-01-04"
    with pytest.raises(ConnectionError):
        R.record(s, receipt(), "1")
    assert s.kinds() == ["body", "seal", "seal"]
    s.cut, s.now = None, OPENS - dt.timedelta(seconds=1)
    assert R.record(s, gone(), "2") == "sealed: a receipt of an earlier run is the decision" and s.kinds().count("proof") == 1      # the other list's
    end = R.decision_of(s.data, day, True)["sources"]
    assert not R.withdrawals_of(s.data, day, True) and (end["primary"]["day"], end["primary"]["bought"], end["rebound_list"]["day"]) == ("technical", 0, "NO BUY")
    s = Store()
    R.record(s, receipt(), "1")
    assert "1 purchase(s) withdrawn since" in R.record(s, gone(), "2") and list(R.withdrawals_of(s.data, day, True)) == [("primary", "QQA.US")]
    early = [dict(x, written_at=x["written_at"] - dt.timedelta(days=1)) if x["row_kind"] == "withdrawal" else x for x in s.data]
    assert R.withdrawals_of(early, day, True) == {}                          # written before the seal it speaks of


def test_d6_what_recovers_in_one_source_changes_nothing_of_the_other():
    """ChatGPT P1-1 of def76202: the list came back whole at 13:10 and the withdrawal of 13:05 was gone, the purchase stood again."""
    no_list, key = {"sources": {"primary": dict(WHOLE), "rebound_list": {"mode": "on", "whole": False}}}, ("primary", "QQA.US")
    two, day, s = [row(), GONE[1]], "2027-01-04", Store()
    first = receipt(run(two, pub=publication(two, cut=no_list)))
    assert R.record(s, first, "1") == "sealed" and [r["kind"] for r in s.seals()] == ["rehearsal-primary", "rehearsal-technical"]
    got = R.decision_of(s.data, day, True)
    assert got["kind"] == "technical" and (got["sources"]["primary"]["day"], got["sources"]["rebound_list"]["day"]) == ("BUY", "technical")
    assert "1 purchase(s)" in R.record(s, gone(cut=no_list), "2") and list(R.withdrawals_of(s.data, day, True)) == [key]
    assert R.record(s, receipt(), "3") == "sealed"                           # both whole now, and the plan's row reads OPEN
    got = R.decision_of(s.data, day, True)
    assert got["kind"] == "economic" and got["sources"]["rebound_list"]["day"] == "NO BUY" and got["parts"]["primary"]["receipt_id"] != got["parts"]["rebound_list"]["receipt_id"]
    assert got["sources"]["primary"] == json.loads(R.canonical(first))["sources"]["primary"] and list(R.withdrawals_of(s.data, day, True)) == [key]


def test_d6_a_withdrawal_is_a_later_look_of_the_same_chain():
    """ChatGPT P1-1 of def76202: a snapshot of 12:20 that said INVALIDATED came in after the decision of 12:45 and withdrew it."""
    first, by = receipt(), NOW
    since = lambda later_, source="primary", by=by, of=first: R.withdrawn_since(of, later_, source, by)  # noqa: E731
    assert since(gone()) == ["QQA.US"] and since(first) == [] and since(gone(), "rebound_list") == []
    stale = receipt(run(GONE))                                               # one look, as many as the sealed one has
    early = gone(at="2027-01-04T12:30:00Z")                                  # a look before the sealed one's
    another = gone(cut={"at": "2027-01-04T08:21:00Z"})                       # another cut

    def changed(edit):
        got = json.loads(R.canonical(gone()))
        edit(got["evidence"]["publication"])
        return got
    # ChatGPT P1-5 of 7353ffd9: the whole line of that row and that name, and no look or price after the store's clock or the open
    for later_ in (stale, early, another, changed(lambda r: r["looks"][0].update(at="2027-01-04T12:00:00Z")), changed(lambda r: r["transitions"].pop()),
                   changed(lambda r: r["transitions"][0].update(price=51.0)), changed(lambda r: r["transitions"][-1].update(symbol="QQX.US")), changed(lambda r: r["transitions"][-1].update({"from": "WAIT"})),
                   changed(lambda r: r["transitions"][-1].update(row=1)), changed(lambda r: r["transitions"][-1].update(quote_at="2027-01-04T12:51:00Z")), changed(lambda r: r["transitions"][-1].update(quote_at=None))):
        assert since(later_) == []
    assert since(gone(), by=dt.datetime(2027, 1, 4, 12, 49, tzinfo=UTC)) == []
    at = lambda minute: R.build(dict(run(GONE, pub=later(GONE, at="2027-01-04T14:%d:00Z" % minute)), at="2027-01-04T14:29:00+00:00"), DAY1, dt.datetime(2027, 1, 4, 14, 29, tzinfo=UTC), {})  # noqa: E731
    assert since(at(31), by=OPENS + dt.timedelta(minutes=2)) == [] and since(at(29), by=OPENS + dt.timedelta(minutes=2)) == ["QQA.US"]


def test_d6_no_look_of_after_the_open_or_after_the_stores_clock():
    late = run(GONE, pub=later(GONE, at="2027-01-04T14:31:00Z"))
    late["at"] = "2027-01-04T14:28:00+00:00"
    got = R.build(late, DAY1, dt.datetime(2027, 1, 4, 14, 28, tzinfo=UTC), {})
    assert got["kind"] == "technical" and any("after the open" in w for w in got["faults"])                              # the five minutes of the clocks do not cross the open
    s = Store(now=dt.datetime(2027, 1, 4, 12, 39, tzinfo=UTC))
    assert "later time than the store's clock" in R.record(s, receipt(), "1") and s.data == []             # the look was at 12:40


@pytest.mark.parametrize("step", range(1, 6))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_d6_a_withdrawal_cut_short_is_completed(step, how):
    s = Store()
    R.record(s, receipt(), "1")
    s.step, s.cut = 0, (step, how)
    try:
        R.record(s, gone(), "2")
    except (ConnectionError, RuntimeError):
        pass
    s.cut = None
    R.record(s, gone(), "3")
    assert len(R.withdrawals_of(s.data, "2027-01-04", True)) == 1


# ---------------------------------------------------------------- D7
def test_d7_the_log_and_the_switch(tmp_path, capsys):
    f = tmp_path / "run.json"
    f.write_text(json.dumps(run()))
    for word in (None, "off", "rehearse", "true"):
        s = Store()
        env = {} if word is None else {"TFB_RECEIPT_WRITE": word}
        assert R.main(["--input", str(f)], now=NOW, store=s, env=env) == 0 and s.data == [] and s.step == 0
    s = Store()
    assert R.main(["--input", str(f)], now=NOW, store=s, env={"TFB_RECEIPT_WRITE": "on"}) == 0 and len(s.seals()) == 2
    assert R.main(["--input", str(tmp_path / "none.json")], now=NOW, store=Store(), env={"TFB_RECEIPT_WRITE": "on"}) == 0
    assert R.main(["--input", str(f)], now=NOW, store=Store(cut=(2, "before")), env={"TFB_RECEIPT_WRITE": "on"}) == 1      # the store fails as the receipt is written
    lost = Store(cut=(1, "before"))                                           # 1.0.2: it fails as the session before is read - that day's proof is not known,
    assert R.main(["--input", str(f)], now=NOW, store=lost, env={"TFB_RECEIPT_WRITE": "on"}) == 0 and [r["kind"] for r in lost.seals()] == ["rehearsal-technical"]      # and the receipt is technical
    s = Store()
    assert R.main(["--input", str(f)], now=OPENS, store=s, env={"TFB_RECEIPT_WRITE": "on"}) == 0 and s.data == []
    said = capsys.readouterr().out
    assert "QQ" not in said and "46.0" not in said and "50.5" not in said and "NOT RECORDED: ConnectionError" in said and "sealed" in said


def test_d7_the_store_asks_bigquery_once_a_name(monkeypatch):
    from scripts import archive_to_bigquery as bq
    calls = []

    class Http:
        end = "1000"

        def get(self, url, **k):
            if "/jobs/q1" in url:
                return SimpleNamespace(status_code=200, json=lambda: {"status": {"state": "DONE"}, "statistics": {"startTime": "1", "endTime": Http.end}})
            return SimpleNamespace(status_code=404, json=lambda: {})

        def post(self, url, **k):
            calls.append((url, k["json"]))
            if url.endswith("/queries"):
                return SimpleNamespace(status_code=200, json=lambda: {"jobComplete": True, "totalRows": "1", "jobReference": {"jobId": "q1", "location": "US"}, "rows": [
                    {"f": [{"v": json.dumps({"receipt_id": None, "written_at": None})}]}]})
            return SimpleNamespace(status_code=200, json=lambda: {})
    s = R.Store(Http(), "p-1", "d", "US")
    s.ensure()
    assert calls[0][1]["schema"]["fields"] == R.SCHEMA
    assert s.rows("2027-01-04") == ([], dt.datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC), "q1") and calls[1][1]["useQueryCache"] is False       # the job's END
    for Http.end in (None, "", "soon"):                                      # an end that is not known proves nothing
        with pytest.raises(RuntimeError, match="end of the reading job"):
            s.rows("2027-01-04")
    monkeypatch.setattr(bq, "_load", lambda *a: (_ for _ in ()).throw(RuntimeError("load x: start HTTP 409: Already Exists: Job p:j")))
    assert s.add({"a": 1}, "j") is False
    monkeypatch.setattr(bq, "_load", lambda *a: (_ for _ in ()).throw(RuntimeError("load x: start HTTP 500")))
    with pytest.raises(RuntimeError):
        s.add({"a": 1}, "j")
    with pytest.raises(RuntimeError):
        R.Store(Http(), "", "d", "US")
    for answer, want in (({"status": {"state": "DONE"}}, "done"), ({"status": {"state": "DONE", "errorResult": {"message": "x"}}}, "failed"),
                         ({"status": {"state": "RUNNING"}}, "running"), ({"status": {"state": "PENDING"}}, "running"), ({}, "unknown")):
        monkeypatch.setattr(Http, "get", lambda self, url, **k: SimpleNamespace(status_code=200, json=lambda: answer))
        assert s.job("j") == want
    monkeypatch.setattr(Http, "get", lambda self, url, **k: SimpleNamespace(status_code=404, json=lambda: {"status": {"state": "DONE"}}))
    assert s.job("j") == "unknown"
    # run as it stands on BigQuery on 23 Dec 2026, over a table given in line: one row for the day, one row of nulls for a day without any
    assert " AT " not in s.sql("2027-01-04").upper().replace("CREATED AT", "") and "written_at" in s.sql("2027-01-04")
    monkeypatch.setattr(Http, "post", lambda self, url, **k: SimpleNamespace(status_code=200, json=lambda: {"jobComplete": True, "totalRows": "3", "rows": [
        {"f": [{"v": "{}"}]}]}))
    with pytest.raises(RuntimeError, match="not read whole"):
        s.rows("2027-01-04")


# ---------------------------------------------------------------- D8
@pytest.mark.parametrize("lost", ["_Run_exit_plan", "_Run_rebound_watch", pp.TAB])
def test_d8_one_tab_that_cannot_be_read_takes_nothing_from_the_others(lost, tmp_path, monkeypatch, _env):  # noqa: F811
    """ChatGPT P1-3 of 4e3a0559: a fault of a producer's tab left no file, and a valid purchase was technical."""
    out, read = tmp_path / "in.json", dp._read
    monkeypatch.setenv("TFB_RECEIPT_OUT", str(out))
    rows = [HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", **OPEN)]
    b = book(rows)
    from tests.test_today_action_plan import Sheet
    for t in ("_Run_exit_plan", "_Run_rebound_watch", pp.TAB):
        b.tabs[t] = Sheet([["here"]])

    def torn(book_, tab, *a, **k):
        if tab == lost:
            raise RuntimeError("503")
        return read(book_, tab, *a, **k)
    monkeypatch.setattr(dp, "_read", torn)
    from scripts import today_action_plan as tap
    assert tap.run_once(False, book=b, now=TAP_NOW, capture=capture()) == 0
    got = json.loads(out.read_text())
    have = {"_Run_exit_plan": got["producers"]["exit_plan"], "_Run_rebound_watch": got["producers"]["rebound_watch"], pp.TAB: got["publication"]}
    assert {k for k, v in have.items() if not v} == {lost} and len(got["ledger_grid"]) == 2


def test_d8_the_action_plan_leaves_the_run(tmp_path, monkeypatch, _env, capsys):  # noqa: F811
    from scripts import today_action_plan as tap
    out = tmp_path / "in.json"
    monkeypatch.setattr(tap, "PAPER_ONLY", True)
    monkeypatch.setenv("TFB_RECEIPT_OUT", str(out))
    rows = [HDR, lrow(DAY, "PICK", 1, "QQB.US", "OPEN", **OPEN), lrow("2026-01-02", "PICK", 1, "QQC.US", "OPEN", **OPEN)]
    assert tap.run_once(True, book=book(rows), now=TAP_NOW, capture=capture()) == 0 and not out.exists()
    assert tap.run_once(False, book=book(rows), now=TAP_NOW, capture=capture()) == 0
    got = json.loads(out.read_text())
    assert len(got["ledger_grid"]) == 2 and got["ledger_grid"][0] == HDR and got["publication"] == [] and got["capture"]["ok"] and len(got["capture"]["sha256"]) == 64
    assert "ledger" not in got and got["producers"] == {"exit_plan": [], "rebound_watch": []} and got["d"]["paper"] is True and got["d"]["final"] and got["at"] == TAP_NOW.isoformat()
    monkeypatch.setenv("TFB_RECEIPT_OUT", str(tmp_path / "no" / "in.json"))
    assert tap.run_once(False, book=book(rows), now=TAP_NOW, capture=capture()) == 0 and "was not left" in capsys.readouterr().out
    out.unlink()
    monkeypatch.delenv("TFB_RECEIPT_OUT")
    assert tap.run_once(False, book=book(rows), now=TAP_NOW, capture=capture()) == 0 and not out.exists()


def _all_env(name):
    y = yaml.safe_load((ROOT / ".github/workflows" / (name + ".yml")).read_text(encoding="utf-8"))
    blocks = [y.get("env") or {}] + [j.get("env") or {} for j in y["jobs"].values()] + [
        s.get("env") or {} for j in y["jobs"].values() for s in j["steps"] if "receipt" not in s.get("name", "")]
    return [(k, str(v)) for b in blocks for k, v in b.items()]


def test_d8_the_step_has_every_setting_of_the_four_workflows_with_its_own_expression():
    want = {}
    for name in R.SETTINGS_FROM:
        for k, v in _all_env(name):
            if k.startswith("TFB_") and "secrets." not in v and "inputs." not in v and not k.endswith("_ID") and k != "TFB_RECEIPT_OUT":
                assert want.setdefault(k, v) == v, k                                   # one name, one meaning, in every workflow
    y = yaml.safe_load((ROOT / ".github/workflows/today_action_plan.yml").read_text(encoding="utf-8"))
    steps = y["jobs"]["today_plan"]["steps"]
    env = steps[-1]["env"]
    assert "decision_receipt.py" in steps[-1]["run"] and steps[-1]["continue-on-error"] is True and "always()" in steps[-1]["if"]
    assert sorted(env["RECEIPT_SETTINGS"].split()) == sorted(want) and {k: str(env[k]) for k in want} == want
    assert env["TFB_RECEIPT_WRITE"] == "${{ vars.TFB_RECEIPT_WRITE || 'off' }}" and len(want) > 150
    assert "upload-artifact" not in json.dumps(y) and steps[-2]["env"]["TFB_RECEIPT_OUT"].startswith("${{ runner.temp }}")


def test_d8_pins_and_ci():
    pins = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert R.__version__ == "1.0.6" and '("decision_receipt", "1.0.6", ' in pins and '("today_action_plan", "1.20.2", ' in pins and '("plan_publication", "1.1.3", ' in pins and '("daily_plan", "1.40.3", ' in pins
    assert "tests/test_decision_receipt.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


@pytest.mark.parametrize("stops,word", [([[9.0, 7.0], [None, 7.0]], "BLOCK"), ([[9.0, 7.0], [None, 3.0]], "UNKNOWN"), ([[9.0, 7.0], [9.5, 7.0]], "BLOCK"), ([[9.0, 10.0]], "PASS"), ([[None, 11.0]], "BLOCK")])
def test_d4_shares_of_a_stop_count_whether_its_price_was_read_or_not(stops, word):
    """ChatGPT P1-3 of da0d4ce1: fourteen shares under confirmed stops, ten held, and protection was UNKNOWN."""
    got = receipt(run(capture={"stops": {"QQH.US": stops}}))["readiness"]["protection"]
    assert got["word"] == word and ("MORE_SHARES_THAN_HELD" in got["why"]) is (word == "BLOCK")


def day_of(changes, rows=None, now=None):
    """The kind and the first fault of a receipt on a record with its moments changed."""
    rows = [row(), GONE[1]] if rows is None else rows
    pub = record(rows)
    changes(pub)
    got = R.build(run(rows, pub=pp.cells(pub)), DAY1, now or NOW, {"GITHUB_SHA": "c0ffee"})
    return got["kind"], "; ".join(got["faults"])


def test_d3_the_moments_of_a_day_follow_each_other():
    """ChatGPT P1-5 of da0d4ce1, its four cases and their neighbours."""
    def cut_at(t):
        return lambda pub: pub["cut"].update(at=t)

    def used(t):
        def change(pub):
            look = dict(pub["looks"][0], at="2027-01-04T12:41:00Z", used_at=t, made=False)
            pub["looks"].append(look)
            pub["transitions"].append({"row": 0, "symbol": "QQA.US", "from": "OPEN", "to": "INVALIDATED", "at": look["at"], "used_at": t, "price": 45.0, "quote_at": "2027-01-04T06:59:00Z"})
            pub["status"].update(at=look["at"], used_at=t, made=False)
        return change
    assert day_of(lambda pub: None) == ("economic", "") and day_of(cut_at("2027-01-04T12:40:00Z"))[0] == "economic"
    assert "follow each other" in day_of(cut_at("2027-01-04T12:40:01Z"))[1]
    withdrawn = [dict(row(status="INVALIDATED"), **{"Status Reason": "at the stop"}), GONE[1]]
    def with_open(change):
        def both(pub):
            pub["transitions"] = [{"row": 0, "symbol": "QQA.US", "from": "", "to": "OPEN", "at": pub["looks"][0]["at"], "price": 50.0, "quote_at": "2027-01-04T12:39:00Z"}]
            change(pub)
        return both
    for t, kind in (("2027-01-04T07:00:00Z", "technical"), ("2027-01-04T12:39:59Z", "technical"), ("2027-01-04T12:40:00Z", "economic"), ("2027-01-04T12:41:00Z", "economic"), ("2027-01-04T12:41:01Z", "technical")):
        assert day_of(with_open(used(t)), withdrawn)[0] == kind, t
    store = dt.datetime(2027, 1, 4, 12, 39, 59, tzinfo=UTC)
    assert "future" in day_of(lambda pub: None, now=store)[1]                 # the store's clock is behind the look
    for at, why in (("2027-01-04T14:31:00+00:00", "after the open"), ("2027-01-04T12:39:59+00:00", "before the plan's last look")):
        got = R.build(dict(run(), at=at), DAY1, dt.datetime(2027, 1, 4, 14, 31, tzinfo=UTC), {})
        assert got["kind"] == "technical" and "after the open, or before the plan's last look" in "; ".join(got["faults"]), why


def test_d3_the_render_is_held_to_its_second():
    for second, kind in (("2027-01-04 10:50:07", "economic"), ("2027-01-04 11:20:00", "technical"), ("2027-01-04 10:51:07", "technical"), ("x", "technical")):
        assert day_of(lambda pub: pub["cut"].update(render_at=second))[0] == kind, second
    for second, late in (("2027-01-04 11:20:00", False), ("2027-01-04 11:20:01", True), (None, True)):      # cut at 11:20:00; without its second a render counts to the end of its minute
        pub = record([row(), GONE[1]], cut={"render": "2027-01-04 11:20", "render_at": second})
        assert any("render" in w for w in R.cut_faults(pub, {}, NOW)) is late, second


def test_d3_a_damaged_table_leaves_no_seat():
    """ChatGPT P1-6 of da0d4ce1: a column under another name, LOW1 without a price, and its seat went to a name of the rebound list."""
    for change in (lambda t: t["Global_Markets"].update(whole=False), lambda t: t.pop("Market_Leaders"), lambda t: t.clear()):
        def damage(pub, change=change):
            pub["cut"]["tables"] = json.loads(json.dumps(TABLES))
            change(pub["cut"]["tables"])
        kind, why = day_of(damage)
        assert kind == "technical" and "a table that the plan reads" in why


def test_d3_a_failed_look_takes_nothing_from_an_empty_decision_and_renews_none():
    """ChatGPT P1-4 of da0d4ce1, on the record; the whole path is in tests/test_plan_publication.py."""
    rows = [row(), GONE[1]]
    good, old = stood(), stood(at="2027-01-04T07:00:00Z", look="2027-01-04T07:00:01Z", cut={"render": "2027-01-04 09:50", "render_at": "2027-01-04 09:50:00", "sizing": None})
    assert receipt(run(rows, pub=publication(rows, earlier=[good])))["sources"]["primary"]["day"] == "NO BUY"
    assert receipt(run(rows, pub=publication(rows, earlier=[old])))["sources"]["primary"]["day"] == "BUY"
    # a receipt between the failed look and the next cut: the record's own last look says nothing, what stood does
    none = record([], cut=dict(good["cut"]), stood=good)
    none["status"]["made"] = none["looks"][-1]["made"] = False
    for keep, kind in ((none["stood"], "economic"), (None, "technical")):
        assert receipt(run([], pub=pp.cells(dict(none, stood=keep))))["kind"] == kind
    # P2 of 7de7f7c3: an empty cut of 13:10 in a record whose last look is of 12:40 is of no line of this day
    ahead = record(rows)
    ahead["earlier"] = [stood(at="2027-01-04T13:10:00Z", look="2027-01-04T13:11:00Z")]
    assert receipt(run(rows, pub=pp.cells(ahead)))["sources"]["primary"]["day"] == "BUY"


def test_d3_a_later_look_rests_on_its_own_tables():
    """ChatGPT P1-5 of 7de7f7c3: the cut was clean, a column of the calendar had another name at the last look, and the purchase stayed."""
    def look(tables, moved=False, last=True):
        def change(pub):
            pub["looks"].append(dict(pub["looks"][0], at="2027-01-04T12:41:00Z", made=False, tables_fault=tables))
            if moved:
                pub["transitions"].append({"row": 0, "symbol": "QQA.US", "from": "OPEN", "to": "WAIT", "at": "2027-01-04T12:41:00Z", "price": 60.0, "quote_at": "2027-01-04T12:39:00Z"})
            if last:
                pub["status"].update(at="2027-01-04T12:41:00Z", made=False)
            else:
                pub["looks"].append(dict(pub["looks"][0], at="2027-01-04T12:42:00Z", made=False))
                pub["status"].update(at="2027-01-04T12:42:00Z", made=False)
        return change
    waits = [row(status="WAIT"), GONE[1]]
    def opened(change):
        def both(pub):
            pub["transitions"] = [{"row": 0, "symbol": "QQA.US", "from": "", "to": "OPEN", "at": pub["looks"][0]["at"], "price": 50.0, "quote_at": "2027-01-04T12:39:00Z"}]
            change(pub)
        return both
    assert day_of(look(""))[0] == "economic" and "status rests on" in day_of(look("Calendar_Events"))[1]
    assert day_of(look("Calendar_Events", last=False))[0] == "economic"       # it changed nothing, and a whole look came after it
    assert day_of(opened(look("Calendar_Events", moved=True, last=False)), waits)[0] == "technical" and day_of(opened(look("", moved=True, last=False)), waits)[0] == "economic"
    assert day_of(lambda pub: pub["looks"][0].pop("tables_fault"))[0] == "technical"


@pytest.mark.parametrize("what", ["run", "capture", "look", "built"])
def test_d5_the_stores_clock_comes_after_every_moment_of_the_evidence(what):
    """ChatGPT P1-1 of 7de7f7c3: a run of 13:00 and a capture of 12:59:59 sealed at 12:59:57 on the store's clock, and a withdrawal of such a run accepted."""
    got = receipt()
    early = {"run": "2027-01-04T12:59:59+00:00", "capture": "2027-01-04T12:59:58+00:00", "look": "2027-01-04T12:59:59Z", "built": "2027-01-04T12:59:59+00:00"}[what]
    behind = NOW.replace(hour=12, minute=59, second=57)
    for r_, sealed_first in ((got, False), (gone(), True)):
        store = Store(now=NOW)
        if sealed_first:
            assert "sealed" in R.record(store, receipt(), "1")
        n = len(store.data)
        store.now = behind
        late = json.loads(R.canonical(r_))
        late["built_at"], late["evidence"]["run_at"] = ("2027-01-04T12:50:00+00:00",) * 2
        late["evidence"]["publication"]["status"]["at"] = late["evidence"]["publication"]["status"]["at"]
        if what == "run":
            late["evidence"]["run_at"] = early
        elif what == "built":
            late["built_at"] = early
        elif what == "capture":
            late["evidence"]["broker_capture"]["as_of"] = early
        else:
            late["evidence"]["publication"]["status"]["at"] = early
        assert "later time than the store's clock" in R.record(store, late, "2") and len(store.data) == n


def test_d6_a_withdrawal_on_a_call_of_a_later_time_is_none():
    """ChatGPT P1-1 of d493f427: AVOID stamped 12:20 at a look of 12:10, beside a live price of 12:09."""
    for row_at, want in (("2027-01-04T12:49:00Z", ["QQA.US"]), ("2027-01-04T12:50:00Z", ["QQA.US"]), ("2027-01-04T12:50:01Z", []), (None, ["QQA.US"])):
        then = json.loads(R.canonical(gone()))
        then["evidence"]["publication"]["transitions"][-1].update(row_at=row_at, price=50.0)
        assert R.withdrawn_since(receipt(), then, "primary", OPENS) == want, row_at
        then["evidence"]["publication"]["transitions"][-1]["price"] = 45.0      # at 46 its stop is: whatever the call's time, that price is under it
        assert R.withdrawn_since(receipt(), then, "primary", OPENS) == ["QQA.US"], row_at
    def later_row(pub):
        pub["status"]["names"]["QQA.US"]["row_at"] = "2027-01-04T12:40:01Z"
    assert "a call of the last look" in day_of(later_row)[1]
    assert "a high that the cut was made on" in day_of(lambda pub: pub["cut"]["sizing"]["names"]["QQA.US"].update(row_at="2027-01-04T08:20:01Z"))[1]


def test_d3_an_earlier_empty_cut_does_not_spoil_the_one_that_took_its_place():
    """ChatGPT P1-3 of d493f427: empty at 08:00 with a damaged calendar, a whole cut with a name at 08:10, a healthy look at noon, and both sources were technical."""
    rows = [row(), GONE[1]]
    def before(**look):
        def change(pub):
            pub["cut"]["at"] = "2027-01-04T08:10:00Z"
            pub["looks"].insert(0, dict(pub["looks"][0], **dict({"at": "2027-01-04T08:00:00Z", "made": True}, **look)))
        return change
    for look in ({"tables_fault": "Calendar_Events"}, {"settings_sha256": OTHER}, {}):
        assert day_of(before(**look), rows)[0] == "economic", look
    assert day_of(lambda pub: pub["looks"][0].update(tables_fault="Calendar_Events"), rows)[0] == "technical"      # the cut's own look


SECOND = "SECOND SOURCE - the rebound list of 2027-01-03, place 1"


def test_d3_a_name_of_an_unused_list_spoils_no_purchase():
    """ChatGPT P1-1 of 3f265a87, its first case: a calm market, and a name of the list that nobody asked for with a later time."""
    ok, odd = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "dividend": CLEARED, "earn": "CLEAR", "earn_seen": "2027-01-03 15:16"}, {"price": 30.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T08:20:01Z", "dividend": CLEARED, "earn": "CLEAR", "earn_seen": "2027-01-03 15:16"}
    rows = [row(), GONE[1]]
    for asked, want in ((False, ("BUY", "NO BUY")), (True, ("BUY", "technical"))):
        list_ = dict(listed(), read=0) if asked else {"mode": "on", "whole": True, "why": "", "said": "the market's state does not buy the list"}
        got = receipt(run(rows, pub=publication(rows, cut={"sources": {"primary": dict(WHOLE), "rebound_list": list_}, "considered": {"primary": {"QQA.US": ok}, "rebound_list": {"QQF.US": odd}}})))["sources"]
        assert (got["primary"]["day"], got["rebound_list"]["day"]) == want
    got = receipt(run(rows, pub=publication(rows, cut={"sources": {"primary": dict(WHOLE), "rebound_list": dict(listed(), read=1)}, "considered": {"primary": {"QQA.US": ok, "QQZ.US": odd}, "rebound_list": {"QQF.US": ok}}})))["sources"]
    assert {v["day"] for v in got.values()} == {"technical"}                  # the list was bought from with the seats that the first one left


@pytest.mark.parametrize("turned", [False, True])
def test_d6_a_later_time_of_one_source_does_not_hold_the_others_withdrawal(turned):
    """ChatGPT P1-1 of 3f265a87, its second and third case."""
    pair = [row(), row("QQF.US", labels=SECOND, Rank=2)]
    gone_, other = (1, 0) if turned else (0, 1)
    now_ = [dict(x) for x in pair]
    now_[gone_] = dict(now_[gone_], Status="INVALIDATED", **{"Status Reason": "withdrawn after the cut: the engine's call is now AVOID"})
    old = pp.read(publication(pair))
    pub = pp.read(later(now_, was=pair))
    pub["transitions"][-1].update(row_at="2027-01-04T12:49:00Z", why="withdrawn after the cut: the engine's call is now AVOID")
    first = receipt(run(pair, pub=pp.cells(old)))
    assert {k: v["day"] for k, v in first["sources"].items()} == {"primary": "BUY", "rebound_list": "BUY"}
    names, sources = [x["Symbol"] for x in pair], ["primary", "rebound_list"]
    pub["status"]["names"][names[other]]["row_at"] = "2027-01-04T12:51:00Z"
    then = receipt(run(now_, pub=pp.cells(pub)))
    assert then["sources"][sources[other]]["day"] == "technical" and then["sources"][sources[gone_]]["day"] == "NO BUY"
    assert R.withdrawn_since(first, then, sources[gone_], OPENS) == [names[gone_]] and R.withdrawn_since(first, then, sources[other], OPENS) == []


def test_d6_a_withdrawal_on_a_call_needs_the_time_of_the_call():
    """ChatGPT P1-2 of 3f265a87: AVOID on a row whose Last Updated was blank, beside a live price with a time."""
    call, band = "withdrawn after the cut: the engine's call is now AVOID", "withdrawn after the cut: the rebound list's check of today fails (no longer 20-50% under its high)"
    fresh = "withdrawn after the cut: the rebound list's check of today fails (fell 12.0% since its report of 2027-01-02)"
    for why, row_at, want in ((call, None, []), (band, None, []), (call, "#N/A", []), (call, "2027-01-04T12:49:00Z", ["QQA.US"]), (fresh, None, ["QQA.US"]), ("price 45 is at or below the stop 46", None, ["QQA.US"])):
        then = json.loads(R.canonical(gone()))
        then["evidence"]["publication"]["transitions"][-1].update(row_at=row_at, why=why, price=50.0)
        assert R.withdrawn_since(receipt(), then, "primary", OPENS) == want, (why, row_at)
        then["evidence"]["publication"]["transitions"][-1]["price"] = 46.0
        assert R.withdrawn_since(receipt(), then, "primary", OPENS) == ["QQA.US"], (why, row_at)


def test_d3_a_name_that_has_left_is_not_judged_again():
    """What happens to the price of a withdrawn or bought name at a later look changes nothing of the day."""
    rows = [row(status="INVALIDATED"), GONE[1]]
    def after(pub):
        pub["looks"].append(dict(pub["looks"][0], at="2027-01-04T12:50:00Z", made=False))
        pub["status"].update(at="2027-01-04T12:50:00Z", made=False)
        pub["status"]["names"]["QQA.US"]["row_at"] = pub["status"]["names"]["QQP.US"]["row_at"] = "2027-01-04T12:51:00Z"
    assert day_of(after, rows)[0] == "economic" and day_of(after)[0] == "technical"


@pytest.mark.parametrize("damage", [{"Stop": "48.5", "Zone Low": "48.5"}, {"Rank": "0"}, {"Rank": ""}, {"Qty": "0"}])
def test_d3_an_invalid_ticket_of_the_main_list_holds_the_seats_it_took(damage):
    """ChatGPT P1 of ca4998b9: the main list's day was technical for its ticket, and the rebound list, bought from with the seats left, was judged as if nothing were wrong."""
    ok = {"price": 50.0, "quote_at": "2027-01-04T07:55:00Z", "row_at": "2027-01-04T07:55:00Z", "dividend": CLEARED, "earn": "CLEAR", "earn_seen": "2027-01-03 15:16"}
    calm = {"mode": "on", "whole": True, "why": "", "said": "the market's state does not buy the list"}
    cut = lambda list_: {"sources": {"primary": dict(WHOLE), "rebound_list": list_}, "considered": {"primary": {"QQA.US": ok}, "rebound_list": {"QQF.US": ok}}}  # noqa: E731
    day = lambda rows, list_: {k: v["day"] for k, v in receipt(run(rows, pub=publication(rows, cut=cut(list_))))["sources"].items()}  # noqa: E731
    bad, second = row(**damage), row("QQF.US", labels=SECOND, Rank=901)
    assert day([row(), GONE[1]], dict(listed(), read=1)) == {"primary": "BUY", "rebound_list": "NO BUY"}
    assert day([bad, GONE[1]], dict(listed(), read=1)) == {"primary": "technical", "rebound_list": "technical"}      # no seat was left for it
    assert day([bad, second], dict(listed(), read=1)) == {"primary": "technical", "rebound_list": "technical"}       # one was
    assert day([bad, GONE[1]], calm) == {"primary": "technical", "rebound_list": "NO BUY"}
    assert day([row(), dict(second, **damage)], dict(listed(), read=1)) == {"primary": "BUY", "rebound_list": "technical"}      # the other way about it takes nothing


def test_d3_a_later_fault_of_the_main_list_leaves_the_rebound_list_alone():
    rows = [row(status="CHECK"), row("QQF.US", labels=SECOND, Rank=901)]
    got = receipt(run(rows, pub=publication(rows, cut={"sources": {"primary": dict(WHOLE), "rebound_list": dict(listed(), read=1)}})))["sources"]
    assert (got["primary"]["day"], got["rebound_list"]["day"]) == ("technical", "BUY")
