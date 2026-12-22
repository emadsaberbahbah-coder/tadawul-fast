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
from tests.test_tap_v1170_plan_caution import DAY, HDR, OPEN, book, capture, lrow  # noqa: F401
from tests.test_today_action_plan import NOW as TAP_NOW, _env  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
DAY1 = dt.date(2027, 1, 4)
NOW = dt.datetime(2027, 1, 4, 13, 0, tzinfo=UTC)                         # 08:00 New York, 90 minutes before the open
OPENS = dt.datetime(2027, 1, 4, 14, 30, tzinfo=UTC)


def row(sym="QQA.US", kind="PICK", status="OPEN", labels="", **kw):
    pick = kind == "PICK"
    base = {"Plan Date": "2027-01-04", "Cut At (Riyadh)": "2027-01-04 11:20", "Source Render": "r1", "Cut Quality": "VERIFIED", "Kind": kind, "Rank": 1,
            "Symbol": sym, "Status": status, "Labels": labels, "Waiting For": "" if pick else "the risk limit"}
    base.update({"Qty": 20, "Entry": 50.0, "Zone Low": 48.5, "Zone High": 50.5, "Stop": 46.0} if pick else {})
    return dict(dict.fromkeys(dp.LEDGER_HEADERS_1350, ""), **dict(base, **kw))


def grid_of(rows):
    return [list(dp.LEDGER_HEADERS_1350)] + [[r[h] for h in dp.LEDGER_HEADERS_1350] for r in rows]


def publication(rows, cut=None, status=None, no_cut=False, **top):
    names = {r["Symbol"]: {"quote_at": "2027-01-04T07:55:00Z", "earn_days": 40, "exdiv_days": None, "price": 50.0} for r in rows}
    mine = pp.day_rows(grid_of(rows), "2027-01-04")
    made = dict({"state": "cut" if rows else "empty", "at": "2027-01-04T08:20:00Z", "cut_at": "2027-01-04 11:20", "render": "r1", "quality": "VERIFIED", "names": names,
                 "commit": "c0ffee", "settings": {"TFB_PLAN_PICKS": "3"}, "files": pp.files(ROOT)}, **(cut or {}))
    return pp.cells(dict({"format": "1", "plan_date": "2027-01-04", "cut": None if no_cut else made,
                          "status": dict({"at": "2027-01-04T12:40:00Z", "rows": len(rows), "rows_sha256": pp.digest(mine), "names": names}, **(status or {}))}, **top))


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
    return {"at": NOW.isoformat(), "d": data, "ledger": rows, "ledger_grid": grid_of(rows), "publication": publication(rows) if pub is None else pub,
            "capture": dict(CAPTURE, **(capture or {}))}


def receipt(r=None, **env):
    return R.build(run() if r is None else r, DAY1, NOW, dict({"GITHUB_SHA": "c0ffee"}, **env))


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
        return [copy.deepcopy(r) for r in self.data if r["session"] == day], self.now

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
    second = row("QQA.US", labels="SKILL-UNPROVEN · SECOND SOURCE - the rebound list of 2027-01-03, place 1")
    rows = [row(), row("QQB.US", status="INVALIDATED", **{"Status Reason": "at the stop"}), row("QQP.US", "PIPELINE", ""), second]
    got = receipt(run(rows))
    p, b = got["sources"]["primary"], got["sources"]["rebound_list"]
    assert got["kind"] == "economic" and [(x["symbol"], x["decision"]) for x in p["decisions"]] == [("QQA.US", "BUY"), ("QQB.US", "NO BUY"), ("QQP.US", "NO BUY")]
    assert [x["symbol"] for x in b["decisions"]] == ["QQA.US"] and b["day"] == p["day"] == "BUY" and p["bought"] == 1
    assert [x["ledger_row"] for x in p["decisions"]] == rows[:3] and p["decisions"][1]["waits_for"] == "at the stop"
    assert p["decisions"][0]["pages"]["reading"] == "AGREE" and p["decisions"][0]["said_on_the_page"] == "PAPER BUY"
    h = got["holdings"][0]
    assert h["decision"] == "SELL HALF" and h["broker_stop"] == 9.0 and (h["quantity_touched"], h["quantity_remaining"]) == (4, 6.0) and got["mode"] == "paper"
    assert p["decisions"][0]["recommended"]["Qty"] == 20 and p["decisions"][0]["status_now"] == "OPEN" and p["decisions"][2]["recommended"] is None
    assert got["code"]["commit"] == "c0ffee" and all(re.fullmatch("[0-9a-f]{64}", v) for v in got["code"]["files"].values())
    held = receipt(run([row(status="WAIT"), row("QQB.US", status="EXECUTED"), row("QQC.US", status="INVALIDATED")]))
    assert held["kind"] == "economic" and [x["decision"] for x in held["sources"]["primary"]["decisions"]] == ["WAIT", "EXECUTED", "NO BUY"]
    assert held["sources"]["primary"]["bought"] == 0 and held["sources"]["primary"]["day"] == "NO BUY"
    empty = receipt(run([row("QQP.US", "PIPELINE", "")]))["sources"]
    assert empty["primary"]["day"] == "NO BUY" and empty["rebound_list"]["day"] == "NO BUY" and empty["rebound_list"]["decisions"] == []


def test_d2_settings_are_the_named_ones_and_the_body_is_one_text():
    got = receipt(RECEIPT_SETTINGS="TFB_PLAN_PICKS TFB_PLAN_COST OTHER", TFB_PLAN_PICKS="3", TFB_PLAN_COST="observe", OTHER="x", TFB_SECRET="s")
    assert got["settings_now"] == {"TFB_PLAN_COST": "observe", "TFB_PLAN_PICKS": "3"} and got["settings_changed_since_the_cut"] == []
    assert receipt(RECEIPT_SETTINGS="TFB_PLAN_PICKS", TFB_PLAN_PICKS="2")["settings_changed_since_the_cut"] == ["TFB_PLAN_PICKS"]
    assert got["evidence"]["publication"]["cut"]["settings"] == {"TFB_PLAN_PICKS": "3"} and got["evidence"]["broker_capture"]["sha256"] == "ab" * 32
    assert R.canonical(json.loads(R.canonical(got))) == R.canonical(got) and "NaN" not in R.canonical({"a": float("nan")}).replace('"nan"', "")


# ---------------------------------------------------------------- D3
def broken(name):
    two = [row(), row("QQP.US", "PIPELINE", "")]
    at = {"old run": -120, "future run": 30}
    if name in at:
        return dict(run(), at=(NOW + dt.timedelta(minutes=at[name])).isoformat())
    if name == "no zone":
        return dict(run(), at="2027-01-04T13:00:00")
    if name == "page missing":
        return run(missing=["Exit_Plan"])
    status = {"check": "CHECK", "blank status": "", "unknown status": "MAYBE"}
    if name in status:
        return run([row(status=status[name], **{"Status Reason": "no current price"})])
    ticket = {"no shares": {"Qty": -1}, "part of a share": {"Qty": 1.5}, "no quantity": {"Qty": ""}, "no stop": {"Stop": ""}, "stop over the zone": {"Stop": 49.0},
              "no limit": {"Zone High": ""}}
    if name in ticket:
        return run([row(**ticket[name])])
    if name == "a waiting pick without a ticket":
        return run([row(status="WAIT", Qty=0)])
    pub = {"no record": [], "half a record": publication(two)[:1], "record of another day": publication(two, plan_date="2027-01-03"),
           "rows changed since": publication([row(Qty=21), two[1]]), "a row less": publication(two[:1]), "another cut": publication(two, cut={"cut_at": "2027-01-04 08:25"}),
           "not verified": publication(two, cut={"quality": "UNVERIFIED"}), "no render": publication(two, cut={"render": ""}), "not cut": publication(two, cut={"state": "no"}),
           "cut without a record": publication(two, no_cut=True), "future cut": publication(two, cut={"at": "2027-01-04T14:00:00Z"}),
           "no cut time": publication(two, cut={"at": None}), "old status": publication(two, status={"at": "2027-01-04T09:30:00Z"}),
           "empty but rows": publication(two, cut={"state": "empty"})}
    if name in pub:
        return run(two, pub=pub[name])
    if name == "no plan at all":
        return run([], pub=publication([], cut={"state": "no"}))
    if name == "one name twice":
        return run([row(), row()])
    if name == "no name":
        return run([row(), row("", "PIPELINE", "")])
    return None                                                              # no run


@pytest.mark.parametrize("name", ["no run", "old run", "future run", "no zone", "page missing", "check", "blank status", "unknown status", "no shares", "part of a share",
                                  "no quantity", "no stop", "stop over the zone", "no limit", "a waiting pick without a ticket", "no record", "half a record",
                                  "record of another day", "rows changed since", "a row less", "another cut", "not verified", "no render", "not cut", "cut without a record",
                                  "future cut", "no cut time", "old status", "empty but rows", "no plan at all", "one name twice", "no name"])
def test_d3_each_fault_alone_makes_the_day_technical(name):
    assert R.faults(run(), DAY1, NOW) == []
    got = R.build(broken(name), DAY1, NOW, {})
    assert got["kind"] == "technical" and len(got["faults"]) == 1, got["faults"]
    assert all(s["day"] == "technical" for s in got["sources"].values()) and got["readiness"]["evidence"]["word"] == "BLOCK"


def test_d3_a_verified_page_without_a_name_is_a_decision():
    got = receipt(run([]))
    assert got["kind"] == "economic" and got["sources"]["primary"] == {"decisions": [], "bought": 0, "day": "NO BUY"}


def test_d3_a_missing_broker_does_not_make_the_day_technical():
    got = receipt(run(broker={"used": False, "why": "the newest capture is 40 h old"}, capture={"ok": False, "sha256": None}))
    assert got["kind"] == "economic" and got["readiness"]["broker"]["word"] == "UNKNOWN" and "the broker's capture has no digest" in got["rehearsal_because"]


def test_d3_a_receipt_is_a_rehearsal_until_everything_is_bound(tmp_path):
    assert receipt()["class"] == "rehearsal" and "the operating registry is not frozen" in receipt()["rehearsal_because"]
    for f in {*R.FILES, *pp.FILES}:
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f).write_bytes((ROOT / f).read_bytes())
    sha = __import__("hashlib").sha256((ROOT / "scripts/daily_plan.py").read_bytes()).hexdigest()

    def made(reg, **kw):
        (tmp_path / "config").mkdir(exist_ok=True)
        (tmp_path / R.REGISTRY).write_text(json.dumps(reg))
        return R.build(run(**kw), DAY1, NOW, {}, tmp_path)
    frozen = {"id": "O1", "version": "1.0.0", "status": "frozen", "parents": {"scripts/daily_plan.py": sha}}
    got = made(frozen)
    assert (got["class"], got["rehearsal_because"], got["registry"]["version"]) == ("of record", [], "1.0.0") and "parents" not in got["registry"]
    rows = [row(), row("QQP.US", "PIPELINE", "")]
    names = {"QQA.US": {"quote_at": None}}
    for reg, kw, why in ((dict(frozen, status="draft"), {}, "not frozen"), (dict(frozen, parents={"scripts/daily_plan.py": "0" * 64}), {}, "a parent"),
                         (dict(frozen, parents={"scripts/none.py": None}), {}, "a parent"), (frozen, {"pub": publication(rows, cut={"commit": None})}, "settings or the code"),
                         (frozen, {"pub": publication(rows, cut={"settings": {}})}, "settings or the code"),
                         (frozen, {"pub": publication(rows, cut={"files": {"scripts/daily_plan.py": "1" * 64}})}, "changed since the cut"),
                         (frozen, {"pub": publication(rows, cut={"names": names})}, "no quote time"), (frozen, {"capture": {"sha256": None}}, "no digest")):
        got = made(reg, **kw)
        assert got["class"] == "rehearsal" and len(got["rehearsal_because"]) == 1 and why in got["rehearsal_because"][0], got["rehearsal_because"]


# ---------------------------------------------------------------- D4
def test_d4_the_words():
    w = lambda **k: {a: b["word"] for a, b in receipt(run(**k))["readiness"].items()}  # noqa: E731
    assert w() == {"evidence": "PASS", "broker": "PASS", "protection": "PASS", "calendar": "PASS", "funding": "BLOCK"}
    lots = [holding(qty=4.0), holding(qty=6.0)]
    assert w(holdings=lots)["broker"] == "PASS" and w(holdings=[holding(), holding(symbol="5555.SR")])["broker"] == "PASS"         # another broker's
    for h in (dict(qty=9.0), dict(qty=None), dict(symbol="QQZ.US")):
        assert w(holdings=[holding(**h)])["broker"] == "BLOCK", h
    more = {"positions": {"QQH.US": 10.0, "QQX.US": 12.0}}                    # ChatGPT P1-6: twelve shares that only the broker knows
    assert w(capture=more)["broker"] == w(capture=more)["protection"] == "BLOCK" and w(capture={"positions": {}})["broker"] == "BLOCK"
    for part, name in (("stops", "QQX.US"), ("limits", "QQX.US"), ("stops_unsure", "QQX.US"), ("buys", "QQX.US")):
        assert w(capture={part: dict(CAPTURE[part], **{name: [[9.0, 5.0]]})})["broker"] == "BLOCK", part
    assert w(capture={"buys": {"QQA.US": [[50.0, 5.0]]}})["broker"] == "PASS"            # a purchase of today's plan
    for part in ({}, {"QQH.US": [[9.0, 5.0]]}, {"QQH.US": [[9.0, None]]}):
        assert w(capture={"stops": part})["protection"] == "BLOCK", part
    assert w(capture={"stops": {"QQH.US": [[9.0, 5.0], [8.0, 5.0]]}})["protection"] == "PASS"
    assert w(capture={"stops": {}, "stops_unsure": {"QQH.US": [[9.0, 10.0, "x"]]}})["protection"] == "UNKNOWN"
    assert w(capture={"unread": [1]})["broker"] == w(capture={"unread": [1]})["protection"] == "UNKNOWN"
    assert w(holdings=[], capture={"positions": {}, "stops": {}})["protection"] == "PASS"
    none = w(broker={"used": False, "why": "old"})
    assert none["broker"] == none["protection"] == "UNKNOWN" and w(broker={})["broker"] == "UNKNOWN" and w(capture={"ok": False})["broker"] == "UNKNOWN"
    assert w(ages={"Daily_Plan": 0.1, "Exit_Plan": None})["protection"] == "UNKNOWN" and w(paper=False)["funding"] == "UNKNOWN"
    assert all(v["word"] in ("BLOCK", "UNKNOWN") for k, v in R.build(None, DAY1, NOW, {})["readiness"].items() if k not in ("calendar",))


# ---------------------------------------------------------------- D5
def test_d5_sealed_once_and_a_repeated_run_writes_nothing():
    s = Store()
    first = receipt()
    assert R.record(s, first, "1") == "sealed" and s.kinds() == ["body", "seal", "proof"] and R.decision_of(s.data, "2027-01-04") == json.loads(R.canonical(first))
    other = receipt(run([row(status="INVALIDATED")]))
    for again in (first, other):
        assert R.record(s, again, "2").startswith("already sealed") and len(s.data) == 3


@pytest.mark.parametrize("step", range(1, 9))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_d5_a_write_cut_short_anywhere_leaves_one_decision_after_the_next_run(step, how):
    s = Store(cut=(step, how))
    first, late = receipt(), receipt(run([row(status="INVALIDATED")]))
    try:
        R.record(s, first, "1")
    except (ConnectionError, RuntimeError):
        assert R.decision_of(s.data, "2027-01-04") in (None, json.loads(R.canonical(first)))
    seal = s.seals()
    s.cut = None
    said = R.record(s, late, "2")
    end = R.decision_of(s.data, "2027-01-04")
    assert end == json.loads(R.canonical(first if seal else late)) and len({r["receipt_id"] for r in s.seals()}) == 1, said     # a seal that stands is proved


def test_d5_the_clock_of_the_store_rules():
    """ChatGPT P1-2: a seal written or read back after the open must not count, whoever asks and whenever."""
    want = {1: [], 2: ["body"], 3: ["body"], 4: ["body", "seal"], 5: ["body", "seal"]}
    for step, kinds in want.items():
        s = Store(clock={step: OPENS})
        assert R.record(s, receipt(), "1").startswith("too late"), step
        assert s.kinds() == kinds and R.decision_of(s.data, "2027-01-04") is None and R.record(s, receipt(), "2").startswith("too late") and s.kinds() == kinds
    for step in (6, 7):                                                      # the seal was seen before the open; its proof may land later
        s = Store(clock={step: OPENS + dt.timedelta(minutes=3)})
        assert R.record(s, receipt(), "1") == "sealed" and R.decision_of(s.data, "2027-01-04")
    for hours, said in ((-5, "too early"), (1, "too late")):
        s = Store(now=OPENS + dt.timedelta(hours=hours))
        assert R.record(s, receipt(), "1") == said + ": nothing written" and s.data == []


def test_d5_a_burnt_name_takes_the_next():
    s = Store()
    s.names["tfb_receipt_seal_20270104_economic_1"] = "failed"
    assert R.record(s, receipt(), "1") == "sealed" and len(s.seals()) == 1
    s = Store()
    s.names.update({"tfb_receipt_seal_20270104_economic_%d" % n: "failed" for n in (1, 2, 3)})
    with pytest.raises(RuntimeError, match="has failed"):
        R.record(s, receipt(), "1")


@pytest.mark.parametrize("what", ["running", "unknown"])
def test_d5_a_job_that_runs_is_waited_for_and_never_written_beside(what):
    """ChatGPT P1-3: writer B met A's name in flight, wrote a second seal, and A's then landed too."""
    s, a, b = Store(), receipt(), receipt(run([row(status="INVALIDATED")]))
    name = "tfb_receipt_seal_20270104_economic_1"
    s.names[name] = what
    with pytest.raises(R.Pending):
        R.record(s, b, "2")
    assert s.seals() == [] and R.decision_of(s.data, "2027-01-04") is None
    body = R.canonical(a)
    base = {"session": "2027-01-04", "kind": "economic", "sha256": R.digest(body), "receipt_id": R.receipt_id("2027-01-04", R.digest(body)), "written_at": NOW, "run_id": "1"}
    s.data += [dict(base, row_kind="body", body=body), dict(base, row_kind="seal", body=None)]                    # A lands
    s.names[name] = "done"
    assert "earlier run" in R.record(s, b, "3") and R.decision_of(s.data, "2027-01-04") == json.loads(body) and len(s.seals()) == 1


def test_d5_two_seals_on_two_receipts_are_a_conflict_and_no_decision():
    s, t = Store(), Store()
    R.record(s, receipt(), "1")
    R.record(t, receipt(run([row(status="INVALIDATED")])), "2")
    with pytest.raises(R.Conflict):
        R.decision_of(s.data + t.data, "2027-01-04")
    s.data += t.seals()
    with pytest.raises(R.Conflict):
        R.record(s, receipt(), "3")
    assert R.decision_of([*t.data, *t.data], "2027-01-04")                     # the same rows twice are one


def test_d5_a_body_that_does_not_come_back_whole_is_not_sealed():
    s = Store()
    rows = s.rows

    def torn(day):
        got, now = rows(day)
        return [dict(r, body=(r["body"] or "")[:-3]) for r in got], now
    s.rows = torn
    with pytest.raises(RuntimeError, match="not read back whole"):
        R.record(s, receipt(), "1")
    assert s.seals() == []


# ---------------------------------------------------------------- D6
def test_d6_a_technical_receipt_yields_to_a_whole_one():
    s = Store()
    tech = R.build(None, DAY1, NOW, {})
    assert R.record(s, tech, "1") == "sealed" and R.decision_of(s.data, "2027-01-04")["kind"] == "technical"
    assert R.record(s, tech, "2").startswith("already") and R.record(s, receipt(), "3") == "sealed"
    assert R.decision_of(s.data, "2027-01-04")["kind"] == "economic" and R.record(s, tech, "4").startswith("already") and len(s.seals()) == 2


def test_d6_what_does_not_count():
    s = Store()
    R.record(s, receipt(), "1")
    body, seal, proof = s.data
    day = "2027-01-04"
    assert R.decision_of([body, seal, proof], day)
    for rows in ([body], [seal], [], [body, seal], [body, proof], [seal, proof], [dict(body, body=body["body"].replace("QQA", "QQZ")), seal, proof],
                 [body, dict(seal, kind="technical"), proof], [body, seal, dict(proof, kind="technical")], [body, seal, dict(proof, receipt_id="x")],
                 [body, seal, dict(proof, sha256="0" * 64)]):
        assert R.decision_of(rows, day) is None
    for when in (OPENS, OPENS + dt.timedelta(hours=1), OPENS - dt.timedelta(hours=5), None):
        said = json.dumps({"seal_read_at": when.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if when else None})
        assert R.decision_of([body, seal, dict(proof, body=said)], day) is None, when
    assert R.decision_of([body, seal, dict(proof, body="{")], day) is None and R.decision_of([body, seal, proof], "2027-01-05") is None
    assert R.missing_sessions([day], dt.date(2026, 12, 31), dt.date(2027, 1, 6)) == ["2026-12-31", "2027-01-05", "2027-01-06"]


# ---------------------------------------------------------------- D7
def test_d7_the_log_and_the_switch(tmp_path, capsys):
    f = tmp_path / "run.json"
    f.write_text(json.dumps(run()))
    for word in (None, "off", "rehearse", "true"):
        s = Store()
        env = {} if word is None else {"TFB_RECEIPT_WRITE": word}
        assert R.main(["--input", str(f)], now=NOW, store=s, env=env) == 0 and s.data == [] and s.step == 0
    s = Store()
    assert R.main(["--input", str(f)], now=NOW, store=s, env={"TFB_RECEIPT_WRITE": "on"}) == 0 and len(s.seals()) == 1
    assert R.main(["--input", str(tmp_path / "none.json")], now=NOW, store=Store(), env={"TFB_RECEIPT_WRITE": "on"}) == 0
    assert R.main(["--input", str(f)], now=NOW, store=Store(cut=(1, "before")), env={"TFB_RECEIPT_WRITE": "on"}) == 1
    s = Store()
    assert R.main(["--input", str(f)], now=OPENS, store=s, env={"TFB_RECEIPT_WRITE": "on"}) == 0 and s.data == []
    said = capsys.readouterr().out
    assert "QQ" not in said and "46.0" not in said and "50.5" not in said and "NOT RECORDED: ConnectionError" in said and "sealed" in said


def test_d7_the_store_asks_bigquery_once_a_name(monkeypatch):
    from scripts import archive_to_bigquery as bq
    calls = []

    class Http:
        def get(self, url, **k):
            return SimpleNamespace(status_code=404, json=lambda: {})

        def post(self, url, **k):
            calls.append((url, k["json"]))
            if url.endswith("/queries"):
                return SimpleNamespace(status_code=200, json=lambda: {"jobComplete": True, "totalRows": "1", "rows": [
                    {"f": [{"v": json.dumps({"receipt_id": None, "written_at": None})}, {"v": "1000000"}]}]})
            return SimpleNamespace(status_code=200, json=lambda: {})
    s = R.Store(Http(), "p-1", "d", "US")
    s.ensure()
    assert calls[0][1]["schema"]["fields"] == R.SCHEMA
    assert s.rows("2027-01-04") == ([], dt.datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC)) and calls[1][1]["useQueryCache"] is False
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
        {"f": [{"v": "{}"}, {"v": "1"}]}]}))
    with pytest.raises(RuntimeError, match="not read whole"):
        s.rows("2027-01-04")


# ---------------------------------------------------------------- D8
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
    assert [r["Symbol"] for r in got["ledger"]] == ["QQB.US"] and got["d"]["paper"] is True and got["d"]["final"] and got["at"] == TAP_NOW.isoformat()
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
    assert R.__version__ == "1.0.0" and '("decision_receipt", "1.0.0", ' in pins and '("today_action_plan", "1.20.0", ' in pins and '("plan_publication", "1.0.0", ' in pins and '("daily_plan", "1.37.0", ' in pins
    assert "tests/test_decision_receipt.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
