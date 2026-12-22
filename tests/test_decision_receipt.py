"""scripts/decision_receipt.py 1.0.0: one decision a session, sealed before the open, never written twice, never filled in later.
Invented symbols only.

  D1 when a receipt is due: the hours before the open of a session of the calendar, half days and closed days included
  D2 what it says: each source by itself, the plan's rows word for word, the holdings, the settings, the files, the registry
  D3 economic or technical: each fault of the evidence alone makes the day technical
  D4 the six words: PASS only on evidence; missing evidence is UNKNOWN
  D5 one seal a session: repeated runs, a write cut short at every step, a late clock, a burnt job name, a second writer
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

from scripts import decision_receipt as R
from tests.test_tap_v1170_plan_caution import DAY, HDR, OPEN, book, capture, lrow  # noqa: F401
from tests.test_today_action_plan import NOW as TAP_NOW, _env  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
DAY1 = dt.date(2027, 1, 4)
NOW = dt.datetime(2027, 1, 4, 13, 0, tzinfo=UTC)                         # 08:00 New York, 90 minutes before the open
OPENS = dt.datetime(2027, 1, 4, 14, 30, tzinfo=UTC)


def row(sym="QQA.US", kind="PICK", status="OPEN", labels="", **kw):
    return dict({"Plan Date": "2027-01-04", "Cut At (Riyadh)": "2027-01-04 11:20", "Source Render": "r1", "Cut Quality": "VERIFIED",
                 "Kind": kind, "Symbol": sym, "Status": status, "Labels": labels, "Qty": 20, "Entry": 50.0, "Stop": 46.0,
                 "Waiting For": "" if kind == "PICK" else "the risk limit"}, **kw)


def holding(**kw):
    return dict({"symbol": "QQH.US", "action": "HOLD", "qty": 10.0, "stop": 9.0, "broker_stop": 9.0, "broker_cover": 10.0, "broker_qty": 10.0,
                 "at_broker": True}, **kw)


def run(rows=None, holdings=None, **d):
    data = dict({"missing": [], "ages": {"Daily_Plan": 0.2, "Exit_Plan": 0.4}, "broker": {"used": True, "at": "2027-01-04 15:00", "unread": []},
                 "holdings": [holding()] if holdings is None else holdings, "picks": [{"symbol": "QQA.US", "placed": []}], "paper": True,
                 "final": [{"symbol": "QQA.US", "decision": "WATCH", "do": "PAPER BUY"}, {"symbol": "QQH.US", "decision": "HOLD", "do": "Hold", "qty": None}],
                 "agree": [{"symbol": "QQA.US", "reading": "AGREE"}], "news": {"read": True, "verdict": "GO"}}, **d)
    return {"at": NOW.isoformat(), "d": data, "ledger": [row(), row("QQP.US", "PIPELINE", "")] if rows is None else rows}


def receipt(r=None, **env):
    return R.build(run() if r is None else r, DAY1, NOW, dict({"GITHUB_SHA": "c0ffee"}, **env))


class Store:
    """BigQuery as the receipt sees it: rows, a clock of its own, and job names taken once. `cut` stops at a step."""

    def __init__(self, now=NOW, cut=None, clock=None):
        self.data, self.names, self.now, self.cut, self.clock, self.step = [], set(), now, cut, clock or {}, 0

    def _step(self, what):
        self.step += 1
        self.now = self.clock.get(self.step, self.now)
        if self.cut == (self.step, "before"):
            raise ConnectionError(what)

    def add(self, r, job_id):
        self._step("add")
        if job_id in self.names:
            return False
        self.names.add(job_id)
        if self.cut != (self.step, "lost"):
            self.data.append(copy.deepcopy(dict(r, at=dt.datetime.strptime(r["at"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC))))
        if self.cut in ((self.step, "after"), (self.step, "lost")):
            raise ConnectionError("no answer after the add")
        return True

    def rows(self, day):
        self._step("rows")
        return [copy.deepcopy(r) for r in self.data if r["session"] == day], self.now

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
    assert h["decision"] == "HOLD" and h["broker_stop"] == 9.0 and h["stop"] == 9.0 and got["mode"] == "paper"
    assert got["code"]["commit"] == "c0ffee" and all(re.fullmatch("[0-9a-f]{64}", v) for v in got["code"]["files"].values())
    empty = receipt(run([row("QQP.US", "PIPELINE", "")]))["sources"]
    assert empty["primary"]["day"] == "NO BUY" and empty["rebound_list"]["day"] == "NO BUY" and empty["rebound_list"]["decisions"] == []


def test_d2_settings_are_the_named_ones_and_the_body_is_one_text():
    got = receipt(RECEIPT_SETTINGS="TFB_PLAN_PICKS TFB_PLAN_COST OTHER", TFB_PLAN_PICKS="3", TFB_PLAN_COST="observe", OTHER="x", TFB_SECRET="s")
    assert got["settings"] == {"TFB_PLAN_COST": "observe", "TFB_PLAN_PICKS": "3"}
    assert R.canonical(json.loads(R.canonical(got))) == R.canonical(got) and "NaN" not in R.canonical({"a": float("nan")}).replace('"nan"', "")


# ---------------------------------------------------------------- D3
def broken(name):
    r = run()
    if name == "no run":
        return None
    if name == "old run":
        r["at"] = (NOW - dt.timedelta(hours=2)).isoformat()
    if name == "future run":
        r["at"] = (NOW + dt.timedelta(minutes=30)).isoformat()
    if name == "no zone":
        r["at"] = "2027-01-04T13:00:00"
    if name == "page missing":
        r["d"]["missing"] = ["Exit_Plan"]
    if name == "no cut":
        r["ledger"] = []
    if name == "another day":
        r["ledger"][1]["Plan Date"] = "2027-01-03"
    if name == "two cuts":
        r["ledger"][1]["Cut At (Riyadh)"] = "2027-01-04 12:20"
    if name == "not verified":
        for x in r["ledger"]:
            x["Cut Quality"] = "STALE"
    if name == "future cut":
        for x in r["ledger"]:
            x["Cut At (Riyadh)"] = "2027-01-04 23:20"
    if name == "no cut time":
        for x in r["ledger"]:
            x["Cut At (Riyadh)"] = ""
    if name == "one name twice":
        r["ledger"].append(row())
    if name == "no name":
        r["ledger"][1]["Symbol"] = ""
    if name == "old plan page":
        r["d"]["ages"]["Daily_Plan"] = 3.5
    if name == "plan page without a time":
        r["d"]["ages"]["Daily_Plan"] = None
    return r


@pytest.mark.parametrize("name", ["no run", "old run", "future run", "no zone", "page missing", "no cut", "another day", "two cuts", "not verified",
                                  "future cut", "no cut time", "one name twice", "no name", "old plan page", "plan page without a time"])
def test_d3_each_fault_alone_makes_the_day_technical(name):
    assert R.faults(run(), DAY1, NOW) == []
    r = broken(name)
    got = R.build(r, DAY1, NOW, {})
    assert got["kind"] == "technical" and len(got["faults"]) == 1, got["faults"]
    assert all(s["day"] == "technical" for s in got["sources"].values()) and got["readiness"]["evidence"]["word"] == "BLOCK"


# ---------------------------------------------------------------- D4
def test_d4_the_words():
    w = lambda **k: {a: b["word"] for a, b in receipt(run(**k))["readiness"].items()}  # noqa: E731
    assert w() == {"evidence": "PASS", "broker": "PASS", "protection": "PASS", "calendar": "PASS", "funding": "BLOCK"}
    assert w(holdings=[holding(broker_qty=9.0)])["broker"] == "BLOCK" and w(holdings=[holding(broker_qty=None)])["broker"] == "BLOCK"
    for h in (dict(broker_stop=None), dict(broker_cover=5.0), dict(broker_cover=None)):
        assert w(holdings=[holding(), holding(**h)])["protection"] == "BLOCK", h
    assert w(holdings=[holding(broker_unsure=["x"])])["protection"] == "UNKNOWN" and w(holdings=[])["protection"] == "PASS"
    none = w(broker={"used": False, "why": "old"})
    assert none["broker"] == none["protection"] == "UNKNOWN" and w(broker={})["broker"] == "UNKNOWN" and w(broker={"used": True, "unread": [1]})["broker"] == "UNKNOWN"
    assert w(ages={"Daily_Plan": 0.1, "Exit_Plan": None})["protection"] == "UNKNOWN" and w(paper=False)["funding"] == "UNKNOWN"
    assert all(v["word"] in ("BLOCK", "UNKNOWN") for k, v in R.build(None, DAY1, NOW, {})["readiness"].items() if k not in ("calendar",))


# ---------------------------------------------------------------- D5
def test_d5_sealed_once_and_a_repeated_run_writes_nothing():
    s = Store()
    first = receipt()
    assert R.record(s, first, "1") == "sealed" and len(s.data) == 2 and R.decision_of(s.data, "2027-01-04") == json.loads(R.canonical(first))
    other = receipt(run([row(status="INVALIDATED")]))
    for again in (first, other):
        assert R.record(s, again, "2").startswith("already sealed") and len(s.data) == 2


@pytest.mark.parametrize("step", range(1, 7))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_d5_a_write_cut_short_anywhere_leaves_one_decision_after_the_next_run(step, how):
    s = Store(cut=(step, how))
    first, late = receipt(), receipt(run([row(status="INVALIDATED")]))
    try:
        R.record(s, first, "1")
    except (ConnectionError, RuntimeError):
        assert R.decision_of(s.data, "2027-01-04") in (None, json.loads(R.canonical(first)))
    had = R.decision_of(s.data, "2027-01-04")
    s.cut = None
    said = R.record(s, late, "2")
    end = R.decision_of(s.data, "2027-01-04")
    assert end == (had or json.loads(R.canonical(late))) and len({r["receipt_id"] for r in s.seals()}) == 1, said


def test_d5_the_clock_of_the_store_rules():
    for step, bodies, seals in ((1, 0, 0), (3, 1, 0), (5, 1, 1)):
        s = Store(clock={step: OPENS})
        assert R.record(s, receipt(), "1").startswith("too late"), step
        assert len([r for r in s.data if r["row_kind"] == "body"]) == bodies and len(s.seals()) == seals
    s = Store(now=OPENS + dt.timedelta(hours=1))
    assert R.record(s, receipt(), "1") == "too late: nothing written" and s.data == []


def test_d5_a_burnt_name_takes_the_next_and_a_second_writer_does_not_count():
    s = Store()
    s.names.add("tfb_receipt_seal_20270104_economic_1")                                 # its job failed: no seal behind it
    assert R.record(s, receipt(), "1") == "sealed" and len(s.seals()) == 1
    s = Store()
    s.names |= {"tfb_receipt_seal_20270104_economic_%d" % n for n in (1, 2, 3)}
    with pytest.raises(RuntimeError):
        R.record(s, receipt(), "1")
    s, mine, theirs = Store(), receipt(), receipt(run([row(status="INVALIDATED")]))
    add = s.add

    def raced(r, job_id):
        if r["row_kind"] == "seal":
            s.add = add
            assert R.record(s, theirs, "9") == "sealed"
        return add(r, job_id)
    s.add = raced
    assert "another run" in R.record(s, mine, "1") and R.decision_of(s.data, "2027-01-04") == json.loads(R.canonical(theirs)) and len(s.seals()) == 1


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
    body, seal = s.data
    assert R.decision_of([body], "2027-01-04") is None and R.decision_of([seal], "2027-01-04") is None and R.decision_of([], "2027-01-04") is None
    assert R.decision_of([dict(body, body=body["body"].replace("QQA", "QQZ")), seal], "2027-01-04") is None
    assert R.decision_of([body, dict(seal, at=OPENS)], "2027-01-04") is None and R.decision_of([body, dict(seal, kind="technical")], "2027-01-04") is None
    assert R.decision_of([body, seal], "2027-01-05") is None
    assert R.missing_sessions(["2027-01-04"], dt.date(2026, 12, 31), dt.date(2027, 1, 6)) == ["2026-12-31", "2027-01-05", "2027-01-06"]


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
    assert "QQ" not in said and "46" not in said and "NOT RECORDED: ConnectionError" in said and "sealed" in said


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
                    {"f": [{"v": json.dumps({"receipt_id": None})}, {"v": "1000000"}]}]})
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
    assert R.__version__ == "1.0.0" and '("decision_receipt", "1.0.0", ' in pins and '("today_action_plan", "1.20.0", ' in pins
    assert "tests/test_decision_receipt.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
