"""scripts/freeze_registry.py 1.0.0: the operating registry is frozen from what the last rehearsal recorded, or not at all. Invented settings."""
import copy
import datetime as dt
import hashlib
import json
import random
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import decision_receipt as R
from scripts import freeze_registry as F
from scripts import plan_publication as pp
from tests import registry_draft
from tests import test_decision_receipt as T

ROOT = Path(__file__).resolve().parents[1]
DRAFT = registry_draft.text()
REG = json.loads(DRAFT)
NOW = dt.datetime(2026, 12, 31, 18, 0, tzinfo=dt.timezone.utc)
PASSED = ("the arms' rehearsal: run 1", "the reconciliation: receipt r-28")
EVERY = sorted({*R.FILES, *pp.FILES, *(f for x in pp.PRODUCERS.values() for f in x)})


def sha(f, root=ROOT):
    return hashlib.sha256((root / f).read_bytes()).hexdigest()


def rec(session, **kw):
    """One rehearsal as receipt_of() gives it."""
    return dict({"session": session, "receipt_id": "r-" + session, "sha256": "ab" * 32, "commit": "c0ffee", "days": {"primary": "BUY", "rebound_list": "NO BUY"}, "files": {f: sha(f) for f in EVERY},
                 "settings": {p: {"TFB_PLAN_PICKS": "3", "TFB_PLAN_FUNDABLE_CCY": "USD"} for p in R.PRODUCERS}}, **kw)


TWO = [rec("2026-12-24"), rec("2026-12-28")]


def body_of(one, **kw):
    """A receipt that says what `one` says, in the places where decision_receipt.build() says it."""
    s_, cut_files = one["settings"], {f: one["files"][f] for f in pp.FILES}
    made = {p: {"files": {f: one["files"][f] for f in pp.PRODUCERS[p]}, "settings": s_[p]} for p in pp.PRODUCERS}
    return dict({"session": one["session"], "class": "rehearsal", "kind": "economic", "built_at": one["session"] + "T12:00:00+00:00", "faults": [], "code": {"commit": one["commit"], "files": {f: one["files"][f] for f in R.FILES}},
                 "sources": {x: {"day": d, "bought": 0, "decisions": [], "faults": []} for x, d in one["days"].items()}, "settings_now": s_["today_action_plan"],
                 "evidence": {"producers": {"exit_plan": made["exit_plan"], "rebound_watch": made["rebound_watch"]},
                              "publication": {"cut": {"state": "cut", "at": one["session"], "files": cut_files, "settings": s_["daily_plan"], "evidence": {"calendar": {"producer": made["calendar_sync"]}}}}}}, **kw)


def store_of(doc, at="12:01", store=None, run_id="1", **kw):
    """What the receipt's own step leaves in the store: whole, or cut short as `cut` of the store says."""
    now = dt.datetime.fromisoformat("%sT%s:00+00:00" % (doc["session"], at))
    store = store or T.Store(now=now, **kw)
    store.now = now
    try:
        R.record(store, doc, run_id)
    except (ConnectionError, RuntimeError):
        pass
    return store


def asked(rows, *days):
    """What basis_sql() gives on these rows of the store: the query, line by line, in Python (test_f3_the_query... names what the live one was held to)."""
    micros = lambda t: int(t.timestamp() * 1e6 + 0.5)  # noqa: E731

    def at(x, *way):
        for k in way:
            x = x.get(k) if isinstance(x, dict) else None
        return x
    out, left_out = [], sorted({x["session"] for x in rows if x["row_kind"] == "proof" and x["kind"].startswith(R.REHEARSAL) and x["session"] > min(days) and x["session"] not in days})
    for day in days:
        mine = [x for x in rows if x["session"] == day and x["row_kind"] in ("body", "seal", "proof")]
        marks = [dict({k: x[k] for k in ("row_kind", "kind", "receipt_id", "sha256")}, written_at=micros(x["written_at"]), body=x.get("body") if x["row_kind"] == "proof" else None) for x in mine if x["row_kind"] != "body"]
        bodies, named = [], {(x["receipt_id"], x["sha256"]) for x in mine if x["row_kind"] == "seal"}
        for x in mine:
            if x["row_kind"] != "body" or (x["receipt_id"], x["sha256"]) not in named:
                continue
            try:
                j = json.loads(x["body"])
            except ValueError:
                j = None
            bodies.append(dict({k: x[k] for k in ("kind", "receipt_id", "sha256")}, written_at=micros(x["written_at"]), text_sha256=hashlib.sha256(x["body"].encode()).hexdigest(),
                               said=dict({k: at(j, k) for k in ("session", "class", "kind", "built_at")}, days={p: at(j, "sources", p, "day") for p in R.SOURCES}), commit=at(j, "code", "commit"),
                               **{name: at(j, *way.split(".")) for name, way in F._PARTS}, settings={name: at(j, *way.split(".")) for name, way in F._SETTINGS}))
        text = json.dumps({"session": day, "marks": sorted(marks, key=lambda m: (m["written_at"], m["row_kind"], m["kind"], m["receipt_id"])) or None, "bodies": bodies or None, "left_out": left_out or None}, separators=(",", ":"))
        out.append({"basis": text, "sha256": hashlib.sha256(text.encode()).hexdigest()})
    return out


def rows_of(*recs):
    return [q for one in recs for q in asked(store_of(body_of(one)).data, one["session"])]


def refused(reg=None, receipts=None, now=NOW, passed=PASSED, root=ROOT):
    new, why = F.freeze(copy.deepcopy(REG if reg is None else reg), copy.deepcopy(TWO if receipts is None else receipts), root, now, passed)
    assert new is None and why
    return " | ".join(why)


# ----------------------------------------------------------------------------- F1: the freeze
def test_f1_what_is_frozen_is_what_ran():
    new, why = F.freeze(copy.deepcopy(REG), TWO, ROOT, NOW, PASSED)
    assert why == [] and (new["status"], new["version"], new["frozen_on"]) == ("frozen", "1.0.0", "2026-12-31T18:00:00Z")
    assert set(new["parents"]) == set(REG["parents"]) and all(d == sha(f) for f, d in new["parents"].items()) and set(EVERY) <= set(new["parents"])
    assert set(new["settings"]) == set(R.PRODUCERS) and new["settings"]["calendar_sync"] == {"TFB_PLAN_FUNDABLE_CCY": "USD", "TFB_PLAN_PICKS": "3"}
    assert [r["receipt_id"] for r in new["frozen_from"]["receipts"]] == ["r-2026-12-24", "r-2026-12-28"] and list(new["frozen_from"]["prerequisites"].values()) == list(PASSED)
    changed = {k for k in new if new[k] != REG.get(k)}
    assert changed == {"status", "version", "frozen_on", "parents", "settings", "frozen_from"}      # and not a word of the rules


def test_f1_the_text_is_the_drafts_but_for_the_freeze():
    new, _why = F.freeze(copy.deepcopy(REG), TWO, ROOT, NOW, PASSED)
    text = F.text_of(DRAFT, new)
    assert json.loads(text) == new
    old, now_ = DRAFT.splitlines(), text.splitlines()
    kept = [x for x in old if x in set(now_)]
    assert len(old) - len(kept) == 3 + len(REG["parents"]) + 1                 # the status, the version, the day, a line for each parent, the settings
    with pytest.raises(ValueError):
        F.text_of(DRAFT.replace('"frozen_on": null', '"frozen_on": ""'), new)
    with pytest.raises(ValueError):
        F.text_of(DRAFT, dict(new, scope={}))


def checkout(root):
    """A tree with the files that a freeze reads, and the draft."""
    for f in {*REG["parents"], *(str(p.relative_to(ROOT)) for p in (ROOT / ".github/workflows").glob("*.yml"))}:
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, root / f)
    (root / R.REGISTRY).parent.mkdir(parents=True, exist_ok=True)
    (root / R.REGISTRY).write_text(DRAFT, encoding="utf-8")
    return root


@pytest.fixture(scope="module")
def tree(tmp_path_factory):
    return checkout(tmp_path_factory.mktemp("tree"))


def test_f1_the_receipt_takes_it_from_the_first_session_on(tmp_path):
    """The dress rehearsal: a checkout with the frozen registry. The receipt's own rule makes 4 January a decision of record, the day before a
    rehearsal - and one changed parent makes every day one."""
    root = checkout(tmp_path / "tree")
    (tmp_path / "basis.json").write_text(json.dumps({"receipts": rows_of(*TWO)}))
    argv = ["--basis", str(tmp_path / "basis.json"), "--passed", PASSED[0], "--passed", PASSED[1]]
    assert F.main(argv, root=root, now=NOW) == 0 and R.registry_stamp(root)["status"] == "draft"      # without --write it is only said
    assert F.main([*argv, "--write"], root=root, now=NOW) == 0
    stamp = R.registry_stamp(root)
    assert R.registry_fault(stamp, root, dt.date(2027, 1, 4)) == [] and R.klass_of(stamp, root, dt.date(2027, 1, 4)) == "of record"
    assert R.klass_of(stamp, root, dt.date(2026, 12, 31)) == "rehearsal"
    for p in ("exit_plan", "rebound_watch"):
        said = {"at": "2027-01-04T12:00:00Z", "files": {f: sha(f) for f in pp.PRODUCERS[p]}, "settings": dict(stamp["settings"][p]), "page_sha256": "x"}
        at = dt.datetime(2027, 1, 4, 12, 30, tzinfo=dt.timezone.utc)
        assert R.producer_fault(p, said, "x", at, stamp) == [] and R.producer_fault(p, dict(said, settings=dict(said["settings"], TFB_PLAN_PICKS="4")), "x", at, stamp)
    said = {"files": {f: sha(f) for f in pp.PRODUCERS["calendar_sync"]}, "settings": dict(stamp["settings"]["calendar_sync"])}
    assert R.calendar_fault(said, stamp) == [] and R.calendar_fault(dict(said, settings={}), stamp)
    assert F.main([*argv, "--write"], root=root, now=NOW) == 1                # a frozen registry is not frozen again
    (root / "scripts/daily_plan.py").write_text((root / "scripts/daily_plan.py").read_text() + "\n")
    assert R.klass_of(stamp, root, dt.date(2027, 1, 4)) == "rehearsal"


# ----------------------------------------------------------------------------- F2: what stands in the way
@pytest.mark.parametrize("change,word", [
    ({"status": "frozen"}, "is not a draft"), ({"frozen_on": "2026-12-30"}, "is not a draft"), ({"open_for_the_reviewer": ["x"]}, "an open question"),
    ({"parents_to_add_when_they_exist": ["scripts/x.py"]}, "a parent that does not exist yet"), ({"parents": dict(REG["parents"], **{"scripts/not_there.py": None})}, "not in the checkout: scripts/not_there.py"),
    ({"parents": {f: None for f in REG["parents"] if f != "scripts/run_calendar_sync.py"}}, "does not name: scripts/run_calendar_sync.py"),
    ({"starts": dict(REG["starts"], first_session=None)}, "names no first session"), ({"starts": dict(REG["starts"], first_session="2027-01-01")}, "not one that is ahead"),
    ({"starts": dict(REG["starts"], first_session="2026-12-31")}, "not one that is ahead")])
def test_f2_a_draft_that_is_not_ready(change, word):
    assert word in refused(dict(REG, **change))


def test_f2_the_time_and_the_prerequisites():
    assert "it is later than 2026-12-31T21:00:00Z" in refused(now=dt.datetime(2026, 12, 31, 21, 0, 1, tzinfo=dt.timezone.utc))
    assert F.freeze(copy.deepcopy(REG), TWO, ROOT, dt.datetime(2026, 12, 31, 21, 0, tzinfo=dt.timezone.utc), PASSED)[1] == []
    for passed in ((), PASSED[:1], (PASSED[0], " "), (*PASSED, "a third")):
        assert "prerequisite(s) have to have passed" in refused(passed=passed)


def test_f2_the_code_that_was_rehearsed():
    late = [TWO[0], rec("2026-12-28", files=dict(TWO[1]["files"], **{"scripts/exit_plan.py": "0" * 64}))]
    assert "the rehearsal of 2026-12-28 did not run the code that would be frozen: scripts/exit_plan.py" in refused(receipts=late)
    assert "did not run the code" in refused(receipts=[TWO[0], rec("2026-12-28", files={})])
    old = [rec("2026-12-24", files={"scripts/exit_plan.py": "0" * 64}), TWO[1]]
    assert F.freeze(copy.deepcopy(REG), old, ROOT, NOW, PASSED)[1] == []      # an earlier rehearsal may have run other code: the last one counts


@pytest.mark.parametrize("name,value,word", [
    ("TFB_PLAN_GROUP_MAP", "QQA.US=1", "have no place in a public file: TFB_PLAN_GROUP_MAP"), ("TFB_X_LOT", "2222.SR", "TFB_X_LOT"), ("TFB_IBKR", "U1234567", "TFB_IBKR"),
    ("TFB_TO", "a@b.example", "TFB_TO"), ("TFB_N", "12345678", "TFB_N"), ("TFB_SIGNING_KEY", "zz9", "TFB_SIGNING_KEY"), ("PATH", "/usr/bin", "PATH")])
def test_f2_a_setting_that_may_not_be_public(name, value, word):
    bad = rec("2026-12-28")
    bad["settings"]["exit_plan"][name] = value
    said = refused(receipts=[bad])
    assert word in said and value not in said


PUBLIC = F.public_defaults(ROOT)


def test_f2_the_public_defaults_are_the_workflows_own():
    assert ("TFB_PLAN_FUNDABLE_CCY", "USD,SAR") in PUBLIC and len(PUBLIC) > 200
    text = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    for name in ("TFB_PLAN_MIN_TICKET_SAR", "TFB_PLAN_FEE_MIN_USD", "TFB_PLAN_FEE_PER_SHARE_USD"):
        said = re.search(r"%s: \$\{\{ vars\.%s \|\| '([^']+)'" % (name, name), text).group(1)
        assert (name, said) in PUBLIC and not F.not_public(name, said, PUBLIC) and F.not_public(name, said, set())


def test_f2_what_the_workflows_give_the_five_producers_may_be_frozen():
    """The tool was run on 25 December on the receipts of the 23rd and the 24th: it refused TFB_EXIT_MAIL, a switch, for the MAIL in its name, and would have
    on the 31st. So every setting that a producer has by its workflow is held to the rule here, the action plan's by its own list."""
    n = 0
    for p in R.PRODUCERS:
        text = (ROOT / ".github/workflows" / (p + ".yml")).read_text(encoding="utf-8")
        given = dict(re.findall(r"^\s+(TFB_[A-Z0-9_]+): [\"']([^\"'\n]*)[\"']\s*(?:#.*)?$", text, re.M), **dict(F._DEFAULT.findall(text)))
        mine = R.settings(dict(given, RECEIPT_SETTINGS=re.search(r"RECEIPT_SETTINGS: >-\n((?:\s+TFB_[A-Z0-9_ ]+\n)+)", text).group(1))) if p == "today_action_plan" else pp.settings(given)
        assert len(mine) >= 8 and [k for k, v in mine.items() if F.not_public(k, v, PUBLIC)] == [], p
        n += len(mine)
    assert n > 350


@pytest.mark.parametrize("name,value,odd", [
    ("TFB_EXIT_MAIL", "1", False), ("TFB_EXIT_MAIL", "off", False), ("TFB_EXIT_MAIL", "x", True), ("TFB_MAIL_TO", "", True), ("TFB_X_KEY", "10", True),
    ("TFB_PLAN_FUNDABLE_CCY", "USD", False), ("TFB_PLAN_FUNDABLE_CCY", "USD,SAR", False), ("TFB_PLAN_FUNDABLE_CCY", "SAR, USD", False),       # the codes that are enumerated, in the settings that are for them
    ("TFB_PLAN_FUNDABLE_CCY", "EUR", True), ("TFB_PLAN_FUNDABLE_CCY", "USD 9", True), ("TFB_PLAN_FUNDABLE_CCY", "", True), ("TFB_PLAN_NOTE", "USD", True),
    ("TFB_PLAN_MIN_TICKET_SAR", "2001", True), ("TFB_PLAN_FEE_MIN_USD", "2", True), ("TFB_USD_LOT", "3", True),                                # an amount that no workflow says
    ("TFB_PLAN_TICKET", "999", False), ("TFB_PLAN_TICKET", "1000", True), ("TFB_PLAN_TICKET", "-1000.5", True), ("TFB_PLAN_TICKET", "1e6", True), ("TFB_PLAN_TICKET", "nan", True),
    ("TFB_PLAN_TICKET", "1,000", True), ("TFB_PLAN_TICKET", "cap 1,000", True), ("TFB_PLAN_NOTE", "5 USD", True), ("TFB_PLAN_NOTE", "$5", True), ("TFB_PLAN_NOTE", "SAR5", True),
    ("TFB_BQ_LOCATION", "US", False), ("TFB_PLAN_REVOKE_CALLS", "STRONG_SELL,AVOID", False), ("TFB_PLAN_PICKS", "3", False), ("TFB_PLAN_USDA", "x", False), ("TFB_PLAN_NOTE", "TRUSDALE", False), ("TFB_PLAN_NOTE", "XUSD", False),
    ("TFB_PLAN_FEE_MIN_USD", dict(PUBLIC)["TFB_PLAN_FEE_MIN_USD"], False), ("TFB_REBOUND_TICKET_SAR", dict(PUBLIC)["TFB_REBOUND_TICKET_SAR"], False)])      # an amount that is public already
def test_f2_a_currency_and_an_amount(name, value, odd):
    assert F.not_public(name, value, PUBLIC) is odd
    one = rec("2026-12-28")
    one["settings"]["daily_plan"][name] = value
    new, why = F.freeze(copy.deepcopy(REG), [one], ROOT, NOW, PASSED)
    assert (new is None) is odd and (not odd or any("no place in a public file: %s" % name in x for x in why))


def test_f2_a_setting_that_moved_and_a_producer_without_any():
    moved = rec("2026-12-28")
    moved["settings"]["rebound_watch"]["TFB_PLAN_PICKS"] = "4"
    assert "rebound_watch ran with other settings on 2026-12-24: TFB_PLAN_PICKS" in refused(receipts=[TWO[0], moved])
    none = rec("2026-12-28")
    none["settings"]["calendar_sync"] = {}
    assert "does not hold the settings of calendar_sync" in refused(receipts=[TWO[0], none])
    before = rec("2026-12-24")
    before["settings"]["calendar_sync"] = {}                                  # the day before the calendar's run was a producer
    assert F.freeze(copy.deepcopy(REG), [before, TWO[1]], ROOT, NOW, PASSED)[1] == []


@pytest.mark.parametrize("receipts", [[], [rec("2026-12-28", receipt_id="")], [rec("2026-12-28", sha256="x")], [TWO[1], TWO[0]], [TWO[1], TWO[1]]])
def test_f2_receipts_that_are_no_evidence(receipts):
    assert "no receipt was given, or one without" in refused(receipts=receipts)


@pytest.mark.parametrize("days,held", [({"primary": "technical", "rebound_list": "NO BUY"}, "primary"), ({"primary": "BUY", "rebound_list": "technical"}, "rebound_list"), ({"primary": "technical", "rebound_list": "technical"}, "primary, rebound_list"),
                                       ({"primary": "OFF", "rebound_list": "OFF"}, "every list is off"), ({}, "primary, rebound_list"), ({"primary": "BUY", "rebound_list": "OFF"}, ""), ({"primary": "NO BUY", "rebound_list": "BUY"}, "")])
def test_f2_a_rehearsal_of_what_is_frozen_decided_every_list(days, held):
    """A technical day shows neither that the code can decide nor that its evidence was there. One of the rehearsals of this very code and these
    settings has to have decided; the last one may be a technical day beside it."""
    said = "no rehearsal of this code with these settings decided every list that is on"
    new, why = F.freeze(copy.deepcopy(REG), [rec("2026-12-28", days=days)], ROOT, NOW, PASSED)
    assert (new is None) is bool(held) and (not held or any(x.startswith(said) for x in why)), why
    for two in ([rec("2026-12-24", days=days), TWO[1]], [TWO[0], rec("2026-12-28", days=days)]):
        assert F.freeze(copy.deepcopy(REG), two, ROOT, NOW, PASSED)[1] == []
    before = rec("2026-12-24", files=dict(TWO[0]["files"], **{"scripts/daily_plan.py": "0" * 64}))      # the whole one ran other code, or with other settings
    earlier = rec("2026-12-24")
    earlier["settings"]["calendar_sync"] = {}
    for one in (before, earlier):
        assert (said in " | ".join(F.freeze(copy.deepcopy(REG), [one, rec("2026-12-28", days=days)], ROOT, NOW, PASSED)[1])) is bool(held)


def test_f2_a_rehearsal_that_counts_is_not_left_out():
    """The 29th ran with another setting, and only the 24th and the 28th were asked for: the registry would hold what the system no longer runs with."""
    late = rec("2026-12-29")
    late["settings"]["exit_plan"]["TFB_PLAN_PICKS"] = "4"
    store = [r for one in (*TWO, late) for r in store_of(body_of(one)).data]
    two = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-28")]
    assert [r["left_out"] for r in two] == [["2026-12-29"]] * 2 and "were not handed in: 2026-12-29" in refused(receipts=two)
    three = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-28", "2026-12-29")]
    assert [r["left_out"] for r in three] == [[]] * 3 and "exit_plan ran with other settings on 2026-12-24: TFB_PLAN_PICKS" in refused(receipts=three)
    gap = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-29")]
    assert "were not handed in: 2026-12-28" in refused(receipts=gap)
    broken = [r for one in TWO for r in store_of(body_of(one)).data] + store_of(body_of(late), cut=(7, "before")).data      # nobody read its seals back: it does not count, and holds nothing up
    assert F.freeze(copy.deepcopy(REG), [F.receipt_of(q)[0] for q in asked(broken, "2026-12-24", "2026-12-28")], ROOT, NOW, PASSED)[1] == []
    each = [F.receipt_of(asked(broken, day)[0])[0] for day in ("2026-12-24", "2026-12-28")]      # asked for one by one, each says that the other is missing: they are both here
    assert each[0]["left_out"] == ["2026-12-28"] and F.freeze(copy.deepcopy(REG), each, ROOT, NOW, PASSED)[1] == []
    before = [r for one in (rec("2026-12-23"), *TWO) for r in store_of(body_of(one)).data]      # one before the first that is asked for is another matter
    assert F.receipt_of(asked(before, "2026-12-24", "2026-12-28")[1])[0]["left_out"] == []


def test_f2_what_the_receipt_would_not_take_is_not_written(monkeypatch):
    monkeypatch.setattr(R, "registry_fault", lambda *a: ["a rule that this tool does not know"])
    assert "the receipt's own check does not take it: a rule that this tool does not know" in refused()


# ----------------------------------------------------------------------------- F3: the basis
def test_f3_what_is_read_of_a_real_receipt():
    body = T.receipt(T.run([T.row()]))
    store = store_of(json.loads(R.canonical(body)), at="13:00")
    got, why = F.receipt_of(asked(store.data, "2027-01-04")[0])
    cut_, prod = body["evidence"]["publication"]["cut"], body["evidence"]["producers"]
    assert why == "" and got["session"] == "2027-01-04" and got["days"] == {"primary": "BUY", "rebound_list": "NO BUY"}
    assert (got["receipt_id"], got["sha256"]) == (store.seals()[0]["receipt_id"], R.digest(R.canonical(body))) and got["commit"] == body["code"]["commit"]
    assert got["settings"] == {"daily_plan": cut_["settings"], "exit_plan": prod["exit_plan"]["settings"], "rebound_watch": (prod["rebound_watch"] or {}).get("settings") or {}, "today_action_plan": body["settings_now"],
                               "calendar_sync": T.CAL_RUN["settings"]}
    assert set(EVERY) <= set(got["files"]) and "differs" not in got["files"].values() and got["files"]["scripts/run_calendar_sync.py"] == sha("scripts/run_calendar_sync.py")
    two = json.loads(R.canonical(body))
    two["evidence"]["producers"]["exit_plan"]["files"]["scripts/exit_plan.py"] = "0" * 64
    assert F.receipt_of(asked(store_of(two, at="13:00").data, "2027-01-04")[0])[0]["files"]["scripts/exit_plan.py"] == "differs"      # the page was made by other code than the day's


@pytest.mark.parametrize("step", range(1, 10))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_f3_a_body_that_an_interrupted_run_left_is_no_rehearsal(tree, tmp_path, capsys, step, how):
    """The step of 28 December stops at any write. What it left freezes the registry only where the receipt's own rule finds a decision in it - and
    then with the days that this rule finds. (The query took the last body of the session, whatever became of its run.)"""
    whole, day = rows_of(TWO[0]), "2026-12-28"
    store = store_of(body_of(TWO[1]), cut=(step, how))
    truth = R.decision_of(store.data, day, True)
    got, why = F.receipt_of(asked(store.data, day)[0])
    assert (got is None) is (truth is None) and bool(why) is (truth is None)
    if truth is not None:
        assert got["days"] == {x: truth["sources"][x]["day"] for x in R.SOURCES}
    for before, good in (([], truth is not None and all(truth["sources"][x]["day"] in R.WHOLE_DAYS for x in R.SOURCES)), (whole, truth is not None)):      # by itself; after a whole one of the same code
        (tmp_path / "b.json").write_text(json.dumps({"receipts": before + asked(store.data, day)}))
        rc = F.main(["--basis", str(tmp_path / "b.json"), "--passed", PASSED[0], "--passed", PASSED[1]], root=tree, now=NOW)
        said = capsys.readouterr().out
        assert (rc == 0) is good, said
        assert truth is not None or "NOT FROZEN: no rehearsal of 2026-12-28 counts" in said
    store_of(body_of(TWO[1]), at="12:30", store=store_uncut(store), run_id="2")      # the next run of the step completes it
    assert F.receipt_of(asked(store.data, day)[0])[0]["days"] == TWO[1]["days"]


def store_uncut(store):
    store.cut = None
    return store


def test_f3_which_of_two_bodies():
    """An interrupted run leaves a body with other settings, before or after the one that counts, and each list may have its decision from a run of its
    own: the settings are those of the receipt whose seal counts, and two that differ are no basis."""
    day, other = "2026-12-28", rec("2026-12-28")
    other["settings"]["exit_plan"]["TFB_PLAN_PICKS"] = "4"
    for first, second in ((other, TWO[1]), (TWO[1], other)):
        store = store_of(body_of(first), cut=(3, "before"))                   # its body alone
        assert store.kinds() == ["body"]
        store_of(body_of(second), at="12:20", store=store_uncut(store), run_id="2")
        assert store.kinds().count("body") == 2 and F.receipt_of(asked(store.data, day)[0])[0]["settings"] == second["settings"]
    late = store_of(body_of(TWO[1]))
    row_ = dict(late.data[0], body=R.canonical(body_of(other)), written_at=late.data[-1]["written_at"] + dt.timedelta(minutes=5))
    row_.update(sha256=R.digest(row_["body"]), receipt_id=R.receipt_id(day, R.digest(row_["body"])))
    late.data.append(row_)                                                    # the last body of the session, by its time, and of no seal
    assert F.receipt_of(asked(late.data, day)[0])[0]["settings"] == TWO[1]["settings"]
    for second, held in ((TWO[1], ""), (other, "other code or other settings")):
        one = body_of(TWO[1], built_at=day + "T11:00:00+00:00", sources={"primary": {"day": "BUY", "bought": 0, "decisions": [], "faults": []}, "rebound_list": {"day": "technical", "bought": 0, "decisions": [], "faults": ["x"]}})
        store = store_of(one, at="12:01")
        store_of(body_of(second), at="12:20", store=store, run_id="2")
        end = R.decision_of(store.data, day, True)
        assert end["parts"]["primary"]["receipt_id"] != end["parts"]["rebound_list"]["receipt_id"]
        got, why = F.receipt_of(asked(store.data, day)[0])
        assert (got is None) is bool(held) and held in why and (held or got["days"] == TWO[1]["days"])


def test_f3_a_technical_day_and_a_day_of_record():
    day = "2026-12-28"
    out = {x: {"day": "technical", "bought": 0, "decisions": [], "faults": ["x"]} for x in R.SOURCES}
    got, why = F.receipt_of(asked(store_of(body_of(TWO[1], kind="technical", sources=out)).data, day)[0])
    assert why == "" and got["days"] == {"primary": "technical", "rebound_list": "technical"} and got["settings"] == TWO[1]["settings"] and "decided every list that is on (2026-12-28: primary technical, rebound_list technical)" in refused(receipts=[got])
    store, other = store_of(body_of(TWO[1]), cut=(7, "before")), rec(day)     # beside a run whose seals nobody read back: not that run's settings
    other["settings"]["exit_plan"]["TFB_PLAN_PICKS"] = "4"
    store_of(body_of(other, kind="technical", sources=out), at="12:20", store=store_uncut(store), run_id="2")
    got = F.receipt_of(asked(store.data, day)[0])[0]
    assert store.kinds()[:4] == ["body", "seal", "seal", "body"] and got["days"]["primary"] == "technical" and got["settings"] == other["settings"]
    assert "no rehearsal of 2026-12-28 counts" in F.receipt_of(asked(store_of(body_of(TWO[1], **{"class": "of record"})).data, day)[0])[1]
    assert "no rehearsal of 2026-12-29 counts" in F.receipt_of(asked([], "2026-12-29")[0])[1] and "2026-12-25 is no session" in F.receipt_of(asked([], "2026-12-25")[0])[1]


def changed(store, kind, **kw):
    return [dict(r, **{k: v(r) if callable(v) else v for k, v in kw.items()}) if r["row_kind"] == kind else r for r in store.data]


LATE = lambda r: r["written_at"] + dt.timedelta(hours=6)  # noqa: E731
READ_LATE = lambda r: R.canonical({"job": "j", "read_at": "2026-12-28T14:30:00Z"})  # noqa: E731


@pytest.mark.parametrize("name,rows,said", [
    ("the body is torn", lambda s: changed(s, "body", body=lambda r: r["body"][:-9]), "no rehearsal"), ("the body is another", lambda s: changed(s, "body", body=lambda r: r["body"].replace("BUY", "XXX")), "no rehearsal"),
    ("the body has another setting", lambda s: changed(s, "body", body=lambda r: r["body"].replace('"TFB_PLAN_PICKS":"3"', '"TFB_PLAN_PICKS":"4"')), "no rehearsal"),
    ("the three have the name of another day", lambda s: [dict(r, receipt_id="2026-12-24-x") for r in s.data], "no rehearsal"), ("the row says another kind than its body", lambda s: [dict(r, kind="rehearsal-technical") if r["row_kind"] == "body" else r for r in s.data], "no rehearsal"),
    ("a body of record under the rows of a rehearsal", lambda s: [dict(r, kind="rehearsal-" + r["kind"]) for r in store_of(body_of(TWO[1], **{"class": "of record"})).data], "no rehearsal"),
    ("the body is of another day's name", lambda s: changed(s, "body", receipt_id="2026-12-24-x"), "no rehearsal"), ("the seal names another digest", lambda s: changed(s, "seal", sha256="0" * 64), "no rehearsal"),
    ("the proof was read after the open", lambda s: changed(s, "proof", body=READ_LATE, written_at=LATE), "no rehearsal"), ("the proof names no job", lambda s: changed(s, "proof", body=R.canonical({"read_at": "2026-12-28T12:01:00Z"})), "no rehearsal"),
    ("the proof is of another receipt", lambda s: changed(s, "proof", receipt_id="2026-12-28-x"), "no rehearsal"), ("the body came after its seal", lambda s: changed(s, "body", written_at=LATE), "no rehearsal"),
    ("two seals on two receipts", lambda s: s.data + [dict(r, receipt_id="2026-12-28-x", sha256="0" * 64) for r in s.data if r["row_kind"] == "seal"], "contradict each other")])
def test_f3_what_the_receipts_rule_does_not_count_is_no_basis(name, rows, said):
    rows = rows(store_of(body_of(TWO[1])))
    try:
        truth = R.decision_of(rows, "2026-12-28", True)
    except R.Conflict:
        truth = None
    got, why = F.receipt_of(asked(rows, "2026-12-28")[0])
    assert truth is None and got is None and said in why, name


def test_f3_a_row_that_is_not_the_querys(tree, tmp_path, capsys):
    """The rows are carried by hand from the query to the file: a letter that is lost on the way freezes nothing. Nor does what was a basis before
    this rule: a receipt without its seals, or what somebody says of one."""
    good = rows_of(TWO[1])[0]
    assert F.receipt_of(good)[1] == ""
    for bad in (dict(good, basis=good["basis"].replace("BUY", "buy")), dict(good, basis=good["basis"] + " "), dict(good, sha256="0" * 64), dict(good, sha256=None), dict(good, basis=None), {"basis": good["basis"]}, good["basis"], TWO[1], None, 1, []):
        got, why = F.receipt_of(bad)
        assert got is None and why.startswith("a row of the basis is not"), bad
    for text in ("[]", "1", "null", "{}", '{"session": "x"}', '{"session": "2026-12-28", "bodies": [1]}', '{"session": "2026-12-28", "marks": [{}]}', '{"session": "2026-12-28", "bodies": {"a": 1}}'):
        got, why = F.receipt_of({"basis": text, "sha256": hashlib.sha256(text.encode()).hexdigest()})
        assert got is None and why, text
    (tmp_path / "b.json").write_text(json.dumps({"receipts": [TWO[0], TWO[1]]}))
    assert F.main(["--basis", str(tmp_path / "b.json"), "--passed", PASSED[0], "--passed", PASSED[1], "--write"], root=tree, now=NOW) == 1
    assert "NOT FROZEN: a row of the basis is not" in capsys.readouterr().out and (tree / R.REGISTRY).read_text(encoding="utf-8") == DRAFT


@pytest.mark.parametrize("seed", range(40))
def test_f3_whatever_the_store_holds_the_basis_says_what_the_receipts_rule_says(seed):
    """Two or three runs of a day at random - what each list had, the settings, the hour, where each run broke off - and rows that a hand changed."""
    rnd, day, store = random.Random(seed), "2026-12-28", None
    for n in range(rnd.randint(1, 3)):
        one = rec(day, days={x: rnd.choice(["BUY", "NO BUY", "technical", "OFF"]) for x in R.SOURCES})
        one["settings"]["exit_plan"]["TFB_PLAN_PICKS"] = rnd.choice(["3", "3", "4"])
        doc = body_of(one, kind="technical" if "technical" in one["days"].values() else "economic", built_at="%sT%02d:00:00+00:00" % (day, 11 + n))
        store = store_uncut(store) if store else T.Store()
        store.cut = rnd.choice([None, None, (rnd.randint(1, 9), rnd.choice(["before", "after", "lost"]))])
        if store.cut:
            store.step = 0
        store_of(doc, at="%02d:%02d" % (rnd.choice([11, 12, 13, 15]), 5 * n), store=store, run_id=str(n))
    rows = store.data if rnd.random() < 0.7 else [r for r in store.data if rnd.random() < 0.8]
    try:
        truth = R.decision_of(rows, day, True)
    except R.Conflict:
        truth = "conflict"
    got, why = F.receipt_of(asked(rows, day)[0])
    if truth is None or truth == "conflict":
        assert got is None and ("contradict" in why) is (truth == "conflict"), (seed, why)
        return
    ids = {truth["parts"][x]["receipt_id"] for x in truth["parts"]} or {R.seal_of(rows, "rehearsal-technical")["receipt_id"]}
    docs = [json.loads(r["body"]) for r in rows if r["row_kind"] == "body" and r["receipt_id"] in ids]
    same = len({d["evidence"]["producers"]["exit_plan"]["settings"]["TFB_PLAN_PICKS"] for d in docs}) == 1
    assert (got is not None) is same, (seed, why)
    if got:
        assert got["days"] == {x: truth["sources"][x]["day"] for x in R.SOURCES} and got["receipt_id"] in ids and got["settings"]["exit_plan"] == docs[0]["evidence"]["producers"]["exit_plan"]["settings"]


def test_f3_the_query_only_reads(capsys):
    sql = F.basis_sql("p", "d", ["2026-12-24", "2026-12-28"])
    assert sql.startswith("WITH r AS (SELECT") and not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP)\b", sql) and sql.count("DATE '2026-12-28'") == 3 and "session > DATE '2026-12-24' AND session NOT IN" in sql
    assert all("j.%s AS %s" % (way, name) in sql for name, way in (*F._PARTS, *F._SETTINGS)) and all("j.sources.%s.day" % x in sql for x in R.SOURCES)
    with pytest.raises(ValueError):
        F.basis_sql("p", "d", ["2026-12-24') OR ('1'='1"])
    assert F.main(["--sql", "2026-12-28"]) == 0 and "decision_receipts" in capsys.readouterr().out


def test_f3_a_basis_that_cannot_be_read_freezes_nothing(tree, tmp_path, capsys):
    for text in ("", "{}", "[]", '{"receipts": [1]}'):
        (tmp_path / "b.json").write_text(text)
        assert F.main(["--basis", str(tmp_path / "b.json"), "--write"], root=tree, now=NOW) in (1, 2), text
    assert F.main([]) == 2 and (tree / R.REGISTRY).read_text(encoding="utf-8") == DRAFT


# ----------------------------------------------------------------------------- F4: the request that freezes the registry
def test_f4_the_suites_pass_on_a_tree_whose_registry_is_frozen(tmp_path):
    """The freeze goes through a pull request, and is merged on green like any other. On 25 December the whole line was run on a frozen copy: 486 cases
    failed, for the registry of the repository is what the suites read when they do not name one (tests/registry_draft.py). Two suites that would
    fail first, and the registry's own, are run on such a tree here."""
    root = tmp_path / "frozen"
    shutil.copytree(ROOT, root, ignore=shutil.ignore_patterns(".git", "__pycache__", "node_modules", ".pytest_cache", "venv*", ".venv"))
    new, why = F.freeze(copy.deepcopy(REG), [rec("2026-12-30")], ROOT, NOW, PASSED)
    assert why == []
    (root / R.REGISTRY).write_text(F.text_of(DRAFT, new), encoding="utf-8")
    ran = subprocess.run([sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "tests/test_operating_registry.py", "tests/test_decision_receipt.py", "tests/test_attempt_review_ef43203f.py"],
                         cwd=root, capture_output=True, text=True, timeout=600)
    assert ran.returncode == 0 and "passed" in ran.stdout, ran.stdout[-3000:]


def test_f4_the_draft_that_the_suites_read(monkeypatch):
    frozen, _why = F.freeze(copy.deepcopy(REG), [rec("2026-12-30")], ROOT, NOW, PASSED)
    again = registry_draft.data(frozen)
    assert {k for k in again if again[k] != REG.get(k)} <= {"version"} and set(again) == set(REG) and frozen["status"] == "frozen" and registry_draft.data(copy.deepcopy(REG)) == REG
    text = json.dumps(again, ensure_ascii=False, indent=2) + "\n"             # what text() gives then: the freeze's own tool can work on it
    assert json.loads(F.text_of(text, F.freeze(again, [rec("2026-12-30")], ROOT, NOW, PASSED)[0]))["status"] == "frozen"


def test_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    assert '("freeze_registry", "%s", ' % F.__version__ in pins and "tests/test_freeze_registry.py" in ci
