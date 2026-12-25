"""scripts/freeze_registry.py 1.0.0: the operating registry is frozen from what the last rehearsal recorded, or not at all. Invented settings."""
import copy
import datetime as dt
import hashlib
import json
import re
import shutil
from pathlib import Path

import pytest

from scripts import decision_receipt as R
from scripts import freeze_registry as F
from scripts import plan_publication as pp
from tests import test_decision_receipt as T

ROOT = Path(__file__).resolve().parents[1]
DRAFT = (ROOT / R.REGISTRY).read_text(encoding="utf-8")
REG = json.loads(DRAFT)
NOW = dt.datetime(2026, 12, 31, 18, 0, tzinfo=dt.timezone.utc)
PASSED = ("the arms' rehearsal: run 1", "the reconciliation: receipt r-28")
EVERY = sorted({*R.FILES, *pp.FILES, *(f for x in pp.PRODUCERS.values() for f in x)})
pytestmark = pytest.mark.skipif(REG["status"] != "draft", reason="the registry is frozen: its own test holds it")


def sha(f, root=ROOT):
    return hashlib.sha256((root / f).read_bytes()).hexdigest()


def rec(session, **kw):
    return dict({"session": session, "receipt_id": "r-" + session, "sha256": "ab" * 32, "commit": "c0ffee", "files": {f: sha(f) for f in EVERY},
                 "settings": {p: {"TFB_PLAN_PICKS": "3", "TFB_PLAN_FUNDABLE_CCY": "USD"} for p in R.PRODUCERS}}, **kw)


TWO = [rec("2026-12-24"), rec("2026-12-28")]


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


def test_f1_the_receipt_takes_it_from_the_first_session_on(tmp_path):
    """The dress rehearsal: a checkout with the frozen registry. The receipt's own rule makes 4 January a decision of record, the day before a
    rehearsal - and one changed parent makes every day one."""
    root = tmp_path / "tree"
    for f in {*REG["parents"], R.REGISTRY}:
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, root / f)
    (tmp_path / "basis.json").write_text(json.dumps({"receipts": TWO}))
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


@pytest.mark.parametrize("name,value,odd", [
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


def test_f2_what_the_receipt_would_not_take_is_not_written(monkeypatch):
    monkeypatch.setattr(R, "registry_fault", lambda *a: ["a rule that this tool does not know"])
    assert "the receipt's own check does not take it: a rule that this tool does not know" in refused()


# ----------------------------------------------------------------------------- F3: the basis
def test_f3_what_is_read_of_a_real_receipt():
    body = T.receipt(T.run([T.row()]))
    got = F.basis_of(body, "r-1", "cd" * 32)
    assert got["session"] == "2027-01-04" and set(got["settings"]) == set(R.PRODUCERS) and got["settings"]["daily_plan"] == body["evidence"]["publication"]["cut"]["settings"]
    assert got["settings"]["calendar_sync"] == T.CAL_RUN["settings"] and got["settings"]["exit_plan"] and got["settings"]["today_action_plan"] == body["settings_now"]
    assert set(EVERY) <= set(got["files"]) and "differs" not in got["files"].values() and got["files"]["scripts/run_calendar_sync.py"] == sha("scripts/run_calendar_sync.py")
    two = copy.deepcopy(body)
    two["evidence"]["producers"]["exit_plan"]["files"]["scripts/exit_plan.py"] = "0" * 64
    assert F.basis_of(two)["files"]["scripts/exit_plan.py"] == "differs"      # the page was made by other code than the day's


def test_f3_a_row_of_the_query_reads_as_the_receipt_does():
    body = T.receipt(T.run([T.row()]))
    cut_, prod = body["evidence"]["publication"]["cut"], body["evidence"]["producers"]
    calendar = cut_["evidence"]["calendar"]["producer"]
    row = {"session": body["session"], "receipt_id": "r-1", "sha256": "cd" * 32, "commit": body["code"]["commit"], "code_files": body["code"]["files"], "cut_files": cut_["files"],
           "exit_files": prod["exit_plan"]["files"], "rebound_files": (prod["rebound_watch"] or {}).get("files"), "calendar_files": calendar["files"],
           "settings": {"daily_plan": cut_["settings"], "exit_plan": prod["exit_plan"]["settings"], "rebound_watch": (prod["rebound_watch"] or {}).get("settings"),
                        "today_action_plan": body["settings_now"], "calendar_sync": calendar["settings"]}}
    assert F.of_row(row) == F.basis_of(body, "r-1", "cd" * 32) and F.of_row(TWO[0]) == TWO[0]


def test_f3_the_query_only_reads(capsys):
    sql = F.basis_sql("p", "d", ["2026-12-24", "2026-12-28"])
    assert sql.startswith("WITH r AS (SELECT") and not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP)\b", sql) and "DATE '2026-12-28'" in sql
    with pytest.raises(ValueError):
        F.basis_sql("p", "d", ["2026-12-24') OR ('1'='1"])
    assert F.main(["--sql", "2026-12-28"]) == 0 and "decision_receipts" in capsys.readouterr().out


def test_f3_a_basis_that_cannot_be_read_freezes_nothing(tmp_path, capsys):
    for text in ("", "{}", "[]", '{"receipts": [1]}'):
        (tmp_path / "b.json").write_text(text)
        assert F.main(["--basis", str(tmp_path / "b.json"), "--write"], root=ROOT, now=NOW) in (1, 2), text
    assert F.main([]) == 2 and (ROOT / R.REGISTRY).read_text(encoding="utf-8") == DRAFT


def test_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    assert '("freeze_registry", "%s", ' % F.__version__ in pins and "tests/test_freeze_registry.py" in ci
