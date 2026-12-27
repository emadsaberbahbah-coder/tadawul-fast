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
from scripts import selection_arms
from tests import registry_draft
from tests import test_decision_receipt as T

ROOT = Path(__file__).resolve().parents[1]
DRAFT = registry_draft.text()
REG = json.loads(DRAFT)
NOW = dt.datetime(2026, 12, 31, 9, 0, tzinfo=dt.timezone.utc)                # within the registry's freeze_window
READ_AT = int((NOW - dt.timedelta(minutes=5)).timestamp()) * 1000000                 # when the store was asked for the two exports
ARMS = {"selection_arms 2026-12-24 recorded": "run:51300000001", "selection_arms 2026-12-24 kept": "run:51300000002"}      # as arms_of() gives them
PASSED = tuple(ARMS.values())
COMMIT = "c" * 40
SETTINGS = {"daily_plan": {"TFB_PLAN_FUNDABLE_CCY": "USD", "TFB_PLAN_PICKS": "3"}, "exit_plan": {"TFB_EXIT_MAX_PCT": "12", "TFB_EXIT_STATE": "enforce"}, "rebound_watch": {"TFB_REBOUND_LIST": "20", "TFB_REBOUND_WATCH": "on"},
            "today_action_plan": {"TFB_OPERATING_MODE": "paper", "TFB_PLAN_PICKS": "3"}, "calendar_sync": {"TFB_CAL_DIVIDENDS": "on", "TFB_PLAN_PUBLICATION": "on"}}
EVERY = sorted({*R.FILES, *pp.FILES, *(f for x in pp.PRODUCERS.values() for f in x)})


def sha(f, root=ROOT):
    return hashlib.sha256((root / f).read_bytes()).hexdigest()


def body_of(one, **kw):
    """A receipt that says what `one` says, in the places where decision_receipt.build() says it."""
    s_, cut_files = one["settings"], {f: one["files"][f] for f in pp.FILES}
    made = {p: {"files": {f: one["files"][f] for f in pp.PRODUCERS[p]}, "settings": s_[p]} for p in pp.PRODUCERS}
    return dict({"session": one["session"], "class": "rehearsal", "kind": "economic", "built_at": one["session"] + "T12:00:00+00:00", "faults": [], "code": {"commit": one["commit"], "files": {f: one["files"][f] for f in R.FILES}},
                 "sources": {x: {"day": d, "bought": 0, "decisions": [], "faults": [], "settled_by": None} for x, d in one["days"].items()}, "settings_now": s_["today_action_plan"],
                 "evidence": {"producers": {"exit_plan": made["exit_plan"], "rebound_watch": made["rebound_watch"]},
                              "publication": {"cut": {"state": "cut", "at": one["session"], "files": cut_files, "settings": s_["daily_plan"], "evidence": {"calendar": {"producer": made["calendar_sync"]}}}}}}, **kw)


def evidence_of(one):
    """What receipt_of() hands on of a receipt that says what `one` says."""
    try:
        said = body_of(one)["evidence"]
    except (AttributeError, KeyError, TypeError):
        return {}
    calendar = R.made_by({"producer": said["publication"]["cut"]["evidence"]["calendar"]["producer"]})
    return {x: {"publication": said["publication"], "calendar_now": said.get("calendar_now"), "settled": {"said": True, "cut_at": None}, "by": dict(one["parts"][x], calendar=[calendar] * 3)}
            for x in one.get("parts") or {} if x in R.SOURCES}


def rec(session, sha256="ab" * 32, **kw):
    """One rehearsal as receipt_of() gives it: both lists from one receipt."""
    one = dict({"session": session, "parts": {x: {"receipt_id": R.receipt_id(session, sha256), "sha256": sha256} for x in R.SOURCES}, "commit": COMMIT, "days": {"primary": "BUY", "rebound_list": "NO BUY"},
                 "files": {f: sha(f) for f in EVERY}, "short": {}, "settings": copy.deepcopy(SETTINGS), "proved": [session]}, **kw)
    return dict({"evidence": ByHand(evidence_of(one))}, **one)


class ByHand(dict):
    """The evidence of a rehearsal that a case made by hand: what its own code and settings say, also when the case changes them afterwards (go())."""


def was(commit, files):
    """The checkout that the rehearsals ran on: this one."""
    return {f: sha(f) for f in files if (ROOT / f).is_file()} if commit == COMMIT else {}


def go(receipts=None, reg=None, root=ROOT, now=NOW, passed=PASSED, held=ARMS, was=was):
    receipts = [dict(r, evidence=evidence_of(r)) if isinstance(r.get("evidence", ByHand()), ByHand) else r for r in copy.deepcopy(TWO if receipts is None else receipts)]
    return F.freeze(copy.deepcopy(REG if reg is None else reg), receipts, root, now, passed, held, was)


TWO = [rec("2026-12-24"), rec("2026-12-28")]


def record(store, doc, run_id="1", since=None):
    """The receipt's step from its receipt on: it has read the calendar as the receipt was built, and reads it before the main list's seal and before its proof; here each time as the receipt has
    it, or else as its cut has it, unless `since` gives another."""
    since = since or doc["evidence"].get("calendar_now") or {"producer": (((((doc["evidence"].get("publication") or {}).get("cut") or {}).get("evidence") or {}).get("calendar") or {}).get("producer"))}
    seen = [since]
    return R.record(store, doc, run_id, lambda: seen.append(since) or [], seen)


def by_itself(rows, day):
    """Whether each list of the session's decision was proved first by the run whose receipt it is: read from the rows, without the tool."""
    parts = (R.decision_of(rows, day, True) or {}).get("parts") or {}
    first = {}
    for x in sorted((x for x in rows if x["row_kind"] == "proof"), key=lambda x: x["written_at"]):
        first.setdefault((x["kind"], x["receipt_id"]), json.loads(x["body"])["by"])
    return bool(parts) and all(first[(R.REHEARSAL + k, v["receipt_id"] if "receipt_id" in v else v["evidence"]["receipt_id"])]["receipt_id"] == (v["receipt_id"] if "receipt_id" in v else v["evidence"]["receipt_id"]) for k, v in parts.items())


def store_of(doc, at="12:01", store=None, run_id="1", **kw):
    """What the receipt's own step leaves in the store: whole, or cut short as `cut` of the store says."""
    now = dt.datetime.fromisoformat("%sT%s:00+00:00" % (doc["session"], at))
    store = store or T.Store(now=now, **kw)
    store.now = now
    try:
        record(store, doc, run_id)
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
    out, proved = [], sorted({x["session"] for x in rows if x["row_kind"] == "proof" and x["kind"].startswith(R.REHEARSAL) and x["session"] >= min(days)})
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
                               said=dict({k: at(j, k) for k in ("session", "class", "kind", "built_at")}, days={p: at(j, "sources", p, "day") for p in R.SOURCES},
                                         holds={p: [{k: d.get(k) for k in ("symbol", "decision")} for d in at(j, "sources", p, "decisions") or [] if d.get("decision") in F.DECIDES] for p in R.SOURCES}), publication=at(j, "evidence", "publication"), calendar_now=at(j, "evidence", "calendar_now"),
                               settled={p: {"said": "settled_by" in (at(j, "sources", p) or {}), "cut_at": at(j, "sources", p, "settled_by")} for p in R.SOURCES}, commit=at(j, "code", "commit"),
                               **{name: at(j, *way.split(".")) for name, way in F._PARTS}, settings={name: at(j, *way.split(".")) for name, way in F._SETTINGS}))
        text = json.dumps({"session": day, "read_at": READ_AT, "marks": sorted(marks, key=lambda m: (m["written_at"], m["row_kind"], m["kind"], m["receipt_id"])) or None, "bodies": bodies or None, "proved": proved or None}, separators=(",", ":"))
        out.append({"basis": text, "sha256": hashlib.sha256(text.encode()).hexdigest()})
    return out


def rows_of(*recs):
    return [q for one in recs for q in asked(store_of(body_of(one)).data, one["session"])]


def arms_asked(tables, formation="2026-12-24"):
    """What arms_sql() gives on the rehearsal tables of the selection arms, line by line, in Python."""
    micros = lambda t: int(dt.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1e6 + 0.5)  # noqa: E731
    weeks, commits, verdicts, passes = ([r for r in tables.get(t, []) if r["formation"] == formation] for t in (*F.ARMS, F.PASSES))
    done = [r for r in tables.get(F.COMPLETIONS, []) if r["formation"] == formation]

    def rests_on(payload):
        """The last moment of what a row rests on; None when one of them is no time."""
        j = json.loads(payload)
        try:
            return max(micros(t) for t in ((j.get("reading") or {}).get("finished_at"), *(v.get(k) for v in (j.get("captures") or {}).values() for k in ("captured_at", "completed_at"))))
        except (AttributeError, TypeError, ValueError):
            return None
    said = {"formation": formation, "read_at": READ_AT, "weeks": [dict({k: r[k] for k in ("run", "run_id", "code_commit", "entry", "payload_sha256")}, made_at=micros(r["made_at"]), text_sha256=hashlib.sha256(r["payload"].encode()).hexdigest(),
                                                   reading=json.loads(r["payload"])["reading"]["table"], evidence_at=rests_on(r["payload"])) for r in weeks],
            "commits": [dict({k: r[k] for k in ("run", "payload_sha256")}, made_at=micros(r["made_at"]), ended_at=micros(r["ended_at"]), job=bool(r.get("job_id")), job_id=r.get("job_id")) for r in commits],
            "changed_at": max((micros(r["_loaded"]) for r in weeks if r.get("_loaded")), default=None),      # null when BigQuery lists no such partition
            "verdicts": [dict({k: r[k] for k in ("run", "run_id", "verdict", "reason", "record_run", "payload_sha256")}, made_at=micros(r["made_at"])) for r in verdicts],
            "passes": [dict({k: r[k] for k in ("run", "weekly_run", "weekly_sha256", "v6_run", "v6_sha256", "repository", "run_id", "run_attempt", "code_commit", "payload_sha256")}, made_at=micros(r["made_at"])) for r in passes],
            "completions": [dict({k: r[k] for k in ("run", "pass_run", "pass_sha256", "pass_job_id", "run_id", "code_commit", "payload_sha256")}, **{k: micros(r[k]) for k in ("made_at", "pass_ended_at", "pass_read_at")}) for r in done],
            "completed_at": max((micros(r["_loaded"]) for r in done if r.get("_loaded")), default=None)}
    text = json.dumps(said, separators=(",", ":"))
    return {"basis": text, "sha256": hashlib.sha256(text.encode()).hexdigest()}


def pass_row(weekly, own, run="sa-p", made="2026-12-26T13:06:00.000000Z", end="2026-12-26T13:06:10.000000Z", read="2026-12-26T13:06:20.000000Z", **kw):
    """(the pass of these two rows as keep_pass() writes it, its commit row)."""
    row = dict({"run": run, "formation": weekly["formation"], "made_at": made, "weekly_run": weekly["run"], "weekly_sha256": weekly["payload_sha256"], "v6_run": own["run"], "v6_sha256": own["payload_sha256"],
                "repository": F.REPOSITORY, "run_id": own["run_id"], "run_attempt": "1", "code_commit": own["code_commit"]}, **kw)
    row["payload_sha256"] = kw.get("payload_sha256") or hashlib.sha256(selection_arms.pass_text(row).encode()).hexdigest()
    return row, {"run": run, "formation": row["formation"], "payload_sha256": row["payload_sha256"], "made_at": read, "ended_at": end, "job_id": "job9"}


def done_row(row, commit, run="sa-d", made=None, loaded=None, **kw):
    """The completion of that pass as complete() writes it, a second after the read-back."""
    later = (dt.datetime.fromisoformat(commit["made_at"].replace("Z", "+00:00")) + dt.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    out = dict({"run": run, "formation": row["formation"], "made_at": made or later, "_loaded": loaded or made or later, "pass_run": row["run"], "pass_sha256": commit["payload_sha256"], "pass_job_id": commit["job_id"],
                "pass_ended_at": commit["ended_at"], "pass_read_at": commit["made_at"], "run_id": row["run_id"], "code_commit": row["code_commit"]}, **kw)
    out["payload_sha256"] = kw.get("payload_sha256") or hashlib.sha256(selection_arms.completion_text(out).encode()).hexdigest()
    return out


def arms_tables(**verdict):
    """The tables after ONE rehearsal with both readings, as rehearse() leaves them, and its verdict: the weekly reading's row, score v6's a second later, their pass and its completion."""
    rests = {"finished_at": "2026-12-26T11:00:00Z"}, {"Global_Markets": {"captured_at": "2026-12-26T02:21:52.547923Z", "completed_at": "2026-12-26T02:35:10.000000Z"}}
    row_ = lambda run, second, reading: {"run": run, "formation": "2026-12-24", "entry": "2026-12-28", "made_at": "2026-12-26T13:05:%02d.000000Z" % second, "_loaded": "2026-12-26T13:05:00.000000Z",  # noqa: E731
                                         "payload": json.dumps({"reading": dict(rests[0], table=reading), "captures": rests[1]}), "run_id": "51300000001", "code_commit": COMMIT}
    weeks = [row_("sa-1", 0, F.READINGS[1]), row_("sa-2", 1, F.READINGS[0])]
    for r in weeks:
        r["payload_sha256"] = hashlib.sha256(r["payload"].encode()).hexdigest()
    done, its = pass_row(*weeks)
    return {F.ARMS[0]: weeks, F.ARMS[1]: [*(dict({k: r[k] for k in ("run", "formation", "payload_sha256")}, made_at="2026-12-26T13:05:05.000000Z", ended_at="2026-12-26T13:05:00.000000Z", job_id="job%d" % n) for n, r in enumerate(weeks, 1)), its],
            F.ARMS[2]: [dict({"run": "sa-3", "formation": "2026-12-24", "run_id": "51300000002", "made_at": "2026-12-29T01:11:00.000000Z", "verdict": "kept", "reason": "the same", "record_run": "sa-2",
                              "payload_sha256": weeks[1]["payload_sha256"]}, **verdict)], F.PASSES: [done], F.COMPLETIONS: [done_row(done, its)]}


def git(root, *a):
    return subprocess.run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *a], check=True, capture_output=True, text=True).stdout.strip()


def basis_of(root, *recs):
    """The file that --basis takes, of rehearsals that ran on this checkout."""
    return json.dumps({"receipts": rows_of(*(dict(r, commit=git(root, "rev-parse", "HEAD")) for r in recs)), "arms": [arms_asked(arms_tables())]})


ASKED = ["--passed", PASSED[0], "--passed", PASSED[1]]


def refused(reg=None, receipts=None, **kw):
    new, why = go(receipts, reg, **kw)
    assert new is None and why
    return " | ".join(why)


# ----------------------------------------------------------------------------- F1: the freeze
def test_f1_what_is_frozen_is_what_ran():
    new, why = go()
    assert why == [] and (new["status"], new["version"], new["frozen_on"]) == ("frozen", "1.0.0", "2026-12-31T09:00:00Z")
    assert set(new["parents"]) == set(REG["parents"]) and all(d == sha(f) for f, d in new["parents"].items()) and set(EVERY) <= set(new["parents"])
    assert set(new["settings"]) == set(R.PRODUCERS) and new["settings"] == SETTINGS
    assert [r["parts"]["primary"]["receipt_id"] for r in new["frozen_from"]["receipts"]] == [R.receipt_id(r["session"], "ab" * 32) for r in TWO] and new["frozen_from"]["commit"] == COMMIT
    assert new["frozen_from"]["prerequisites"] == dict(zip(REG["starts"]["prerequisites"], PASSED))
    changed = {k for k in new if new[k] != REG.get(k)}
    assert changed == {"status", "version", "frozen_on", "parents", "settings", "frozen_from"}      # and not a word of the rules


def test_f1_the_text_is_the_drafts_but_for_the_freeze():
    new, _why = go()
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
    """A checkout with the files that a freeze reads, and the draft: one commit."""
    for f in {*REG["parents"], *(str(p.relative_to(ROOT)) for p in (ROOT / ".github/workflows").glob("*.yml"))}:
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / f, root / f)
    (root / R.REGISTRY).parent.mkdir(parents=True, exist_ok=True)
    (root / R.REGISTRY).write_text(DRAFT, encoding="utf-8")
    git(root, "init", "-q")
    git(root, "add", "-A")
    git(root, "commit", "-q", "-m", "the reviewed checkout")
    return root


@pytest.fixture(scope="module")
def tree(tmp_path_factory):
    return checkout(tmp_path_factory.mktemp("tree"))


def test_f1_the_receipt_takes_it_from_the_first_session_on(tmp_path):
    """The dress rehearsal: a checkout with the frozen registry. The receipt's own rule makes 4 January a decision of record, the day before a
    rehearsal - and one changed parent makes every day one."""
    root = checkout(tmp_path / "tree")
    (tmp_path / "basis.json").write_text(basis_of(root, *TWO))
    argv = ["--basis", str(tmp_path / "basis.json"), *ASKED]
    assert F.main(argv, root=root, now=NOW) == 0 and R.registry_stamp(root)["status"] == "draft"      # without --write it is only said
    assert F.main([*argv, "--write"], root=root, now=NOW) == 0
    stamp = R.registry_stamp(root)
    assert R.registry_fault(stamp, root, dt.date(2027, 1, 4)) == [] and R.klass_of(stamp, root, dt.date(2027, 1, 4)) == "of record"
    assert R.klass_of(stamp, root, dt.date(2026, 12, 31)) == "rehearsal"
    for p in ("exit_plan", "rebound_watch"):
        said = {"at": "2027-01-04T12:00:00Z", "files": {f: sha(f) for f in pp.PRODUCERS[p]}, "settings": dict(stamp["settings"][p]), "page_sha256": "x"}
        at = dt.datetime(2027, 1, 4, 12, 30, tzinfo=dt.timezone.utc)
        assert R.producer_fault(p, said, "x", at, stamp) == [] and R.producer_fault(p, dict(said, settings=dict(said["settings"], **{sorted(said["settings"])[0]: "4"})), "x", at, stamp)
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
    at = lambda d, h, m, s=0: dt.datetime(2026, 12, d, h, m, s, tzinfo=dt.timezone.utc)  # noqa: E731
    assert go(now=at(30, 21, 0))[1] == go(now=at(31, 10, 30))[1] == []
    out = "it is not between 2026-12-30T21:00:00Z and 2026-12-31T10:30:00Z, the window that the registry names for its freeze"
    assert out in refused(now=at(30, 20, 59, 59)) and out in refused(now=at(31, 10, 30, 1)) and out in refused(now=at(31, 21, 0)) and "it is later than" not in refused(now=at(31, 21, 0))


@pytest.mark.parametrize("window,word", [
    (None, "no time for its freeze"), ({}, "no time for its freeze"), ({"from": "2026-12-30T21:00:00Z"}, "no time for its freeze"), ({"from": "2026-12-30T21:00:00", "to": "2026-12-31T10:30:00"}, "no time for its freeze"),
    ({"from": "2026-12-31T10:30:00Z", "to": "2026-12-30T21:00:00Z"}, "is none, or ends after freeze_by"), ({"from": "2026-12-31T09:00:00Z", "to": "2026-12-31T09:00:00Z"}, "is none, or ends after freeze_by"),
    ({"from": "2026-12-30T21:00:00Z", "to": "2026-12-31T21:00:01Z"}, "is none, or ends after freeze_by"), ({"from": "2026-12-30T21:00:00Z", "to": "2026-12-31T21:00:00Z"}, "")])
def test_f2_the_window_is_registered_and_lies_before_the_deadline(window, word):
    """The reviewer: "Keep the existing absolute deadline and add the intended operating window to the registry, with a corresponding check in the tool." """
    starts = {k: v for k, v in dict(REG["starts"], freeze_window=window).items() if v is not None}
    new, why = go(reg=dict(REG, starts=starts))
    assert (new is None) is bool(word) and word in " | ".join(why), why


@pytest.mark.parametrize("passed,word", [
    ((), "2 prerequisite(s) have to have passed, each with one reference: 0 were given, 0 of them empty"), (PASSED[:1], "1 were given, 0"), ((PASSED[0], " "), "2 were given, 1"), ((PASSED[0], ""), "2 were given, 1"),
    ((*PASSED, "run:51300000003"), "3 were given, 0"), (("", *PASSED), "3 were given, 1"), ((*PASSED, ""), "3 were given, 1"),      # the last three went through: the empty one was written, and the last evidence dropped
    (("private@example.invalid", PASSED[1]), "the evidence of prerequisite 1 is not a public reference"), ((PASSED[0], "run 51300000002"), "of prerequisite 2 is not a public reference"), ((PASSED[0], "run:12"), "of prerequisite 2 is not a public"),
    ((PASSED[0], "run:51300000002 private@example.invalid"), "of prerequisite 2 is not a public"), ((PASSED[0], " run:51300000002"), "of prerequisite 2 is not a public"), ((PASSED[0], "run:51300000002\n"), "of prerequisite 2 is not a public"),
    (PASSED[::-1], "the evidence of prerequisite 1 is not the run that the store names for it (selection_arms 2026-12-24 recorded)"), ((PASSED[0], PASSED[0]), "of prerequisite 2 is not the run that the store names for it (selection_arms 2026-12-24 kept)")])
def test_f2_one_verified_reference_for_each_prerequisite(passed, word):
    said = refused(passed=passed)
    assert word in said and "private@" not in said


def test_f2_what_the_store_does_not_prove_is_no_evidence():
    for held in (None, {}, {k: v for k, v in ARMS.items() if k.endswith("recorded")}, dict(ARMS, **{"selection_arms 2026-12-24 kept": "run:51300000009"})):
        assert "of prerequisite 2 is not the run that the store names for it" in refused(held=held)
    for starts in (dict(REG["starts"], proved_by=[]), dict(REG["starts"], proved_by=REG["starts"]["proved_by"][:1]), {k: v for k, v in REG["starts"].items() if k != "proved_by"}, dict(REG["starts"], prerequisites=[], proved_by=[])):
        assert "does not say of each prerequisite what proves it" in refused(dict(REG, starts=starts))


def test_f2_the_code_that_was_rehearsed():
    late = [TWO[0], rec("2026-12-28", files=dict(TWO[1]["files"], **{"scripts/exit_plan.py": "0" * 64}))]
    assert "the rehearsal of 2026-12-28 did not run the code that would be frozen: scripts/exit_plan.py" in refused(receipts=late)
    assert "did not run the code" in refused(receipts=[TWO[0], rec("2026-12-28", files={})])
    old = [rec("2026-12-24", files={"scripts/exit_plan.py": "0" * 64}, short={"daily_plan": ["scripts/daily_plan.py"]}, commit="d" * 40), TWO[1]]
    assert go(old)[1] == []      # an earlier rehearsal may have run other code: the last one counts


@pytest.mark.parametrize("name,value", [(n, v) for n in ("TFB_PLAN_GROUP_MAP", "TFB_PLAN_REVOKE_CALLS", "TFB_PLAN_STABLE", "TFB_PLAN_PICKS") for v in (
    "QQA.US=1", "qqa.us=1", "qqa=1", "qqa", "QQA", "2222.SR", "U1234567", "a@b.example", "12345678", "1,000", "on qqa", "on;off", "on\nqqa", "strict,qqa", "0x1f", "1e3", "\u0661")])
def test_f2_a_value_of_no_form_is_not_public(name, value):
    """P1-5 of the review of 15a0899f: a list of what is private knew the symbol in capitals and let the other one through. The forms that a setting may
    have are named now, and the rest is refused by the setting's name alone."""
    bad = rec("2026-12-28")
    bad["settings"]["daily_plan"][name] = value
    said = refused(receipts=[bad])
    assert "daily_plan has setting(s) that have no place in a public file: %s" % name in said and value not in said.replace(name, "")


@pytest.mark.parametrize("name,value", [("TFB_X_LOT", "1"), ("PATH", "/usr/bin"), ("TFB_PLAN_QQA_US", "on"), ("TFB_REBOUND_LIST", "20"), ("tfb_plan_picks", "3"), ("TFB_PLAN_PICKS ", "3")])
def test_f2_a_setting_that_the_workflow_does_not_declare(name, value):
    """Its name may be private as well as its value: it is counted, and not said."""
    bad = rec("2026-12-28")
    bad["settings"]["exit_plan"][name] = value
    said = refused(receipts=[bad])
    assert "exit_plan has 1 setting(s) that its workflow does not declare" in said and name not in said
    two = [dict(copy.deepcopy(bad), session="2026-12-24", parts=TWO[0]["parts"]), rec("2026-12-28")]      # nor when an earlier rehearsal had it
    said = refused(receipts=two)
    assert "exit_plan ran with other settings on 2026-12-24: a name that its workflow does not declare" in said and name not in said


PUBLIC = F.public_defaults(ROOT)


def test_f2_the_public_defaults_are_the_workflows_own():
    assert ("TFB_PLAN_FUNDABLE_CCY", "USD,SAR") in PUBLIC and len(PUBLIC) > 200
    text = (ROOT / ".github/workflows/daily_plan.yml").read_text(encoding="utf-8")
    for name in ("TFB_PLAN_MIN_TICKET_SAR", "TFB_PLAN_FEE_MIN_USD", "TFB_PLAN_FEE_PER_SHARE_USD"):
        said = re.search(r"%s: \$\{\{ vars\.%s \|\| '([^']+)'" % (name, name), text).group(1)
        assert (name, said) in PUBLIC and not F.form_fault(name, said, PUBLIC) and F.form_fault(name, said, set())


def test_f2_what_the_workflows_give_the_five_producers_may_be_frozen():
    """The tool was run on 25 December on the receipts of the 23rd and the 24th: it refused TFB_EXIT_MAIL, a switch, for the MAIL in its name, and would have
    on the 31st. So every setting that a producer has by its workflow is held to the rule here, the action plan's by its own list."""
    n = 0
    for p in R.PRODUCERS:
        text = (ROOT / ".github/workflows" / (p + ".yml")).read_text(encoding="utf-8")
        given = dict(re.findall(r"^\s+(TFB_[A-Z0-9_]+): [\"']([^\"'\n]*)[\"']\s*(?:#.*)?$", text, re.M), **dict(F._DEFAULT.findall(text)))
        mine = R.settings(dict(given, RECEIPT_SETTINGS=re.search(r"RECEIPT_SETTINGS: >-\n((?:\s+TFB_[A-Z0-9_ ]+\n)+)", text).group(1))) if p == "today_action_plan" else pp.settings(given)
        assert len(mine) >= 8 and [k for k, v in mine.items() if F.form_fault(k, v, PUBLIC) or k not in F.declared(ROOT)[p]] == [], p
        n += len(mine)
    assert n > 350


@pytest.mark.parametrize("name,value,odd", [
    ("TFB_EXIT_MAIL", "1", False), ("TFB_EXIT_MAIL", "off", False), ("TFB_EXIT_MAIL", "x", True), ("TFB_MAIL_TO", "", True), ("TFB_X_KEY", "10", True), ("TFB_SIGNING_KEY", "zz9", True),
    ("TFB_IBKR_CAPTURE_FOLDER_ID", dict(PUBLIC)["TFB_IBKR_CAPTURE_FOLDER_ID"], True),
    ("TFB_PLAN_FUNDABLE_CCY", "USD", False), ("TFB_PLAN_FUNDABLE_CCY", "USD,SAR", False), ("TFB_PLAN_FUNDABLE_CCY", "SAR, USD", False),       # the codes that are enumerated, in the settings that are for them
    ("TFB_PLAN_FUNDABLE_CCY", "EUR", True), ("TFB_PLAN_FUNDABLE_CCY", "USD 9", True), ("TFB_PLAN_FUNDABLE_CCY", "", True), ("TFB_PLAN_FUNDABLE_CCY", "on", True), ("TFB_PLAN_NOTE", "USD", True),
    ("TFB_PLAN_MIN_TICKET_SAR", "2001", True), ("TFB_PLAN_FEE_MIN_USD", "2", True), ("TFB_USD_LOT", "3", True), ("TFB_USD_LOT", "on", True),   # an amount that no workflow says
    ("TFB_PLAN_TICKET", "999", False), ("TFB_PLAN_TICKET", "-7.25", False), ("TFB_PLAN_TICKET", "1000", True), ("TFB_PLAN_TICKET", "-1000.5", True), ("TFB_PLAN_TICKET", "1e6", True), ("TFB_PLAN_TICKET", "nan", True), ("TFB_PLAN_TICKET", "inf", True),
    ("TFB_PLAN_TICKET", "1,000", True), ("TFB_PLAN_TICKET", "cap 1,000", True), ("TFB_PLAN_NOTE", "5 USD", True), ("TFB_PLAN_NOTE", "$5", True), ("TFB_PLAN_NOTE", "SAR5", True), ("TFB_PLAN_NOTE", "0.1234567", True),
    ("TFB_BQ_LOCATION", "US", False), ("TFB_PLAN_REVOKE_CALLS", "STRONG_SELL,AVOID", False), ("TFB_PLAN_NOTE", "STRONG_SELL,AVOID", True), ("TFB_PLAN_PICKS", "3", False), ("TFB_PLAN_NOTE", "TRUSDALE", True),
    ("TFB_PLAN_GROUP_MAP", "", False), ("TFB_PLAN_REGIME_BLOCK", "weak", False), ("TFB_PLAN_REGIME_BLOCK", "weak, stress", False), ("TFB_PLAN_STABLE", "strict", False), ("TFB_PLAN_STABLE", "Strict", False), ("TFB_PLAN_STABLE", "weak", True), ("TFB_PLAN_PICKS", "strict", True), ("TFB_PLAN_GROUP_MAP", "all", True), ("TFB_PLAN_COST", "observe", False), ("TFB_EXIT_STATE_FROM", "2026-12-08", False),
    ("TFB_PLAN_FEE_MIN_USD", dict(PUBLIC)["TFB_PLAN_FEE_MIN_USD"], False), ("TFB_REBOUND_TICKET_SAR", dict(PUBLIC)["TFB_REBOUND_TICKET_SAR"], False)])      # an amount that is public already
def test_f2_a_currency_an_amount_and_a_word(name, value, odd):
    assert F.form_fault(name, value, PUBLIC) is odd
    if name in F.declared(ROOT)["today_action_plan"]:
        one = rec("2026-12-28")
        one["settings"]["today_action_plan"][name] = value
        new, why = go([one])
        assert (new is None) is odd and (not odd or any("no place in a public file: %s" % name in x for x in why))


def test_f2_the_words_of_a_setting_are_its_own():
    """Each name of the table is a setting of one of the five, and its code or its workflow knows each word. A word of another one is none."""
    names, code = set().union(*F.declared(ROOT).values()), "".join((ROOT / f).read_text(encoding="utf-8") for f in REG["parents"] if f.endswith((".py", ".yml")))
    for name, words in F.WORDS.items():
        assert name in names and all(re.search(r"(?<![a-z_])%s(?![a-z_])" % w, code) for w in words), name
        assert all(not F.form_fault(name, w, set()) for w in (*words, ",".join(words), *F.MODES)) and F.form_fault(name, words[0] + ",qqa", set())
        assert all(F.form_fault("TFB_PLAN_PICKS", w, set()) for w in words)
    assert "stage_0" in code and F.form_fault("TFB_OPERATING_MODE", "stage_0", PUBLIC) and not F.form_fault("TFB_OPERATING_MODE", "paper", PUBLIC)      # paper stays in force: a funded mode is no value to freeze


def test_f2_a_setting_that_moved_and_a_producer_without_any():
    moved = rec("2026-12-28")
    moved["settings"]["rebound_watch"]["TFB_REBOUND_LIST"] = "4"
    assert "rebound_watch ran with other settings on 2026-12-24: TFB_REBOUND_LIST" in refused(receipts=[TWO[0], moved])
    none = rec("2026-12-28")
    none["settings"]["calendar_sync"] = {}
    assert "does not hold the settings of calendar_sync" in refused(receipts=[TWO[0], none])
    before = rec("2026-12-24")
    before["settings"]["calendar_sync"] = {}                                  # the day before the calendar's run was a producer
    assert go([before, TWO[1]])[1] == []


def named(session, **kw):
    """A rehearsal whose first list has another receipt."""
    one = rec(session)
    one["parts"]["primary"] = dict(one["parts"]["primary"], **kw)
    return one


@pytest.mark.parametrize("receipts", [[], [rec("2026-12-28", parts={})], [rec("2026-12-28", parts=None)], [named("2026-12-28", receipt_id="")], [named("2026-12-28", sha256="x")], [named("2026-12-28", sha256="cd" * 32)],
                                      [named("2026-12-28", receipt_id=R.receipt_id("2026-12-24", "ab" * 32))], [TWO[0], named("2026-12-28", receipt_id=None)]])
def test_f2_receipts_that_are_no_evidence(receipts):
    """P1-2 of the review of 15a0899f: a receipt with the name of another session froze the registry."""
    assert "no receipt was given, or one that has not the name of its own session and body" in refused(receipts=receipts)


@pytest.mark.parametrize("days,now,said", [
    (["2026-12-25"], None, "2026-12-25 is no session of the calendar"), (["2026-12-27", "2026-12-28"], None, "2026-12-27 is no session"), (["2026-12-28", "2027-01-04"], None, "the session of 2027-01-04 is not over"),
    (["2026-12-28", "2026-12-31"], None, "the session of 2026-12-31 is not over"), (["2026-12-28", "2026-12-30"], (30, 20, 59), "the session of 2026-12-30 is not over"), (["2026-12-28", "2026-12-30"], (30, 21, 0), ""),
    (["2026-12-24", "2026-12-28"], (28, 21, 0), ""), (["2026-12-24", "2026-12-28"], (28, 20, 59), "the session of 2026-12-28 is not over"), (["2026-12-28", "x"], None, "a receipt names no day"), (["2026-12-28", "20261229"], None, "is no session of the calendar"),
    (["2026-12-28", "2026-12-24"], None, "not in the order of their days"), (["2026-12-28", "2026-12-28"], None, "not in the order of their days")])
def test_f2_a_rehearsal_is_a_session_of_the_calendar_that_is_over(days, now, said):
    """A closed day, and one that is still to come, were frozen as rehearsals."""
    wide = dict(REG, starts=dict(REG["starts"], freeze_window={"from": "2026-12-28T00:00:00Z", "to": "2026-12-31T21:00:00Z"}))
    new, why = go([rec(d) for d in days], wide, now=NOW if now is None else dt.datetime(2026, 12, *now, tzinfo=dt.timezone.utc))
    assert (new is None) is bool(said) and said in " | ".join(why), why


def test_f2_the_half_day_ends_at_one():
    at = lambda h, m: dt.datetime(2026, 12, 24, h, m, tzinfo=dt.timezone.utc)  # noqa: E731
    assert [F.session_fault("2026-12-24", at(*t)) for t in ((17, 59), (18, 0))] == ["the session of 2026-12-24 is not over", ""]


@pytest.mark.parametrize("days,held", [({"primary": "technical", "rebound_list": "NO BUY"}, True), ({"primary": "BUY", "rebound_list": "technical"}, True), ({"primary": "technical", "rebound_list": "technical"}, True),
                                       ({"primary": "OFF", "rebound_list": "OFF"}, True), ({}, True), ({"primary": "BUY", "rebound_list": "OFF"}, False), ({"primary": "NO BUY", "rebound_list": "BUY"}, False)])
def test_f2_each_designated_rehearsal_decided_every_list(days, held):
    """A technical day shows neither that the code can decide nor that its evidence was there. "Require the complete rehearsal decision for every
    designated prerequisite session" (P1-1 of the review of 15a0899f): another session, before it or after it, does not stand in for it."""
    said = "the rehearsal of 2026-12-28, which the registry designates, did not decide every list that is on"
    for receipts in ([rec("2026-12-28", days=days)], [TWO[0], rec("2026-12-28", days=days)], [rec("2026-12-28", days=days), rec("2026-12-29")]):
        new, why = go(receipts)
        assert (new is None) is held and (not held or any(x.startswith(said) for x in why)), why
    for receipts in ([rec("2026-12-24", days=days), TWO[1]], [TWO[1], rec("2026-12-29", days=days)]):      # beside it a technical day may be, also as the last one
        assert go(receipts)[1] == ([] if days else ["not in the form of a public file: the receipts"])


@pytest.mark.parametrize("change", [{"files": dict(TWO[0]["files"], **{"scripts/daily_plan.py": "0" * 64})}, {"settings": dict(SETTINGS, calendar_sync={})}, {"short": {"rebound_watch": ["scripts/rebound_watch.py"]}}])
def test_f2_a_designated_rehearsal_ran_what_is_frozen(change):
    assert "the rehearsal of 2026-12-28, which the registry designates, did not run this code with these settings" in refused(receipts=[rec("2026-12-28", **change), rec("2026-12-29")])


def test_f2_the_sessions_that_the_registry_designates():
    name = lambda *days: dict(REG, starts=dict(REG["starts"], rehearsals=list(days)))  # noqa: E731
    assert "the rehearsal of 2026-12-28, which the registry designates, is not among the receipts" in refused(receipts=[rec("2026-12-29")])
    assert "the rehearsal of 2026-12-29, which the registry designates, is not among the receipts" in refused(name("2026-12-28", "2026-12-29"))
    assert go(reg=name("2026-12-24", "2026-12-28"))[1] == [] and "designates no rehearsal" in refused(name())


@pytest.mark.parametrize("part", F._NEEDS)
def test_f2_every_producer_names_its_own_files(part):
    """P1-3 of the review of 15a0899f: the cut had not named scripts/daily_plan.py, the action plan's step had, and their union was whole."""
    producer, needs = F._NEEDS[part]
    way = dict(F._PARTS)[part].split(".")
    for f in needs:
        for bad in (None, "", "ab"):
            doc = json.loads(R.canonical(body_of(TWO[1])))
            at = doc
            for k in way:
                at = at[k]
            at.pop(f) if bad is None else at.update({f: bad})
            one, why = F.receipt_of(asked(store_of(doc).data, "2026-12-28")[0])
            assert why == "" and one["short"] == {producer: [f]}
            assert "in the rehearsal of 2026-12-28 %s does not name every file of its own: %s" % (producer, f) in refused(receipts=[one])


def test_f2_the_parents_that_no_producer_runs_are_those_of_the_rehearsals_checkout():
    """"The freeze cannot establish that earlier code ran by hashing today's checkout alone": the paper ledger was changed after the rehearsal, and its new
    digest was frozen. Eighteen parents are in no producer's receipt."""
    others = sorted(set(REG["parents"]) - set(EVERY))
    assert len(others) == 18 and {"scripts/paper_ledger.py", "scripts/paper_portfolio.py"} <= set(others)
    for f in REG["parents"]:
        then = lambda commit, files, f=f: dict(was(commit, files), **{f: "0" * 64})  # noqa: E731
        assert "parent(s) that are not what the checkout of the rehearsal of 2026-12-28 held: %s" % f in refused(was=then)
        gone = lambda commit, files, f=f: {k: v for k, v in was(commit, files).items() if k != f}  # noqa: E731
        assert "held: %s" % f in refused(was=gone)
    assert "the commit that the rehearsal of 2026-12-28 ran on is not one of this checkout's history" in refused(receipts=[TWO[0], rec("2026-12-28", commit="d" * 40)])
    said = refused(receipts=[TWO[1], rec("2026-12-29", commit="d" * 40)])      # the designated one and the last: each on its own commit
    assert "the rehearsal of 2026-12-29 ran on" in said and "2026-12-28" not in said
    assert "the rehearsal of 2026-12-28 ran on" in refused(receipts=[rec("2026-12-28", commit="d" * 40), rec("2026-12-29")])


def test_f2_what_a_commit_of_the_checkout_held(tmp_path):
    root = checkout(tmp_path / "tree")
    first, files = git(root, "rev-parse", "HEAD"), sorted(REG["parents"])
    assert F.at_commit(root, first, files) == {f: sha(f) for f in files} and F.at_commit(root, first, ["scripts/not_there.py"]) == {}
    git(root, "checkout", "-q", "-b", "other")
    (root / "scripts/paper_ledger.py").write_text("x = 1\n")
    git(root, "commit", "-q", "-a", "-m", "a branch that nobody reviewed")
    side = git(root, "rev-parse", "HEAD")
    git(root, "checkout", "-q", "-")
    assert F.at_commit(root, side, files) == {}                               # a commit that this checkout does not come from
    (root / "scripts/paper_ledger.py").write_text((root / "scripts/paper_ledger.py").read_text() + "# after the rehearsal\n")
    git(root, "commit", "-q", "-a", "-m", "a later request")
    then = F.at_commit(root, first, files)
    assert then == {f: sha(f) for f in files} and [f for f in files if then[f] != sha(f, root)] == ["scripts/paper_ledger.py"]
    for bad in ("", "HEAD", "0" * 40, first[:12], first + " ", "--help", None):
        assert F.at_commit(root, str(bad), files) == {}, bad
    assert F.at_commit(tmp_path / "nowhere", first, files) == {}
    two = [rec(d, commit=first) for d in ("2026-12-28", "2026-12-29")]
    new, why = F.freeze(copy.deepcopy(REG), two, root, NOW, PASSED, ARMS)     # by its own word on the history, when nobody gives one
    assert new is None and why == ["parent(s) that are not what the checkout of the rehearsal of %s held: scripts/paper_ledger.py" % d for d in ("2026-12-28", "2026-12-29")]
    git(root, "revert", "--no-edit", "HEAD")
    assert F.freeze(copy.deepcopy(REG), two, root, NOW, PASSED, ARMS)[1] == []


def test_f2_a_rehearsal_that_counts_is_not_left_out():
    """The 29th ran with another setting, and only the 24th and the 28th were asked for: the registry would hold what the system no longer runs with."""
    late = rec("2026-12-29")
    late["settings"]["exit_plan"]["TFB_EXIT_MAX_PCT"] = "4"
    store = [r for one in (*TWO, late) for r in store_of(body_of(one)).data]
    two = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-28")]
    assert [r["proved"] for r in two] == [["2026-12-24", "2026-12-28", "2026-12-29"]] * 2 and "were not handed in: 2026-12-29" in refused(receipts=two)
    three = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-28", "2026-12-29")]
    assert [r["proved"] for r in three] == [["2026-12-24", "2026-12-28", "2026-12-29"]] * 3 and "exit_plan ran with other settings on 2026-12-24: TFB_EXIT_MAX_PCT" in refused(receipts=three)
    gap = [F.receipt_of(q)[0] for q in asked(store, "2026-12-24", "2026-12-29")]
    assert "were not handed in: 2026-12-28" in refused(receipts=gap)
    broken = [r for one in TWO for r in store_of(body_of(one)).data] + store_of(body_of(late), cut=(7, "before")).data      # nobody read its seals back: it does not count, and holds nothing up
    assert go([F.receipt_of(q)[0] for q in asked(broken, "2026-12-24", "2026-12-28")])[1] == []
    each = [F.receipt_of(asked(broken, day)[0])[0] for day in ("2026-12-24", "2026-12-28")]      # asked for one by one, each says that the other is missing: they are both here
    assert [r["proved"] for r in each] == [["2026-12-24", "2026-12-28"], ["2026-12-28"]] and go(each)[1] == []
    before = [r for one in (rec("2026-12-23"), *TWO) for r in store_of(body_of(one)).data]      # one before the first that is asked for is another matter
    assert F.receipt_of(asked(before, "2026-12-24", "2026-12-28")[1])[0]["proved"] == ["2026-12-24", "2026-12-28"]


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
    assert got["parts"] == {x: {"receipt_id": store.seals()[0]["receipt_id"], "sha256": R.digest(R.canonical(body))} for x in R.SOURCES} and got["commit"] == body["code"]["commit"] and got["short"] == {"rebound_watch": sorted(pp.PRODUCERS["rebound_watch"])}      # that day has no record of the second list's run
    assert got["settings"] == {"daily_plan": cut_["settings"], "exit_plan": prod["exit_plan"]["settings"], "rebound_watch": (prod["rebound_watch"] or {}).get("settings") or {}, "today_action_plan": body["settings_now"],
                               "calendar_sync": T.CAL_RUN["settings"]}
    assert set(EVERY) <= set(got["files"]) and "differs" not in got["files"].values() and got["files"]["scripts/run_calendar_sync.py"] == sha("scripts/run_calendar_sync.py")
    two = json.loads(R.canonical(body))
    two["evidence"]["producers"]["exit_plan"]["files"]["scripts/exit_plan.py"] = "0" * 64
    assert F.receipt_of(asked(store_of(two, at="13:00").data, "2027-01-04")[0])[0]["files"]["scripts/exit_plan.py"] == "differs"      # the page was made by other code than the day's


@pytest.mark.parametrize("step", range(1, 10))
@pytest.mark.parametrize("how", ["before", "after", "lost"])
def test_f3_a_body_that_an_interrupted_run_left_is_no_rehearsal(tree, tmp_path, capsys, step, how):
    """The step of 28 December stops at any write. What it left freezes the registry only where the receipt's own rule finds a decision of every list in it,
    with or without a whole rehearsal of an earlier day beside it. (The query took the last body of the session, whatever became of its run.)"""
    day, (first, second) = "2026-12-28", [dict(r, commit=git(tree, "rev-parse", "HEAD")) for r in TWO]
    whole, arms = rows_of(first), arms_asked(arms_tables())
    store = store_of(body_of(second), cut=(step, how))
    truth = R.decision_of(store.data, day, True)
    got, why = F.receipt_of(asked(store.data, day)[0])
    assert (got is None) is (truth is None) and bool(why) is (truth is None)
    if truth is not None:
        assert got["days"] == {x: truth["sources"][x]["day"] for x in R.SOURCES}
    for before in ([], whole):                                                # by itself; after a whole one of the same code
        (tmp_path / "b.json").write_text(json.dumps({"receipts": before + asked(store.data, day), "arms": [arms]}))
        rc = F.main(["--basis", str(tmp_path / "b.json"), *ASKED], root=tree, now=NOW)
        said = capsys.readouterr().out
        assert (rc == 0) is (truth is not None and all(truth["sources"][x]["day"] in R.WHOLE_DAYS for x in R.SOURCES) and by_itself(store.data, day)), said
        assert truth is not None or "NOT FROZEN: no rehearsal of 2026-12-28 counts" in said
    store_of(body_of(second, built_at=day + "T12:30:00+00:00"), at="12:30", store=store_uncut(store), run_id="2")      # the next run of the step completes it
    (tmp_path / "b.json").write_text(json.dumps({"receipts": asked(store.data, day), "arms": [arms]}))
    rc, said = F.main(["--basis", str(tmp_path / "b.json"), *ASKED], root=tree, now=NOW), capsys.readouterr().out
    assert F.receipt_of(asked(store.data, day)[0])[0]["days"] == second["days"]      # the decision stands; for the freeze it counts when no run proved another one's seal (d3cfbc1d)
    assert (rc == 0) is by_itself(store.data, day) and (rc == 0 or "it was granted by the run of another receipt" in said), said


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
        one = body_of(TWO[1], built_at=day + "T11:00:00+00:00", sources={"primary": {"day": "BUY", "bought": 0, "decisions": [], "faults": [], "settled_by": None}, "rebound_list": {"day": "technical", "bought": 0, "decisions": [], "faults": ["x"], "settled_by": None}})
        store = store_of(one, at="12:01")
        store_of(body_of(second), at="12:20", store=store, run_id="2")
        end = R.decision_of(store.data, day, True)
        assert end["parts"]["primary"]["receipt_id"] != end["parts"]["rebound_list"]["receipt_id"]
        got, why = F.receipt_of(asked(store.data, day)[0])
        assert (got is None) is bool(held) and held in why and (held or got["days"] == TWO[1]["days"])
        if got:                                                               # both of them stand in what is frozen
            assert {x: p["receipt_id"] for x, p in got["parts"].items()} == {x: p["receipt_id"] for x, p in end["parts"].items()}
            new, why = go([got])
            assert why == [] and new["frozen_from"]["receipts"] == [{"session": day, "days": got["days"], "parts": got["parts"]}]


def test_f3_a_technical_day_and_a_day_of_record():
    day = "2026-12-28"
    out = {x: {"day": "technical", "bought": 0, "decisions": [], "faults": ["x"]} for x in R.SOURCES}
    got, why = F.receipt_of(asked(store_of(body_of(TWO[1], kind="technical", sources=out)).data, day)[0])
    assert why == "" and got["days"] == {"primary": "technical", "rebound_list": "technical"} and got["settings"] == TWO[1]["settings"] and "did not decide every list that is on: primary technical, rebound_list technical" in refused(receipts=[got]) and set(got["parts"]) == {"technical"}
    assert go([TWO[1], F.receipt_of(asked(store_of(body_of(rec("2026-12-29"), kind="technical", sources=out)).data, "2026-12-29")[0])[0]])[1] == []      # beside a whole one it is no hindrance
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
    (tmp_path / "b.json").write_text(json.dumps({"receipts": [TWO[0], TWO[1]], "arms": [arms_asked(arms_tables())]}))
    assert F.main(["--basis", str(tmp_path / "b.json"), *ASKED, "--write"], root=tree, now=NOW) == 1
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
        assert got["days"] == {x: truth["sources"][x]["day"] for x in R.SOURCES} and {x["receipt_id"] for x in got["parts"].values()} == ids and got["settings"]["exit_plan"] == docs[0]["evidence"]["producers"]["exit_plan"]["settings"]


def test_f3_the_query_only_reads(capsys):
    sql = F.basis_sql("p", "d", ["2026-12-24", "2026-12-28"])
    assert sql.startswith("WITH r AS (SELECT") and not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP)\b", sql) and sql.count("DATE '2026-12-28'") == 2 and "session >= DATE '2026-12-24')" in sql and "NOT IN" not in sql
    assert all("j.%s AS %s" % (way, name) in sql for name, way in (*F._PARTS, *F._SETTINGS)) and all("j.sources.%s.day" % x in sql for x in R.SOURCES)
    with pytest.raises(ValueError):
        F.basis_sql("p", "d", ["2026-12-24') OR ('1'='1"])
    more = F.arms_sql("p", "d", "2026-12-24")
    assert more.startswith("WITH t AS (SELECT") and not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP)\b", more) and all("`p.d.%s` WHERE formation = DATE '2026-12-24'" % t in more for t in F.ARMS) and " payload AS" not in more
    assert "`p.d.INFORMATION_SCHEMA.PARTITIONS` WHERE table_name = '%s' AND partition_id = '20261224'" % F.ARMS[0] in more and all(x in more for x in ("AS evidence_at", "IFNULL(job_id, '') != '' AS job", "AS changed_at"))
    with pytest.raises(ValueError):
        F.arms_sql("p", "d", "2026-12-24') OR ('1'='1")
    assert F.main(["--sql", "2026-12-28"]) == 0
    said = capsys.readouterr().out
    assert said.count(";\n\nWITH t AS") == 1 and "decision_receipts" in said and F.ARMS[2] in said      # the week that the registry names, once


def test_f3_a_basis_that_cannot_be_read_freezes_nothing(tree, tmp_path, capsys):
    for text in ("", "{}", "[]", '{"receipts": [1]}'):
        (tmp_path / "b.json").write_text(text)
        assert F.main(["--basis", str(tmp_path / "b.json"), "--write"], root=tree, now=NOW) in (1, 2), text
    assert F.main([]) == 2 and (tree / R.REGISTRY).read_text(encoding="utf-8") == DRAFT


# ----------------------------------------------------------------------------- F5: what becomes public, and what proves a prerequisite
PRIVATE = ("private@example.invalid", "qqa.us", "QQA.US", "U1234567", "2000.5")


@pytest.mark.parametrize("value", PRIVATE)
@pytest.mark.parametrize("place", ["the commit", "the evidence of the prerequisites", "the receipts", "a part of it that the freeze does not set", "the settings", "the parents", "the status, the version or the time", "frozen_from"])
def test_f5_the_whole_of_what_becomes_public_has_its_forms(monkeypatch, place, value):
    """"Validate the complete public projection, including references and commit identifiers, before writing. Do not print rejected private values." Each
    place where the freeze writes is changed by itself, behind every other rule."""
    new = go()[0]
    assert F.public_fault(REG, new, ROOT) == []

    def bad(**kw):
        return dict(copy.deepcopy(new), **kw)
    ff = new["frozen_from"]
    one = lambda **kw: bad(frozen_from=dict(ff, receipts=[dict(copy.deepcopy(ff["receipts"][0]), **kw), ff["receipts"][1]]))  # noqa: E731
    part = ff["receipts"][0]["parts"]["primary"]
    for doc in {"the commit": [bad(frozen_from=dict(ff, commit=value))],
                "the evidence of the prerequisites": [bad(frozen_from=dict(ff, prerequisites=dict(zip(ff["prerequisites"], (value, PASSED[1]))))), bad(frozen_from=dict(ff, prerequisites={value: PASSED[0]})), bad(frozen_from=dict(ff, prerequisites={}))],
                "the receipts": [one(session=value), one(days={"primary": value, "rebound_list": "BUY"}), one(note=value), one(parts={}), one(parts={"primary": dict(part, receipt_id=value)}), one(parts={"primary": dict(part, sha256=value)}),
                                 one(parts={"primary": dict(part, note=value)}), one(parts={value: part}), one(days={value: "BUY"}), bad(frozen_from=dict(ff, receipts=[]))],
                "a part of it that the freeze does not set": [bad(note=value), bad(scope=value), {k: v for k, v in new.items() if k != "authority"}],
                "the settings": [bad(settings=dict(new["settings"], daily_plan={"TFB_PLAN_STABLE": value})), bad(settings=dict(new["settings"], daily_plan={value: "on"})), bad(settings=dict(new["settings"], other={"TFB_PLAN_PICKS": "3"})), bad(settings={})],
                "the parents": [bad(parents=dict(new["parents"], **{value: "0" * 64})), bad(parents=dict(new["parents"], **{"scripts/daily_plan.py": value})), bad(parents={})],
                "the status, the version or the time": [bad(status=value), bad(version=value), bad(frozen_on=value)],
                "frozen_from": [bad(frozen_from=dict(ff, note=value)), bad(frozen_from=dict(ff, by=value)), bad(frozen_from=None)]}[place]:
        said = F.public_fault(REG, doc, ROOT)
        assert any(x == "not in the form of a public file: " + place for x in said) and value not in " ".join(said)


@pytest.mark.parametrize("value", PRIVATE)
def test_f5_and_is_held_to_them_before_it_is_given(value):
    """Behind every other rule: a checkout that knows such a commit, and a receipt with a day of its own word for a list that is no designated one."""
    said = refused(receipts=[rec("2026-12-28", commit=value)], was=lambda _commit, files: was(COMMIT, files))
    assert said == "not in the form of a public file: the commit"
    assert refused(receipts=[TWO[1], rec("2026-12-29", days={"primary": value, "rebound_list": "BUY"})]) == "not in the form of a public file: the receipts"
    said = refused(receipts=[rec("2026-12-28", days={"primary": value, "rebound_list": "BUY"})])
    assert "did not decide every list that is on: primary no day, rebound_list BUY" in said and value not in said


@pytest.mark.parametrize("value", PRIVATE)
def test_f5_what_is_refused_is_not_printed(tmp_path, tree, capsys, value):
    """Through the tool itself: the commit, a setting, its name, the evidence and a day of the receipts hold it, one after the other."""
    here = git(tree, "rev-parse", "HEAD")
    good = lambda **kw: dict(copy.deepcopy(TWO[1]), commit=here, **kw)  # noqa: E731
    with_ = lambda p, **kw: dict(SETTINGS, **{p: dict(SETTINGS[p], **kw)})  # noqa: E731
    cases = {"commit": (dict(good(), commit=value), PASSED), "a setting": (dict(good(), settings=with_("daily_plan", TFB_PLAN_STABLE=value)), PASSED), "a name": (dict(good(), settings=with_("daily_plan", **{value: "on"})), PASSED),
             "the evidence": (good(), (value, PASSED[1])), "a day of a list": (good(days={"primary": value, "rebound_list": "BUY"}), PASSED), "nothing": (good(), PASSED)}
    for name, (one, passed) in cases.items():
        (tmp_path / "b.json").write_text(json.dumps({"receipts": rows_of(one), "arms": [arms_asked(arms_tables())]}))
        rc = F.main(["--basis", str(tmp_path / "b.json"), "--passed", passed[0], "--passed", passed[1]], root=tree, now=NOW)
        said = capsys.readouterr().out
        assert (rc == 0) is (name == "nothing") and value not in said, (name, said)


from tests.test_selection_arms_record import CHRISTMAS, fixed, lake, page, shelf  # noqa: E402,F401 - the arms' own store and their own rehearsal


def test_f5_the_arms_own_rehearsal_and_their_own_verdict(lake, monkeypatch):  # noqa: F811
    """The week of 24 December by the selection arms' own code: a pass with one reading, one with both, the verdict after Monday's open. What proves the two
    prerequisites is there when it is there, and names the runs that did it."""
    from tests import test_selection_arms_record as A
    recorded, kept = REG["starts"]["proved_by"]
    limited = {"counts": {"listed": 3240, "read": 60}, "reason": "limited to 60 names"}

    def rehearse(hour, run):
        monkeypatch.setenv("GITHUB_RUN_ID", run)
        lake.now = CHRISTMAS + A.hours(hour)
        A.x.rehearse(shelf(True), A.REG, A.PROTO, lambda: CHRISTMAS + A.hours(hour))
        return F.arms_of(arms_asked(lake.tables))
    lake.week.update(status="provisional", origin="replay", captures=page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10.000000Z"))
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    got, why = rehearse(1, "51300000001")
    assert got == {} and "is not recorded whole" in why                      # in part, with score v6's reading alone
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z", A.x.LIMITED, "2026-12-24", limited, mode="weekly")
    assert rehearse(3, "51300000003") == ({recorded: "run:51300000003"}, "")
    fixed(lake)
    lake.week.update(status="final")
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000009")
    assert A.x.reconcile(shelf(True), A.REG, A.PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=dt.timezone.utc)) == {"2026-12-24": "kept (the same)"}
    held, why = F.arms_of(arms_asked(lake.tables))
    assert why == "" and held == {recorded: "run:51300000003", kept: "run:51300000009"} and go(passed=tuple(held.values()), held=held)[1] == []
    weeks, commits, verdicts = (lake.tables[t] for t in F.ARMS)
    for change, left in ((lambda: verdicts.append(dict(verdicts[0], verdict="lost", reason="other_names")), {recorded}), (lambda: verdicts[0].update(record_run=weeks[0]["run"]), {recorded}), (lambda: verdicts[0].update(payload_sha256="0" * 64), {recorded}),
                         (lambda: verdicts[0].update(made_at="2026-12-28T14:29:59.000000Z"), {recorded}), (lambda: verdicts.clear(), {recorded}), (lambda: weeks[-1].update(payload=weeks[-1]["payload"] + " "), set()), (lambda: weeks.clear(), set()),
                         (lambda: commits.pop(), set()), (lambda: commits[-1].update(ended_at="2026-12-28T14:30:00.000000Z"), set()), (lambda: commits[-1].update(payload_sha256="0" * 64), set()), (lambda: weeks[-1].update(made_at="2026-12-28T14:30:00.000000Z"), set()),
                         (lambda: weeks[-1].update(entry="2026-12-25"), set()), (lambda: weeks[-1].update(entry="2026-12-29"), set()), (lambda: commits.pop(1), set()), (lambda: weeks.append(dict(weeks[1], made_at=weeks[-1]["made_at"])), set())):
        before = copy.deepcopy(lake.tables)
        change()
        got, why = F.arms_of(arms_asked(lake.tables))
        assert set(got) == left and bool(why) is (not left), (got, why)
        for t in F.ARMS:
            lake.tables[t][:] = before[t]
    assert F.arms_of(arms_asked(lake.tables)) == (held, "")
    commits.pop(0)                                                            # a pass of the first rehearsal that broke off before its commit takes nothing from the later ones
    assert F.arms_of(arms_asked(lake.tables)) == (held, "")


def test_f5_a_row_of_the_arms_that_is_not_the_querys(tree, tmp_path, capsys):
    good = arms_asked(arms_tables())
    assert F.arms_of(good) == (ARMS, "")
    for bad in (dict(good, basis=good["basis"].replace("kept", "lost")), dict(good, sha256=None), {"basis": good["basis"]}, good["basis"], None, 1, [], rows_of(TWO[1])[0]):
        got, why = F.arms_of(bad)
        assert got == {} and why.startswith("a row of the basis is not one that arms_sql() gives"), bad
    here = [dict(r, commit=git(tree, "rev-parse", "HEAD")) for r in TWO]
    one = "one export of the selection arms for each week that the registry names, and no other: 2026-12-24"
    for arms, word in (([], one), ([good, good], one), ([good, arms_asked(arms_tables(), "2026-12-17")], "week of 2026-12-17 is not recorded whole"),
                       ([dict(good, sha256="0" * 64)], "a row of the basis is not one that arms_sql() gives"), ([arms_asked(arms_tables(verdict="lost", reason="other_names"))], "prerequisite 2 is not the run"),
                       ([arms_asked(arms_tables(run_id=None))], "prerequisite 2 is not the run"), ([good], "")):
        (tmp_path / "b.json").write_text(json.dumps({"receipts": rows_of(*here), "arms": arms}))
        rc = F.main(["--basis", str(tmp_path / "b.json"), *ASKED], root=tree, now=NOW)
        said = capsys.readouterr().out
        assert (rc == 0) is (word == "") and word in said, said


# ----------------------------------------------------------------------------- F4: the request that freezes the registry
def test_f4_the_suites_pass_on_a_tree_whose_registry_is_frozen(tmp_path):
    """The freeze goes through a pull request, and is merged on green like any other. On 25 December the whole line was run on a frozen copy: 486 cases
    failed, for the registry of the repository is what the suites read when they do not name one (tests/registry_draft.py). Two suites that would
    fail first, and the registry's own, are run on such a tree here."""
    root = tmp_path / "frozen"
    shutil.copytree(ROOT, root, ignore=shutil.ignore_patterns(".git", "__pycache__", "node_modules", ".pytest_cache", "venv*", ".venv"))
    new, why = go([TWO[1], rec("2026-12-30")])
    assert why == []
    (root / R.REGISTRY).write_text(F.text_of(DRAFT, new), encoding="utf-8")
    ran = subprocess.run([sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", "tests/test_operating_registry.py", "tests/test_decision_receipt.py", "tests/test_attempt_review_ef43203f.py"],
                         cwd=root, capture_output=True, text=True, timeout=600)
    assert ran.returncode == 0 and "passed" in ran.stdout, ran.stdout[-3000:]


def test_f4_the_draft_that_the_suites_read(monkeypatch):
    frozen, _why = go([TWO[1], rec("2026-12-30")])
    again = registry_draft.data(frozen)
    assert {k for k in again if again[k] != REG.get(k)} <= {"version"} and set(again) == set(REG) and frozen["status"] == "frozen" and registry_draft.data(copy.deepcopy(REG)) == REG
    text = json.dumps(again, ensure_ascii=False, indent=2) + "\n"             # what text() gives then: the freeze's own tool can work on it
    assert json.loads(F.text_of(text, go(reg=again)[0]))["status"] == "frozen"


def test_pins_and_ci():
    pins, ci = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml"))
    assert '("freeze_registry", "%s", ' % F.__version__ in pins and "tests/test_freeze_registry.py" in ci


# ----------------------------------------------------------------------------- F6: after the review of 42a34637
def _week(**change):
    """The arms' export after one whole rehearsal, with one thing of it otherwise. weekly, v6: what changes in that reading's row (payload: its text); commit_weekly,
    commit_v6: in its commit; loaded: when the week's rows were last touched; extra: a row more; pass, commit_pass: in the pass of the two and its commit; passes: more of them."""
    t = arms_tables()
    weeks, commits = t[F.ARMS[0]], t[F.ARMS[1]]
    for n, who in enumerate(("weekly", "v6")):
        old = weeks[n]["payload_sha256"]
        weeks[n].update(change.get(who) or {})
        if "payload" in (change.get(who) or {}):
            weeks[n]["payload_sha256"] = hashlib.sha256(weeks[n]["payload"].encode()).hexdigest()
        commits[n].update(change.get("commit_" + who) or {})
        commits[n]["payload_sha256"] = weeks[n]["payload_sha256"]
        for v in t[F.ARMS[2]]:
            v["payload_sha256"] = weeks[n]["payload_sha256"] if v["payload_sha256"] == old else v["payload_sha256"]
    for r in weeks:
        r["_loaded"] = change.get("loaded", r["_loaded"])
    t[F.PASSES][0], commits[2] = pass_row(*weeks, **change.get("pass", {}))
    commits[2].update(change.get("commit_pass") or {})
    t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], commits[2])]
    t[F.PASSES] += change.get("passes") or []
    weeks += [dict({"code_commit": COMMIT}, **r) for r in change.get("extra") or []]
    return F.arms_of(arms_asked(t), NOW)


_TEXT = lambda table, **rests: json.dumps({"reading": dict({"finished_at": "2026-12-26T11:00:00Z", "table": table}, **rests.get("reading", {})),  # noqa: E731
                                             "captures": rests.get("captures", {"Global_Markets": {"captured_at": "2026-12-26T02:21:52Z", "completed_at": "2026-12-26T02:35:10Z"}})})
_NOT_WHOLE = "is not recorded whole: one rehearsal with a row of each reading, each proved before its entry opened"


@pytest.mark.parametrize("change", [
    {"weekly": {"made_at": "2026-12-26T12:05:01.000000Z"}},                                   # an hour before score v6's: another attempt
    {"weekly": {"made_at": "2026-12-26T13:04:59.000000Z"}},                                   # two seconds before
    {"weekly": {"made_at": "2026-12-26T13:05:01.000000Z"}},                                   # the same moment
    {"weekly": {"made_at": "2026-12-26T13:05:00.500000Z"}},                                   # half a second before
    {"extra": [{"run": "sa-0", "formation": "2026-12-24", "entry": "2026-12-28", "made_at": "2026-12-26T13:05:00.000000Z", "_loaded": "2026-12-26T13:05:00.000000Z", "run_id": "51300000001",
                "payload": _TEXT(F.READINGS[1], reading={"finished_at": "2026-12-26T10:59:59Z"}), "payload_sha256": hashlib.sha256(_TEXT(F.READINGS[1], reading={"finished_at": "2026-12-26T10:59:59Z"}).encode()).hexdigest()}]},      # two rows of the weekly reading at that second
    {"weekly": {"run_id": "51300000000"}},                                                    # one second before, by another run of the repository
    {"weekly": {"run_id": ""}, "v6": {"run_id": ""}},                                         # no run of the repository at all
    {"weekly": {"made_at": "2026-12-26T13:05:02.000000Z"}},                                   # the weekly reading's row is the later one
    {"weekly": {"reading": None, "payload": _TEXT(F.READINGS[0])}},                           # score v6's reading twice
    {"commit_weekly": {"job_id": ""}}, {"commit_v6": {"job_id": None}},                       # a commit that names no job
    {"commit_weekly": {"run": "sa-9"}}, {"commit_v6": {"run": "sa-9"}},                       # no commit of that row
    {"commit_weekly": {"ended_at": "2026-12-26T12:59:59.000000Z"}},                           # its load ended more than five minutes before it was made
    {"commit_v6": {"ended_at": "2026-12-28T14:30:00.000000Z"}},                               # its load ended at the open
    {"loaded": "2026-12-28T14:30:00.000000Z"},                                                # the week's rows were touched at the open
    {"loaded": "2026-12-26T12:59:59.000000Z"},                                                # and "last touched" more than five minutes before a load ended
    {"loaded": None},                                                                         # BigQuery says nothing of the week's rows
    {"weekly": {"payload": _TEXT(F.READINGS[1], reading={"finished_at": "2026-12-26T13:05:00Z"})}},      # its reading ended when it was made
    {"v6": {"payload": _TEXT(F.READINGS[0], captures={"Global_Markets": {"captured_at": "2026-12-26T02:21:52Z", "completed_at": "2026-12-26T13:05:00Z"}})}},
    {"v6": {"payload": _TEXT(F.READINGS[0], captures={"Global_Markets": {"captured_at": "2026-12-26T02:21:52Z"}})}},      # a page without the time of its completion
    {"weekly": {"payload": _TEXT(F.READINGS[1], reading={"finished_at": None})}},
    {"weekly": {"entry": "2026-12-29"}}, {"v6": {"entry": "2026-12-29"}},                     # recorded for another entry
    {"extra": [{"run": "sa-5", "formation": "2026-12-24", "entry": "2026-12-28", "made_at": "2026-12-27T09:00:00.000000Z", "_loaded": "2026-12-26T13:05:00.000000Z", "run_id": "51300000001",
                "payload": _TEXT(F.READINGS[0]), "payload_sha256": hashlib.sha256(_TEXT(F.READINGS[0]).encode()).hexdigest()}]},      # a later row of one reading alone: it is the week's last
])
def test_f6_one_whole_rehearsal_and_each_reading_proved_by_itself(change):
    """P1-1: "The prerequisite needs one complete rehearsal of both readings. Establish their common attempt, including the producer's timing and proof requirements."
    Every clause of selection_arms.proven() and untimely(), for the weekly reading's row as for score v6's."""
    assert _week() == (ARMS, "")
    got, why = _week(**change)
    assert got == {} and _NOT_WHOLE in why, (change, got, why)


def test_f6_at_the_open_and_at_the_edge_of_what_the_clocks_may_differ():
    """A load that ended at the open is none of before it, also when the week's rows were last touched before and no further from it than the clocks may be. Five
    minutes exactly between two of the times are within what they may differ."""
    near = {"weekly": {"made_at": "2026-12-28T14:27:59.000000Z"}, "v6": {"made_at": "2026-12-28T14:28:00.000000Z"}, "loaded": "2026-12-28T14:29:00.000000Z", "commit_weekly": {"ended_at": "2026-12-28T14:28:00.000000Z", "made_at": "2026-12-28T14:28:10.000000Z"},
            "pass": {"made": "2026-12-28T14:29:30.000000Z", "end": "2026-12-28T14:29:58.000000Z", "read": "2026-12-28T14:29:59.000000Z"}}
    assert _week(**near, commit_v6={"ended_at": "2026-12-28T14:29:58.000000Z", "made_at": "2026-12-28T14:28:10.000000Z"}) == ({}, _NOT_DONE + "its completion was not there before the entry opened")      # it is made a second after the read-back: at the open
    near["pass"]["read"] = "2026-12-28T14:29:58.000000Z"
    assert _week(**near, commit_v6={"ended_at": "2026-12-28T14:29:58.000000Z", "made_at": "2026-12-28T14:28:10.000000Z"}) == (ARMS, "")      # the pass's load ends with the last of the two, never before it: one clock
    assert _week(**near, commit_v6={"ended_at": "2026-12-28T14:29:58.000001Z", "made_at": "2026-12-28T14:28:10.000000Z"}) == ({}, _NOT_DONE + "its times are out of order")
    assert _NOT_WHOLE in _week(**near, commit_v6={"ended_at": "2026-12-28T14:30:00.000000Z", "made_at": "2026-12-28T14:28:10.000000Z"})[1]
    assert _week(commit_weekly={"ended_at": "2026-12-26T13:00:00.000000Z"}) == (ARMS, "") and _week(loaded="2026-12-26T13:00:00.000000Z") == (ARMS, "")


_NOT_DONE = "the selection arms' last rehearsal of the week of 2026-12-24 is not proved to have been completed: "
_A = "a" * 64


@pytest.mark.parametrize("change,why", [
    ({"passes": "none"}, "no pass, or more than one, names a record of it"),
    ({"passes": "again"}, "no pass, or more than one, names a record of it"),                 # a second one of the same two rows
    ({"passes": "of the weekly row and another"}, "no pass, or more than one, names a record of it"),
    ({"pass": {"v6_run": "sa-0"}}, "it names another pair of records"), ({"pass": {"weekly_run": "sa-0"}}, "it names another pair of records"),
    ({"pass": {"v6_sha256": _A}}, "it names another pair of records"), ({"pass": {"weekly_sha256": _A}}, "it names another pair of records"),
    ({"pass": {"run_id": "51300000009"}}, "it is not of the run and the commit of its records"), ({"pass": {"code_commit": "b" * 40}}, "it is not of the run and the commit of its records"),
    ({"pass": {"run_attempt": ""}}, "it is not of the run and the commit of its records"), ({"pass": {"run_attempt": None}}, "it is not of the run and the commit of its records"),
    ({"pass": {"run_attempt": "0"}}, "it is not of the run and the commit of its records"), ({"pass": {"repository": ""}}, "it is not of the run and the commit of its records"),
    ({"pass": {"repository": "another/repository"}}, "it is not of the run and the commit of its records"),
    ({"weekly": {"code_commit": "b" * 40}}, "it is not of the run and the commit of its records"),
    ({"pass": {"payload_sha256": _A}}, "its digest is not that of what it says"),
    ({"commit_pass": {"run": "sa-0"}}, "no single commit row says when its load ended"), ({"commit_pass": {"payload_sha256": _A}}, "no single commit row says when its load ended"),
    ({"commit_pass": {"job_id": ""}}, "no single commit row says when its load ended"), ({"commits": "twice"}, "no single commit row says when its load ended"),
    ({"pass": {"made": "2026-12-28T14:30:00.000000Z", "end": "2026-12-28T14:29:59.000000Z", "read": "2026-12-28T14:29:59.000000Z"}}, "it was not there before the entry opened"),
    ({"pass": {"end": "2026-12-28T14:30:00.000000Z"}}, "it was not there before the entry opened"), ({"pass": {"read": "2026-12-28T14:30:00.000000Z"}}, "it was not there before the entry opened"),
    ({"pass": {"end": "2026-12-26T13:00:59.000000Z"}}, "its times are out of order"), ({"pass": {"read": "2026-12-26T13:05:59.000000Z"}}, "its times are out of order"),
    ({"pass": {"made": "2026-12-26T13:00:00.000000Z", "end": "2026-12-26T13:00:01.000000Z", "read": "2026-12-26T13:00:02.000000Z"}}, "its times are out of order")])
def test_f7_a_rehearsal_is_whole_when_its_own_pass_says_so(change, why):
    """P1-2 of the review of 1596cfe6: "require durable evidence of completion of both second passes, tied to the actual rehearsal attempt and the two recorded rows." """
    t = arms_tables()
    good, commits = t[F.PASSES][0], t[F.ARMS[1]]
    if "passes" in change:
        t[F.PASSES] = {"none": [], "again": [good, dict(good, run="sa-q")], "of the weekly row and another": [good, dict(good, run="sa-q", v6_run="sa-0")]}[change["passes"]]
        got = F.arms_of(arms_asked(t), NOW, F.REPOSITORY)
    elif "commits" in change:
        commits.append(dict(commits[2], ended_at="2026-12-26T13:06:11.000000Z"))
        got = F.arms_of(arms_asked(t), NOW, F.REPOSITORY)
    else:
        weeks = t[F.ARMS[0]]
        weeks[0].update(change.get("weekly") or {})
        t[F.PASSES][0], commits[2] = pass_row(*weeks, **change.get("pass", {}))
        commits[2].update(change.get("commit_pass") or {})
        t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], commits[2])]
        got = F.arms_of(arms_asked(t), NOW, F.REPOSITORY)
    assert F.arms_of(arms_asked(arms_tables()), NOW, F.REPOSITORY) == (ARMS, "")
    assert got == ({}, _NOT_DONE + why)


def test_f7_a_newer_rehearsal_that_was_not_completed_takes_the_earlier_ones_place_away():
    """The reviewer: "A later rehearsal that writes newer rows and then fails to complete cannot fall back to this earlier success." And a newer whole one has its own pass."""
    t = arms_tables()
    newer = [dict(r, run="sa-n%d" % n, made_at="2026-12-27T13:05:%02d.000000Z" % n, run_id="51300000005") for n, r in enumerate(t[F.ARMS[0]])]
    t[F.ARMS[0]] += newer
    t[F.ARMS[1]] += [{"run": r["run"], "formation": r["formation"], "payload_sha256": r["payload_sha256"], "made_at": "2026-12-27T13:05:05.000000Z", "ended_at": "2026-12-27T13:05:03.000000Z", "job_id": "j"} for r in newer]
    for r in t[F.ARMS[0]]:
        r["_loaded"] = "2026-12-27T13:05:03.000000Z"
    t[F.ARMS[2]][0]["record_run"] = "sa-n1"
    assert F.arms_of(arms_asked(t), NOW) == ({}, _NOT_DONE + "no pass, or more than one, names a record of it")
    done, its = pass_row(*newer, run="sa-q", made="2026-12-27T13:06:00.000000Z", end="2026-12-27T13:06:10.000000Z", read="2026-12-27T13:06:20.000000Z")
    t[F.PASSES].append(done)
    t[F.ARMS[1]].append(its)
    assert F.arms_of(arms_asked(t), NOW) == ({}, _NOT_DONE + "no single row says that it held every check of it")
    t[F.COMPLETIONS].append(done_row(done, its, run="sa-e"))
    assert F.arms_of(arms_asked(t), NOW) == (dict(ARMS, **{"selection_arms 2026-12-24 recorded": "run:51300000005"}), "")


@pytest.mark.parametrize("repository", ["", "one", "a/b/c", "a /b", None])
def test_f7_the_repository_has_a_name_of_that_form_whoever_asks(repository):
    t = arms_tables()
    t[F.PASSES][0], t[F.ARMS[1]][2] = pass_row(*t[F.ARMS[0]], repository=repository)
    assert F.arms_of(arms_asked(t), NOW) == ({}, _NOT_DONE + "it is not of the run and the commit of its records")


def test_f7_the_tool_itself_takes_this_repositorys_runs_alone(tmp_path, capsys):
    t = arms_tables()
    t[F.PASSES][0], t[F.ARMS[1]][2] = pass_row(*t[F.ARMS[0]], repository="another/repository")
    (tmp_path / "b.json").write_text(json.dumps({"receipts": rows_of(TWO[1]), "arms": [arms_asked(t)]}), encoding="utf-8")
    assert F.main(["--basis", str(tmp_path / "b.json"), *ASKED], now=NOW) == 1
    assert "not proved to have been completed: it is not of the run and the commit of its records" in capsys.readouterr().out


def test_f7_a_pass_later_than_the_freeze_is_none():
    t = arms_tables()
    t[F.PASSES][0]["made_at"] = "2026-12-31T09:00:01.000000Z"
    assert "later than the freeze" in F.arms_of(arms_asked(t), NOW)[1]


# ---------------------------------------------------------------- F8: the export says who holds a right to a security (P1-1 of the same review)
@pytest.mark.parametrize("seed", range(40))
def test_f8_the_short_receipts_decide_what_the_stored_ones_decide(seed):
    """Random stored pairs of the two lists: picks of every word, spellings of one security, proofs in either order or of one moment, whole receipts and refused ones. What
    receipt_of() says of the query's row is what decision_of() says of the stored rows, by its days and its parts."""
    rnd = random.Random(7800 + seed)
    day, stored = "2026-12-28", []
    words = ["BUY", "WAIT", "EXECUTED", "NO BUY", "PIPELINE"]
    for src in R.SOURCES:
        doc = body_of(rec(day))
        picks = [dict(symbol=s, row=n, decision=rnd.choice(words), original={"Kind": "PICK", "Qty": "10"}) for n, s in enumerate(rnd.sample(["QQA-B.US", "QQA.B.US", "QQC.US", "QQD.US"], rnd.randint(1, 3)), 2)]
        doc["sources"][src].update(day="BUY" if any(p["decision"] == "BUY" for p in picks) else "NO BUY", bought=sum(p["decision"] == "BUY" for p in picks), decisions=picks)
        stored += [r for r in store_of(doc, at="12:%02d" % rnd.randint(1, 3), run_id=src).data if r["row_kind"] == "body" or r["kind"] == R.REHEARSAL + src]
    truth = R.decision_of(stored, day, True)
    got, why = F.receipt_of(asked(stored, day)[0])
    assert (got is None) == (truth is None), why
    if got:
        assert got["days"] == {x: truth["sources"][x]["day"] for x in R.SOURCES} and set(got["parts"]) == set(truth["parts"])


def test_f8_the_frozen_registry_names_no_security():
    doc = body_of(rec("2026-12-28"))
    doc["sources"]["primary"]["decisions"] = [dict(symbol="QQZ.US", row=2, decision="BUY", original={"Kind": "PICK", "Qty": "77"})]
    row = asked(store_of(doc).data, "2026-12-28")[0]
    assert "QQZ.US" in row["basis"] and '"77"' not in row["basis"]           # the private export has the name and the word, and no quantity
    got, _why = F.receipt_of(row)
    new, why = go([got])
    assert why == [] and "QQZ" not in json.dumps(new) and "QQZ" not in json.dumps(got)


def test_f6_the_constants_are_the_arms_own():
    from scripts import selection_arms as x
    assert F.SKEW == x.SKEW and F.ARMS == x.REHEARSAL and F.READINGS == (x.SOURCES[0][1], x.LIMITED[1]) and F.PASSES == x.PASSES and F.DECIDES == ("BUY", "WAIT", "EXECUTED")


@pytest.mark.parametrize("where,at", [("verdicts", "2026-12-31T09:00:01.000000Z"), ("verdicts", "2027-01-05T16:00:00.000000Z"), ("commits", "2026-12-31T09:00:01.000000Z"), ("weeks", "2026-12-31T09:00:01.000000Z")])
def test_f6_nothing_in_the_evidence_is_later_than_the_freeze(where, at):
    """P1-2: "Reject ... every observation or verdict after the freeze instant". At the instant itself it is there."""
    t = arms_tables()
    key = "ended_at" if where == "commits" else "made_at"
    t[F.ARMS[("weeks", "commits", "verdicts").index(where)]][-1][key] = "2026-12-31T09:00:00.000000Z"
    assert "later than the freeze" not in F.arms_of(arms_asked(t), NOW)[1]
    t[F.ARMS[("weeks", "commits", "verdicts").index(where)]][-1][key] = at
    assert F.arms_of(arms_asked(t), NOW) == ({}, "the selection arms' evidence of the week of 2026-12-24 holds a moment that is later than the freeze")
    for r in t[F.ARMS[0]]:
        r["_loaded"] = at
    assert "later than the freeze" in F.arms_of(arms_asked(arms_tables() | {F.ARMS[0]: t[F.ARMS[0]]}), NOW)[1]


THREE = ("2026-12-28", "2026-12-29", "2026-12-30")


@pytest.mark.parametrize("gone", [0, 1, 2])
def test_f6_a_row_that_is_lost_on_the_way_is_missed_by_the_others(gone):
    """P1-3: "The store must supply the complete set of proved rehearsal sessions independently of which rows reach the tool." All three were asked for together."""
    store = [r for day in THREE for r in store_of(body_of(rec(day))).data]
    rows = asked(store, *THREE)
    whole = [F.receipt_of(q)[0] for q in rows]
    assert [r["proved"] for r in whole] == [list(THREE)] * 3 and go(whole)[1] == []
    del rows[gone]
    assert "were not handed in: %s" % THREE[gone] in refused(receipts=[F.receipt_of(q)[0] for q in rows])


@pytest.mark.parametrize("named_by", ["first", "last"])
def test_f6_one_row_alone_that_names_a_lost_rehearsal_is_enough(named_by):
    """Rows of two queries: only one of them was asked from a day on that lets it know of the 29th."""
    store = [r for day in THREE for r in store_of(body_of(rec(day))).data]
    early = [r for day in THREE[:1] for r in store_of(body_of(rec(day))).data]                 # the store when the 28th alone was there
    rows = [asked(store, THREE[0])[0], asked(store, THREE[2])[0]] if named_by == "first" else [asked(early, THREE[0])[0], asked(store, *THREE[1:])[1]]
    got = [F.receipt_of(q)[0] for q in rows]
    assert [THREE[1] in r["proved"] for r in got] == [named_by == "first", named_by == "last"] and "were not handed in: %s" % THREE[1] in refused(receipts=got)


def test_f6_a_row_names_its_own_session_among_the_proved_ones():
    assert go([rec(d) for d in THREE])[1] == []
    for proved in ([], None, ["2026-12-28"], ["2026-12-30"]):
        assert "does not name its own session among the rehearsals that the store has proved" in refused(receipts=[rec(THREE[0]), rec(THREE[1], proved=proved), rec(THREE[2])])


@pytest.mark.parametrize("day", THREE[1:])
@pytest.mark.parametrize("case", ["setting", "no_settings", "file", "short", "commit"])
def test_f6_every_rehearsal_from_the_designated_one_on_ran_what_is_frozen(day, case):
    """P1-4: "Hold every proved rehearsal from the designated one onward to the complete producer identities, parent digests and settings." The 28th is designated; the
    29th, between it and the last one, and the 30th, the last one, are held to the same."""
    assert REG["starts"]["rehearsals"] == [THREE[0]]
    recs = {d: rec(d) for d in THREE}
    assert go(list(recs.values()))[1] == []
    if case == "setting":
        recs[day]["settings"]["exit_plan"]["TFB_EXIT_MAX_PCT"] = "4"
    elif case == "no_settings":
        recs[day]["settings"]["exit_plan"] = {}
    elif case == "file":
        recs[day]["files"][EVERY[0]] = "0" * 64
    elif case == "short":
        recs[day]["short"] = {"exit_plan": [pp.PRODUCERS["exit_plan"][0]]}
    else:
        recs[day]["commit"] = "f" * 40
    assert refused(receipts=list(recs.values()))


def test_f6_a_receipt_of_before_the_designated_rehearsal_may_be_older():
    """ "An older legacy receipt preceding the designated session may remain outside that test": the 24th knew no settings of the Exit Plan yet."""
    old = rec("2026-12-24")
    old["settings"]["exit_plan"] = {}
    assert go([old, *(rec(d) for d in THREE)])[1] == []


# ---------------------------------------------------------------- F9: the rehearsal rests on what the frozen registry takes (P1-1 of the review of ebb87771)
FROZEN = lambda: {"status": "frozen", "parents": {f: sha(f) for f in EVERY}, "settings": SETTINGS}  # noqa: E731
_MADE = lambda p, **kw: dict({"files": {f: sha(f) for f in pp.PRODUCERS[p]}, "settings": dict(SETTINGS[p]), "at": "2026-12-28T06:30:00+00:00", "page_sha256": "e" * 64}, **kw)  # noqa: E731


GRANTED = lambda x, **kw: dict({"receipt_id": "id-" + x, "sha256": "d" * 64, "calendar": [R.made_by({"producer": _MADE("calendar_sync")})] * 3}, **kw)  # noqa: E731


def _asked(record, since=None, on=R.SOURCES, settled=None, day="2026-12-28", **by):
    """rests_on() of a rehearsal of these lists, each granted by its own receipt's run on three readings of the frozen calendar; settled: {list: the cut that it names}; by: what a proof says otherwise."""
    one = {x: {"publication": copy.deepcopy(record), "calendar_now": copy.deepcopy(since), "settled": {"said": True, "cut_at": (settled or {}).get(x)}, "by": GRANTED(x, **by)} for x in on}
    return F.rests_on({"session": day, "parts": {x: {"receipt_id": "id-" + x, "sha256": "d" * 64} for x in on}, "evidence": one}, FROZEN())


def _rested(change=None, on="both"):
    """A decided rehearsal of 28 December whose record names everything that decided it; change(record, calendar_now) makes one thing of it otherwise."""
    files, said = {f: sha(f) for f in pp.FILES}, SETTINGS["daily_plan"]
    looks = [{"at": "2026-12-28T07:0%d:00+00:00" % n, "made": n == 0, "settings_sha256": pp._sha(said), "files_sha256": pp._sha(files), "tables_fault": ""} for n in range(3)]
    record = {"cut": {"state": "cut", "at": "2026-12-28T07:00:00+00:00", "commit": COMMIT, "files": files, "settings": dict(said), "evidence": {"calendar": {"producer": _MADE("calendar_sync")}},
                      "sources": {"primary": {}, "rebound_list": {"page_sha256": "e" * 64, "read": 3, "producer": _MADE("rebound_watch")}}}, "looks": looks}
    since = {"fault": "", "producer": _MADE("calendar_sync"), "names": {}}
    if change:
        change(record, since)
    return _asked(record, since, [x for x in R.SOURCES if on in ("both", x)])


def _put(*way):
    """change(): puts the last word of `way` where the others lead, in the record ("r") or the calendar ("s")."""
    def change(record, since):
        x = {"r": record, "s": since}[way[0]]
        for k in way[1:-2]:
            x = x[k]
        x[way[-2]] = way[-1]
    return change


@pytest.mark.parametrize("change,primary,rebound", [
    (_put("r", "cut", "settings", "TFB_PLAN_PICKS", "4"), True, True), (_put("r", "cut", "files", "scripts/daily_plan.py", "b" * 64), True, True),
    (_put("r", "looks", 0, "files_sha256", "b" * 64), True, True), (_put("r", "looks", 1, "files_sha256", "b" * 64), True, True), (_put("r", "looks", 2, "files_sha256", "b" * 64), True, True),
    (_put("r", "cut", "sources", "rebound_list", "producer", "settings", "TFB_REBOUND_LIST", "10"), False, True),
    (_put("r", "cut", "sources", "rebound_list", "producer", "files", pp.PRODUCERS["rebound_watch"][0], "b" * 64), False, True),
    (_put("r", "cut", "sources", "rebound_list", "producer", None), False, True),
    (_put("r", "cut", "evidence", "calendar", "producer", "settings", "TFB_CAL_DIVIDENDS", "off"), True, True),
    (_put("r", "cut", "evidence", "calendar", "producer", "files", pp.PRODUCERS["calendar_sync"][0], "b" * 64), True, True),
    (_put("r", "cut", "evidence", "calendar", "producer", None), True, True),
    (_put("s", "producer", "settings", "TFB_CAL_DIVIDENDS", "off"), True, False), (_put("s", "producer", "files", pp.PRODUCERS["calendar_sync"][0], "b" * 64), True, False),
    (_put("s", "producer", None), True, False)])
def test_f9_whatever_decided_a_list_is_of_the_frozen_code_and_settings(change, primary, rebound):
    """Each producer that the decision rests on, at the moment at which it did; and only for the list that it decides."""
    assert _rested() == [] and _rested(change) and bool(_rested(change, "primary")) is primary and bool(_rested(change, "rebound_list")) is rebound
    assert all(w.startswith(x + ": ") for x in R.SOURCES for w in _rested(change, x))


def test_f9_the_seats_that_the_main_list_left_are_of_its_own_evidence():
    """The rebound list buys with the seats that the main list leaves. Where nothing was read of the rebound list, the calendar says nothing of it."""
    odd = _put("r", "cut", "evidence", "calendar", "producer", "settings", "TFB_CAL_DIVIDENDS", "off")
    assert any("seats that the primary list left" in w for w in _rested(odd, "rebound_list"))

    def none(record, since):
        odd(record, since)
        record["cut"]["sources"]["rebound_list"]["read"] = 0
    assert _rested(none, "rebound_list") == []


def test_f9_a_list_whose_page_was_not_read_and_a_receipt_without_a_calendar_have_nothing_more_to_say():
    def unread(record, since):
        record["cut"]["sources"]["rebound_list"] = {"read": 0}
    assert _rested(unread, "rebound_list") == []
    assert _asked({"cut": _cut_of()}, None, ["primary"]) == []
    own = {"receipt_id": "t", "sha256": "d" * 64}
    one = {"session": "2026-12-28", "parts": {"technical": own}, "evidence": {}, "beside": {"technical": dict(own, by=dict(own, calendar=None))}}
    assert F.rests_on(one, FROZEN()) == []                                     # a technical receipt decides no list; without a calendar of its own the cut's is the last word


def _cut_of():
    files = {f: sha(f) for f in pp.FILES}
    return {"state": "cut", "at": "2026-12-28T07:00:00+00:00", "commit": COMMIT, "files": files, "settings": dict(SETTINGS["daily_plan"]), "evidence": {"calendar": {"producer": _MADE("calendar_sync")}}}


@pytest.mark.parametrize("evidence", [None, {}, {"primary": None}, {"primary": {"publication": None}}, {"primary": {"publication": {}}}, {"primary": {"publication": {"cut": None}}}, {"primary": {"publication": "x"}}])
def test_f9_a_rehearsal_whose_record_is_not_there_is_no_evidence(evidence):
    assert F.rests_on({"session": "2026-12-28", "parts": {"primary": {}}, "evidence": evidence}, FROZEN()) == ["primary: the plan's record is not in the basis"]
    new, why = go([TWO[0], dict(TWO[1], evidence=evidence)])
    assert new is None and any("the plan's record is not in the basis" in w for w in why)


@pytest.mark.parametrize("which", ["earlier", "stood"])
@pytest.mark.parametrize("wrong", ["", "settings", "files", "a look", "calendar", "rebound"])
def test_f9_an_empty_cut_that_settled_a_list_is_held_to_the_registry_too(which, wrong):
    """The reviewer's fourth case, for every producer of the empty cut, whether it is of the same morning or stood from the evening before. The later cut is as the registry says."""
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    reb = dict(T.listed(env=SETTINGS["rebound_watch"]))
    old_reb = T.listed(env=dict(SETTINGS["rebound_watch"], TFB_REBOUND_LIST="10")) if wrong == "rebound" else reb
    old = T.stood(cut={"settings": dict(SETTINGS["daily_plan"], **({"TFB_PLAN_PICKS": "4"} if wrong == "settings" else {})), "sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": old_reb}})
    record = T.publication(rows, earlier=[old], cut={"settings": dict(SETTINGS["daily_plan"]), "sources": {"primary": dict(T.WHOLE), "rebound_list": reb}})
    record = T.pp.read(record)
    e = record["earlier"][0]
    for c, bad in ((record["cut"], False), (e["cut"], wrong == "calendar")):
        by = c["evidence"]["calendar"]["producer"]
        c["evidence"]["calendar"]["producer"] = dict(by, settings=dict(SETTINGS["calendar_sync"], **({"TFB_CAL_DIVIDENDS": "off"} if bad else {})))
    if wrong == "files":
        e["cut"]["files"] = dict(e["cut"]["files"], **{"scripts/daily_plan.py": "b" * 64})
    n = len(e["looks"])
    if wrong in ("a look", "files"):
        for x in (*e["looks"], *record["looks"][:n]):
            x["files_sha256"] = "b" * 64 if wrong == "a look" else pp._sha(e["cut"]["files"])
    if which == "stood":
        record["stood"], record["earlier"] = e, []
    day = T.DAY1.isoformat()
    was_ = R.settled(record, T.DAY1, {"status": "draft"})
    assert set(was_) == set(R.SOURCES), "the empty cut settles both lists in the rehearsal"
    got = _asked(record, settled=was_, day=day)
    said = {x for x in R.SOURCES if "%s: an earlier cut that settled it was made with other settings or other code" % x in got}
    assert said == {"": set(), "rebound": {"rebound_list"}}.get(wrong, set(R.SOURCES)) and len(got) == len(said), got


def test_f9_a_later_cut_says_nothing_of_a_list_that_was_settled_before_it():
    """Both lists were settled by an empty cut of the frozen settings; the page of the rebound list that the later cut read was made with others. It decided nothing."""
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    good, odd = T.listed(env=SETTINGS["rebound_watch"]), T.listed(env=dict(SETTINGS["rebound_watch"], TFB_REBOUND_LIST="10"))
    old = T.stood(cut={"settings": dict(SETTINGS["daily_plan"]), "sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": good}})
    record = T.pp.read(T.publication(rows, earlier=[old], cut={"settings": dict(SETTINGS["daily_plan"]), "sources": {"primary": dict(T.WHOLE), "rebound_list": odd}}))
    for c in (record["cut"], record["earlier"][0]["cut"]):
        c["evidence"]["calendar"]["producer"]["settings"] = dict(SETTINGS["calendar_sync"])
    at = record["earlier"][0]["cut"]["at"]
    assert _asked(record, on=["rebound_list"], settled={"rebound_list": at}, day=T.DAY1.isoformat()) == []
    assert any("rebound_watch ran with other settings" in w for w in _asked(record, on=["rebound_list"], day=T.DAY1.isoformat()))      # where nothing settled it before, that page is what decided


def test_f9_only_rehearsals_from_the_designated_one_on_are_held_to_it():
    """24 December ran older code, and is no designated rehearsal: what it rested on does not decide. That of the 28th does."""
    odd = evidence_of(TWO[1])
    odd["primary"]["publication"]["cut"]["evidence"]["calendar"]["producer"]["settings"] = {"TFB_CAL_DIVIDENDS": "off"}
    assert go([dict(TWO[0], evidence=odd), TWO[1]])[1] == []
    new, why = go([TWO[0], dict(TWO[1], evidence=odd)])
    assert new is None and why == ["the rehearsal of 2026-12-28 was decided on what the frozen registry would not take: primary: calendar_sync ran with other settings or code than the registry's"]


def test_f9_nothing_of_the_evidence_becomes_public():
    new, why = go()
    text = json.dumps(new)
    assert why == [] and not any('"%s"' % k in text for k in ("evidence", "publication", "calendar_now", "looks", "settings_sha256", "page_sha256"))


# ---------------------------------------------------------------- F10: the rehearsal's own last word on its pass (P1-2 and P1-3 of the same review)
@pytest.mark.parametrize("change,why", [
    ({"gone": 1}, "no single row says that it held every check of it"), ({"again": {}}, "no single row says that it held every check of it"),
    ({"again": {"run": "sa-e"}}, "no single row says that it held every check of it"),       # a second one of the same pass
    ({"again": {"pass_run": "sa-other"}}, "no single row says that it held every check of it"),      # its own id, once more, for another pass
    ({"pass_run": "sa-other"}, "no single row says that it held every check of it"),
    ({"payload_sha256": "a" * 64}, "the digest of its completion is not that of what it says"),
    ({"pass_sha256": "a" * 64}, "its completion speaks of another pass, or of another commit row"), ({"pass_job_id": "another"}, "its completion speaks of another pass, or of another commit row"),
    ({"pass_ended_at": "2026-12-26T13:06:09.000000Z"}, "its completion speaks of another pass, or of another commit row"),
    ({"pass_read_at": "2026-12-26T13:06:19.000000Z"}, "its completion speaks of another pass, or of another commit row"),
    ({"run_id": "51300000009"}, "its completion speaks of another pass, or of another commit row"), ({"code_commit": "b" * 40}, "its completion speaks of another pass, or of another commit row"),
    ({"made": "2026-12-28T14:30:00.000000Z", "loaded": "2026-12-28T14:29:59.000000Z"}, "its completion was not there before the entry opened"),
    ({"made": "2026-12-28T14:29:59.000000Z", "loaded": "2026-12-28T14:30:00.000000Z"}, "its completion was not there before the entry opened"),
    ({"_loaded": None}, "its completion was not there before the entry opened"),
    ({"made": "2026-12-26T13:06:19.999999Z"}, "the times of its completion are out of order"),
    ({"loaded": "2026-12-26T13:06:09.999999Z"}, "the times of its completion are out of order"),
    ({"made": "2026-12-26T13:20:00.000000Z", "loaded": "2026-12-26T13:14:59.999999Z"}, "the times of its completion are out of order")])
def test_f10_a_pass_counts_when_the_rehearsal_said_last_that_it_held(change, why):
    t = arms_tables()
    done, its = t[F.PASSES][0], t[F.ARMS[1]][2]
    if "gone" in change:
        t[F.COMPLETIONS] = []
    elif "again" in change:
        t[F.COMPLETIONS].append(dict(t[F.COMPLETIONS][0], **change["again"]))
    else:
        t[F.COMPLETIONS] = [done_row(done, its, **change)]
    assert F.arms_of(arms_asked(t), NOW, F.REPOSITORY) == ({}, _NOT_DONE + why)


def test_f10_at_the_edges_a_completion_counts():
    """Made at the moment of the read-back; loaded with the pass, or right before the open. And one that is later than the freeze is no evidence yet."""
    for change in ({"made": "2026-12-26T13:06:20.000000Z"}, {"loaded": "2026-12-26T13:06:10.000000Z"}, {"loaded": "2026-12-28T14:29:59.999999Z"}):
        t = arms_tables()
        t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], t[F.ARMS[1]][2], **change)]
        assert F.arms_of(arms_asked(t), NOW, F.REPOSITORY) == (ARMS, ""), change
    for change in ({"made": "2026-12-31T09:00:01.000000Z", "loaded": "2026-12-26T13:07:00.000000Z"}, {"loaded": "2026-12-31T09:00:01.000000Z"}):
        t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], t[F.ARMS[1]][2], **change)]
        assert "later than the freeze" in F.arms_of(arms_asked(t), NOW)[1]


@pytest.mark.parametrize("change,why", [
    ("the weekly row twice", "is not recorded whole"), ("score v6's row twice", "is there more than once"), ("the pass's id for another pair", "no pass, or more than one, names a record of it"),
    ("no commit of the weekly row", "is not recorded whole"), ("a second commit of the weekly row", "a record of it has no commit row, or more than one"),
    ("a second commit of score v6's row", "a record of it has no commit row, or more than one"), ("the pass ended before score v6's load", "its times are out of order"),
    ("the pass ended before the weekly load", "its times are out of order"), ("the pass ended six minutes after it was read", "its times are out of order"), ("within the five minutes", ""), ("the runner's clock five minutes ahead", ""), ("the runner's clock further ahead", "its times are out of order")])
def test_f10_one_row_for_each_and_one_clock_for_each(change, why):
    """P1-3: "Require the pass load to follow both underlying loads on BigQuery's own clock. Bound its completion against the read-back clock with the permitted skew. Require
    exactly one row for each selected record ID and exactly one row for the pass ID"."""
    t = arms_tables()
    weeks, commits, passes = t[F.ARMS[0]], t[F.ARMS[1]], t[F.PASSES]
    if "row twice" in change:
        weeks.append(dict(weeks["v6" in change]))
    elif "pass's id" in change:
        passes.append(dict(passes[0], weekly_run="old1", v6_run="old2"))
    elif change.startswith("no commit"):
        del commits[0]
    elif "second commit" in change:
        commits.append(dict(commits["v6" in change], ended_at="2026-12-26T13:05:01.000000Z"))
    elif "runner's clock" in change:                                          # BigQuery says that the pass was loaded before the runner says that it was made
        passes[0], commits[2] = pass_row(*weeks, made="2026-12-26T13:11:10.000000Z", read="2026-12-26T13:11:20.000000Z", end="2026-12-26T13:06:%s" % ("10.000000Z" if "five" in change else "09.999999Z"))
    elif "before" in change:
        commits["v6" in change]["ended_at"] = "2026-12-26T13:06:10.000001Z"
    else:
        commits[2]["ended_at"] = "2026-12-26T13:12:20.000000Z" if "six" in change else "2026-12-26T13:11:20.000000Z"
    its = commits[1 if change.startswith("no commit") else 2]
    t[F.COMPLETIONS] = [done_row(passes[0], its, loaded=max(its["ended_at"], "2026-12-26T13:11:21.000000Z"))]      # after everything else, on the store's clock
    got = F.arms_of(arms_asked(t), NOW, F.REPOSITORY)
    assert got == (ARMS, "") if not why else got[0] == {} and why in got[1], got


def test_f9_the_query_hands_over_the_record_and_the_calendar_whole():
    sql = F.basis_sql("p", "d", ["2026-12-28"])
    assert "j.evidence.publication AS publication, j.evidence.calendar_now AS calendar_now, " in sql
    for x in R.SOURCES:                                                       # a receipt of before 1.0.6 has no such field; one of after it says null
        assert "STRUCT(IFNULL('settled_by' IN UNNEST(JSON_KEYS(j.sources.%s, 1)), FALSE) AS said, JSON_VALUE(j.sources.%s.settled_by) AS cut_at) AS %s" % (x, x, x) in sql


def test_f10_the_names_are_the_producers():
    assert (F.PASSES, F.COMPLETIONS, F.SKEW) == (selection_arms.PASSES, selection_arms.COMPLETIONS, selection_arms.SKEW)
    sql = F.arms_sql("p", "d", "2026-12-24")
    assert "`p.d.%s` WHERE formation = DATE '2026-12-24'" % F.COMPLETIONS in sql and "table_name = '%s' AND partition_id = '20261224'" % F.COMPLETIONS in sql


# ---------------------------------------------------------------- F11: who granted it, and on what (the review of d3cfbc1d and the ruling on decision_receipt 1.0.6)
_NOT_SAID, _OTHER, _READING = "no single first proof says whose run granted it", "it was granted by the run of another receipt", "a reading of the calendar that it was granted on is not there, or is of other settings or other code"


def _whole():
    return {"cut": _cut_of()}


@pytest.mark.parametrize("by,primary,rebound", [
    ({}, "", ""), ({"receipt_id": "another"}, _OTHER, _OTHER), ({"sha256": "e" * 64}, _OTHER, _OTHER), ({"receipt_id": None}, _OTHER, _OTHER),
    ({"calendar": None}, _READING, ""), ({"calendar": []}, _READING, ""), ({"calendar": "x" * 3}, _READING, "")])
def test_f11_the_proof_names_its_own_receipt_and_the_calendars_readings(by, primary, rebound):
    """The rebound list does not rest on the calendar's later readings: the step asks it for the main list alone."""
    said = {x: _asked(_whole(), on=[x], **by) for x in R.SOURCES}
    assert said == {"primary": ["primary: " + primary] if primary else [], "rebound_list": ["rebound_list: " + rebound] if rebound else []}


@pytest.mark.parametrize("n,odd,ok", [(1, None, False), (2, None, False), (3, None, True), (4, None, True), (6, None, True), (3, 0, False), (3, 1, False), (3, 2, False), (4, 3, False), (5, 2, False)])
def test_f11_at_least_three_readings_and_every_one_of_the_frozen_calendar(n, odd, ok):
    good = R.made_by({"producer": _MADE("calendar_sync")})
    bad = R.made_by({"producer": _MADE("calendar_sync", settings={"TFB_CAL_DIVIDENDS": "off"})})
    assert (_asked(_whole(), on=["primary"], calendar=[bad if k == odd else good for k in range(n)]) == []) is ok
    assert ok or odd is not None or _asked(_whole(), on=["primary"], calendar=[good] * (n - 1) + [""]) != []


def _first(*proofs):
    """The rows of a whole rehearsal whose seals are of 12:01, with these proofs of the main list in the place of its own: (read, written, whose run; and what is otherwise)."""
    rows = store_of(body_of(TWO[1])).data
    k = R.REHEARSAL + "primary"
    own = next(x for x in rows if x["row_kind"] == "proof" and x["kind"] == k)
    at = lambda t: dt.datetime.fromisoformat("2026-12-28T%s:00+00:00" % t)  # noqa: E731
    out = [x for x in rows if x is not own]
    for read, wrote, by, *other in proofs:
        body = {"job": "j", "read_at": "2026-12-28T%s:00Z" % read}
        out.append(dict(own, **dict({"written_at": at(wrote), "body": json.dumps(dict(body, by={"receipt_id": by}) if by else body)}, **(other[0] if other else {}))))
    return out


@pytest.mark.parametrize("proofs,by", [
    ([], None), ([("12:01", "12:01", "1")], "1"), ([("12:05", "12:05", "2"), ("12:01", "12:01", "1")], "1"), ([("12:01", "12:01", "1"), ("12:05", "12:05", "2")], "1"),
    ([("12:02", "12:06", "1"), ("12:03", "12:03", "2")], "1"),               # by the reading, not by the row
    ([("12:01", "12:01", None), ("12:05", "12:05", "2")], None),             # the first one says nothing: a later one granted nothing
    ([("12:02", "12:02", "1"), ("12:02", "12:04", "2")], None), ([("12:02", "12:02", "1"), ("12:02", "12:02", "1")], None),      # one reading and two proofs: which it was is not known
    ([("12:00", "12:00", "1"), ("12:05", "12:05", "2")], "2"),               # before the seal
    ([("14:30", "14:31", "1"), ("12:05", "12:05", "2")], "2"), ([("12:04", "12:03", "1"), ("12:05", "12:05", "2")], "2"),      # at the open; later than its row
    ([("12:01", "12:01", "1", {"body": "{}"}), ("12:05", "12:05", "2")], "2"), ([("12:01", "12:01", "1", {"receipt_id": "q"}), ("12:05", "12:05", "2")], "2"),
    ([("12:01", "12:01", "1", {"sha256": "q"}), ("12:05", "12:05", "2")], "2"), ([("12:01", "12:01", "1", {"kind": "primary"}), ("12:05", "12:05", "2")], "2"),
    ([("12:01", "12:01", "1", {"session": "2026-12-29"}), ("12:05", "12:05", "2")], "2"),
    # one that is of another receipt, digest, kind or day is not a second proof of that reading
    *[([("12:05", "12:05", "1", {k: "2026-12-29" if k == "session" else "primary" if k == "kind" else "q"}), ("12:05", "12:05", "2")], "2") for k in ("receipt_id", "sha256", "kind", "session")]])
def test_f11_the_first_reading_that_qualified_is_the_one_that_granted(proofs, by):
    got = F.granted(_first(*proofs), "2026-12-28", R.REHEARSAL + "primary")
    assert (got or {}).get("receipt_id") == by


def _two_cuts(first="2027-01-04T10:40:00Z", second=None, odd=None, stand=False):
    """A record with one or two empty cuts before the day's own; `odd`: which of them was made with four picks."""
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    reb = T.listed(env=SETTINGS["rebound_watch"])
    cut = lambda at, n: T.stood(at=at, look=at.replace(":00Z", ":30Z"), cut={"at": at, "settings": dict(SETTINGS["daily_plan"], **({"TFB_PLAN_PICKS": "4"} if odd == n else {})), "sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": reb}})  # noqa: E731
    old = [cut(first, 0)] + ([cut(second, 1)] if second else [])
    record = T.pp.read(T.publication(rows, earlier=old, cut={"settings": dict(SETTINGS["daily_plan"]), "sources": {"primary": dict(T.WHOLE), "rebound_list": reb}}))
    for c in (record["cut"], *(e["cut"] for e in record["earlier"])):
        c["evidence"]["calendar"]["producer"]["settings"] = dict(SETTINGS["calendar_sync"])
    if stand:
        record["stood"] = record["earlier"].pop()
    return record


def _not_empty(record):
    record["earlier"][0]["cut"]["state"] = "cut"
    return record


_AT = "2027-01-04T10:40:00Z"


@pytest.mark.parametrize("record,named,why", [
    (_two_cuts(), _AT, ""), (_two_cuts(stand=True), _AT, ""), (_two_cuts(odd=0), _AT, "an earlier cut that settled it was made with other settings or other code"),
    (_two_cuts(), "2027-01-04T10:41:00Z", "the cut that the receipt names for it is not one that settled it"),      # there is none of that moment
    (_two_cuts(), "", "the cut that the receipt names for it is not one that settled it"),
    (_two_cuts(second=_AT), _AT, "the cut that the receipt names for it is not one that settled it"),      # and here there are two
    (_not_empty(_two_cuts()), _AT, "the cut that the receipt names for it is not one that settled it"),      # it is there, and settled nothing
    (_two_cuts(second="2027-01-04T10:50:00Z"), "2027-01-04T10:50:00Z", ""),      # the first of the two did not count for the receipt, for a right that it lacked: the receipt knew that, and names the second
    (_two_cuts(second="2027-01-04T10:50:00Z", odd=0), "2027-01-04T10:50:00Z", ""), (_two_cuts(second="2027-01-04T10:50:00Z", odd=1), "2027-01-04T10:50:00Z", "an earlier cut that settled it was made with other settings or other code"),
    (_two_cuts(), None, "")])
def test_f11_the_cut_that_the_receipt_names_is_the_one_that_is_held_to_the_registry(record, named, why):
    got = _asked(record, settled=dict.fromkeys(R.SOURCES, named), day=T.DAY1.isoformat())
    assert got == (["%s: %s" % (x, why) for x in sorted(R.SOURCES)] if why else []), got


@pytest.mark.parametrize("settled", [None, {}, {"said": False, "cut_at": None}, {"said": False, "cut_at": _AT}, {"cut_at": None}, {"said": "x", "cut_at": None}])
def test_f11_a_receipt_that_does_not_say_which_cut_it_was_is_no_evidence(settled):
    one = {"publication": _whole(), "calendar_now": None, "settled": settled, "by": GRANTED("primary")}
    assert F.rests_on({"session": "2026-12-28", "parts": {"primary": {"receipt_id": "id-primary", "sha256": "d" * 64}}, "evidence": {"primary": one}}, FROZEN()) == ["primary: the receipt does not say which cut settled it"]


@pytest.mark.parametrize("change", ["no by", "another's", "two readings", "no field"])
def test_f11_what_the_store_does_not_say_freezes_nothing(change):
    """The whole way: the receipt's own rows, the query, the tool. The decision stands for every other reader."""
    day = "2026-12-28"
    doc = body_of(TWO[1])
    if change == "no field":
        del doc["sources"]["rebound_list"]["settled_by"]
    store = store_of(doc)
    for x in store.data:
        if x["row_kind"] == "proof" and change != "no field":
            said = json.loads(x["body"])
            if change == "no by":
                del said["by"]
            elif change == "another's":
                said["by"]["receipt_id"] = "another"
            else:
                said["by"]["calendar"] = said["by"]["calendar"][:2]
            x["body"] = R.canonical(said)
    truth = R.decision_of(store.data, day, True)
    got, why = F.receipt_of(asked(store.data, day)[0])
    assert why == "" and got["days"] == {k: v["day"] for k, v in truth["sources"].items()} == TWO[1]["days"]
    new, no = go([got])
    assert new is None and any({"no by": _NOT_SAID, "another's": _OTHER, "two readings": _READING, "no field": "the receipt does not say which cut settled it"}[change] in x for x in no)
    assert go([F.receipt_of(asked(store_of(body_of(TWO[1])).data, day)[0])[0]])[1] == []      # and an ordinary whole rehearsal is taken


@pytest.mark.parametrize("change,ok", [
    ({"weekly_end": "2026-12-26T13:05:00.000001Z"}, False), ({"v6_end": "2026-12-26T13:06:10.000001Z"}, False), ({"v6_end": "2026-12-26T13:06:10.000000Z", "weekly_end": "2026-12-26T13:06:10.000000Z"}, True),
    ({"made": "2026-12-26T13:05:05.000000Z"}, True), ({"made": "2026-12-26T13:05:04.999999Z"}, False),      # the weekly row's read-back
    ({"weekly_read": "2026-12-26T13:05:00.000000Z", "v6_read": "2026-12-26T13:06:01.000000Z"}, True), ({"weekly_read": "2026-12-26T13:05:00.000000Z", "v6_read": "2026-12-26T13:06:01.000001Z"}, False),      # score v6's is a second ahead
    ({"weekly_read": "2026-12-28T14:30:00.000000Z"}, False), ({"v6_read": "2026-12-28T14:30:00.000000Z"}, False),
    ({"v6_end": "2026-12-26T13:11:00.000000Z", "end": "2026-12-26T13:11:30.000000Z", "read": "2026-12-26T13:12:00.000000Z", "made": "2026-12-26T13:06:00.000000Z"}, True),      # five minutes between the two clocks, and one microsecond more
    ({"v6_end": "2026-12-26T13:11:00.000001Z", "end": "2026-12-26T13:11:30.000000Z", "read": "2026-12-26T13:12:00.000000Z", "made": "2026-12-26T13:06:00.000000Z"}, False)])
def test_f11_the_order_of_one_rehearsal_on_each_clock(change, ok):
    """On the store's clock the weekly row, score v6's, the pass and the completion; on the runner's the beginning, the two read-backs and the pass, with the second that rehearse() puts
    before score v6's; and both read-backs before the open."""
    t = arms_tables()
    weeks, commits = t[F.ARMS[0]], t[F.ARMS[1]]
    for n, who in enumerate(("weekly", "v6")):
        commits[n].update({k: change[w] for k, w in (("ended_at", who + "_end"), ("made_at", who + "_read")) if w in change})
    t[F.PASSES][0], commits[2] = pass_row(*weeks, **{k: v for k, v in change.items() if k in ("made", "end", "read")})
    for x in weeks:                                                           # the week's rows were last touched when the later of the two came
        x["_loaded"] = max(commits[0]["ended_at"], commits[1]["ended_at"])
    t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], commits[2])]
    got = F.arms_of(arms_asked(t), NOW, F.REPOSITORY)
    assert (got == (ARMS, "")) is ok, got


@pytest.mark.parametrize("read,why", [("2026-12-28T14:29:59.999999Z", ""), ("2026-12-28T14:30:00.000000Z", "a record of it was not read back before the entry opened")])
def test_f11_the_second_that_score_v6_is_ahead_is_not_a_second_after_the_open(read, why):
    """Everything in the last second before the open: score v6's own moment may lie after the pass's, but not at the open."""
    t = arms_tables()
    weeks, commits = t[F.ARMS[0]], t[F.ARMS[1]]
    commits[1]["made_at"] = read
    at = {"made": "2026-12-28T14:29:59.500000Z", "end": "2026-12-28T14:29:59.600000Z", "read": "2026-12-28T14:29:59.700000Z"}
    t[F.PASSES][0], commits[2] = pass_row(*weeks, **at)
    t[F.COMPLETIONS] = [done_row(t[F.PASSES][0], commits[2], made="2026-12-28T14:29:59.800000Z")]
    assert F.arms_of(arms_asked(t), NOW, F.REPOSITORY) == ((ARMS, "") if not why else ({}, _NOT_DONE + why))


# ---------------------------------------------------------------- F12: the receipts beside the decision (P1-1 of the review of 4c8ff454)
def _day(primary, rebound, kind=None, minute=0, **settings):
    """A receipt of 28 December with these two days."""
    days = {"primary": primary, "rebound_list": rebound}
    one = rec("2026-12-28", days=days)
    one["settings"]["exit_plan"].update(settings)
    doc = body_of(one, kind=kind or ("technical" if "technical" in days.values() else "economic"), built_at="2026-12-28T12:%02d:00+00:00" % minute)
    for x, d in days.items():
        doc["sources"][x]["faults"] = ["x"] if d == "technical" else []
    return doc


@pytest.mark.parametrize("first,second,beside", [
    (("BUY", "NO BUY"), None, set()), (("technical", "technical"), None, {"technical"}), (("BUY", "technical"), None, {"technical"}), (("technical", "OFF"), None, {"technical"}),
    (("technical", "OFF"), ("NO BUY", "OFF"), {"technical"}),                # the list that is off has its word from the first receipt
    (("BUY", "OFF"), None, set()),                                            # and here from the one that decided
    (("BUY", "technical"), ("BUY", "NO BUY"), set()), (("technical", "technical"), ("BUY", "NO BUY"), set()), (("technical", "technical"), ("BUY", "technical"), {"technical"})])
def test_f12_the_receipts_that_the_days_word_rests_on(first, second, beside):
    """A technical receipt that both lists' decisions came after contributes nothing, and is not asked."""
    store = store_of(_day(*first))
    if second:
        store_of(_day(*second, minute=18), at="12:20", store=store, run_id="2")
    got, why = F.receipt_of(asked(store.data, "2026-12-28")[0])
    assert why == "" and set(got["beside"]) == beside and got["days"] == {k: v["day"] for k, v in R.decision_of(store.data, "2026-12-28", True)["sources"].items()}
    for k, v in got["beside"].items():
        assert (v["receipt_id"], v["sha256"]) == (v["by"]["receipt_id"], v["by"]["sha256"]) and v["by"]["receipt_id"] in {x["receipt_id"] for x in store.data if x["kind"] == R.REHEARSAL + k}


@pytest.mark.parametrize("first,second,why", [
    (("technical", "OFF"), ("NO BUY", "OFF"), "other code or other settings"), (("technical", "technical"), ("BUY", "NO BUY"), "")])
def test_f12_a_receipt_beside_the_decision_has_its_code_and_settings(first, second, why):
    store = store_of(_day(*first, TFB_EXIT_MAX_PCT="13"))
    store_of(_day(*second, minute=18), at="12:20", store=store, run_id="2")
    got, said = F.receipt_of(asked(store.data, "2026-12-28")[0])
    assert (got is None) is bool(why) and why in said


def test_f12_a_list_that_was_refused_for_the_other_ones_sake_is_beside_it_too():
    """Both lists hold one security, and both were proved, by two receipts: the second one's day is technical by the receipt's rule. Its receipt is evidence of the day as well."""
    pick = {"symbol": "QQA.US", "row": 2, "decision": "BUY", "original": {"Kind": "PICK", "Qty": "10"}}
    rows, docs = [], {}
    for n, (x, change) in enumerate((("primary", {}), ("rebound_list", {}))):
        doc = _day("BUY", "NO BUY", minute=n) if x == "primary" else _day("NO BUY", "BUY", minute=n)
        doc["sources"][x].update(bought=1, decisions=[pick])
        docs[x] = doc
        rows += [r for r in store_of(doc, at="12:0%d" % (n + 1), run_id=x).data if r["row_kind"] == "body" or r["kind"] == R.REHEARSAL + x]
    got, why = F.receipt_of(asked(rows, "2026-12-28")[0])
    assert why == "" and got["days"] == {"primary": "BUY", "rebound_list": "technical"} and set(got["parts"]) == {"primary"} and set(got["beside"]) == {"rebound_list"}
    assert F.rests_on(got, FROZEN()) == []
    got["beside"]["rebound_list"]["by"] = dict(got["beside"]["rebound_list"]["by"], receipt_id="another")
    assert F.rests_on(got, FROZEN()) == ["the rebound_list receipt: it was granted by the run of another receipt"]


@pytest.mark.parametrize("own,why", [
    (None, _NOT_SAID), ({}, _NOT_SAID), ({"receipt_id": "t", "sha256": "s"}, _NOT_SAID), ({"receipt_id": "t", "sha256": "s", "by": {"receipt_id": "u", "sha256": "s"}}, _OTHER),
    ({"receipt_id": "t", "sha256": "s", "by": {"receipt_id": "t", "sha256": "v"}}, _OTHER), ({"receipt_id": "t", "sha256": "s", "by": {"receipt_id": "t", "sha256": "s"}}, "")])
def test_f12_a_technical_day_is_proved_by_its_own_run(own, why):
    r_ = {"session": "2026-12-29", "parts": {"technical": {"receipt_id": "t", "sha256": "s"}}, "evidence": {}, "beside": {"technical": own} if own is not None else {}}
    assert F.rests_on(r_, FROZEN()) == (["the technical receipt: " + why] if why else [])


# ---------------------------------------------------------------- F13: when the store was asked (the review of d21101b4)
def _when(row, at):
    """That row of an export as if the store had been asked for it at another time ("" = it does not say when)."""
    said = json.loads(row["basis"])
    said.pop("read_at")
    if at != "":
        said["read_at"] = int(dt.datetime.fromisoformat(at).replace(tzinfo=dt.timezone.utc).timestamp() * 1000000) if isinstance(at, str) and at[:2] == "20" else at
    text = json.dumps(said, separators=(",", ":"))
    return {"basis": text, "sha256": hashlib.sha256(text.encode()).hexdigest()}


WINDOW = json.loads(DRAFT)["starts"]["freeze_window"]


@pytest.mark.parametrize("at,why", [
    ("2026-12-30T21:00:00", ""), ("2026-12-31T09:00:00", ""), ("2026-12-30T20:59:59.999999", "was not read within"), ("2026-12-28T21:00:00", "was not read within"),
    ("2026-12-31T09:00:00.000001", "was not read within"), ("", "does not say when"), (None, "does not say when"), (True, "does not say when"), ("1", "does not say when"), (1.5, "does not say when"),
    (0, "was not read within"), (-1, "was not read within"), (10 ** 30, "does not say when")])
def test_f13_the_moment_of_an_export(at, why):
    for row, name in ((asked(store_of(body_of(TWO[1])).data, "2026-12-28")[0], "the rehearsal of 2026-12-28"), (arms_asked(arms_tables()), "the selection arms' week of 2026-12-24")):
        got = F.export_fault(_when(row, at), WINDOW, NOW)
        assert (why in got and (name in got or at == 10 ** 30)) if why else got == ""


def test_f13_an_export_after_the_window_and_a_window_that_is_none():
    row = asked(store_of(body_of(TWO[1])).data, "2026-12-28")[0]
    late = NOW + dt.timedelta(hours=8)
    assert F.export_fault(_when(row, "2026-12-31T10:30:00"), WINDOW, late) == "" and "was not read within" in F.export_fault(_when(row, "2026-12-31T10:30:01"), WINDOW, late)
    for window in (None, {}, {"from": WINDOW["from"]}, dict(WINDOW, to="soon"), 3):
        assert "does not say when" in F.export_fault(row, window, NOW)
    for bad in (dict(row, sha256="0" * 64), dict(row, basis="[]", sha256=hashlib.sha256(b"[]").hexdigest()), None, 3):
        assert F.export_fault(bad, WINDOW, NOW) != ""


@pytest.mark.parametrize("which", ["", "receipt", "arms", "both"])
def test_f13_an_old_export_of_either_store_freezes_nothing(which, tmp_path, capsys):
    """The whole tool: a rehearsal proved on the 29th, or a verdict given after it, is not in an export of the 28th, and each of its rows agrees with the others."""
    root = checkout(tmp_path / "tree")
    basis = json.loads(basis_of(root, *TWO))
    for key, name, at in (("receipts", "receipt", "2026-12-28T22:00:00"), ("arms", "arms", "2026-12-29T22:00:00")):
        if which in (name, "both"):
            basis[key] = [_when(q, at) for q in basis[key]]
    (tmp_path / "b.json").write_text(json.dumps(basis), encoding="utf-8")
    rc = F.main(["--basis", str(tmp_path / "b.json"), *ASKED, "--write"], root=root, now=NOW)
    said = capsys.readouterr().out
    assert rc == (1 if which else 0) and (R.registry_stamp(root)["status"] == "draft") is bool(which), said
    assert ("the export of the rehearsal of 2026-12-28 was not read within" in said) is (which in ("receipt", "both")) and ("the export of the selection arms' week of 2026-12-24 was not read within" in said) is (which in ("arms", "both"))


def test_f13_both_queries_ask_the_store_for_its_time():
    for sql in (F.basis_sql("p", "d", ["2026-12-28"]), F.arms_sql("p", "d", "2026-12-24")):
        assert sql.count("UNIX_MICROS(CURRENT_TIMESTAMP()) AS read_at") == 1
