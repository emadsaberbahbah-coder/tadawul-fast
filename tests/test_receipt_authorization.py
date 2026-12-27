"""decision_receipt 1.0.6: a proof names the run that grants it and every reading of the calendar that this run made; a list names the earlier cut that settled it
(P1-1 and P1-2 of ChatGPT's review of the freeze tool at d3cfbc1d). A note for the freeze: nothing is decided, sealed, proved or withdrawn by it."""
import json

import pytest

from scripts import decision_receipt as R
from tests import test_decision_receipt as T
from tests import test_selection_evidence as S
from tests.test_calendar_attempts import _calendar_day, _env, bench  # noqa: F401 - the environment and the workbook of a day whose list is sealed

DAY = "2026-11-10"


def _proofs(store):
    return [(r, json.loads(r["body"])) for r in store.data if r["row_kind"] == "proof"]


def _bodies(store):
    return [json.loads(r["body"]) for r in store.data if r["row_kind"] == "body"]


def _look(bench, monkeypatch, at):  # noqa: F811
    assert S.run(bench, now=S.utc(at), monkeypatch=monkeypatch) == 0


def test_an_ordinary_run_grants_what_it_built_on_three_readings_of_one_calendar(bench, monkeypatch, tmp_path):  # noqa: F811
    _look(bench, monkeypatch, "11:00")
    store = S.T.Store()
    assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 0
    (row, said), = _proofs(store)
    body, = _bodies(store)
    calendar = body["evidence"]["calendar_now"]
    mine = R.digest(R.canonical({"files": calendar["producer"]["files"], "settings": calendar["producer"]["settings"]}))
    assert set(said) == {"read_at", "job", "by"} and set(said["by"]) == {"receipt_id", "sha256", "calendar"}
    assert (said["by"]["receipt_id"], said["by"]["sha256"]) == (row["receipt_id"], row["sha256"]) and row["sha256"] == R.digest(R.canonical(body))
    assert said["by"]["calendar"] == [mine] * 3 and len(mine) == 64           # as the receipt was built, before the seal, before the proof


@pytest.mark.parametrize("n", [0, 1, 2])
def test_a_calendar_that_was_made_otherwise_in_between_shows_at_its_place(bench, monkeypatch, tmp_path, n):  # noqa: F811
    """Its settings say nothing against the picks, so the list is sealed and proved as before; the proof tells which reading it was."""
    _look(bench, monkeypatch, "11:00")
    real, calls = R.calendar_now, []

    def read(made, book, now):
        out = real(made, book, now)
        calls.append(1)
        if len(calls) - 1 == n:
            out = dict(out, producer=dict(out["producer"], settings=dict(out["producer"]["settings"], TFB_CAL_LAST_REPORT="on")))
        return out
    monkeypatch.setattr(R, "calendar_now", read)
    store = S.T.Store()
    assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 0
    (_row, said), = _proofs(store)
    marks = said["by"]["calendar"]
    assert len(marks) == 3 == len(calls) and len(set(marks)) == 2 and [k for k in range(3) if marks.count(marks[k]) == 1] == [n]
    assert R.decision_of(S.stored(store), DAY, True)["sources"]["primary"]["day"] == "BUY"


def test_a_run_that_completes_an_earlier_ones_seal_says_that_it_is_another(bench, monkeypatch, tmp_path):  # noqa: F811
    _look(bench, monkeypatch, "11:00")
    store, real = S.T.Store(), S.T.Store.add

    def add(self, r, job_id):
        if r["row_kind"] == "proof":
            raise RuntimeError("503")
        return real(self, r, job_id)
    with monkeypatch.context() as m:
        m.setattr(S.T.Store, "add", add)
        assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 1
    assert not _proofs(store)
    _look(bench, monkeypatch, "11:15")
    assert S.receipt_step(bench, store, S.utc("11:20"), tmp_path) == 0
    (row, said), = _proofs(store)
    seal, = store.seals()
    assert (row["receipt_id"], row["sha256"]) == (seal["receipt_id"], seal["sha256"])      # what is proved is the seal that was there
    assert said["by"]["receipt_id"] != row["receipt_id"] and said["by"]["sha256"] != row["sha256"] and said["by"]["receipt_id"] == R.receipt_id(DAY, said["by"]["sha256"])
    assert R.decision_of(S.stored(store), DAY, True)["sources"]["primary"]["day"] == "BUY"


def test_nothing_is_judged_by_the_note(bench, monkeypatch, tmp_path):  # noqa: F811
    """The same rows with a proof of before 1.0.6, or with a note that says anything, are the same decision."""
    _look(bench, monkeypatch, "11:00")
    store = S.T.Store()
    assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 0
    rows = S.stored(store)
    whole = R.decision_of(rows, DAY, True)
    assert whole["sources"]["primary"]["day"] == "BUY"
    for note in (None, {}, "x", {"receipt_id": "other", "sha256": "0" * 64, "calendar": ["", None]}):
        other = []
        for r in rows:
            if r["row_kind"] == "proof":
                said = {k: v for k, v in json.loads(r["body"]).items() if k != "by"}
                r = dict(r, body=R.canonical(said if note is None else dict(said, by=note)))
            other.append(r)
        assert R.decision_of(other, DAY, True) == whole and set(R.sealed(other, DAY)) == set(R.sealed(rows, DAY))


def test_a_record_without_readings_says_that_it_knows_of_none():
    """record() by itself, as the other suites call it: the run is named, the calendar is not."""
    doc = T.receipt(T.run([T.row()]))
    store = T.Store(now=T.NOW)
    assert R.record(store, doc, "1") == "sealed"
    says = [said["by"] for _r, said in _proofs(store)]
    assert says and all(x == {"receipt_id": R.receipt_id(doc["session"], R.digest(R.canonical(doc))), "sha256": R.digest(R.canonical(doc)), "calendar": None} for x in says)


@pytest.mark.parametrize("since", [None, {}, {"fault": "not read"}, {"producer": None}, {"producer": "x"}, {"producer": {"settings": {}, "files": {"a": "b"}}}, {"producer": {"settings": {"A": "1"}, "files": None}}])
def test_a_reading_without_a_run_has_no_digest(since):
    assert R.made_by(since) == ""


def test_the_digest_is_of_the_settings_and_the_files_alone():
    one = {"producer": {"settings": {"A": "1", "B": "2"}, "files": {"x": "1" * 64}, "at": "t", "page_sha256": "p"}, "fault": "", "names": {"QQA.US": "a"}}
    same = {"producer": {"files": {"x": "1" * 64}, "settings": {"B": "2", "A": "1"}, "at": "later", "run_id": "9"}}
    assert R.made_by(one) == R.made_by(same) != "" and R.made_by({"producer": dict(one["producer"], settings={"A": "1"})}) != R.made_by(one) != R.made_by({"producer": dict(one["producer"], files={"x": "2" * 64})})


@pytest.mark.parametrize("which", ["neither", "both"])
def test_a_list_names_the_cut_that_settled_it(which):
    """An empty cut before the day's own settled both lists, or there was none."""
    rows = [T.row(), T.row("QQR.US", labels="SECOND SOURCE - the rebound list", Rank=901)]
    reb = T.listed()
    old = [] if which == "neither" else [T.stood(cut={"sources": {"primary": dict(T.WHOLE, declared=0, read=0), "rebound_list": reb}})]
    run = T.run(rows, pub=T.publication(rows, earlier=old, cut={"sources": {"primary": dict(T.WHOLE), "rebound_list": reb}}))
    doc = T.receipt(run)
    assert {k: v["settled_by"] for k, v in doc["sources"].items()} == dict.fromkeys(R.SOURCES, "2027-01-04T10:40:00Z" if which == "both" else None)
