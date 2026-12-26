"""run_calendar_sync 1.3.7, plan_publication 1.1.2, daily_plan 1.40.1 [FAILED-PUBLICATION]: a run of the calendar that asked the provider and
published nothing is seen. Invented symbols.

ChatGPT's ruling before the freeze: "At 4,357 previously unread names, the new run correctly exited 2 with zero writes. However, it had just
discovered a 12 November report while the preserved page still said 24 December. The subsequent cut issued BUY from the older evidence ...
A preserved page remains useful for recovery, but a known failed publication must prevent fresh economic authorization."
"""
import copy
import datetime as dt
import json
import random
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from scripts import daily_plan as dp  # noqa: E402
from scripts import decision_receipt as R  # noqa: E402
from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests import test_attempt_review_0ee57970 as V  # noqa: E402
from tests import test_calendar_request_outcomes as C  # noqa: E402
from tests import test_selection_evidence as S  # noqa: E402
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: E402,F401 - the environment and the clock of those tests
from tests.test_daily_plan import Sheet  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
RECORD_AT = "2026-11-09T12:17:00Z"                                            # the calendar's run on record in the plan's bench


OTHER = "cd" * 16


def mark(at, name=S.RAN, run_id="8"):
    return [["Calendar run begun", at, run_id, name]]


# ----------------------------------------------------------------------------- A1: the mark
def test_a1_a_mark_is_read_as_it_was_written():
    at = dt.datetime(2026, 11, 9, 12, 16, 5, tzinfo=UTC)
    assert pp.read_attempt(pp.attempt_cells(at, 8, OTHER)) == {"at": "2026-11-09T12:16:05Z", "run_id": "8", "id": OTHER} and pp.read_attempt(pp.attempt_cells(at, None, OTHER))["run_id"] is None
    assert pp.read_attempt([]) is None and pp.read_attempt([["", None, ""]]) is None
    for torn in ([["Calendar run begun", "", "8", OTHER]], [["Calendar run begun", "2026-11-31T12:00:00Z", "", OTHER]], [["something else", "2026-11-09T12:16:05Z", "", OTHER]], [["", "", ""], ["x"]]):
        assert pp.read_attempt(torn)["at"] is None and pp.read_attempt(torn)["id"] is None, torn      # something began, and what is not known
    for name in ("", "8", OTHER.upper(), OTHER[:-1], OTHER + "0"):            # a mark of the first version of 1.3.7, or a name that is no run's
        assert pp.read_attempt(mark("2026-11-09T12:16:05Z", name)) == {"at": "2026-11-09T12:16:05Z", "run_id": "8", "id": None}


def fault(begun, record_at=RECORD_AT):
    page = [["Symbol"], ["QQA.US"]]
    rec = pp.read_producer(pp.producer_record("calendar_sync", {}, ROOT, dt.datetime.strptime(record_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC), page,
                                              {"harvest": {"pages": {"Top_10_Investments": 1}, "reports": True}, "attempt": S.RAN}), "calendar_sync")
    if begun != "none":
        rec["begun"] = begun
    return pp.harvest_fault(rec, pp.page_sha(page, "calendar_sync"), S.NOW, "Top_10_Investments")


EARLY = "2026-11-09T12:16:00Z"


@pytest.mark.parametrize("begun,word", [
    ({"at": EARLY, "id": S.RAN}, ""), ({"at": RECORD_AT, "id": S.RAN}, ""), ({"at": EARLY, "id": OTHER}, "asked the provider and left no record"), ({"at": RECORD_AT, "id": OTHER}, "asked the provider and left no record"),
    ({"at": "2026-11-10T06:00:00Z", "id": OTHER}, "asked the provider and left no record"), ({"at": "2026-11-09T12:17:01Z", "id": S.RAN}, "of an earlier time than the mark"),
    ("none", "is not there"), (None, "is not there"), ({"at": EARLY}, "is not there"), ({"at": EARLY, "id": None}, "is not there"), ({"at": None, "id": S.RAN}, "is not there"), ({"at": "soon", "id": S.RAN}, "is not there"), ({}, "is not there"), ("x", "is not there")])
def test_a1_the_mark_and_the_record_are_one_runs_by_its_name(begun, word):
    """P1-3 of 0ee57970: "Give every attempt a unique identity and require its matching proof"."""
    assert (word in fault(begun) and fault(begun)) if word else fault(begun) == ""


# ----------------------------------------------------------------------------- A2: the run
def one_run(monkeypatch, respond, **kw):
    books, made = [], C.CalBook.__init__
    with monkeypatch.context() as m:
        m.setattr(C.CalBook, "__init__", lambda self, *a, **k: (made(self, *a, **k), books.append(self))[0])
        m.setenv("GITHUB_RUN_ID", "8")
        code, grid, writes = C.synced(m, lambda request: respond(request, books[-1]), **kw)
    return code, grid, writes, books[-1]


def test_a2_the_mark_stands_before_the_first_request(monkeypatch):
    seen = []

    def respond(request, book):
        seen.append(copy.deepcopy(book.tabs[pp.ATTEMPT_TAB].values[0]) if pp.ATTEMPT_TAB in book.tabs else None)
        return C.served({"QQA.US": "2026-12-24"})(request)
    code, _g, writes, book = one_run(monkeypatch, respond)
    assert code == 0 and writes == 1 and seen and all(x and x[0] == "Calendar run begun" and x[2] == "8" and pp.when_utc(x[1]) and len(x[3]) == 32 for x in seen)
    assert book.tabs[pp.ATTEMPT_TAB].writes == 1 and len([r for r in book.tabs[pp.ATTEMPT_TAB].values if any(r)]) == 1


def test_a2_a_run_that_cannot_leave_its_mark_asks_nothing(monkeypatch, capsys):
    asked = []
    real = C.CalBook.worksheet

    def worksheet(self, name):
        if name == pp.ATTEMPT_TAB:
            raise RuntimeError("429 of a token")
        return real(self, name)
    monkeypatch.setattr(C.CalBook, "worksheet", worksheet)
    code, _g, writes, _b = one_run(monkeypatch, lambda request, book: asked.append(request))
    err = capsys.readouterr().err
    assert code == 2 and writes == 0 and not asked and err.count("the mark of this run could not be written (RuntimeError)") == sync._PAGE_TRIES and "nothing is asked and the tab is preserved" in err and "token" not in err


def test_a2_a_run_that_stops_before_it_asks_leaves_none(monkeypatch):
    code, _g, _w, book = one_run(monkeypatch, lambda request, book: None, fail=RuntimeError("503"))
    assert code == 2 and pp.ATTEMPT_TAB not in book.tabs                      # its pages could not be read: it knows nothing new


def test_a2_a_dry_run_and_a_run_without_the_record_leave_none(monkeypatch):
    for argv, switch in (([], "on"), (["--write"], "off")):
        C.provider(monkeypatch, C.served({"QQA.US": "2026-12-24"}))
        wb = C.CalBook()
        monkeypatch.setattr(sync, "_open_book", lambda wb=wb: wb)
        monkeypatch.setenv("TFB_PLAN_PUBLICATION", switch)
        assert sync.main(argv) == 0 and pp.ATTEMPT_TAB not in wb.tabs


# ----------------------------------------------------------------------------- A3: the plan and the receipt
def cut(monkeypatch, begun=None, cal=S.CAL_TWO):
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = S.tabs(forecast=False, cal=cal, **({} if begun is None else {pp.ATTEMPT_TAB: Sheet(begun)}))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    return S.kinds(b), S.record(b)["cut"], b


@pytest.mark.parametrize("begun", [None, mark(EARLY), mark(RECORD_AT)])      # (None: the bench's own - the mark of the run on record)
def test_a3_a_run_that_published_is_no_matter(monkeypatch, begun):
    kinds, made, b = cut(monkeypatch, begun)
    assert kinds == {"QQA.US": "PICK", "QQB.US": "PICK"} and S.held(b) == {"primary": []} and made["evidence"]["calendar"]["complete"] is True


@pytest.mark.parametrize("begun,word", [(mark("2026-11-09T12:18:00Z", OTHER), "asked the provider and left no record"), (mark(EARLY, OTHER), "asked the provider and left no record"), (mark("2026-11-10T06:59:00Z", OTHER), "asked the provider and left no record"),
                                        (mark(""), "is not there, or not whole"), (mark(EARLY, ""), "is not there, or not whole"), ([["torn"]], "is not there, or not whole"), ([[""]], "is not there, or not whole")])
def test_a3_a_run_that_asked_and_published_nothing_stops_the_day(monkeypatch, begun, word):
    """The reviewer's case: the page says 24 December, a later run read 12 November and could not publish. Nothing is bought on the older page."""
    kinds, made, b = cut(monkeypatch, begun)
    assert "PICK" not in kinds.values() and pp.technical(made)["primary"] and S.held(b)["primary"]
    assert word in made["evidence"]["calendar"]["complete_why"]
    assert made["evidence"]["calendar"]["begun"] == pp.read_attempt(begun) and pp.harvest_fault(made["evidence"]["calendar"]["producer"], made["evidence"]["calendar"]["page_sha256"], pp.when_utc(made["at"]), "Top_10_Investments")      # and the receipt measures it from the cut's own record


def test_a3_a_near_report_still_blocks_and_the_next_run_clears_it(monkeypatch):
    near = [S.CAL_TWO[0], ["QQA.US", "2026-11-12", 2, "", "", "2026-11-09 15:16", S.ANSWERED], S.CAL_TWO[2]]
    kinds, made, _b = cut(monkeypatch, mark("2026-11-09T12:18:00Z", OTHER), near)
    assert made["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK" and kinds["QQA.US"] == "PIPELINE"


def test_a3_a_mark_that_could_not_be_read_shows_nothing(monkeypatch, capsys):
    class Shut(Sheet):
        def get(self, _range):
            raise RuntimeError("500")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    near = [S.CAL_TWO[0], *([s_, "2026-11-12", 2, "", "", "2026-11-09 15:16", S.ANSWERED] for s_ in ("QQA.US", "QQB.US"))]
    for cal in (S.CAL_TWO, near):                                             # ... nor what the main list would have left to the other
        b = S.tabs(forecast=False, cal=cal, **{pp.ATTEMPT_TAB: Shut([])})
        assert S.run(b, monkeypatch=monkeypatch) == 0 and "PICK" not in S.kinds(b).values() and "was not read (RuntimeError)" in capsys.readouterr().out
        assert "the run that made the calendar left no record" in pp.technical(S.record(b)["cut"])["primary"]


# ----------------------------------------------------------------------------- A4: end to end
def test_a4_from_a_failed_run_to_the_plan_and_back(monkeypatch, tmp_path):
    """Three runs on one workbook. The first publishes and is recorded; the second reads a report of 12 November and fails at the page; the
    third publishes. The clock of the marks and the records is the machine's."""
    monkeypatch.setenv(pp.PROOF, str(tmp_path / "proof.json"))
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1", pp.PROOF: str(tmp_path / "proof.json")}
    clock = [dt.datetime(2026, 11, 9, 12, 0, tzinfo=UTC)]
    real = pp.attempt_cells
    monkeypatch.setattr(pp, "attempt_cells", lambda _at, run_id=None, name="": real(clock[0], run_id, name))

    def state(book):
        rec, begun = pp.read_producer(book.tabs[S.RUN_TAB].values, "calendar_sync"), pp.read_attempt(book.tabs[pp.ATTEMPT_TAB].values)
        page = [r for r in book.tabs["Calendar_Events"].values if any(r)]
        return pp.harvest_fault(dict(rec, begun=begun), pp.page_sha(page, "calendar_sync"), clock[0] + dt.timedelta(hours=1), "Top_10_Investments")

    def record_step(book):
        assert pp.main(["--producer", "calendar_sync"], book=book, now=clock[0] + dt.timedelta(minutes=1), env=env) == 0
    with monkeypatch.context() as m:
        code, _g, _w, book = one_run(m, lambda request, _b: C.served({"QQA.US": "2026-12-24"})(request))
    assert code == 0
    record_step(book)
    assert state(book) == ""
    clock[0] += dt.timedelta(minutes=30)
    monkeypatch.setattr(C, "CalBook", lambda **kw: book)
    tab, ok = book.tabs["Calendar_Events"], book.tabs["Calendar_Events"].update

    def refused(**_kw):
        raise RuntimeError("quota")
    tab.update = refused
    C.provider(monkeypatch, C.served({"QQA.US": "2026-11-12"}))
    monkeypatch.setattr(sync, "_open_book", lambda: book)
    monkeypatch.setattr(sync, "_PAGE_WAIT_S", 0)
    monkeypatch.setenv("TFB_PLAN_PUBLICATION", "on")
    assert sync.main(["--write"]) == 3 and "asked the provider and left no record" in state(book)      # its workflow stops there: no record step
    tab.update, clock[0] = ok, clock[0] + dt.timedelta(minutes=30)
    assert sync.main(["--write"]) == 0
    record_step(book)
    assert state(book) == "" and tab.values[1][1] == "2026-11-12"


# ----------------------------------------------------------------------------- A5: after ChatGPT's review of 0ee57970
def step(monkeypatch, tmp_path, when, run_id, dates=None, **kw):
    """One run of the calendar with its record step on the workbook of these cases (the reviewer's own bench)."""
    return V.cal(BOOKS[-1], monkeypatch, tmp_path, S.utc(when), run_id, **dict({} if dates is None else {"date": dates}, **kw))


BOOKS = []


@pytest.fixture
def bench(monkeypatch, tmp_path):
    """The day of 10 Nov, one seat: the calendar ran at 05:15 and is on record, the plan was cut at 07:00 and picked QQA."""
    b = V.fresh(monkeypatch, tmp_path)
    BOOKS.append(b)
    assert S.run(b, monkeypatch=monkeypatch) == 0 and S.kinds(b) == S.KEPT_A
    yield b
    BOOKS.pop()


def sealed(b, monkeypatch, tmp_path, store=None, look="11:00", at="11:05"):
    """What the store holds for the two lists after a look of the plan and the receipt's step."""
    store = store or S.T.Store()
    if look:
        assert S.run(b, now=S.utc(look), monkeypatch=monkeypatch) == 0
    assert S.receipt_step(b, store, S.utc(at), tmp_path) == 0
    said = R.decision_of(S.stored(store), "2026-11-10", True)
    return said["sources"]["primary"]["day"] if said else None, store


def of_record(b):
    return pp.read_producer(b.tabs[S.RUN_TAB].values, "calendar_sync"), pp.read_attempt(b.tabs[pp.ATTEMPT_TAB].values)


def test_a5_a_page_that_reads_as_before_has_the_record_of_the_run_that_wrote_it_last(bench, monkeypatch, tmp_path, capsys):
    first, _b = of_record(bench)
    assert step(monkeypatch, tmp_path, "05:15", 2) == 0                       # the same minute, the same answers: the same page to the letter
    second, begun = of_record(bench)
    assert second["page_sha256"] == first["page_sha256"] and second["attempt"] == begun["id"] != first["attempt"]
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1", pp.PROOF: str(tmp_path / "proof2.json")}
    assert pp.main(["--producer", "calendar_sync"], book=bench, env=env, now=S.utc("05:20")) == 0 and of_record(bench)[0] == second and "stays" in capsys.readouterr().out      # the step once more: that run's record is there


def test_a5_a_record_without_any_mark_on_the_workbook_shows_nothing(bench, monkeypatch, tmp_path):
    """Somebody took the tab of the marks away between the run and its record: the record is that run's, and no reader takes it."""
    assert step(monkeypatch, tmp_path, "05:18", 2, rec=False) == 0
    del bench.tabs[pp.ATTEMPT_TAB]
    assert pp.main(["--producer", "calendar_sync"], book=bench, env={"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1", pp.PROOF: str(tmp_path / "proof2.json")}, now=S.utc("05:20")) == 0
    rec = pp.read_producer(bench.tabs[S.RUN_TAB].values, "calendar_sync")
    assert len(rec["attempt"]) == 32 and rec["page_sha256"] == pp.page_sha(bench.tabs["Calendar_Events"].values, "calendar_sync")
    assert "the mark of the calendar's last run is not there" in pp.harvest_fault(rec, rec["page_sha256"], S.utc("07:00"), "Top_10_Investments")


@pytest.mark.parametrize("name", ["a newer run has begun", "the proof names no run", "neither names one"])
def test_a5_a_run_that_is_not_the_last_leaves_no_record(bench, monkeypatch, tmp_path, capsys, name):
    was = of_record(bench)[0]
    assert step(monkeypatch, tmp_path, "05:18", 2, rec=False) == 0
    proof = tmp_path / "proof2.json"
    if name == "a newer run has begun":
        assert step(monkeypatch, tmp_path, "05:19", 3, refuse=True) == 3
    else:
        said = json.loads(proof.read_text())
        said["extra"].pop("attempt")
        proof.write_text(json.dumps(said))
        if name == "neither names one":
            bench.tabs[pp.ATTEMPT_TAB] = Sheet(mark("2026-11-10T05:18:00Z", ""))
    assert pp.main(["--producer", "calendar_sync"], book=bench, env={"TFB_PLAN_PUBLICATION": "on", pp.PROOF: str(proof)}, now=S.utc("05:20")) == 0
    assert pp.read_producer(bench.tabs[S.RUN_TAB].values, "calendar_sync") == was and "no record: another run of the calendar has begun" in capsys.readouterr().out


@pytest.mark.parametrize("name,do,day", [
    ("nothing since", lambda run_: None, "BUY"), ("a run that says the same", lambda run_: run_("09:15", 2) == 0, "BUY"), ("a run that failed", lambda run_: run_("09:15", 2, refuse=True) == 3, "technical"),
    ("one that failed, and one that says the same after it", lambda run_: (run_("09:15", 2, refuse=True), run_("09:45", 3)) == (3, 0), "BUY"),
    ("one that failed, and one that reads a near report", lambda run_: (run_("09:15", 2, refuse=True), run_("09:45", 3, "2026-11-12")) == (3, 0), "NO BUY"),
    ("an answer that is no report", lambda run_: run_("09:15", 2, malformed=True) == 0, "technical"), ("a report beyond the window", lambda run_: run_("09:15", 2, "2026-12-01") == 0, "BUY")])
def test_a5_what_a_run_says_after_the_cut_counts_until_the_seal(bench, monkeypatch, tmp_path, name, do, day):
    """P1-1: "Preserve the cut. Require current publication evidence through the first economic seal of each source"."""
    was = S.record(bench)["cut"]
    assert do(lambda *a, **kw: step(monkeypatch, tmp_path, *a, **kw)) is not False
    got, store = sealed(bench, monkeypatch, tmp_path)
    assert got == day and S.record(bench)["cut"] == was, name
    doc = json.loads(next(r["body"] for r in store.data if r["row_kind"] == "body"))
    assert (doc["evidence"]["calendar_now"]["fault"] != "") is (name == "a run that failed") and doc["evidence"]["calendar_now"]["at"] == "2026-11-10T11:05:00Z"


@pytest.mark.parametrize("when,kw,day", [("11:02", {"dates": "2026-11-12"}, "technical"), ("11:02", {"refuse": True}, "technical"), ("11:02", {}, "BUY")])
def test_a5_a_run_between_the_last_look_and_the_receipt(bench, monkeypatch, tmp_path, when, kw, day):
    """Nobody has withdrawn the pick yet: its near report is on the page, and the plan has not looked since."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    step(monkeypatch, tmp_path, when, 2, **kw)
    got, store = sealed(bench, monkeypatch, tmp_path, look=None)
    assert got == day
    if "dates" in kw:                                                         # the next look withdraws it, and the next receipt says so
        assert sealed(bench, monkeypatch, tmp_path, store, "11:35", "11:40")[0] == "NO BUY"


def test_a5_a_run_that_fails_after_the_seal_changes_nothing(bench, monkeypatch, tmp_path):
    """"An existing valid economic seal remains governed by the existing withdrawal rules"."""
    got, store = sealed(bench, monkeypatch, tmp_path)
    assert got == "BUY" and step(monkeypatch, tmp_path, "12:15", 2, refuse=True) == 3
    assert sealed(bench, monkeypatch, tmp_path, store, "12:30", "12:35")[0] == "BUY" and [r["kind"] for r in store.seals()] == ["rehearsal-primary"]
    assert not R.withdrawals_of(S.stored(store), "2026-11-10", True)


def falls(b, to="40"):
    """The price of QQA goes from 50 to `to` at 11:55; its stop is over 40."""
    return Sheet([S.HEAD] + [[(to if c == "50" and r[0] == "QQA.US" else c.replace("2026-11-10 06:30:00", "2026-11-10 11:55:00") if r[0] == "QQA.US" else c) for c in r] for r in S.SOURCES[1:]])


@pytest.mark.parametrize("what,gone", [
    ("nothing", True), ("the calendar tab is damaged", True), ("the dividend tab is damaged", True), ("the decision of the session before is not read", True), ("the pages of the prices are damaged", False),
    ("a table that is not named", False)])
def test_a5_what_a_stop_is_withdrawn_on(bench, monkeypatch, tmp_path, what, gone):
    """P1-2 of b30e26fd: "Separate the evidence required to authorize a purchase from the evidence required to withdraw an existing purchase"."""
    got, store = sealed(bench, monkeypatch, tmp_path)
    assert got == "BUY"
    bench.tabs["Global_Markets"] = falls(bench)
    if what == "the calendar tab is damaged":
        bench.tabs["Calendar_Events"] = Sheet([list(r) for r in bench.tabs["Calendar_Events"].values] + [["", "2026-12-24", 44, "", "", "", ""]])
    if what == "the dividend tab is damaged":
        bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    if what == "the decision of the session before is not read":
        monkeypatch.setattr(R, "retention_fault", lambda *a: "it could not be read")
    if what == "the pages of the prices are damaged":
        bench.tabs["Global_Markets"].values.append([""] * 3 + ["9"] * 5)
    if what == "a table that is not named":
        monkeypatch.setattr(pp, "tables_fault", lambda t, real=pp.tables_fault: "" if real(t) == "" and "x" in (t or {}) else "not said")
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert S.ledger(bench, "2026-11-10")[0]["Status"] == "INVALIDATED" and [r["kind"] for r in store.seals()] == ["rehearsal-primary"]
    assert list(R.withdrawals_of(S.stored(store), "2026-11-10", True)) == ([("primary", "QQA.US")] if gone else [])


def test_a5_any_other_change_needs_the_plans_own_evidence_whole(bench, monkeypatch, tmp_path):
    """A report that has come near withdraws the pick at the next look; the calendar's run after it fails, and the withdrawal stands. Beside a
    damaged calendar that look says nothing."""
    got, store = sealed(bench, monkeypatch, tmp_path)
    assert got == "BUY" and step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    assert S.run(bench, now=S.utc("11:40"), monkeypatch=monkeypatch) == 0 and S.ledger(bench, "2026-11-10")[0]["Status"] == "INVALIDATED"
    assert step(monkeypatch, tmp_path, "11:45", 3, refuse=True) == 3
    whole = copy.deepcopy(store)
    sealed(bench, monkeypatch, tmp_path, store, None, "11:50")
    assert list(R.withdrawals_of(S.stored(store), "2026-11-10", True)) == [("primary", "QQA.US")]
    monkeypatch.setattr(R, "retention_fault", lambda *a: "it could not be read")
    sealed(bench, monkeypatch, tmp_path, whole, None, "11:50")
    assert not R.withdrawals_of(S.stored(whole), "2026-11-10", True)


@pytest.mark.parametrize("fails", ["the calendar stands", "a run failed after the seal", "a run with a mark and no record, twice"])
def test_a5_a_stop_withdraws_a_sealed_purchase_whatever_the_calendar_does(bench, monkeypatch, tmp_path, fails):
    """The reviewer's finding of b30e26fd: the calendar of a later moment is no evidence for or against a withdrawal by the plan's own chain."""
    got, store = sealed(bench, monkeypatch, tmp_path)
    assert got == "BUY"
    if fails != "the calendar stands":
        assert step(monkeypatch, tmp_path, "11:30", 2, refuse=True) == 3
    if fails.endswith("twice"):
        assert sealed(bench, monkeypatch, tmp_path, store, "11:40", "11:45")[0] == "BUY" and not R.withdrawals_of(S.stored(store), "2026-11-10", True)      # nothing has happened to the name yet
    bench.tabs["Global_Markets"] = falls(bench)
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")             # 50 fell to 40, under its stop
    assert S.ledger(bench, "2026-11-10")[0]["Status"] == "INVALIDATED" and list(R.withdrawals_of(S.stored(store), "2026-11-10", True)) == [("primary", "QQA.US")]
    assert [r["kind"] for r in store.seals()] == ["rehearsal-primary"]


@pytest.mark.parametrize("name,known,day", [
    ("one inside the days", [["2026-11-13", 0.5, "USD"]], "technical"), ("one whose amount nobody knows", [["2026-11-20", None, ""]], "technical"), ("one beyond them", [["2026-11-21", 0.5, "USD"]], "BUY"),
    ("the request failed", None, "technical")])
def test_a5_a_dividend_that_a_later_run_reads(bench, monkeypatch, tmp_path, name, known, day):
    rec, _b = of_record(bench)
    said = rec["harvest"]["dividends"]
    if known is None:
        said["answered"].remove("QQA.US")
        said["unread"]["QQA.US"] = "failed: timeout"
    else:
        said["known"]["QQA.US"] = known
    grid = bench.tabs["Calendar_Events"].values
    bench.tabs[S.RUN_TAB] = Sheet(pp.producer_record("calendar_sync", {"TFB_CALENDAR_ENABLED": "1"}, ROOT, S.utc("09:15"), grid, {"harvest": rec["harvest"], "attempt": rec["attempt"]}))
    assert sealed(bench, monkeypatch, tmp_path)[0] == day, name


def test_a5_a_calendar_that_cannot_be_read_authorizes_nothing(bench, monkeypatch, tmp_path, capsys):
    class Shut(Sheet):
        def get(self, _range):
            raise RuntimeError("500 of a token")
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    whole = dict(bench.tabs)
    for tab in ("Calendar_Events", S.RUN_TAB, pp.ATTEMPT_TAB):
        bench.tabs[tab] = Shut([])
        assert sealed(bench, monkeypatch, tmp_path, look=None)[0] == "technical", tab
        del bench.tabs[tab]
        assert sealed(bench, monkeypatch, tmp_path, look=None)[0] == "technical", tab
        bench.tabs[tab] = whole[tab]
    assert sealed(bench, monkeypatch, tmp_path, look=None)[0] == "BUY" and "token" not in capsys.readouterr().out


def test_a5_the_calendar_is_read_once_more_before_the_seal(bench, monkeypatch, tmp_path, capsys):
    """A run begins while the receipt is written: this one seals nothing, and the next - when that run has published - does."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    store, real, mark_ = S.T.Store(), S.T.Store.add, bench.tabs[pp.ATTEMPT_TAB]

    def add(self, r, job_id):
        if r["row_kind"] == "body" and len(self.data) == 0:
            bench.tabs[pp.ATTEMPT_TAB] = Sheet(mark("2026-11-10T11:05:00Z", OTHER))
        return real(self, r, job_id)
    monkeypatch.setattr(S.T.Store, "add", add)
    assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 0
    assert [r["row_kind"] for r in store.data] == ["body"] and "the main list is not sealed" in (said := capsys.readouterr().out) and "not sealed: the body does not count" in said
    bench.tabs[pp.ATTEMPT_TAB] = mark_
    assert sealed(bench, monkeypatch, tmp_path, store, "11:30", "11:35")[0] == "BUY" and [r["kind"] for r in store.seals()] == ["rehearsal-primary"]


def test_a5_a_seal_that_an_earlier_run_left_is_proved_on_the_calendar_of_that_moment(bench, monkeypatch, tmp_path, capsys):
    """The step stops between the seal and its proof, and then a calendar run fails: the seal has authorized nothing yet, and is not proved."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    store, real, mark_ = S.T.Store(), S.T.Store.add, bench.tabs[pp.ATTEMPT_TAB]

    def add(self, r, job_id):
        if r["row_kind"] == "proof":
            raise RuntimeError("503")
        return real(self, r, job_id)
    with monkeypatch.context() as m:
        m.setattr(S.T.Store, "add", add)
        assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 1
    assert [r["row_kind"] for r in store.data] == ["body", "seal"]
    bench.tabs[pp.ATTEMPT_TAB] = Sheet(mark("2026-11-10T11:10:00Z", OTHER))
    assert sealed(bench, monkeypatch, tmp_path, store, "11:15", "11:20")[0] == "technical"
    assert "rehearsal-primary" not in R.sealed(S.stored(store), "2026-11-10") and [r["kind"] for r in store.data if r["row_kind"] == "proof"] == ["rehearsal-technical"]
    bench.tabs[pp.ATTEMPT_TAB] = mark_
    assert sealed(bench, monkeypatch, tmp_path, store, None, "14:25")[0] == "technical"      # nor by a run whose own evidence of the list is not whole for another reason: the plan's last look is 3 hours old
    assert sealed(bench, monkeypatch, tmp_path, store, "14:26", "14:28")[0] == "BUY" and "rehearsal-primary" in R.sealed(S.stored(store), "2026-11-10")


@pytest.mark.parametrize("kind", ["a seal of its own", "a seal that an earlier run left"])
def test_a5_the_calendar_changes_between_the_receipt_and_its_seal(bench, monkeypatch, tmp_path, kind):
    """Both are looked at once more: the one that is about to be written, and the one that has no proof yet."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    store, real = S.T.Store(), S.T.Store.add
    if kind != "a seal of its own":
        with monkeypatch.context() as m:
            m.setattr(S.T.Store, "add", lambda self, r, job: (_ for _ in ()).throw(RuntimeError("503")) if r["row_kind"] == "proof" else real(self, r, job))
            assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 1
    seen, asked = R.calendar_now, []
    with monkeypatch.context() as m:
        m.setattr(R, "calendar_now", lambda *a: asked.append(1) or (seen(*a) if len(asked) == 1 else {"fault": "a later run", "names": {}}))
        assert S.receipt_step(bench, store, S.utc("11:10"), tmp_path) == 0
    assert len(asked) == 2 and "rehearsal-primary" not in R.sealed(S.stored(store), "2026-11-10")
    assert sealed(bench, monkeypatch, tmp_path, store, None, "11:15")[0] == "BUY"


@pytest.mark.parametrize("name,grid,day", [
    ("as the run left it", None, "BUY"), ("without its columns", [["Symbol", "Amount"]], "technical"), ("gone", False, "technical"),
    ("one name twice, and not alike", [list(pp.TABLES["Dividend_Events"]), ["QQZ.US", "2026-11-12", 2, 1.0, "USD"], ["QQZ.US", "2026-11-13", 3, 1.0, "USD"]], "technical"),
    ("a day of another name", [list(pp.TABLES["Dividend_Events"]), ["QQZ.US", "2026-11-12", 2, 1.0, "USD"]], "BUY"), ("a day of the pick", [list(pp.TABLES["Dividend_Events"]), ["QQA.US", "2026-11-20", 10, 1.0, "USD"]], "technical")])
def test_a5_the_dividend_tab_is_held_again_by_the_rule_of_the_cut(bench, monkeypatch, tmp_path, name, grid, day):
    """P1-3 of b30e26fd: "Use one validation function at both readings, including frozen settings, code and dividend-tab reconciliation"."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    if grid is False:
        del bench.tabs["Dividend_Events"]
    elif grid is not None:
        bench.tabs["Dividend_Events"] = Sheet(grid)
    assert sealed(bench, monkeypatch, tmp_path, look=None)[0] == day, name


def test_a5_one_rule_of_the_dividend_tab():
    """PURE: daily_plan.dividend_tab_fault()."""
    d, today = lambda s_, a=1.0, c="USD": (dt.date.fromisoformat(s_), a, c), dt.date(2026, 11, 10)
    known = [["2026-11-12", 1.0, "usd"], ["2026-12-14", None, ""]]
    for rows, wrote, whole in (([d("2026-11-12")], True, True), ([], True, False), ([], False, True), ([d("2026-12-14", None, "")], True, True), ([d("2026-11-12", 1.1)], True, False), ([d("2026-11-12", c="EUR")], False, False),
                               ([d("2026-11-09")], False, True), ([d("2026-11-09")], True, False), ([d("2026-11-10")], False, False), ([(None, 1.0, "USD")], False, False), ([d("2026-11-12"), d("2026-11-13")], True, False)):
        assert (dp.dividend_tab_fault(rows, known, wrote, today) == "") is whole, (rows, wrote)
    assert dp.dividend_tab_fault([], [["2026-12-14", None, ""]], True, today) == dp.dividend_tab_fault([], [], True, today) == ""


def test_a5_the_last_look_asks_a_frozen_registry_too(tmp_path, monkeypatch):
    """The reviewer's case of b30e26fd: the calendar that was published between the body and the seal ran with other settings than the registry's."""
    root, day1 = S.T.frozen_root(tmp_path), dt.date(2027, 1, 4)
    reg = R.registry_stamp(root)
    own = {"fault": "", "names": {"QQA.US": ""}, "producer": S.T.EVIDENCE["calendar"]["producer"]}
    other = dict(own, producer=dict(own["producer"], settings={"TFB_CALENDAR_ENABLED": "0"}))
    assert R.since_faults(own, [], reg) == [] and R.since_faults(other, [], reg) == ["calendar_sync ran with other settings or code than the registry's"] and R.since_faults(other, [], {}) == []
    seen, real = [], R.since_faults
    monkeypatch.setattr(R, "since_faults", lambda *a: seen.append(a[2]) or real(*a))
    R.build(S.T.bound(cut=S.T.ofr()), day1, S.T.NOW, S.T.ENV, root, since=own)
    assert seen and seen[0].get("status") == "frozen"


def test_a5_only_the_main_list_waits_for_the_calendar():
    """PURE: what the receipt makes of calendar_now()."""
    rows = [{"Symbol": "QQA.US", "Kind": "PICK", "Status": "OPEN"}, {"Symbol": "QQB.US", "Kind": "PICK", "Status": "INVALIDATED"}, {"Symbol": "QQC.US", "Kind": "PICK", "Status": "EXECUTED"}]
    said = lambda fault="", **names: {"fault": fault, "names": {s + ".US": w for s, w in names.items()}}  # noqa: E731
    assert R.since_faults(None, rows, {}) == R.since_faults(said(), rows, {}) == R.since_faults(said(QQA="", QQB="near", QQC="near"), rows, {}) == []
    assert "near" in R.since_faults(said(QQA="near"), rows, {})[0] and "left no record" in R.since_faults(said("left no record", QQA=""), rows, {})[0] and R.since_faults({}, rows, {})


def test_a5_a_pick_of_the_rebound_list_is_held_to_its_own_rule(bench):
    made = copy.deepcopy(S.record(bench)["cut"])
    head = made["original"]["header"]
    row = dict(zip(head, made["original"]["rows"][0]))
    made["original"]["rows"].append([dict(row, Symbol="FALA.US", Labels="SECOND SOURCE · rebound list").get(c, "") for c in head])
    assert [R.source_of(x["Labels"]) for x in pp.originals(made) if x["Kind"] == "PICK"] == ["primary", "rebound_list"]
    assert dp.calendar_since(made, bench.tabs["Calendar_Events"].values, bench.tabs["Dividend_Events"].values, *of_record(bench), S.utc("11:00"))["names"] == {"QQA.US": ""}


def test_a5_under_a_frozen_registry_the_later_run_is_the_registrys_own(tmp_path):
    """A calendar that other settings or other code made after the cut authorizes nothing either."""
    root, day1 = S.T.frozen_root(tmp_path), dt.date(2027, 1, 4)
    for change, day in (({}, "BUY"), ({"settings": {"TFB_CALENDAR_ENABLED": "0"}}, "technical"), ({"files": {}}, "technical")):
        since = {"fault": "", "names": {"QQA.US": ""}, "producer": dict(S.T.EVIDENCE["calendar"]["producer"], **change)}
        assert R.build(S.T.bound(cut=S.T.ofr()), day1, S.T.NOW, S.T.ENV, root, since=since)["sources"]["primary"]["day"] == day, change

# ----------------------------------------------------------------------------- A6: the review of eaf15b1a: two things at once, and one run after the other
DAY6 = "2026-11-10"
KEY = ("primary", "QQA.US")


def standing(store):
    """Is the purchase of QQA one of record now: decided by a seal that is proved, and not withdrawn?"""
    rows = S.stored(store)
    doc = R.decision_of(rows, DAY6, True)
    return bool(doc and doc["sources"]["primary"]["bought"] and KEY not in R.withdrawals_of(rows, DAY6, True))


@pytest.mark.parametrize("whose", ["this run's own seal", "a seal that an earlier run left"])
@pytest.mark.parametrize("at", ["before anything", "body", "seal", "seal of the other list", "proof"])
def test_a6_no_first_authority_against_a_known_attempt(bench, monkeypatch, tmp_path, whose, at):
    """A run of the calendar begins at every place of the order: up to the proof the purchase is not one of record, after it the seal stands."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    store, real, mark_ = S.T.Store(), S.T.Store.add, bench.tabs[pp.ATTEMPT_TAB]
    if whose != "this run's own seal":
        with monkeypatch.context() as m:
            m.setattr(S.T.Store, "add", lambda self, r, job: (_ for _ in ()).throw(RuntimeError("503")) if r["row_kind"] == "proof" else real(self, r, job))
            assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 1
        if at in ("body", "seal", "seal of the other list"):
            return                                                            # it writes none of the three
    begins = lambda: bench.tabs.update({pp.ATTEMPT_TAB: Sheet(mark("2026-11-10T11:06:00Z", OTHER))})  # noqa: E731
    if at == "before anything":
        begins()
    if at == "seal of the other list":
        build = R.build
        monkeypatch.setattr(R, "build", lambda *a, **k: (lambda d: dict(d, sources=dict(d["sources"], rebound_list={"decisions": [], "bought": 0, "faults": [], "day": "NO BUY"})))(build(*a, **k)))

    def add(self, r, job):
        done = real(self, r, job)
        if (r["row_kind"], r["kind"]) in {"body": [("body", "rehearsal-economic")], "seal": [("seal", "rehearsal-primary")], "seal of the other list": [("seal", "rehearsal-rebound_list")],
                                          "proof": [("proof", "rehearsal-primary")]}.get(at, []):
            begins()
        return done
    with monkeypatch.context() as m:
        m.setattr(S.T.Store, "add", add)
        assert S.receipt_step(bench, store, S.utc("11:07"), tmp_path) == 0
    assert standing(store) is (at == "proof")
    if at == "seal of the other list":                                        # that list has a decision of its own all the same
        assert R.decision_of(S.stored(store), DAY6, True)["sources"]["rebound_list"]["day"] == "NO BUY"
        return
    bench.tabs[pp.ATTEMPT_TAB] = mark_
    assert sealed(bench, monkeypatch, tmp_path, store, None, "11:20")[0] == "BUY" and standing(store) and len([1 for r in store.seals() if r["kind"] == "rehearsal-primary"]) == 1


def test_a6_the_open_comes_while_the_calendar_is_read(bench, monkeypatch, tmp_path):
    """The last look at the calendar takes time (a quota's wait): a seal that is read back after the open is not proved."""
    assert S.run(bench, now=S.utc("14:20"), monkeypatch=monkeypatch) == 0
    store, seen, asked = S.T.Store(), R.calendar_now, []

    def slow(*a):
        asked.append(1)
        if len(asked) == 3:
            store.now = S.utc("14:31")
        return seen(*a)
    monkeypatch.setattr(R, "calendar_now", slow)
    assert S.receipt_step(bench, store, S.utc("14:25"), tmp_path) == 0
    assert len(asked) == 3 and store.kinds() == ["body", "seal"] and not standing(store)


PICKS = [S.T.row(), S.T.row("QQB.US", Rank=2), S.T.row("QQP.US", "PIPELINE", "")]


def other(n, **kw):
    return [dict(r, **kw) if m == n else r for m, r in enumerate(PICKS)]


@pytest.mark.parametrize("name,then,now,proved", [
    ("the same", PICKS, PICKS, True), ("another cut, whose name of the pipeline waits for something else", PICKS, other(2, **{"Waiting For": "the sector limit"}), False), ("a word of its status", PICKS, other(0, **{"Status Reason": "inside the zone"}), True),
    ("one of two waits", PICKS, other(1, Status="WAIT"), False), ("one of two is withdrawn", PICKS, other(1, Status="INVALIDATED"), False), ("one of two was bought", PICKS, other(1, Status="EXECUTED"), False),
    ("the one that waited is open", other(1, Status="WAIT"), PICKS, False), ("the one that waited is withdrawn", other(1, Status="WAIT"), other(1, Status="INVALIDATED"), False), ("it waits still", other(1, Status="WAIT"), other(1, Status="WAIT"), True),
    ("nothing was to be bought, and now it is", [dict(r, Status="INVALIDATED") if r["Kind"] == "PICK" else r for r in PICKS], PICKS, False), ("other shares", PICKS, other(0, Qty=19), False), ("another stop", PICKS, other(0, Stop=45.0), False)])
def test_a6_a_seal_without_a_proof_needs_a_run_that_stands_by_its_picks(name, then, now, proved):
    """"The current receipt must authorize the same purchases and tickets." """
    T, day = S.T, "2027-01-04"
    whole = {R.canonical([{k: v for k, v in r.items() if k not in pp.MUTABLE} for r in rows]) for rows in (then, now)}
    first, second = T.receipt(T.run(then)), T.gone(now, was=then) if len(whole) == 1 else T.receipt(T.run(now))      # the plan's next look at the same cut, or a day that was cut in another way
    assert first["sources"]["primary"]["day"] in R.WHOLE_DAYS and second["sources"]["primary"]["day"] in R.WHOLE_DAYS, second["sources"]["primary"]["faults"]
    store = T.Store(cut=(7, "before"))
    with pytest.raises(ConnectionError):
        R.record(store, first, "1")
    store.cut = None
    word = R.record(store, second, "2")
    assert ("rehearsal-primary" in R.sealed(store.data, day)) is proved, word
    said = R.decision_of(store.data, day, True)                               # another cut proves nothing of the first one, of neither list
    assert (said is None) is (len(whole) == 2) and (said is None or said["sources"]["primary"]["day"] == (first["sources"]["primary"]["day"] if proved else "technical"))
    assert "primary" in R.proved_of(store.data, day, True)["sources"] or not proved
    R.record(store, first, "3")                                               # a run that stands by them again
    end = R.decision_of(store.data, day, True)["sources"]["primary"]
    assert end == json.loads(R.canonical(first))["sources"]["primary"] and len(store.seals()) == 2


@pytest.mark.parametrize("why,first,second,say", [
    ("the calendar has changed before its seal", (["a run"],), (["a run"],), "not sealed"), ("the calendar has changed before its proof", (["a run"],), ([], ["a run"]), "not proved"),
    ("an earlier seal names other picks", ([], ["a run"]), ([],), "not proved")])
def test_a6_a_main_list_that_is_held_back_keeps_no_withdrawal_of_the_other_waiting(why, first, second, say):
    T, day = S.T, "2027-01-04"
    two = [T.row(), T.row("QQB.US", Rank=901, labels="SECOND SOURCE - the rebound list of 2027-01-03, place 1")]
    turn = lambda said: (lambda left=list(said): left.pop(0))  # noqa: E731 - what the calendar has against the main list, look by look
    store = T.Store()
    assert R.record(store, T.receipt(T.run(two)), "1", turn(first)) == "sealed" and set(R.sealed(store.data, day)) == {"rehearsal-rebound_list"}
    now = [dict(r, Status="INVALIDATED") if r["Symbol"] == "QQB.US" or why.startswith("an earlier") else r for r in two]
    assert R.record(store, T.gone(now), "2", turn(second)).startswith(say) and list(R.withdrawals_of(store.data, day, True)) == [("rebound_list", "QQB.US")], why
    assert "rehearsal-primary" not in R.sealed(store.data, day)


def test_a6_a_seal_whose_body_is_gone_is_no_seal_to_stand_by():
    T = S.T
    store = T.Store(cut=(7, "before"))
    with pytest.raises(ConnectionError):
        R.record(store, T.receipt(), "1")
    store.cut, store.data = None, [r for r in store.data if r["row_kind"] != "body"]
    R.record(store, T.receipt(T.run(PICKS)), "2")
    assert "rehearsal-primary" not in R.sealed(store.data, "2027-01-04")


# a price against the stop of the ticket, whatever the plan names first
TICKET = {"Plan Date": DAY6, "Symbol": "QQA.US", "Ccy": "USD", "Stop": "46.0", "Zone Low": "48.5", "Zone High": "50.5", "Labels": ""}
LOWER = "ex-dividend on the plan's session: levels set on 50.00 less the 3.00 dividend"


@pytest.mark.parametrize("name,ticket,price,quote,used,limit,want", [
    ("under it", {}, 45.0, "11:55", "12:00", 96, True), ("at it", {}, "46", "11:55", "12:00", 96, True), ("a cent over it", {}, 46.01, "11:55", "12:00", 96, False),
    ("no price", {}, None, "11:55", "12:00", 96, False), ("nought", {}, 0, "11:55", "12:00", 96, False), ("no time", {}, 45.0, None, "12:00", 96, False), ("a time after the look", {}, 45.0, "12:01", "12:00", 96, False),
    ("too old", {}, 45.0, "05:59", "12:00", 6, False), ("as old as it may be", {}, 45.0, "06:00", "12:00", 6, True), ("a plan without a limit of age", {}, 45.0, "05:59", "12:00", 0, True), ("a cut that says no limit", {}, 45.0, "05:59", "12:00", None, True),
    ("a ticket without a stop", {"Stop": ""}, 45.0, "11:55", "12:00", 96, False), ("a price that still carries the dividend", {"Labels": LOWER}, 48.9, "11:55", "12:00", 96, True), ("and is over the stop without it", {"Labels": LOWER}, 49.1, "11:55", "12:00", 96, False),
    ("a price from after the open carries it no more", {"Labels": LOWER}, 48.9, "14:31", "14:40", 96, False)])
def test_a6_one_rule_of_the_stop(name, ticket, price, quote, used, limit, want):
    """The rule is the status rule of the plan itself: on the same price refresh_status() says INVALIDATED, and names the stop."""
    row = dict(TICKET, **ticket)
    at = lambda t: S.utc(t) if t else None  # noqa: E731
    assert dp.stop_crossed(row, price, at(quote), at(used), limit) is want, name
    if want and limit:
        d = dict(row, Kind="PICK", Status="OPEN", Qty="20", **{"Cut Quality": "VERIFIED", "Status Reason": "", "Last Price": "", "Status At (Riyadh)": ""})
        dp.refresh_status([d], {"QQA.US": {"price": float(price), "quote_at": at(quote)}}, {}, {}, dt.date(2026, 11, 10), 7, "x", now=at(used), max_age_h=limit, need_time=True, ticket=True)
        assert d["Status"] == "INVALIDATED" and " is at or below the stop " in d["Status Reason"]


@pytest.mark.parametrize("name,first,then,gone", [
    ("the report first, the stop an hour later", "50", "40", True), ("the report first, and the price holds", "50", "49", False), ("both at once", "40", "40", True), ("both at once, and the price comes back", "40", "50", True)])
def test_a6_a_pick_that_was_turned_away_for_another_reason_crosses_its_stop(bench, monkeypatch, tmp_path, name, first, then, gone):
    """With a dividend tab that is damaged from the start nothing but the stop withdraws a purchase of record: also where the report came first,
    and the row's word stays "earnings in 2 day(s)" whatever its price does afterwards."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    assert step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    for price, look, at in ((first, "12:00", "12:05"), (then, "12:30", "12:35")):
        bench.tabs["Global_Markets"] = falls(bench, price)
        sealed(bench, monkeypatch, tmp_path, store, look, at)
        assert S.ledger(bench, DAY6)[0]["Status Reason"].startswith("earnings in ")
    assert (not standing(store)) is gone, name
    if gone:
        said = json.loads(next(r["body"] for r in store.data if r["row_kind"] == "withdrawal"))["evidence"]
        assert said["crossed_its_stop"][:1] == [{"at": said["crossed_its_stop"][0]["used_at"], "price": 40.0, "quote_at": "2026-11-10T11:55:00Z", "used_at": said["crossed_its_stop"][0]["used_at"], "stop": "46.0"}] and float(S.ledger(bench, DAY6)[0]["Stop"]) == 46.0 and "earnings" in said["transitions"][-1]["why"]


def test_a6_the_words_of_a_status_withdraw_nothing(bench, monkeypatch, tmp_path):
    """The words say the stop and the price does not: beside damaged evidence the price decides."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    first = R._bodies(S.stored(store), DAY6)
    doc = next(iter(first.values()))[0]
    bench.tabs["Global_Markets"] = falls(bench)
    bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    late = S.T.Store()
    sealed(bench, monkeypatch, tmp_path, late, "12:00", "12:05")
    then = json.loads(late.data[0]["body"])
    assert then["sources"]["primary"]["withdraws_on"] == "a stop" and R.withdrawn_since(doc, then, "primary", S.utc("12:05")) == ["QQA.US"]
    pub = then["evidence"]["publication"]
    for price, quote, want in ((40.0, "2026-11-10T11:55:00Z", ["QQA.US"]), (50.0, "2026-11-10T11:55:00Z", []), (40.0, None, []), (40.0, "2026-11-10T12:00:01Z", []), (40.0, "2026-11-05T11:55:00Z", [])):
        for x in (pub["transitions"][-1], pub["status"]["names"]["QQA.US"], *pub["crossings"]):
            x.update(price=price, quote_at=quote)
        assert " is at or below the stop " in pub["transitions"][-1]["why"] and R.withdrawn_since(doc, then, "primary", S.utc("12:05")) == want, (price, quote)


def test_a6_the_dividend_tab_is_read_by_security_after_the_cut(bench):
    """The page's spelling and the tab's are two: the row is one of the pick all the same, and a neighbour's name is none."""
    made, page, rec = copy.deepcopy(S.record(bench)["cut"]), copy.deepcopy(bench.tabs["Calendar_Events"].values), of_record(bench)
    head = made["original"]["header"]
    n = head.index("Symbol")
    made["original"]["rows"][0][n] = "QQK-B.US"
    page[1][0] = "QQK-B.US"
    producer = copy.deepcopy(rec[0])
    producer["harvest"]["dividends"].update(answered=["QQK-B.US"], known={})
    made["considered"]["primary"]["QQK-B.US"] = dict(made["considered"]["primary"]["QQA.US"])
    producer["page_sha256"] = pp.page_sha(page, "calendar_sync")
    for name, agrees in (("QQK.B", False), ("QQK-B", False), ("QQK.B.US", False), ("QQKB.US", True), ("QQK-A.US", True)):
        div = [list(pp.TABLES["Dividend_Events"]), [name, "2026-11-12", 2, 8.0, "USD"]]
        said = dp.calendar_since(made, page, div, producer, rec[1], S.utc("11:00"))
        assert said["fault"] == "" and (said["names"]["QQK-B.US"] == "") is agrees and (agrees or "do not agree" in said["names"]["QQK-B.US"]), (name, said["names"])


@pytest.mark.parametrize("seed", range(24))
def test_a6_no_order_of_events_gives_a_purchase_that_nobody_stands_by(bench, monkeypatch, tmp_path, seed):
    """Six steps at random - the price, a run of the calendar that begins and ends at any write, a store that fails at any write: whenever the main
    list gets its first proof the plan's row is OPEN and no known run of the calendar is outstanding, and once its price has crossed its
    stop at a look whose own evidence is whole it is not one of record."""
    rnd = random.Random(seed)
    store, real, whole = S.T.Store(), S.T.Store.add, bench.tabs[pp.ATTEMPT_TAB]
    minute, outstanding, crossed = 11 * 60, [False], False
    clock = lambda m: "%02d:%02d" % (m // 60, m % 60)  # noqa: E731
    for _turn in range(6):
        price = rnd.choice(["50", "50", "50", "55", "40"]) if not crossed else "50"
        page = falls(bench, price)
        bench.tabs["Global_Markets"] = Sheet([[c.replace("2026-11-10 11:55:00", "2026-11-10 %s:00" % clock(minute - 1)) for c in r] for r in page.values])
        assert S.run(bench, now=S.utc(clock(minute)), monkeypatch=monkeypatch) == 0
        begins, ends, fails = rnd.choice([None, None, "body", "seal", "proof"]), rnd.random() < 0.6, rnd.choice([None, None, "body", "seal", "proof", "withdrawal", "withdrawal_proof"])

        def add(self, r, job):
            if r["row_kind"] == "proof" and r["kind"] == "rehearsal-primary":
                assert not outstanding[0] and S.ledger(bench, DAY6)[0]["Status"] == "OPEN", (seed, "a first proof without its evidence")
            if r["row_kind"] == fails and rnd.random() < 0.5:
                raise RuntimeError("503")
            done = real(self, r, job)
            if r["row_kind"] == begins:
                bench.tabs[pp.ATTEMPT_TAB], outstanding[0] = Sheet(mark("2026-11-10T%s:00Z" % clock(minute), OTHER)), True
            if r["row_kind"] == fails:
                raise RuntimeError("no answer")
            return done
        with monkeypatch.context() as m:
            m.setattr(S.T.Store, "add", add)
            S.receipt_step(bench, store, S.utc(clock(minute + 4)), tmp_path)
        crossed = crossed or price == "40"
        if ends:
            bench.tabs[pp.ATTEMPT_TAB], outstanding[0] = whole, False
        minute += 30
    assert S.receipt_step(bench, store, S.utc("14:05"), tmp_path) == 0
    if crossed:
        assert not standing(store), seed
    assert len({r["receipt_id"] for r in store.seals() if r["kind"] == "rehearsal-primary"}) <= 1

# ----------------------------------------------------------------------------- A7: the review of ef43203f: what is proved is what was read, and a crossing is kept
def proofs(store, kind="rehearsal-primary"):
    return [r for r in store.data if r["row_kind"] == "proof" and r["kind"] == kind]


@pytest.mark.parametrize("which", ["primary", "rebound_list"])
@pytest.mark.parametrize("change,proved", [({}, True), ({"Status": "WAIT"}, False), ({"Qty": 19}, False), ({"Stop": 45.0}, False), ({"Status Reason": "inside the zone"}, True)])
def test_a7_a_seal_that_lands_late_is_held_to_the_run_that_would_prove_it(monkeypatch, which, change, proved):
    """The first run's seal is written while the second one works: its name is taken, and the second run reads a seal that is not its own. A run
    that stands by the same picks proves it, later too; the other list goes its own way."""
    T, day, key = S.T, "2027-01-04", "rehearsal-" + which
    two = [T.row(), T.row("QQB.US", Rank=901, labels="SECOND SOURCE - the rebound list of 2027-01-03, place 1")]
    store = T.Store(cut=(4 if which == "primary" else 5, "after"))
    with pytest.raises(ConnectionError):
        R.record(store, T.receipt(T.run(two)), "1")
    store.cut, late = None, store.data.pop()
    assert (late["kind"], late["row_kind"]) == (key, "seal")
    real, came = store.add, []

    def add(row, job):
        if row["row_kind"] == "seal" and row["kind"] == key and not came:
            store.data.append(late)
            came.append(1)
        return real(row, job)
    monkeypatch.setattr(store, "add", add)
    now = [dict(r, **change) if (r["Symbol"] == "QQA.US") == (which == "primary") else r for r in two]
    same = "Qty" not in change and "Stop" not in change                       # the plan's next look at the same cut, or a day that was cut in another way
    R.record(store, T.gone(now, was=two) if change and same else T.receipt(T.run(now)), "2", lambda: [])
    beside = "rehearsal-" + ("rebound_list" if which == "primary" else "primary")
    left = R.seal_of(store.data, beside)["run_id"] == "1" and not same        # the other list's seal is of the first run too, and of another cut
    assert came and bool(proofs(store, key)) is proved and len(proofs(store, beside)) == (0 if left else 1)
    R.record(store, T.receipt(T.run(two)), "3", lambda: [])                   # one that stands by the first run's picks
    end = R.decision_of(store.data, day, True)
    assert end["sources"][which] == json.loads(R.canonical(T.receipt(T.run(two))))["sources"][which] and len(store.seals()) == 2


@pytest.mark.parametrize("still", [True, False])
@pytest.mark.parametrize("gone", ["seal", "body", "body, torn"])
def test_a7_a_proof_names_the_reading_that_held_what_it_proves(monkeypatch, still, gone):
    """The last reading comes back without a row, or with a body that is not whole: nothing is proved on it, and the next run's reading proves the
    same seal."""
    store, hidden, sealed_ = S.T.Store(), [], []
    rows, add = store.rows, store.add
    monkeypatch.setattr(store, "add", lambda r, job: (add(r, job), sealed_.append(r["kind"]) if r["row_kind"] == "seal" else None)[0])

    def read(day):
        got, now, job = rows(day)
        if len(sealed_) == 2 and len(hidden) < (2 if still else 1):           # the reading after the seals, and the one after the calendar
            hidden.append(job)
            if still and len(hidden) == 1:
                return got, now, job
            got = [dict(r, body=r["body"][:-1]) if r["row_kind"] == "body" and gone == "body, torn" else r for r in got if r["row_kind"] != gone]
        return got, now, job
    monkeypatch.setattr(store, "rows", read)
    with pytest.raises(RuntimeError, match="was not read back|does not hold"):
        R.record(store, S.T.receipt(), "1", (lambda: []) if still else None)
    assert not [r for r in store.data if r["row_kind"] == "proof"]
    assert R.record(store, S.T.receipt(), "2", (lambda: []) if still else None) == "sealed"
    assert not {json.loads(r["body"])["job"] for r in store.data if r["row_kind"] == "proof"} & set(hidden[-1:])


def turned_away(bench, monkeypatch, tmp_path):
    """A purchase of record that a near report has turned away since, beside a dividend tab that is damaged: only its stop withdraws it."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    assert standing(store) and step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    return store


def prices(bench, price, at, torn=False):
    page = [[c.replace("2026-11-10 11:55:00", "2026-11-10 %s:00" % at) for c in r] for r in falls(bench, price).values]
    bench.tabs["Global_Markets"] = Sheet(page + ([[""] * 3 + ["9"] * 5] if torn else []))


@pytest.mark.parametrize("name,looks,gone", [
    ("a crossing that no receipt saw", [("40", 0, 0), ("50", 0, 1)], True), ("and the look after it on damaged prices", [("40", 0, 0), ("50", 1, 1)], True), ("a crossing on damaged prices alone", [("40", 1, 0), ("50", 0, 1)], False),
    ("the first on damaged prices, the second on whole ones", [("40", 1, 0), ("40", 0, 0), ("50", 0, 1)], True), ("none", [("50", 0, 0), ("49", 0, 1)], False), ("three looks ago", [("40", 0, 0), ("50", 0, 0), ("50", 0, 0), ("50", 0, 1)], True), ("twice", [("40", 0, 0), ("40", 0, 0), ("50", 0, 1)], True)])
def test_a7_a_crossing_is_kept_until_the_withdrawal_is_proved(bench, monkeypatch, tmp_path, name, looks, gone):
    """P1-3 of ef43203f: "Preserve the first qualifying crossing ... A subsequent price recovery must not erase it"."""
    store, minute = turned_away(bench, monkeypatch, tmp_path), 12 * 60
    clock = lambda m: "%02d:%02d" % (m // 60, m % 60)  # noqa: E731
    for price, torn, receipt in [("50", 0, 1), *looks]:
        prices(bench, price, clock(minute - 5), torn)
        assert S.run(bench, now=S.utc(clock(minute)), monkeypatch=monkeypatch) == 0
        if receipt:
            S.receipt_step(bench, store, S.utc(clock(minute + 5)), tmp_path)
        minute += 20
    assert (not standing(store)) is gone, name
    kept = S.record(bench).get("crossings") or []
    first = next(((n, p) for n, (p, torn, _r) in enumerate(looks) if p == "40" and not torn), None)
    assert [(c["symbol"], c["price"], c["at"][11:16]) for c in kept] == ([("QQA.US", 40.0, clock(12 * 60 + 20 * (first[0] + 1)))] if first else [])      # the first one on whole prices, once
    if gone:
        said = json.loads(next(r["body"] for r in store.data if r["row_kind"] == "withdrawal"))["evidence"]["crossed_its_stop"]
        assert said[0]["price"] == 40.0 and said[0]["stop"] == "46.0" and said[0]["at"] == kept[0]["at"] and said[0]["quote_at"] < said[0]["used_at"]


def test_a7_what_else_a_later_look_says_keeps_no_crossing_back(monkeypatch):
    """A pick beside it without a verdict, a call without a time or of a later one, a look of hours ago: each keeps the list from authorizing, and none
    from withdrawing what has crossed its stop."""
    T, two = S.T, [S.T.row(), S.T.row("QQB.US", Rank=2)]
    first = T.receipt(T.run(two))
    assert first["sources"]["primary"]["bought"] == 2
    gone = [dict(two[0], Status="INVALIDATED"), two[1]]
    late = lambda rows=gone, **kw: T.receipt(T.run(rows, pub=T.later(rows, was=two, **kw)))  # noqa: E731
    assert R.withdrawn_since(first, late(), "primary", T.OPENS) == ["QQA.US"]
    check = late([gone[0], dict(two[1], Status="CHECK")])
    assert check["sources"]["primary"]["withdraws_on"] == "a stop" and "a pick has no verdict (CHECK)" in check["sources"]["primary"]["faults"] and R.withdrawn_since(first, check, "primary", T.OPENS) == ["QQA.US"]
    for change, want in ((dict(price=45.0), ["QQA.US"]), (dict(price=50.0), []), (dict(price=45.0, quote_at=None), [])):
        pub = T.pp.read(T.later([gone[0], dict(two[1], Status="CHECK")], was=two))
        pub["transitions"][-2].update(change)
        pub["status"]["names"]["QQA.US"].update(price=50.0)
        assert pub["transitions"][-2]["symbol"] == "QQA.US"
        then = T.receipt(T.run([gone[0], dict(two[1], Status="CHECK")], pub=T.pp.cells(pub)))
        assert R.withdrawn_since(first, then, "primary", T.OPENS) == want, change
    pub = T.pp.read(T.later(gone, was=two))
    pub["transitions"][-1].update(price=50.0)
    pub["status"]["names"]["QQA.US"].update(price=50.0)
    kept = {"row": 1, "symbol": "QQB.US", "at": pub["status"]["at"], "used_at": pub["status"].get("used_at") or pub["status"]["at"], "price": 45.0, "quote_at": "2027-01-04T12:45:00Z"}
    for c, want in ((kept, []), (dict(kept, row=0), []), (dict(kept, symbol="QQA.US"), []), (dict(kept, row=0, symbol="QQA.US"), ["QQA.US"])):      # a crossing is of its own row and name
        then = T.receipt(T.run(gone, pub=T.pp.cells(dict(pub, crossings=[c]))))
        then["sources"]["primary"]["withdraws_on"] = "a stop"
        assert R.withdrawn_since(first, then, "primary", T.OPENS) == want, c
    monkeypatch.setitem(R.PAGE_MAX_H, "Daily_Plan", 0.1)
    old = late()
    assert old["sources"]["primary"]["day"] == "technical" and any("last looked at more than" in f for f in old["sources"]["primary"]["faults"]) and R.withdrawn_since(first, old, "primary", T.OPENS) == ["QQA.US"]


def test_a7_a_withdrawal_that_was_written_is_proved_by_any_later_run():
    """And by nobody else's word: a row of another receipt, of a name that was not to be bought, or one that does not say what it was written with."""
    T, day = S.T, "2027-01-04"
    store = T.Store()
    R.record(store, T.receipt(), "1")
    n = len(store.data)
    real = store.add
    store.add = lambda r, job: (_ for _ in ()).throw(RuntimeError("503")) if r["row_kind"] == "withdrawal_proof" else real(r, job)
    with pytest.raises(RuntimeError):
        R.record(store, T.gone(), "2")
    store.add = real
    assert [r["row_kind"] for r in store.data[n:]] == ["withdrawal"] and not R.withdrawals_of(store.data, day, True)
    row = store.data[-1]
    said = json.loads(row["body"])
    for bad in (dict(row, body=row["body"] + " "), dict(row, receipt_id="another"), *(dict(row, body=b, sha256=R.digest(b)) for b in (R.canonical(dict(said, symbol="QQP.US")), R.canonical(dict(said, receipt_id="another")), R.canonical(dict(said, source="rebound_list")))),
                dict(row, written_at=row["written_at"] - dt.timedelta(days=1))):
        store.data[-1] = bad
        assert R.unproved(store.data, day, "rehearsal-primary", R.sealed(store.data, day)["rehearsal-primary"], set()) == []
    store.data[-1] = row
    assert R.record(store, T.receipt(), "3") == "already sealed: 1 purchase(s) withdrawn since"      # a run that reads the pick as it was sealed
    assert list(R.withdrawals_of(store.data, day, True)) == [KEY] and R.record(store, T.gone(), "4") == "already sealed: nothing written"


def test_a7_a_withdrawal_is_proved_by_a_reading_that_held_it_whole(monkeypatch):
    T, day, store = S.T, "2027-01-04", S.T.Store()
    R.record(store, T.receipt(), "1")
    rows, torn = store.rows, []

    def read(what):
        got, now, job = rows(what)
        if any(r["row_kind"] == "withdrawal" for r in got) and not torn:
            torn.append(job)
            got = [dict(r, body=r["body"][:-1]) if r["row_kind"] == "withdrawal" else r for r in got]
        return got, now, job
    monkeypatch.setattr(store, "rows", read)
    with pytest.raises(RuntimeError, match="a withdrawal was not read back"):
        R.record(store, T.gone(), "2")
    assert "withdrawal_proof" not in store.kinds() and "1 purchase(s)" in R.record(store, T.gone(), "3")
    said = [json.loads(r["body"])["job"] for r in store.data if r["row_kind"] == "withdrawal_proof"]
    assert list(R.withdrawals_of(store.data, day, True)) == [KEY] and len(said) == 1 and said[0] not in torn


@pytest.mark.parametrize("seed", range(30))
def test_a7_no_order_of_looks_and_receipts_loses_a_crossing(bench, monkeypatch, tmp_path, seed):
    """Six looks at random after the report has turned the pick away - the price under or over its stop, prices that are damaged, receipts that are
    skipped or that fail at any write: at the end the purchase is withdrawn when, and only when, one look on whole prices showed it under its stop."""
    rnd, store, minute, crossed = random.Random(seed), turned_away(bench, monkeypatch, tmp_path), 12 * 60, False
    clock = lambda m: "%02d:%02d" % (m // 60, m % 60)  # noqa: E731
    real = S.T.Store.add
    for _look in range(6):
        price, torn = rnd.choice(["50", "50", "50", "40"]), rnd.random() < 0.3
        prices(bench, price, clock(minute - 5), torn)
        assert S.run(bench, now=S.utc(clock(minute)), monkeypatch=monkeypatch) == 0
        crossed = crossed or (price == "40" and not torn)
        fails = rnd.choice(["skipped", None, "withdrawal", "withdrawal_proof"])
        after = rnd.random() < 0.5

        def add(self, r, job):
            if r["row_kind"] == fails and not after:
                raise RuntimeError("503")
            done = real(self, r, job)
            if r["row_kind"] == fails:
                raise RuntimeError("no answer")
            return done
        if fails != "skipped":
            with monkeypatch.context() as m:
                m.setattr(S.T.Store, "add", add)
                S.receipt_step(bench, store, S.utc(clock(minute + 3)), tmp_path)
        assert standing(store) or crossed, (seed, "withdrawn on nothing")
        minute += 18
    assert S.receipt_step(bench, store, S.utc(clock(minute)), tmp_path) == 0
    assert standing(store) is not crossed, seed


# ----------------------------------------------------------------------------- A8: a pending seal is proved from the history that it was written on
def tab(b):
    return pp.read(b.tabs[pp.TAB].values)


def leaves(x, at=()):
    """Every end of a record, by its way in."""
    if isinstance(x, (dict, list)) and x:
        for k, v in x.items() if isinstance(x, dict) else enumerate(x):
            yield from leaves(v, (*at, k))
    else:
        yield at


def with_(x, at, value):
    x = copy.deepcopy(x)
    part = x
    for k in at[:-1]:
        part = part[k]
    part[at[-1]] = value
    return x


def looks_of_a_day(b, monkeypatch, rnd, times=5, start=11 * 60):
    """The plan's record after each of a day's looks, the prices at random."""
    out = []
    for n in range(times):
        at = "%02d:%02d" % divmod(start + 18 * n, 60)
        prices(b, rnd.choice(["50", "50", "55", "40"]), "%02d:%02d" % divmod(start + 18 * n - 5, 60), rnd.random() < 0.2)
        assert S.run(b, now=S.utc(at), monkeypatch=monkeypatch) == 0
        out.append(tab(b))
    return out


@pytest.mark.parametrize("seed", range(6))
def test_a8_a_day_goes_on_and_never_back(bench, monkeypatch, seed):
    day = looks_of_a_day(bench, monkeypatch, random.Random(seed))
    assert [[R.goes_on(a, b) for b in day] for a in day] == [[n <= m for m in range(len(day))] for n in range(len(day))]
    for a in day:
        assert not R.goes_on(a, None) and not R.goes_on(None, a) and not R.goes_on(dict(a, broken="x"), dict(a, broken="x")) and not R.goes_on(a, dict(day[-1], broken="x"))
        assert not R.goes_on(dict(a, broken="x"), day[-1]) and (a is day[-1] or not R.goes_on(a, dict(day[-1], cut=dict(a["cut"], at="x"), earlier=[{"cut": a["cut"]}])))      # nor was a cut with names ever cut again
        assert not R.goes_on(dict(a, plan_date="2026-11-09"), day[-1]) and not R.goes_on(dict(a, format="0"), day[-1])


@pytest.mark.parametrize("seed", [7, 13])
def test_a8_no_letter_of_what_was_written_down_may_differ(bench, monkeypatch, seed):
    """Every end of the older record's looks, changes, crossings and cut, one after the other, another in the later record."""
    day = looks_of_a_day(bench, monkeypatch, random.Random(seed), 4)
    old, new = day[2], day[3]
    if seed == 7:
        assert old.get("crossings") and len(old["transitions"]) > 1, "this day has them all"
    for part in ("looks", "transitions", "crossings", "cut"):
        for at in leaves(old.get(part) or [], (part,)):
            if at != (part,):
                assert not R.goes_on(old, with_(new, at, "another")), at
    for at in leaves(old):                                                    # and without a look more it is the same record, whole
        assert not R.goes_on(old, with_(old, at, "another")), at
    for part in ("looks", "transitions", "crossings"):
        for n in range(len(old.get(part) or [])):
            assert not R.goes_on(old, dict(new, **{part: [x for m, x in enumerate(new[part]) if m != n]})), (part, n)


@pytest.mark.parametrize("second,held", [("empty again", True), ("a pick", True), ("a failed look", True), ("a pick, and the first cut is not kept", False), ("empty again, and the first cut is another", False)])
def test_a8_an_empty_cut_is_known_among_those_that_were_cut_again(monkeypatch, second, held):
    """The list had nothing to buy, and the plan was cut again at the next look: the older record goes on where the newer one keeps that cut."""
    from tests import test_plan_publication as P  # noqa: PLC0415 - its own bench
    b = P.tabs(qual=[])
    P.run(b, P.NOW + dt.timedelta(hours=4), monkeypatch=monkeypatch)
    old = P.record(b)
    b.tabs["Top_10_Investments"] = Sheet(P.board(line=P.FAILED, qual=[]) if "failed" in second else P.board(qual=P.QUAL if "a pick" in second else []))
    P.again(b, 4.2, monkeypatch)
    new = P.record(b)
    assert old["cut"]["state"] == "empty" and new["cut"]["state"] == ("cut" if "a pick" in second else "empty")
    if "not kept" in second:
        new = dict(new, earlier=[])
    if "another" in second:
        new = with_(new, ("earlier", 0, "cut", "at"), "2026-11-10T00:00:00Z")
    assert R.goes_on(old, new) is held and not R.goes_on(new, old)
    if second in ("a pick", "empty again"):                                   # what the day kept of it stays, look after look
        P.again(b, 4.4, monkeypatch)
        assert R.goes_on(old, P.record(b)) and R.goes_on(new, P.record(b)) and not R.goes_on(new, dict(P.record(b), earlier=[]))


@pytest.mark.parametrize("name,proved", [("the next look", True), ("the tab was put back to the look before", False), ("the same look once more", True)])
def test_a8_the_same_tickets_of_another_history_prove_no_seal(bench, monkeypatch, tmp_path, name, proved):
    """The step stops between the seal and its proof. The plan's tab is then restored as it stood one look before, and looked at again: the pick, its
    ticket and its status are the same, and the look on which the seal was written is on no record any more."""
    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    before = {t: copy.deepcopy(bench.tabs[t].values) for t in bench.tabs}
    assert S.run(bench, now=S.utc("11:20"), monkeypatch=monkeypatch) == 0
    store, real = S.T.Store(), S.T.Store.add
    with monkeypatch.context() as m:
        m.setattr(S.T.Store, "add", lambda self, r, job: (_ for _ in ()).throw(RuntimeError("503")) if r["row_kind"] == "proof" else real(self, r, job))
        assert S.receipt_step(bench, store, S.utc("11:25"), tmp_path) == 1
    if "put back" in name:
        for t, values in before.items():
            bench.tabs[t].values = values
    word = sealed(bench, monkeypatch, tmp_path, store, None if "the same" in name else "11:40", "11:45")[0]
    assert standing(store) is proved and word == ("BUY" if proved else None), word
    assert len([r for r in store.seals() if r["kind"] == "rehearsal-primary"]) == 1


def test_pins_and_ci():
    pins, ci, wf = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml", ".github/workflows/calendar_sync.yml"))
    assert '("run_calendar_sync", "%s", ' % sync.__version__ in pins and '("plan_publication", "%s", ' % pp.__version__ in pins and "tests/test_calendar_attempts.py" in ci
    assert wf.index("python scripts/run_calendar_sync.py $MODE") < wf.index("--producer calendar_sync; fi")      # the record is written after the run, and only when it ended well


# ----------------------------------------------------------------------------- A9: a crossed stop rests on prices, and a purchase that was made comes before it
LOTS = list(pp.TABLES["_Portfolio_CostBasis"])
MONEY = [c for c in LOTS if c not in ("Symbol", "Status", "Buy Date")]


def lot(sym="QQA.US", status="Active", day="2026-11-10"):
    return [{"Symbol": sym, "Ccy": "USD", "Status": status, "Buy Date": day, "Buy Price": "49", "Shares": "10", "Sell Date": "" if status == "Active" else "2026-10-20", "Market Value SAR": "1,837", "FX\u2192SAR": "3.75"}.get(c, "") for c in LOTS]


@pytest.fixture
def fills(monkeypatch):
    """As the live plan runs (daily_plan.yml), from the cut on."""
    monkeypatch.setenv("TFB_PLAN_FILL_WINS", "on")


def table(*rows, gone=None, twice=None, bare=False):
    """The lots' tab with these lots: without the header cell `gone`, with the header cell `twice` in one more column, or without any header."""
    head = ["" if c == gone or bare else c for c in LOTS] + ([twice] if twice else [])
    return Sheet([head, *[[*r, *([r[LOTS.index(twice)]] if twice else [])] for r in rows]])


@pytest.mark.parametrize("name,grid", [
    *[("no column of " + c, table(lot("QQZ.US"), gone=c)) for c in MONEY], *[(c + " twice", table(lot("QQZ.US"), twice=c)) for c in MONEY], ("no header, and the pick is not there", table(lot("QQZ.US"), bare=True)),
    ("a lot of money without a name", table(lot(""))), ("another name's lot without a status", table(lot("QQZ.US", ""))), *[("no column of %s, and the pick is not there" % c, table(lot("QQZ.US"), gone=c)) for c in ("Symbol", "Status", "Buy Date")],
    ("the pick was sold in October, and no column of Realized G/L SAR", table(lot(status="Inactive", day="2026-10-01"), gone="Realized G/L SAR"))])
@pytest.mark.parametrize("price,torn,stands", [("40", False, False), ("50", False, True), ("40", True, True)])
def test_a9_a_lot_that_cannot_be_read_keeps_no_crossing_back(bench, monkeypatch, tmp_path, name, grid, price, torn, stands):
    """P1-2 of 3b824b62: "The stop rule must depend on the actual price evidence of that look, the original ticket, and its timestamps"."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    assert standing(store)
    prices(bench, price, "11:55", torn)
    bench.tabs["_Portfolio_CostBasis"] = grid
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    last = S.record(bench)["looks"][-1]
    assert standing(store) is stands and "_Portfolio_CostBasis" in last["tables_fault"] and "unsaid" not in last, (name, last)


@pytest.mark.parametrize("name,grid,end", [
    *[("bought, and no column of " + c, table(lot(), gone=c), "bought") for c in ("Symbol", "Status", "Buy Date")], *[("bought, and %s twice" % c, table(lot(), twice=c), "bought") for c in ("Symbol", "Status", "Buy Date")],
    ("bought, and no header", table(lot(), bare=True), "bought"), ("a lot of it that says neither held nor sold", table(lot(status="held?")), "bought"), ("an old lot of it, and no column of Status", table(lot(status="Inactive", day="2026-10-01"), gone="Status"), "sold in October")])
@pytest.mark.parametrize("price", ["40", "50"])
def test_a9_a_look_that_cannot_tell_a_purchase_takes_nothing_back(fills, bench, monkeypatch, tmp_path, name, grid, end, price):
    """"Keep the precedence for execution": the lots name the pick, and whether it was bought cannot be read. The next look that reads them decides."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    prices(bench, "40", "11:55")
    bench.tabs["_Portfolio_CostBasis"] = grid
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert standing(store) and S.record(bench)["looks"][-1]["unsaid"] == ["QQA.US"] and not S.record(bench).get("crossings") and S.ledger(bench, DAY6)[0]["Status"] == "CHECK", name
    prices(bench, price, "12:15")
    bench.tabs["_Portfolio_CostBasis"] = table(lot() if end == "bought" else lot(status="Inactive", day="2026-10-01"))
    sealed(bench, monkeypatch, tmp_path, store, "12:20", "12:25")
    assert "unsaid" not in S.record(bench)["looks"][-1] and S.ledger(bench, DAY6)[0]["Status"] == ("EXECUTED" if end == "bought" else "INVALIDATED" if price == "40" else "OPEN")
    assert standing(store) is (end == "bought" or price == "50"), (name, price)


@pytest.mark.parametrize("gone", [None, *MONEY])
def test_a9_a_purchase_that_the_lots_show_is_not_taken_back(bench, monkeypatch, tmp_path, gone):
    _d, store = sealed(bench, monkeypatch, tmp_path)
    prices(bench, "40", "11:55")
    bench.tabs["_Portfolio_CostBasis"] = table(lot(), gone=gone)
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert S.ledger(bench, DAY6)[0]["Status"] == "EXECUTED" and standing(store) and "unsaid" not in S.record(bench)["looks"][-1]


def test_a9_the_lots_are_read_where_the_plan_reads_them():
    day, rows = dt.date(2026, 11, 10), [["_Portfolio_CostBasis"], ["Status:"], [], LOTS]
    said = lambda *more, names=("QQA.US", "QQB.US"), head=rows: dp.unsaid_lots([*head, *more], names, day)  # noqa: E731
    assert said() == said(lot(), lot("QQB.US", "INACTIVE")) == dp.unsaid_lots([], ("QQA.US",), day) == said(lot("QQC.US", "?"), []) == []
    assert said(lot(status="?")) == ["QQA.US"] == said(lot("qqa.us ", ""), lot("QQB.US")) and said(lot(status=""), lot("QQB.US", "x")) == ["QQA.US", "QQB.US"]
    assert said(lot(), head=[[]] * 8 + [LOTS]) == ["QQA.US"] and said(lot("QQC.US"), head=[]) == []      # the plan looks for the header in the first eight rows
    assert said(lot(day="")) == said(lot(day="soon")) == said(lot(day="11/31/2026")) == said(lot(day="2026-11-11")) == said(lot(day="2027-11-10"), lot(day="2026-10-01")) == ["QQA.US"]      # no day on which it can have been bought
    assert said(lot(day="2026-11-10 00:00:00")) == said(lot(day="2026-11-10T14:35")) == said(lot(day="2026-11-09")) == said(lot(status="Inactive", day="")) == []
    for whole, day_ in (("2026-10-09", dt.date(2026, 10, 9)), (" 10/13/2026 ", dt.date(2026, 10, 13)), ("13/10/2026", dt.date(2026, 10, 13)), ("10/10/2026 9:05", dt.date(2026, 10, 10)), ("2026-11-10 23:59:59", day), ("2026-11-10T14:35:00", day), ("10/13/2026 09:05:00", dt.date(2026, 10, 13)), (day, day)):
        assert dp.lot_date(whole) == day_ and said(lot(day=str(whole))) == []
    for none in ("11/10/2026", "2026-11-101", "2026-11-09 or 2026-11-10", "x2026-11-10", "2026-11-10?", "2026-11-10 25:00", "2026-11-10T14:35:00Z", "46336", "2026-13-10", "10-Nov", 46336, None, ""):      # two days, more than a day, or none
        assert dp.lot_date(none) is None and said(lot(day=none)) == ["QQA.US"], none
    assert said(lot(), lot(day="")) == said(lot(status="?"), lot()) == [] and said(lot("QQB.US"), lot(day="")) == said(lot(status="Inactive"), lot(day="")) == ["QQA.US"]      # a lot that is held and says it was bought today decides for its own name


# ----------------------------------------------------------------------------- A10: a look whose lots do not say whether a pick was bought gives no verdict
LATE = "a price or a call of the last look is of a later time than the look"
CANNOT = {"two days in the cell": table(lot(day="2026-11-09 or 2026-11-10")), "a digit more than a day": table(lot(day="2026-11-101")), "a date of two readings": table(lot(day="11/10/2026")),
          "another spelling, bought today": table(lot("QQA")), "another spelling, held since October": table(lot("QQA", day="2026-10-01")), "another spelling, no day": table(lot("QQA", day="")), "another spelling, no header": table(lot("QQA"), bare=True),
          "another spelling beside an old lot": table(lot(day="2026-10-01"), lot("NASDAQ:QQA")), **{"no column of " + c: table(lot(), gone=c) for c in dp.LOT_SAYS}, **{c + " twice": table(lot(), twice=c) for c in dp.LOT_SAYS}, "no header": table(lot(), bare=True), "a status that is none": table(lot(status="held?")),
          "no day": table(lot(day="")), "a word for its day": table(lot(day="unknown")), "a day that no month has": table(lot(day="2026-11-31")), "a day that is still to come": table(lot(day="2027-11-10")),
          "one of its two lots": table(lot(day="2026-10-01"), lot(day=""))}
SAID = {"bought today": table(lot()), "held since October": table(lot(day="2026-10-01")), "sold in October": table(lot(status="Inactive", day="2026-10-01")), "none": table()}


def looked(b, monkeypatch, tmp_path, store, lots, price, at):
    """A look at `at` on these lots and that price, and the receipt's step five minutes later: (the pick's row, the last look, the receipt's word on the main list)."""
    hour, minute = map(int, at.split(":"))
    prices(b, price, "%02d:%02d" % divmod(hour * 60 + minute - 5, 60))
    b.tabs["_Portfolio_CostBasis"] = lots
    sealed(b, monkeypatch, tmp_path, store, at, "%02d:%02d" % divmod(hour * 60 + minute + 5, 60))
    return S.ledger(b, DAY6)[0], S.record(b)["looks"][-1]


@pytest.mark.parametrize("then", sorted(SAID))
@pytest.mark.parametrize("name", sorted(CANNOT))
def test_a10_what_cannot_be_told_authorizes_nothing_and_the_next_look_decides(bench, monkeypatch, tmp_path, name, then):
    """P1-1 of 27a64105: "It cannot authorize a new purchase or establish a withdrawal at that look"."""
    store = S.T.Store()
    row, look = looked(bench, monkeypatch, tmp_path, store, CANNOT[name], "50", "11:00")
    assert (row["Status"], row["Status Reason"], look["unsaid"]) == ("CHECK", dp.UNSAID, ["QQA.US"]) and not standing(store) and "rehearsal-primary" not in {r["kind"] for r in store.seals()}, (row, look)
    row, look = looked(bench, monkeypatch, tmp_path, store, SAID[then], "50", "11:20")
    assert row["Status"] == ("EXECUTED" if then == "bought today" else "OPEN") and "unsaid" not in look and standing(store) is (then != "bought today"), (row, look)


@pytest.mark.parametrize("why", ["its stop", "a near report", "nothing"])
@pytest.mark.parametrize("then", sorted(SAID))
@pytest.mark.parametrize("name", sorted(CANNOT))
def test_a10_what_cannot_be_told_takes_nothing_back_and_makes_no_purchase(bench, monkeypatch, tmp_path, name, then, why):
    """P1-2 of 27a64105: "An ambiguous lot cannot establish EXECUTED ... let a later unambiguous look establish the execution or qualifying crossing"."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    assert standing(store) and (why != "a near report" or step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0)
    price = "40" if why == "its stop" else "50"
    row, look = looked(bench, monkeypatch, tmp_path, store, CANNOT[name], price, "12:00")
    assert (row["Status"], look["unsaid"]) == ("CHECK", ["QQA.US"]) and standing(store) and not S.record(bench).get("crossings"), (row, look)
    row, look = looked(bench, monkeypatch, tmp_path, store, SAID[then], price, "12:20")
    end = "EXECUTED" if then == "bought today" else "OPEN" if why == "nothing" else "INVALIDATED"
    assert row["Status"] == end and standing(store) is (end != "INVALIDATED"), (row, look)      # and without TFB_PLAN_FILL_WINS: CHECK is no end


@pytest.mark.parametrize("name", ["no day", "Symbol twice", "Status twice", "Buy Date twice"])
@pytest.mark.parametrize("then", sorted(SAID))
def test_a10_a_withdrawal_waits_while_the_last_look_cannot_tell(fills, bench, monkeypatch, tmp_path, then, name):
    """The price crossed the stop at noon, on lots without the pick, and no receipt was made; twenty minutes later the lots name it and cannot say whether it was bought. If it was, that
    comes first: the crossing is kept until a look can say. And TFB_PLAN_FILL_WINS makes no purchase of it on a table that is ambiguous."""
    _d, store = sealed(bench, monkeypatch, tmp_path)
    prices(bench, "40", "11:55")
    bench.tabs["_Portfolio_CostBasis"] = table()
    assert S.run(bench, now=S.utc("12:00"), monkeypatch=monkeypatch) == 0 and S.ledger(bench, DAY6)[0]["Status"] == "INVALIDATED"
    row, look = looked(bench, monkeypatch, tmp_path, store, CANNOT[name], "50", "12:20")
    assert (row["Status"], look["unsaid"]) == ("INVALIDATED", ["QQA.US"]) and standing(store) and len(S.record(bench)["crossings"]) == 1
    row, _look = looked(bench, monkeypatch, tmp_path, store, SAID[then], "50", "12:40")
    assert (row["Status"], standing(store)) == (("EXECUTED", True) if then == "bought today" else ("INVALIDATED", False)), row


def test_a10_the_lot_of_one_pick_keeps_no_other_back():
    """Two picks. The lot of the second cannot be read: the list authorizes nothing, and a near report still withdraws the first. A second pick without a verdict for any other reason, or a
    look on damaged tables, leaves a stop alone, as before."""
    T, two = S.T, [S.T.row(), S.T.row("QQB.US", Rank=2)]
    first, now_ = T.receipt(T.run(two)), [dict(two[0], Status="INVALIDATED"), dict(two[1], Status="CHECK")]

    def seen(unsaid=None, tables="", late=None):
        pub = T.pp.read(T.later(now_, was=two))
        if late:                                                               # the price of this pick is of a later time than the look
            pub["status"]["names"][late].update(quote_at="2027-01-04T12:55:00Z")
            pub["transitions"][-1 if late == "QQB.US" else -2].update(quote_at="2027-01-04T12:55:00Z")
        pub["transitions"][-2].update(price=50.0)                              # above its stop: it is the report that withdraws it
        pub["status"]["names"]["QQA.US"].update(price=50.0)
        pub["looks"][-1].update(tables_fault=tables, **({"unsaid": unsaid} if unsaid else {}))
        then = T.receipt(T.run(now_, pub=T.pp.cells(pub)))
        return then["sources"]["primary"], then
    for unsaid, tables, word, gone in ((["QQB.US"], "", "any change", ["QQA.US"]), (None, "", "a stop", []), (["QQA.US"], "", "a stop", []), (["QQB.US"], "x: Global_Markets", "a stop", []), (["QQA.US", "QQB.US"], "", "any change", [])):
        mine, then = seen(unsaid, tables)
        assert mine["day"] == "technical" and mine["withdraws_on"] == word and (R.UNSAID in mine["faults"]) is ("QQB.US" in (unsaid or [])), (unsaid, tables, mine["faults"])
        assert R.withdrawn_since(first, then, "primary", T.OPENS) == gone, (unsaid, tables)
    assert R.withdrawn_since(first, seen(["QQB.US"], late="QQB.US")[1], "primary", T.OPENS) == ["QQA.US"] and not R.withdrawn_since(first, seen(late="QQB.US")[1], "primary", T.OPENS)
    mine, then = seen(["QQB.US"], late="QQA.US")                               # and the price of the first is held to its look as ever: the second pick's lot excuses it of nothing
    assert LATE in mine["faults"] and mine["withdraws_on"] == "a stop" and not R.withdrawn_since(first, then, "primary", T.OPENS) and LATE not in seen(["QQB.US"], late="QQB.US")[0]["faults"]


def test_a10_a_look_that_gave_no_verdict_bears_none():
    """What the day's status rests on: the look that changed a row. One whose lots could not say was made on damaged tables, and gave CHECK; the next one, on whole tables, the verdict. A
    CHECK for any other reason, or another row's change at that look, is held to its tables as before."""
    T, two, mid = S.T, [S.T.row(), S.T.row("QQB.US", Rank=2)], "2027-01-04T12:45:00Z"
    now_ = [two[0], dict(two[1], Status="WAIT")]
    for unsaid, other_at, day, word in ((["QQA.US"], None, "BUY", "CHECK"), (None, None, "technical", "CHECK"), (["QQB.US"], None, "technical", "CHECK"), (["QQA.US"], mid, "technical", "CHECK"), (["QQA.US"], None, "technical", "WAIT")):
        pub = T.pp.read(T.later(now_, was=two))
        a, b = dict(pub["transitions"][-1], row=0, symbol="QQA.US", at=mid, used_at=mid, quote_at="2027-01-04T12:40:00Z"), pub["transitions"].pop()
        pub["transitions"] += [dict(a, **{"from": "OPEN", "to": word}), *([dict(b, at=other_at, used_at=other_at, quote_at="2027-01-04T12:40:00Z")] if other_at else []), dict(a, **{"from": word, "to": "OPEN"}, at=b["at"], used_at=b["at"]), *([] if other_at else [b])]
        pub["looks"].insert(-1, dict(pub["looks"][-1], at=mid, used_at=mid, tables_fault="x: _Portfolio_CostBasis", **({"unsaid": unsaid} if unsaid else {})))
        got = T.receipt(T.run(now_, pub=T.pp.cells(pub)))["sources"]["primary"]
        assert got["day"] == day and (day == "BUY" or got["faults"] == ["a look that the day's status rests on: x: _Portfolio_CostBasis"]), (unsaid, other_at, got["faults"])


@pytest.mark.parametrize("stamp", ["", "soon", "2026-11-10 12:30:00"])      # no time, no time that is one, one that is later than the look
@pytest.mark.parametrize("sealed_before,report", [(True, True), (True, False), (False, False)])
def test_a10_a_price_that_the_look_did_not_use_bears_nothing(bench, monkeypatch, tmp_path, stamp, sealed_before, report):
    """The look at noon could not say whether QQA was bought, so it read no price of it. What is wrong with the time of that price is no fault of what the next look says: a near
    report withdraws the purchase, and a list without a seal gets one."""
    store = sealed(bench, monkeypatch, tmp_path)[1] if sealed_before else S.T.Store()
    bench.tabs["Global_Markets"] = Sheet([[c.replace("2026-11-10 11:55:00", stamp) for c in r] for r in falls(bench, "50").values])
    bench.tabs["_Portfolio_CostBasis"] = CANNOT["no day"]
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert S.ledger(bench, DAY6)[0]["Status"] == "CHECK" and standing(store) is sealed_before
    assert not report or step(monkeypatch, tmp_path, "12:10", 2, dates="2026-11-12") == 0
    row, _look = looked(bench, monkeypatch, tmp_path, store, SAID["none"], "50", "12:20")
    assert (row["Status"], standing(store)) == (("INVALIDATED", False) if report else ("OPEN", True)), row


def test_a10_whose_a_lot_is():
    """P1-3 of 4c22b9b2: "Use that identity when determining whether a lot speaks about a pick ... Keep distinct securities separate"."""
    day, names = dt.date(2026, 11, 10), ("QQA.US", "QQB-C.US", "2222.SR")
    said = lambda *rows, **kw: dp.unsaid_lots(table(*rows, **kw).values, names, day)  # noqa: E731
    for other, mine in (("QQA", "QQA.US"), ("qqa ", "QQA.US"), ("QQA-US", None), ("QQAB.US", None), ("QQAB", None), ("QQA.TO", None), ("QQA-A.US", None), ("QQB.C.US", "QQB-C.US"), ("QQB-C", "QQB-C.US"), ("QQB.US", None), ("2222", "2222.SR"), ("2222.US", None)):
        want = [mine] if mine else []
        assert said(lot(other)) == said(lot(other, day="2026-10-01")) == said(lot(other, day="")) == said(lot(other, status="?")) == said(lot(other), bare=True) == said(lot(other), twice="Status") == want, other
        assert said(lot(other, status="Inactive")) == [] and (not mine or said(lot(other), lot(mine)) == [] and said(lot(other), lot(mine, day="2026-10-01")) == want), other      # a lot in the pick's own spelling that says today


@pytest.mark.parametrize("name,kind", [("QQA.US", "PIPELINE"), ("QQA", "PIPELINE"), ("qqa", "PIPELINE"), ("QQAB.US", "PICK"), ("QQA.TO", "PICK")])
def test_a10_a_holding_under_another_spelling_is_not_bought_again(monkeypatch, name, kind):
    """At the cut too: the plan passed over a name that the lots have in its own letters alone."""
    S.one_seat(monkeypatch)
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(lot(name, day="2026-10-01")))
    assert S.run(b, monkeypatch=monkeypatch) == 0 and S.kinds(b) == {"QQA.US": kind, "QQB.US": "PIPELINE" if kind == "PICK" else "PICK"}
    row = next(r for r in S.ledger(b) if r["Symbol"] == "QQA.US")
    assert kind == "PICK" or row["Waiting For"].startswith("already held") and ("as QQA)" in row["Waiting For"]) is (name != "QQA.US"), row["Waiting For"]
    assert "unsaid" not in S.record(b)["looks"][-1]                            # the record names a pick alone: a name that waits has no verdict to miss


def test_a10_an_ambiguous_table_notes_no_purchase():
    """The Filled column of an earlier day is written once: two columns of one name give it nothing (the first was believed)."""
    grid = lambda **kw: table(lot(), **kw).values  # noqa: E731
    assert list(dp.bought_lots(grid())) == [("QQA.US", "2026-11-10")] and [dp.bought_lots(grid(**{k: c})) for k in ("twice", "gone") for c in dp.LOT_SAYS] == [{}] * 6
    assert dp.bought_lots(grid(twice="Shares"))[("QQA.US", "2026-11-10")]["shares"] == 10.0 and dp.bought_lots(table(lot(day="2026-11-101"), lot(day="2026-11-10 or 2026-11-11")).values) == {}
    assert dp.lots_header([[], ["x"], dp.LOT_SAYS])[0] == 2 and dp.lots_header([]) == (None, {}) and dp.read_ledger_lots(grid(), dt.date(2026, 11, 9), 10)["held"] == {"QQA.US": dt.date(1970, 1, 1)}      # a day that is still to come is none


# ----------------------------------------------------------------------------- A11: one security has one place on a list, one purchase and one rest after its sale, however its name is written
SECOND = "SKILL-UNPROVEN \u00b7 SECOND SOURCE - the rebound list of 2027-01-03, place 1"
ONE = [("QQA-B.US", "QQA.B.US"), ("QQA.US", "QQA"), ("NG.US", "NG"), ("QQA.US", "QQA.N"), ("LINK-B.US", "LINK.B.US")]
TWO = [("QQA-B.US", "QQAB.US"), ("QQA.US", "QQA-B.US"), ("QQA.US", "QQAB.US"), ("NG.US", "NGB.US")]


def listed(monkeypatch, first, second, **tabs_):
    """The workbook with these two names on the main page, each ranked, priced and on the calendar by itself, and seats for two."""
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    of = lambda rows: [[{"QQA.US": first, "QQB.US": second}.get(c, c) for c in r] for r in rows]  # noqa: E731
    monkeypatch.setattr(S, "SOURCES", of(S.SOURCES))
    return S.tabs(qual=of(S.both(80, 80)), cal=of(S.CAL_TWO), **tabs_)


@pytest.mark.parametrize("first,second", [*ONE, *TWO])
def test_a11_two_rows_of_one_security_are_no_list(fills, monkeypatch, tmp_path, first, second):
    """P1-2 of ecee1f95: "I prefer a technical list when two independently presented candidate rows are the same security and the evidence does not establish which row governs"."""
    b = listed(monkeypatch, first, second)
    day, store = sealed(b, monkeypatch, tmp_path, look="10:00", at="11:05")
    said, words = S.record(b)["cut"], "rows of the main page's table are one security under two spellings"
    if (first, second) in TWO:
        assert sorted(x for x, _labels in S.picks(b)) == sorted([first, second]) and day == "BUY" and "twice" not in said["sources"]["primary"] and pp.technical(said)["primary"] == ""
        return
    assert S.picks(b) == [] and day in (None, "technical") and not R.withdrawals_of(S.stored(store), DAY6, True)
    assert said["sources"]["primary"]["whole"] is False and said["sources"]["primary"]["twice"] == 1 and said["disposition"]["primary"] == words == pp.technical(said)["primary"] == pp.source_faults(S.record(b))["primary"]
    assert set(S.kinds(b).values()) <= {pp.DIAGNOSTIC, "PIPELINE"} and all(words in r["Labels"] for r in S.ledger(b))


@pytest.mark.parametrize("first,second", [*ONE, *TWO])
def test_a11_the_receipt_refuses_two_purchases_of_one_security_by_itself(first, second):
    """The same: "The receipt must independently refuse two purchase authorizations for one security, including across the two sources" - whatever the plan's own record says of its lists."""
    T, two = S.T, (first, second) in TWO
    mine = T.receipt(T.run([T.row(first), T.row(second, Rank=2)]))["sources"]["primary"]
    assert (mine["day"] == "BUY" and mine["bought"] == 2) is two and ("a source decided one name twice" in mine["faults"]) is not two, mine["faults"]
    lists = T.receipt(T.run([T.row(first), T.row(second, labels=SECOND)]))["sources"]
    assert {x["day"] for x in lists.values()} == ({"BUY"} if two else {"technical"}) and all(("the two lists buy one security" in x["faults"]) is not two for x in lists.values())
    waits = T.receipt(T.run([T.row(first, "PIPELINE", ""), T.row(second, labels=SECOND)]))["sources"]      # one purchase, and a name that waits: that the plan gives such a name no second chance is its own rule
    assert "." not in second or waits["rebound_list"]["day"] == "BUY" and waits["primary"]["day"] == "NO BUY"      # (a name without an exchange is no row of the plan, for the receipt)


def test_a11_the_second_list_buys_no_security_of_the_first():
    from tests import test_daily_plan_v1310_rebound as B  # noqa: PLC0415
    from tests.test_plan_publication import LIST  # noqa: PLC0415
    left = lambda *seen: dp.rebound_rows(dp.read_rebound(B.page()), dp.read_sources([B.SRC]), B.TODAY, B.K(), seen, {}, 1)[1].get("on the engine's list", 0)  # noqa: E731
    assert [left(x) for x in ("LOW1.US", "LOW1", "low1.us", "NYSE:LOW1", "LOW1.N")] == [1] * 5 and [left(x) for x in ("LOW1.L", "LOW1-B", "LOW1=F", "")] == [0] * 4
    bare = dp.read_rebound([["LOW1" if c == "LOW1.US" else c for c in r] for r in B.page()])      # and when the second list is the one that spells it another way
    assert dp.rebound_rows(bare, dp.read_sources([B.SRC]), B.TODAY, B.K(), ["LOW1.US"], {}, 1)[1]["on the engine's list"] == 1
    grid = lambda second: [*LIST[:3], ["1", "QQR.US"], ["2", second]]  # noqa: E731
    assert [pp.rebound_state(grid(x), ["QQR.US", x])["whole"] for x in ("QQS.US", "QQRB.US", "QQR-B.US", "QQR", "QQR.N", "QQR.US")] == [True] * 3 + [False] * 3


@pytest.mark.parametrize("name,rests", [("QQA.US", True), ("QQA", True), ("qqa.us", True), ("NYSE:QQA", True), ("QQA.N", True), ("QQAB.US", False), ("QQA.L", False), ("QQA-B", False), ("QQA=F", False)])
@pytest.mark.parametrize("ago", [0, 1, 10, 11])
def test_a11_the_rest_after_a_sale_is_the_securitys(monkeypatch, name, rests, ago):
    """P1-3 of ecee1f95: "The same security cannot regain eligibility through a spelling change"."""
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_COOLDOWN_DAYS", "10")
    sold = lot(name, "Inactive", "2026-10-01")
    sold[LOTS.index("Sell Date")] = (dt.date(2026, 11, 10) - dt.timedelta(days=ago)).isoformat()
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(sold))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    row = next(r for r in S.ledger(b) if r["Symbol"] == "QQA.US")
    assert (row["Kind"] == "PICK") is not (rests and ago <= 10), row
    if row["Kind"] != "PICK":
        assert row["Waiting For"].startswith("sold %d day(s) ago (cool-down 10 days)" % ago) and ("(the portfolio ledger has it as %s)" % name.upper() in row["Waiting For"]) is (name.upper() != "QQA.US"), row["Waiting For"]


def test_a11_what_the_lots_say_of_a_security():
    day, of = dt.date(2026, 10, 1), dp.lots_of
    assert of({"held": {"QQA": day, "QQA.US": day}, "recent": {"QQA.US": 9, "QQA": 1}}, "QQA.US") == ("QQA.US", 1, "QQA")      # the last sale, under whichever name
    assert of({"recent": {"QQA": 3, "QQA.US": 3}}, "QQA.US") == ("", 3, "QQA.US") and of({"held": {"QQA.N": day, "QQA": day}}, "QQA.US") == ("QQA", None, "")
    assert of({}, "QQA.US") == ("", None, "") == of({"held": {"QQAB.US": day}, "recent": {"QQA.L": 1, "QQB.US": 0}}, "QQA.US") and of({"recent": {"QQA": 0}}, "QQA.US") == ("", 0, "QQA")


def test_a11_the_calendar_asks_for_both_spellings_once_and_publishes(monkeypatch, tmp_path):
    from tests.test_dividend_evidence import paying, ran  # noqa: PLC0415
    names = ("QQA-B.US", "QQA.B.US")
    code, _grid, _tab, said, _book, asked, _w = ran(monkeypatch, tmp_path, {"QQA-B.US": [paying("2026-11-12", 8.13)]}, main=names)
    assert code == 0 and sorted(said["answered"]) == sorted(names) and [c for c, _d in asked] == ["QQA-B.US"] and {v[0][1] for v in said["known"].values()} == {8.13}
    # a table that is not whole for another reason as well is no table for either of them
    page = [list(r) for r in listed(monkeypatch, *names).tabs["Top_10_Investments"].values]
    state = lambda: pp.board_state(page, dp.QUAL_TITLE, [q["symbol"] for q in dp.read_qualified(page)])  # noqa: E731
    assert state()["twice"] == 1 and state()["whole"] is False and sync.page_fault(page, sync.PLAN_PAGE) == ""
    at = next(r for r in page if any(str(c).startswith(dp.QUAL_TITLE) for c in r))
    at[:] = [str(c).replace("(2)", "(3)") for c in at]
    assert "twice" not in state() and state()["whole"] is False and "not whole" in sync.page_fault(page, sync.PLAN_PAGE)


# ----------------------------------------------------------------------------- A12: a security has one authority a session, and a holding one sector (after ChatGPT's review of f24b1f11)
MAIN, LIST2 = R.SOURCES


def _two(status, other, reverse, later=0, monkeypatch=None):
    """Two receipts of one session, each with one list on whole evidence and the other one technical: the main list's QQA-B.US, and the rebound list's `other`.
    (the store, what record() said of each, in the order of the runs). later: the minutes that the second run comes after the first."""
    T = S.T
    s, words = T.Store(), []
    for i, r in enumerate(_receipts(status, other)[::-1 if reverse else 1]):
        s.now = T.NOW + dt.timedelta(minutes=i * later)
        words.append(R.record(s, r, str(i)))
    return s, words


def _receipts(status, other):
    """[the receipt whose main list decides QQA-B.US, the one whose rebound list decides `other`]: the other list of each has a technical day."""
    T = S.T
    cuts = [[T.row("QQA-B.US", status=status), T.row("QQB.US", status="CHECK", labels=SECOND, Rank=901)], [T.row("QQB.US", status="CHECK"), T.row(other, labels=SECOND, Rank=901)]]
    out = []
    for rows in cuts:
        page = [*T.REB_PAGE[:-1], ["1", rows[1]["Symbol"]]]
        out.append(T.receipt(T.bound(rows, reb=dict(T.listed(page=page), page_sha256=T.pp.page_sha(page, "rebound_watch")))))
    return out


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other", ["QQA-B.US", "QQA.B.US"])
@pytest.mark.parametrize("status", ["OPEN", "WAIT"])
def test_a12_the_second_list_is_refused_what_the_first_was_proved(reverse, other, status):
    """P1-1 of f24b1f11: "before granting a source its first economic proof, compare its effective picks against the other source's already proved decision
    for that session and class. Preserve the earlier proved authority. Refuse conflicting new authority." """
    s, words = _two(status, other, reverse)
    first, second = (LIST2, MAIN) if reverse else (MAIN, LIST2)
    assert words[0].startswith("sealed") and words[1].startswith("refused: the other list holds the security"), words
    assert {r["kind"] for r in s.seals()} == {R.REHEARSAL + first, R.REHEARSAL + "technical"}
    day = S.T.DAY1.isoformat()
    end, kept = R.decision_of(s.data, day, True), R.proved_of(s.data, day, True)
    assert set(end["parts"]) == {first} == set(kept["sources"]) and end["sources"][second]["day"] == "technical" and not R.authority(end, second) and len(R.authority(end, first)) == 1
    n = len(s.data)
    assert _two(status, other, reverse)[1] == words and len(s.data) == n and R.second_authority(s.data, day, True) == {}


@pytest.mark.parametrize("reverse", [False, True])
def test_a12_two_securities_have_two_authorities(reverse):
    """"Preserve independent completion for genuinely distinct securities.\""""
    s, words = _two("OPEN", "QQAB.US", reverse)
    day = S.T.DAY1.isoformat()
    assert all(w.startswith("sealed") for w in words) and set(R.proved_of(s.data, day, True)["sources"]) == {MAIN, LIST2} == set(R.decision_of(s.data, day, True)["parts"])


def test_a12_a_name_without_a_ticket_bars_nothing():
    """"A pipeline row with no ticket remains outside this restriction": the main list passes QQA-B over, and the rebound list buys it."""
    T = S.T
    cuts = [[T.row("QQB.US", status="CHECK"), T.row("QQA.B.US", labels=SECOND, Rank=901)], [T.row("QQC.US"), T.row("QQA-B.US", "PIPELINE", ""), T.row("QQB.US", status="CHECK", labels=SECOND, Rank=901)]]
    for order in (cuts, cuts[::-1]):
        s = T.Store()
        for i, rows in enumerate(order):
            page = [*T.REB_PAGE[:-1], ["1", next(r["Symbol"] for r in rows if r["Labels"] == SECOND)]]
            assert R.record(s, T.receipt(T.bound(rows, reb=dict(T.listed(page=page), page_sha256=T.pp.page_sha(page, "rebound_watch")))), str(i)).startswith("sealed")
        end = R.decision_of(s.data, T.DAY1.isoformat(), True)
        assert set(end["parts"]) == {MAIN, LIST2} and [sorted(R.authority(end, x)) for x in R.SOURCES] == [["QQC.US"], ["QQA.B.US"]]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("later", [0, 5])
def test_a12_a_pair_that_stands_in_the_store_all_the_same_is_read_as_one(monkeypatch, reverse, later):
    """"Detect an already contradictory stored pair independently in the decision and retention readers": two runs that did not see each other proved both. The
    one that was proved first stands; of two proofs of one moment the main list's."""
    real = R.authority
    monkeypatch.setattr(R, "authority", lambda *a: {})
    s, words = _two("OPEN", "QQA.B.US", reverse, later)
    monkeypatch.setattr(R, "authority", real)
    day = S.T.DAY1.isoformat()
    first, second = (LIST2, MAIN) if reverse and later else (MAIN, LIST2)
    assert all(w.startswith("sealed") for w in words) and set(R.sealed(s.data, day)) == {R.REHEARSAL + x for x in (MAIN, LIST2, "technical")}
    why = "the %s's decision, proved before, holds one of its securities: a security has one authority a session" % pp.LISTS[first]
    assert R.second_authority(s.data, day, True) == {second: why} and R.second_authority(s.data, day, False) == {}
    end, kept = R.decision_of(s.data, day, True), R.proved_of(s.data, day, True)
    assert set(end["parts"]) == {first} == set(kept["sources"]) and end["sources"][second] == {"decisions": [], "bought": 0, "day": "technical", "faults": [why]} and end["kind"] == "technical"
    assert len(kept["sources"][first]["picks"]) == 1 and pp.security_key(kept["sources"][first]["picks"][0]["symbol"]) == "QQA.B.US"
    assert end["evidence"] == R.sealed(s.data, day)[R.REHEARSAL + first]["evidence"] != R.sealed(s.data, day)[R.REHEARSAL + second]["evidence"]      # the decision is the standing receipt's


@pytest.mark.parametrize("reverse", [False, True])
def test_a12_a_seal_that_the_other_list_overtook_is_not_proved(reverse):
    """Two runs at once. While this one writes its body, the other list's seal and proof arrive: this run's own seal is written, and has no proof. "Refuse
    conflicting new authority": by the last reading, the one that a proof names."""
    T = S.T
    mine, others = _receipts("OPEN", "QQA.B.US")[::-1 if reverse else 1]
    other = T.Store()
    assert R.record(other, others, "1").startswith("sealed")

    class Overtaken(T.Store):
        reads = 0

        def rows(self, day):
            self.reads += 1
            if self.reads == 2:                                               # after this run's body, before its seals
                self.data += copy.deepcopy(other.data)
                self.names.update(other.names)
            return super().rows(day)
    s = Overtaken()
    word = R.record(s, mine, "2")
    first, second = (MAIN, LIST2) if reverse else (LIST2, MAIN)
    day = T.DAY1.isoformat()
    assert word == "sealed: a receipt of an earlier run is the decision" and R.REHEARSAL + second in {r["kind"] for r in s.seals()}, word      # the technical seal's; this list's own seal is there
    assert set(R.sealed(s.data, day)) == {R.REHEARSAL + first, R.REHEARSAL + "technical"} and set(R.decision_of(s.data, day, True)["parts"]) == {first} and R.second_authority(s.data, day, True) == {}
    assert R.record(s, mine, "3").startswith("refused: the other list holds the security")      # and the next run of the step does not prove it either


def test_a12_what_gives_a_right():
    doc = {"sources": {MAIN: {"decisions": [{"symbol": s, "decision": d} for s, d in (("QQA-B.US", "BUY"), ("QQB.US", "WAIT"), ("QQC.US", "EXECUTED"), ("QQD.US", "NO BUY"), ("QQE.US", "NO DECISION"), ("QQF.US", "NOT KNOWN"))]}}}
    assert R.authority(doc, MAIN) == {"QQA.B.US": "QQA-B.US", "QQB.US": "QQB.US", "QQC.US": "QQC.US"} and R.authority(doc, LIST2) == {} == R.authority({}, MAIN)


@pytest.mark.parametrize("lots_,counted", [
    (("QQZ-B.US", "QQC.US"), 2), (("QQZ.B.US", "QQC.US"), 2), (("QQZ B.US", "QQC.US"), 2), (("QQZ/B.US", "QQC"), 2), (("NYSE:QQZ-B", "QQC.N"), 2), (("QQZB.US", "QQC.US"), 1), (("QQZ-B.US", "QQZ.B.US"), 1), (("QQZ-B.US", "QQZ B.US", "QQZ.B.US"), 1),
    (("QQC.US", "QQC", "qqc.us"), 1), (("QQZ-B.US", "QQC.US", "QQC"), 2), (("QQZ-B.L", "QQC.US"), 1), (("QQY.B.US", "QQC.US"), 2)])
def test_a12_a_holding_is_counted_in_the_sector_of_its_security_and_once(fills, monkeypatch, tmp_path, lots_, counted):
    """P1-2 of f24b1f11: "Use the canonical security identity for the source lookup and count each held security once. Keep the existing sector limit and ordering.\""""
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_SECTOR_HELD_MAX", "2")
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES, *(S.src(s, "50", "70", "51", "Technology") for s in ("QQZ-B.US", "QQC.US")), S.src("QQY.B.US", "50", "70", "51", ""), S.src("QQY-B.US", "50", "70", "51", "Technology")])      # the last: a row without its sector says nothing of the security
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(*(lot(x) for x in lots_)))
    day, _ = sealed(b, monkeypatch, tmp_path)
    row = next(r for r in S.ledger(b) if r["Symbol"] == "QQA.US")
    assert day == "BUY" and (row["Kind"] == "PICK") is (counted < 2), row["Waiting For"]
    assert counted < 2 or "Technology" in row["Waiting For"]


# ---------------------------------------------------------------- A13: the first proof of a session has one name (ChatGPT's review of ad15fd36)
FIRST = "tfb_receipt_first_%s_rehearsal-authority" % S.T.DAY1.isoformat().replace("-", "")
DAY_ = S.T.DAY1.isoformat()


class Slow(S.T.Store):
    """A store that keeps, of every load that went in, what it was, and in which a proof's load can be under way when its caller has lost the answer
    (hold: how many of the next proofs) or fail for good (lose: how many after those)."""

    def __init__(self, hold=0, lose=0, **kw):
        super().__init__(**kw)
        self.hold, self.lose, self.pending, self.went = hold, lose, [], {}

    def add(self, r, job_id):
        if r["row_kind"] == "proof" and job_id not in self.names and self.hold > 0:
            self.hold -= 1
            self.pending.append((r, job_id))
            self.names[job_id] = "running"
            raise ConnectionError("the load is under way")
        if r["row_kind"] == "proof" and job_id not in self.names and self.lose > 0:
            self.lose -= 1
            self.names[job_id] = "failed"
            raise ConnectionError("the load failed, and the answer is lost")
        ok = super().add(r, job_id)
        if ok:
            self.went[job_id] = (r["row_kind"], r["kind"])
        return ok

    def land(self):
        r, job = self.pending.pop(0)
        del self.names[job]
        assert self.add(r, job)

    def firsts(self):
        return {n: self.names[n] for n in self.names if "_first_" in n}


def _parts(s, rehearsal=True):
    """(the lists that the store's decision gives a receipt of their own, the lists that its proved decision holds): one answer in two readers."""
    end = R.decision_of(s.data, DAY_, rehearsal)
    return set((end or {}).get("parts", {})), set(R.proved_of(s.data, DAY_, rehearsal)["sources"])


def test_a13_the_first_economic_proof_of_a_session_goes_under_the_one_name_and_no_other_does():
    """The main list's proof has the name that the two lists share; the technical one's, and the other list's when it comes later, have names of their own."""
    s = Slow()
    one, other = _receipts("OPEN", "QQAB.US")                                 # two securities
    assert R.record(s, one, "1") == "sealed" and s.firsts() == {FIRST + "_1": "done"} and s.went[FIRST + "_1"] == ("proof", R.REHEARSAL + MAIN)
    assert sorted(v for n, v in s.went.items() if "_proof_" in n) == [("proof", R.REHEARSAL + "technical")]
    s.now += dt.timedelta(minutes=1)
    assert R.record(s, other, "2").startswith("sealed") and s.firsts() == {FIRST + "_1": "done"}
    assert sorted(v for n, v in s.went.items() if "_proof_" in n) == [("proof", R.REHEARSAL + LIST2), ("proof", R.REHEARSAL + "technical")]
    assert _parts(s) == ({MAIN, LIST2}, {MAIN, LIST2})


def test_a13_one_receipt_with_both_lists_takes_the_name_once():
    T = S.T
    rows = [T.row("QQA-B.US"), T.row("QQS.US", labels=SECOND, Rank=901)]
    page = [*T.REB_PAGE[:-1], ["1", "QQS.US"]]
    both_ = T.receipt(T.bound(rows, reb=dict(T.listed(page=page), page_sha256=T.pp.page_sha(page, "rebound_watch"))))
    s = Slow()
    assert R.record(s, both_, "1") == "sealed" and s.went[FIRST + "_1"] == ("proof", R.REHEARSAL + MAIN) and s.firsts() == {FIRST + "_1": "done"}
    assert [v for n, v in s.went.items() if "_proof_" in n] == [("proof", R.REHEARSAL + LIST2)] and _parts(s) == ({MAIN, LIST2}, {MAIN, LIST2})


def test_a13_a_rehearsal_and_a_day_of_record_have_each_their_own_first():
    T = S.T
    s = Slow()
    assert R.record(s, T.receipt(), "1") == "sealed" and R.record(s, T.of_record(), "2") == "sealed"
    assert s.firsts() == {FIRST + "_1": "done", FIRST.replace("rehearsal-", "") + "_1": "done"}
    assert s.went[FIRST.replace("rehearsal-", "") + "_1"] == ("proof", MAIN) and _parts(s, False) == _parts(s) and MAIN in _parts(s)[0]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other", ["QQA.B.US", "QQAB.US"])
def test_a13_while_the_first_proof_is_under_way_nothing_else_is_proved_not_by_its_own_list_either(reverse, other):
    """P1-1: "A competing proof must wait while the earlier conflicting grant remains outstanding." The list's own next run waits as the other list's does, and
    so does a list of other securities: what the load under way will be is not known by its name."""
    slow, fast = _receipts("OPEN", other)[::-1 if reverse else 1]
    s = Slow(hold=1)
    with pytest.raises(ConnectionError):
        R.record(s, slow, "1")
    for n, r in enumerate((slow, fast, slow), 2):
        s.now += dt.timedelta(minutes=1)
        with pytest.raises(R.Pending, match="a job of this name is running"):
            R.record(s, r, str(n))
        assert _parts(s) == (set(), set()) and s.firsts() == {FIRST + "_1": "running"} and "proof" not in s.kinds()
    s.land()
    mine, theirs = (LIST2, MAIN) if reverse else (MAIN, LIST2)
    assert _parts(s) == ({mine}, {mine})
    word = R.record(s, fast, "5")                                             # the technical seal that the first run left is proved here, whatever becomes of this list
    assert word == "sealed: a receipt of an earlier run is the decision", word
    assert _parts(s) == (({mine, theirs},) * 2 if other == "QQAB.US" else ({mine},) * 2) and s.firsts() == {FIRST + "_1": "done"}
    assert R.record(s, fast, "6").startswith("already sealed" if other == "QQAB.US" else "refused: the other list holds the security")
    assert R.record(s, slow, "7").startswith("already sealed") and _parts(s)[0] == ({mine, theirs} if other == "QQAB.US" else {mine})


@pytest.mark.parametrize("next_is", ["its own list", "the other list"])
def test_a13_a_first_proof_whose_load_failed_for_good_gives_the_name_on(next_is):
    """The job of the name failed: nothing was loaded, and BigQuery says so. The next number of the name is the next one's, whoever comes; the one after it is second."""
    slow, fast = _receipts("OPEN", "QQA.B.US")
    s = Slow(lose=1)
    with pytest.raises(ConnectionError):
        R.record(s, slow, "1")
    assert s.firsts() == {FIRST + "_1": "failed"} and _parts(s) == (set(), set())
    s.now += dt.timedelta(minutes=1)
    first, second = (slow, fast) if next_is == "its own list" else (fast, slow)
    assert R.record(s, first, "2").startswith("sealed") and s.firsts() == {FIRST + "_1": "failed", FIRST + "_2": "done"}
    won = MAIN if next_is == "its own list" else LIST2
    assert s.went[FIRST + "_2"] == ("proof", R.REHEARSAL + won) and _parts(s) == ({won}, {won})
    assert R.record(s, second, "3").startswith("refused: the other list holds the security") and _parts(s) == ({won}, {won})


@pytest.mark.parametrize("state", ["unknown", "running"])
def test_a13_a_first_proof_whose_end_is_not_known_is_waited_for_like_one_that_runs(state):
    """BigQuery does not say what became of the job of the name: it may load its proof yet. The next number of the name is taken only after a job that
    failed for good."""
    slow, fast = _receipts("OPEN", "QQA.B.US")
    s = Slow(lose=1)
    with pytest.raises(ConnectionError):
        R.record(s, slow, "1")
    s.names[FIRST + "_1"] = state
    for r in (fast, slow):
        with pytest.raises(R.Pending, match="a job of this name is %s" % state):
            R.record(s, r, "2")
    assert s.firsts() == {FIRST + "_1": state} and _parts(s) == (set(), set()) and "proof" not in s.kinds()


def test_a13_three_loads_that_failed_for_good_leave_no_name_and_no_authority():
    slow, fast = _receipts("OPEN", "QQA.B.US")
    s = Slow(lose=R.SEAL_TRIES)
    for n in range(R.SEAL_TRIES):
        with pytest.raises(ConnectionError):
            R.record(s, slow, str(n))
    for r in (slow, fast):
        with pytest.raises(RuntimeError, match="every job of this name has failed"):
            R.record(s, r, "9")
    assert _parts(s) == (set(), set()) and set(s.firsts().values()) == {"failed"} and len(s.firsts()) == R.SEAL_TRIES


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("other", ["QQA.B.US", "QQAB.US"])
def test_a13_a_first_proof_that_another_run_wrote_since_the_last_reading_stops_this_one(reverse, other):
    """Two runs at once, and the other one's whole proof falls between this run's last reading and its own load: the name is taken, its job is done, and what
    it loaded is not this run's. "Another final read alone is insufficient": this run writes no proof, and the next one reads what is there."""
    mine, others = _receipts("OPEN", other)[::-1 if reverse else 1]

    class Between(Slow):
        inside = False

        def add(self, r, job_id):
            if r["row_kind"] == "proof" and not self.inside and not self.firsts():
                self.inside = True
                assert R.record(self, others, "the other run").startswith("sealed")
                self.inside = False
            return super().add(r, job_id)
    s = Between()
    with pytest.raises(R.Pending, match="the first proof of the session was written by another job since the last reading"):
        R.record(s, mine, "1")
    me, them = (LIST2, MAIN) if reverse else (MAIN, LIST2)
    assert s.went[FIRST + "_1"] == ("proof", R.REHEARSAL + them) and _parts(s) == ({them}, {them}) and R.REHEARSAL + me in {r["kind"] for r in s.seals()}
    word = R.record(s, mine, "2")
    assert word.startswith("sealed" if other == "QQAB.US" else "refused: the other list holds the security"), word
    assert _parts(s) == (({me, them},) * 2 if other == "QQAB.US" else ({them},) * 2) and s.firsts() == {FIRST + "_1": "done"}


@pytest.mark.parametrize("seed", range(60))
def test_a13_what_the_store_has_once_given_a_list_it_never_takes_back(seed):
    """Random runs of two lists on a store whose proofs' loads are under way, fail for good or go in, in any order, and end at any time. After every step the
    two readers say the same; a list that had its decision keeps it; and two lists that hold one security never have theirs together."""
    rnd = random.Random(1300 + seed)
    other = rnd.choice(["QQA-B.US", "QQA.B.US", "QQA.B.US", "QQAB.US"])
    lists = _receipts(rnd.choice(["OPEN", "WAIT", "EXECUTED"]), other)
    s = Slow()
    had, lost = set(), 0
    for n in range(rnd.randrange(6, 16)):
        s.now += dt.timedelta(seconds=rnd.randrange(1, 90))
        what = rnd.choice(["run", "run", "run", "land"]) if s.pending else "run"
        if what == "land":
            s.pending.insert(0, s.pending.pop(rnd.randrange(len(s.pending))))
            s.land()
        else:
            how = rnd.choice(["hold", "hold", "lose", "in", "in", "in"]) if n else "hold"      # the first run's proof is under way, more often than not
            s.hold, s.lose = int(how == "hold"), int(how == "lose" and lost < 2)
            lost += s.lose
            try:
                R.record(s, lists[n % 2] if n < 2 else rnd.choice(lists), str(n))      # the two lists first, one after the other
            except (ConnectionError, R.Pending):
                pass
            lost -= s.lose                                                    # one that was not used is not counted
            s.hold = s.lose = 0
        now, proved = _parts(s)
        assert now == proved and had <= now and (other == "QQAB.US" or len(now) <= 1), (seed, n, what, had, now)
        had = now
    while s.pending:
        s.land()
    for r in (*lists, *lists):
        s.now += dt.timedelta(seconds=30)
        R.record(s, r, "end")
    now, proved = _parts(s)
    assert now == proved and had <= now and len(now) == (2 if other == "QQAB.US" else 1), (seed, had, now)


# ---------------------------------------------------------------- A13: a holding whose rows name two sectors (P1-2 of the same review)
def _sectors(monkeypatch, tmp_path, rows, held_, limit="2"):
    """The day and the kinds with the source rows `rows` beside the two of every test, these lots, one seat and the limit of holdings in a sector."""
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_SECTOR_HELD_MAX", limit)
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES, *rows])
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(*[lot(x) for x in held_]))
    day, _ = sealed(b, monkeypatch, tmp_path)
    return day, S.kinds(b), b


@pytest.mark.parametrize("order", [(0, 1, 2), (2, 1, 0), (1, 2, 0), (1, 0, 2)])
def test_a13_a_holding_is_counted_once_in_every_sector_that_its_rows_name(fills, monkeypatch, tmp_path, order):
    """One security under three spellings, in Technology, Energy and Utilities, and one more holding in each of the first two: the limit of two is reached in
    both, in whatever order the rows stand, and neither the Technology name nor the Energy name is bought."""
    rows = [S.src("QQZ.B.US", "50", "70", "51", "Information Technology"), S.src("QQZ-B.US", "50", "70", "51", "Energy"), S.src("QQZ/B.US", "50", "70", "51", "Utilities")]
    more = [S.src("QQC.US", "50", "70", "51", "Technology"), S.src("QQD.US", "50", "70", "51", "Energy")]
    day, kinds, _b = _sectors(monkeypatch, tmp_path, [*[rows[i] for i in order], *more], ["QQZ-B.US", "QQC.US", "QQD.US"])
    assert day != "BUY" and "PICK" not in (kinds["QQA.US"], kinds["QQB.US"]), (day, kinds)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("sectors", [("Technology", "Information Technology"), ("Technology", ""), ("Technology", "Technology"), ("", "")])
def test_a13_two_spellings_of_one_sector_or_a_row_without_one_count_the_holding_once(fills, monkeypatch, tmp_path, reverse, sectors):
    """ "It should not increase the actual number of holdings reported": the one holding stands once in Technology, the limit of two is not reached, and the
    Technology name is bought. With no sector on any row it is counted nowhere, as before."""
    rows = [S.src("QQZ.B.US", "50", "70", "51", sectors[0]), S.src("QQZ-B.US", "50", "70", "51", sectors[1])][::-1 if reverse else 1]
    day, kinds, _b = _sectors(monkeypatch, tmp_path, rows, ["QQZ-B.US"])
    assert day == "BUY" and kinds["QQA.US"] == "PICK", (day, kinds)


@pytest.mark.parametrize("reverse", [False, True])
def test_a13_the_disagreement_holds_back_only_what_depends_on_it(fills, monkeypatch, tmp_path, reverse):
    """The holding's rows say Energy and Utilities; the other holding is in Technology. The Technology name does not depend on which of the two is so: with a
    limit of two it is bought. With a limit of one it is held back by the holding that is in Technology beyond doubt, and the Energy name by the one in doubt."""
    rows = [S.src("QQZ.B.US", "50", "70", "51", "Energy"), S.src("QQZ-B.US", "50", "70", "51", "Utilities"), S.src("QQC.US", "50", "70", "51", "Technology")]
    rows = rows[::-1] if reverse else rows
    day, kinds, _b = _sectors(monkeypatch, tmp_path, rows, ["QQZ-B.US", "QQC.US"])
    assert day == "BUY" and kinds["QQA.US"] == "PICK"


# ---------------------------------------------------------------- A14: a write that does not end takes no withdrawal with it (ChatGPT's review of 8cec5573; its own cases: tests/test_attempt_review_8cec5573.py)
class Stuck(Slow):
    """A store in which the load of one kind of row begins and does not end (`stuck`: (row_kind, list)), or has failed for good under every name (`dead`), and whose
    clock can reach the open while a job that runs is asked for (`closes`). It counts what was tried."""

    def __init__(self, stuck=None, dead=None, closes=False, **kw):
        super().__init__(**kw)
        self.stuck, self.dead, self.closes, self.tried = stuck, dead, closes, []

    def _is(self, r, what):
        return what is not None and r["row_kind"] == what[0] and (what[0] == "body" or r["kind"].endswith(what[1]))      # a body is of the whole receipt

    def add(self, r, job_id):
        self.tried.append(r["row_kind"])
        if self._is(r, self.dead):
            self.names[job_id] = "failed"
            return False
        if self._is(r, self.stuck) and job_id not in self.names:
            self.names[job_id] = "running"
            raise ConnectionError("the load is under way")
        return super().add(r, job_id)

    def job(self, job_id):
        what = super().job(job_id)
        if self.closes and what == "running":
            self.now = R.window_of(DAY_)[1]
        return what


def _both(monkeypatch, s, of_record=False):
    """(the two purchases, the receipt of both lists, what makes the receipt of the look after it in which one of them is withdrawn): the reviewer's own day."""
    T = S.T
    monkeypatch.setattr(T, "NOW", s.now)
    cls = (lambda r: dict(r, **{"class": "of record", "rehearsal_because": []})) if of_record else (lambda r: r)
    pair = [T.row(), T.row("QQB.US", Rank=901, labels=SECOND)]

    def gone(i):
        s.now += dt.timedelta(minutes=5)
        monkeypatch.setattr(T, "NOW", s.now)
        after = pair.copy()
        after[i] = dict(pair[i], Status="INVALIDATED")
        return cls(T.gone(after, at=(s.now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")))
    return pair, cls(T.receipt(T.run(pair))), gone


def _taken(s, of_record=False):
    return list(R.withdrawals_of(s.data, DAY_, not of_record))


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("what", ["seal", "body"])
def test_a14_a_load_of_the_main_list_that_does_not_end_takes_no_withdrawal_of_the_other_list_with_it(monkeypatch, what, of_record):
    """The other list is proved. The main list's seal, or the body that it would be sealed with, is under way when the plan withdraws the other list's purchase. The run
    stops as before, and grants nothing; the withdrawal is written, with its proof, once."""
    s = Stuck()
    pair, opened, gone = _both(monkeypatch, s, of_record)
    ns = "" if of_record else R.REHEARSAL
    R.record(s, opened, "1", lambda: ["calendar"])
    assert set(R.sealed(s.data, DAY_)) == {ns + LIST2}
    s.stuck, rows_ = (what, MAIN), len(s.data)
    late = gone(1)
    with pytest.raises(ConnectionError):
        R.record(s, late, "2")                                                # what is withdrawn comes before what is granted (P1-1 of the review of 365e9dfd)
    assert _taken(s, of_record) == [(LIST2, "QQB.US")] and s.kinds()[rows_:rows_ + 2] == ["withdrawal", "withdrawal_proof"]
    rows_ = len(s.data) - 2
    with pytest.raises(R.Pending, match="a job of this name is running"):
        R.record(s, late, "3")
    assert set(R.sealed(s.data, DAY_)) == {ns + LIST2}                         # nothing is granted while the load is under way
    with pytest.raises(R.Pending):
        R.record(s, late, "4")
    assert _taken(s, of_record) == [(LIST2, "QQB.US")] and len(s.data) == rows_ + 2      # and it is written once


def test_a14_a_first_proof_that_ended_since_the_last_reading_is_read_before_the_withdrawals(monkeypatch):
    """The main list's proof is under way; it ends while the other list's run asks for the name that the two share. That run is stopped - and reads again: the main
    list is proved now, and its purchase, which the plan has withdrawn, is taken back by this very run."""
    class Lands(Slow):
        def add(self, r, job_id):
            if self.pending and job_id == FIRST + "_1":
                self.land()
            return super().add(r, job_id)
    s = Lands(hold=1)
    pair, opened, gone = _both(monkeypatch, s)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1")
    assert not R.sealed(s.data, DAY_) and s.firsts() == {FIRST + "_1": "running"}
    with pytest.raises(R.Pending, match="the first proof of the session was written by another job since the last reading"):
        R.record(s, gone(0), "2")
    assert R.REHEARSAL + MAIN in R.sealed(s.data, DAY_) and _taken(s) == [(MAIN, "QQA.US")]


def test_a14_three_loads_that_failed_for_good_take_no_withdrawal_with_them(monkeypatch):
    """"Exhaustion of the three failed attempts may leave the session without authority. Neither should suppress a withdrawal that can already be established."""
    s = Stuck()
    pair, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    s.dead = ("seal", MAIN)
    with pytest.raises(RuntimeError, match="^every job of this name has failed$"):
        R.record(s, gone(1), "2")
    assert _taken(s) == [(LIST2, "QQB.US")] and set(R.sealed(s.data, DAY_)) == {R.REHEARSAL + LIST2}


@pytest.mark.parametrize("closes", [True, False])
def test_a14_after_the_open_a_load_that_does_not_end_takes_back_nothing(monkeypatch, closes):
    """"Keep the deadline tests for withdrawals whose evidence first becomes available at or after the open." The main list's proof ends while the other list's run asks for
    the shared name, and the reading after that stop is of the open: nothing is written by it. A minute earlier it is."""
    class Lands(Slow):
        def add(self, r, job_id):
            if self.pending and job_id == FIRST + "_1":
                self.land()
                if closes:
                    self.now = R.window_of(DAY_)[1]
            return super().add(r, job_id)
    s = Lands(hold=1, now=S.T.NOW + dt.timedelta(minutes=80))
    pair, opened, gone = _both(monkeypatch, s)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1")
    with pytest.raises(R.Pending):
        R.record(s, gone(0), "2")
    assert R.REHEARSAL + MAIN in R.sealed(s.data, DAY_) and _taken(s) == ([] if closes else [(MAIN, "QQA.US")])
    assert ("withdrawal" in s.kinds()) is not closes


def test_a14_a_run_whose_proofs_are_read_back_at_the_open_takes_back_nothing(monkeypatch):
    """The same deadline where nothing stopped the run: its proofs are read back as the session opens. They stand, and no withdrawal work is begun then."""
    class AtTheOpen(Stuck):
        armed = hot = False

        def add(self, r, job_id):
            self.hot = self.hot or self.armed and r["row_kind"] == "proof"
            return super().add(r, job_id)

        def rows(self, day):
            if self.hot:
                self.now = R.window_of(DAY_)[1]
            return super().rows(day)
    s = AtTheOpen(now=S.T.NOW + dt.timedelta(minutes=80))
    pair, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    late, s.armed = gone(1), True
    assert R.withdrawn_since(opened, late, LIST2, s.now) == ["QQB.US"]
    begun, real = [], R.withdraw
    monkeypatch.setattr(R, "withdraw", lambda store, receipt, rows, now, run_id: begun.append(now) or real(store, receipt, rows, now, run_id))
    assert R.record(s, late, "2") == "sealed; 1 purchase(s) withdrawn since" and s.now == R.window_of(DAY_)[1]
    assert begun and all(at < R.window_of(DAY_)[1] for at in begun)           # work at each reading before the open, and none at the read-back
    assert _taken(s) == [(LIST2, "QQB.US")] and set(R.sealed(s.data, DAY_)) == {R.REHEARSAL + MAIN, R.REHEARSAL + LIST2}


def test_a14_a_load_that_does_not_end_writes_nothing_where_the_plan_withdrew_nothing(monkeypatch):
    """The withdrawal's own evidence decides, as before: the receipt of the look that withdrew nothing takes nothing back, and neither does one of another cut."""
    s = Stuck()
    pair, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    s.stuck = ("seal", MAIN)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "2")
    rows_ = len(s.data)
    late = gone(1)
    other = copy.deepcopy(late)
    other["evidence"]["publication"]["cut"] = dict(other["evidence"]["publication"]["cut"], at="2027-01-04T11:00:00Z")
    assert R.withdrawn_since(opened, late, LIST2, s.now) == ["QQB.US"] and R.withdrawn_since(opened, other, LIST2, s.now) == []
    for r in (opened, other):
        with pytest.raises(R.Pending):
            R.record(s, r, "3")
        assert _taken(s) == [] and [k for k in s.kinds()[rows_:] if k.startswith("withdrawal")] == []


def test_a14_the_withdrawal_works_own_stop_is_answered_with_nothing_more(monkeypatch):
    """The load of the withdrawal itself is under way. The run that finds it so stops there, as before: it does not go through the withdrawals a second time."""
    s = Stuck()
    pair, opened, gone = _both(monkeypatch, s)
    assert R.record(s, opened, "1") == "sealed"
    s.stuck = ("withdrawal", LIST2)
    late = gone(1)
    with pytest.raises(ConnectionError):
        R.record(s, late, "2")
    s.tried.clear()
    reads = s.step
    with pytest.raises(R.Pending, match="a job of this name is running"):
        R.record(s, late, "3")
    assert s.tried == ["withdrawal"] and _taken(s) == []
    again = s.step - reads
    s.stuck, s.names = None, {k: v for k, v in s.names.items() if v != "running"}
    assert R.record(s, late, "4") == "already sealed: 1 purchase(s) withdrawn since" and _taken(s) == [(LIST2, "QQB.US")]
    assert again == 2                                                         # the first reading and the load that was asked for: no reading after the stop


def test_a14_another_failure_is_no_occasion_to_write(monkeypatch):
    """Only a write that did not end is answered: a seal that was not read back, or a store that does not answer, leaves the store as it is."""
    s = Stuck()
    pair, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    late = gone(1)

    class Blind(Stuck):
        def rows(self, day):
            got = super().rows(day)
            return [r for r in got[0] if not (r["row_kind"] == "seal" and r["kind"].endswith(MAIN))], got[1], got[2]
    s.cut = (s.step + 1, "before")
    with pytest.raises(ConnectionError):
        R.record(s, late, "2")
    assert _taken(s) == [] and "withdrawal" not in s.kinds()                  # the store did not answer the first reading: nothing is established
    b = Blind(now=s.now)
    b.data, b.names = s.data, s.names
    with pytest.raises(RuntimeError, match="a seal was not read back"):
        R.record(b, late, "3")
    assert b.kinds().count("withdrawal") == 1 and _taken(b) == [(LIST2, "QQB.US")] and b.kinds()[-1] == "seal"      # written before the grant, and nothing after the failure


@pytest.mark.parametrize("seed", range(40))
def test_a14_whatever_does_not_end_a_withdrawal_that_is_due_is_written_by_the_run_that_reads_it(monkeypatch, seed):
    """Random days: one list or both proved first; then a seal or a body of the main list that does not end, or one of them or its proof that fails for good, or all that
    goes in, while the plan withdraws a purchase of a proved list. Whatever the run says, the withdrawal is there after it, once, and no list has lost what it had."""
    rnd = random.Random(1400 + seed)
    s = Stuck(now=S.T.NOW + dt.timedelta(minutes=rnd.choice([0, 30, 84])))
    pair, opened, gone = _both(monkeypatch, s, rnd.random() < 0.3)
    of_record = opened["class"] == "of record"
    ns = "" if of_record else R.REHEARSAL
    both = rnd.random() < 0.4
    assert R.record(s, opened, "1", None if both else (lambda: ["calendar"])).startswith("sealed")
    had = set(R.sealed(s.data, DAY_))
    assert had == ({ns + MAIN, ns + LIST2} if both else {ns + LIST2})
    i = rnd.choice([0, 1]) if both else 1
    how = rnd.choice(["stuck", "stuck", "dead", "in"])
    what = (rnd.choice(["seal", "body"] if how == "stuck" else ["seal", "body", "proof"]), MAIN)      # a proof that is not the first has a new name with every run: no job to wait for
    late = gone(i)
    if how == "stuck" and not both:
        s.stuck = what
        with pytest.raises(ConnectionError):
            R.record(s, late, "2")
    elif how == "dead" and not both:
        s.dead = what
    try:
        word = R.record(s, late, "3")
    except RuntimeError as stop:
        word = type(stop).__name__
    assert _taken(s, of_record) == [(R.SOURCES[i], pair[i]["Symbol"])], (seed, how, what, both, word)
    assert had <= set(R.sealed(s.data, DAY_)) and s.kinds().count("withdrawal") == s.kinds().count("withdrawal_proof") == 1
    if both or how == "in":
        assert "1 purchase(s) withdrawn since" in word, word


# ---------------------------------------------------------------- A15: what is withdrawn comes before what is granted, and none holds another back (ChatGPT's review of 365e9dfd)
def _all_gone(monkeypatch, s, pair, of_record=False):
    """The receipt of the look in which both purchases are withdrawn."""
    s.now += dt.timedelta(minutes=5)
    monkeypatch.setattr(S.T, "NOW", s.now)
    r = S.T.gone([dict(x, Status="INVALIDATED") for x in pair], at=(s.now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    return dict(r, **{"class": "of record", "rehearsal_because": []}) if of_record else r


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("busy", [MAIN, LIST2])
@pytest.mark.parametrize("what", ["withdrawal", "withdrawal_proof"])
@pytest.mark.parametrize("how", ["stuck", "dead"])
def test_a15_one_withdrawal_that_cannot_be_written_leaves_the_other(monkeypatch, of_record, busy, what, how):
    """Its load is under way, or every job of its name has failed. The other one is written by the very run that meets the failure, the failure is raised at the end, and
    each was tried once."""
    s = Stuck()
    pair, opened, _gone = _both(monkeypatch, s, of_record)
    assert R.record(s, opened, "1") == "sealed"
    late = _all_gone(monkeypatch, s, pair, of_record)
    setattr(s, how, (what, busy))
    s.tried.clear()
    with pytest.raises(ConnectionError if how == "stuck" else RuntimeError):
        R.record(s, late, "2")
    free = {MAIN: (LIST2, "QQB.US"), LIST2: (MAIN, "QQA.US")}[busy]
    assert _taken(s, of_record) == [free]
    assert s.tried.count("withdrawal") == (1 + R.SEAL_TRIES if how == "dead" and what == "withdrawal" else 2)
    if what == "withdrawal":
        rows_ = len(s.data)
        with pytest.raises(R.Pending if how == "stuck" else RuntimeError):
            R.record(s, late, "3")
        assert _taken(s, of_record) == [free] and len(s.data) == rows_        # and nothing is written twice
    setattr(s, how, None)
    s.names = {k: v for k, v in s.names.items() if v == "done"}
    assert "1 purchase(s) withdrawn since" in R.record(s, late, "4") and set(_taken(s, of_record)) == {(MAIN, "QQA.US"), (LIST2, "QQB.US")}


def test_a15_a_withdrawal_that_cannot_be_written_grants_nothing(monkeypatch):
    """"Preserve the pending failure at the end and grant nothing through it": the main list's seal is not begun while the other list's withdrawal is under way."""
    s = Stuck()
    _pair_, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    late, s.stuck = gone(1), ("withdrawal", LIST2)
    before = len(s.data)
    for n, stop in enumerate((ConnectionError, R.Pending), 2):
        with pytest.raises(stop):
            R.record(s, late, str(n))
        assert len(s.data) == before and set(R.sealed(s.data, DAY_)) == {R.REHEARSAL + LIST2} and "seal" not in s.tried[-1:]


@pytest.mark.parametrize("dies", ["reading", "open"])
def test_a15_after_a_failure_the_next_one_needs_a_reading_of_its_own_before_the_open(monkeypatch, dies):
    """The first withdrawal's answer is lost, and then the store does not answer, or answers at the open: the other one is not written, and the first failure is raised."""
    class Dies(Stuck):
        hit = False

        def add(self, r, job_id):
            try:
                return super().add(r, job_id)
            except ConnectionError:
                self.hit = True
                raise

        def rows(self, day):
            if self.hit and dies == "reading":
                raise TimeoutError("no answer")
            if self.hit:
                self.now = R.window_of(DAY_)[1]
            return super().rows(day)
    s = Dies()
    pair, opened, _gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.stuck = _all_gone(monkeypatch, s, pair), ("withdrawal", MAIN)
    with pytest.raises(ConnectionError, match="the load is under way"):
        R.record(s, late, "2")
    assert _taken(s) == [] and "withdrawal" not in s.kinds()


def test_a15_after_a_withdrawal_the_grant_goes_on_from_a_new_reading_and_its_clock(monkeypatch):
    """The withdrawal takes the last minute: it stands, and nothing is granted after the open. In time, the grant follows and the word says both."""
    class Last(Stuck):
        def add(self, r, job_id):
            ok = super().add(r, job_id)
            if r["row_kind"] == "withdrawal_proof" and self.closes:
                self.now = R.window_of(DAY_)[1] - dt.timedelta(seconds=1)
                self.armed = 2
            return ok

        def rows(self, day):
            if getattr(self, "armed", 0):
                self.armed -= 1
                if not self.armed:
                    self.now = R.window_of(DAY_)[1]
            return super().rows(day)
    for closes in (True, False):
        with monkeypatch.context() as m:
            s = Last(closes=closes)
            _p, opened, gone = _both(m, s)
            R.record(s, opened, "1", lambda: ["calendar"])
            word = R.record(s, gone(1), "2")
            assert _taken(s) == [(LIST2, "QQB.US")]
            assert word == ("too late: nothing granted; 1 purchase(s) withdrawn since" if closes else "sealed; 1 purchase(s) withdrawn since")
            assert (R.REHEARSAL + MAIN in R.sealed(s.data, DAY_)) is not closes


class Landing(Stuck):
    """Stuck, and a first proof that is under way ends when a row of the kind `lands` is written."""
    lands = None

    def add(self, r, job_id):
        if self.pending and r["row_kind"] == self.lands:
            self.land()
        return super().add(r, job_id)


@pytest.mark.parametrize("ends", ["not sealed", "three seals failed", "a seal under way"])
def test_a15_a_proof_that_ends_while_the_run_is_at_work_is_taken_back_by_that_run(monkeypatch, ends):
    """The other list's proof is under way when the run begins, so that nothing is established yet; it ends while the main list's body is written. Whether the run then
    ends by itself, or by three seals that failed for good, or by one that is under way, its last reading shows the proof, and the withdrawal is written."""
    s = Landing(hold=0)
    _p, opened, gone = _both(monkeypatch, s)
    s.hold = 1
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1", lambda: ["calendar"])
    assert not R.sealed(s.data, DAY_) and s.firsts() == {FIRST + "_1": "running"}
    late, s.lands = gone(1), "body"
    if ends == "not sealed":
        assert R.record(s, late, "2", lambda: ["calendar"]).endswith("1 purchase(s) withdrawn since")
    elif ends == "three seals failed":
        s.dead = ("seal", MAIN)
        with pytest.raises(RuntimeError, match="^every job of this name has failed$"):
            R.record(s, late, "2")
    else:
        s.names["tfb_receipt_seal_%s_%s_1" % (DAY_.replace("-", ""), R.REHEARSAL + MAIN)] = "running"
        with pytest.raises(R.Pending):
            R.record(s, late, "2")
    assert _taken(s) == [(LIST2, "QQB.US")]


@pytest.mark.parametrize("second", ["fails too", "is read back at the open"])
def test_a15_the_first_failure_is_the_one_that_is_raised(monkeypatch, second):
    class Two(Stuck):
        def add(self, r, job_id):
            if r["row_kind"] == "withdrawal" and r["kind"].endswith(LIST2):
                if second == "fails too":
                    raise TimeoutError("the second one")
                self.now = R.window_of(DAY_)[1]
            return super().add(r, job_id)
    s = Two()
    pair, opened, _gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.stuck = _all_gone(monkeypatch, s, pair), ("withdrawal", MAIN)
    with pytest.raises(ConnectionError, match="the load is under way"):
        R.record(s, late, "2")
    assert _taken(s) == []


@pytest.mark.parametrize("both", [False, True])
def test_a15_a_withdrawal_whose_proof_is_not_read_back_is_not_said(monkeypatch, both):
    class Blind(Stuck):
        def rows(self, day):
            got = super().rows(day)
            return [r for r in got[0] if r["row_kind"] != "withdrawal_proof"], got[1], got[2]
    s = Blind()
    pair, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    with pytest.raises(RuntimeError, match="a withdrawal's proof was not read back"):
        R.record(s, _all_gone(monkeypatch, s, pair) if both else gone(1), "2")


@pytest.mark.parametrize("second", [0, -1])
def test_a15_a_withdrawal_that_is_read_back_at_the_open_has_no_proof(monkeypatch, second):
    class Slowly(Stuck):
        def add(self, r, job_id):
            if r["row_kind"] == "withdrawal":
                self.now = R.window_of(DAY_)[1] + dt.timedelta(seconds=second)
            return super().add(r, job_id)
    s = Slowly()
    _p, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    word = R.record(s, gone(1), "2")
    assert ("withdrawal_proof" in s.kinds()) is (second < 0) and (_taken(s) == []) is (second == 0)
    assert word == ("too late: a withdrawal was not read back before the open and does not count" if second == 0 else "already sealed: 1 purchase(s) withdrawn since")


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("fails", ["seal", "proof", "open", "withdrawal", None])
@pytest.mark.parametrize("shows", ["body", "seal"])
def test_a15_a_proof_that_shows_in_a_later_reading_is_taken_back_before_the_next_grant(monkeypatch, of_record, shows, fails):
    """The other list's proof ends while the main list's body, or its seal, is written, and shows in the reading after that. The grant that comes next loses its answer, or
    takes the last minute; the withdrawal is there all the same. And where the withdrawal is the write that fails, no later grant is begun."""
    class Late(Landing):
        def add(self, r, job_id):
            if fails == "open" and r["row_kind"] == "proof" and r["kind"].endswith(MAIN):
                self.now = R.window_of(DAY_)[1]
            return super().add(r, job_id)
    s = Late(now=S.T.NOW + dt.timedelta(minutes=80))
    _p, opened, gone = _both(monkeypatch, s, of_record)
    s.hold = 1
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1", lambda: ["calendar"])
    late, s.lands, rows_ = gone(1), shows, len(s.data)
    if fails in ("seal", "proof"):
        s.stuck = (fails, MAIN)
    if fails == "withdrawal":
        s.stuck = (fails, LIST2)
    try:
        R.record(s, late, "2")
    except (ConnectionError, RuntimeError):
        pass
    kinds, ns = s.kinds()[rows_:], "" if of_record else R.REHEARSAL
    if (fails, shows) == ("seal", "seal"):                                    # that seal's own answer was lost: no reading showed the proof, and nothing is written for it
        assert _taken(s, of_record) == [] and R.record(s, late, "3", lambda: ["calendar"]).endswith("1 purchase(s) withdrawn since")
        return
    if fails == "withdrawal":
        assert _taken(s, of_record) == [] and ns + MAIN not in R.sealed(s.data, DAY_) and kinds.count("seal") == (1 if shows == "seal" else 0)
        return
    assert _taken(s, of_record) == [(LIST2, "QQB.US")] and kinds.index("withdrawal_proof") == kinds.index("withdrawal") + 1
    assert ns + MAIN not in R.sealed(s.data, DAY_) or [i for i, r in enumerate(s.data) if r["row_kind"] == "proof" and r["kind"].endswith(MAIN)][0] > s.kinds().index("withdrawal_proof")


def test_a15_a_reading_after_a_withdrawal_may_show_another_one_that_is_due(monkeypatch):
    """The main list's proof ends while the other list's withdrawal is written: the reading after that shows it, and its purchase is taken back before anything is granted."""
    class Late(Landing):
        def rows(self, day):
            got = super().rows(day)
            hide = self.hides and "withdrawal_proof" not in self.kinds()
            return [r for r in got[0] if not (hide and r["row_kind"] == "proof" and r["kind"].endswith(MAIN))], got[1], got[2]
    s = Late()
    s.hides = False
    pair, opened, _gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.hides = _all_gone(monkeypatch, s, pair), True
    n = len(s.data)
    word = R.record(s, late, "2")
    assert word == "already sealed: 2 purchase(s) withdrawn since" and set(_taken(s)) == {(MAIN, "QQA.US"), (LIST2, "QQB.US")}
    assert s.kinds()[n:] == ["withdrawal", "withdrawal_proof"] * 2


@pytest.mark.parametrize("changes", [True, False])
def test_a15_a_withdrawal_after_the_calendars_look_has_the_calendar_asked_once_more(monkeypatch, changes):
    """The other list's proof ends at the last look at the calendar. The withdrawal that is due then takes its time; a calendar run that began meanwhile is an
    outstanding attempt, and the main list has no first authority against it."""
    s = Landing(hold=1)
    _p, opened, gone = _both(monkeypatch, s)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1", lambda: ["calendar"])
    late, asked = gone(1), []

    def still():
        asked.append(s.kinds()[-1])
        if s.pending and "seal" in s.kinds() and any(r["row_kind"] == "seal" and r["kind"].endswith(MAIN) for r in s.data):
            s.land()
        return ["calendar"] if changes and "withdrawal_proof" in s.kinds() else []
    R.record(s, late, "2", still)
    assert _taken(s) == [(LIST2, "QQB.US")] and len(asked) == 3 and asked[-1] == "withdrawal_proof"
    assert (R.REHEARSAL + MAIN in R.sealed(s.data, DAY_)) is not changes


def test_a15_a_stop_of_the_withdrawal_work_during_a_grant_is_not_answered_as_a_pending_grant(monkeypatch):
    """"Keep withdrawal failures outside the grant's Pending handler": every job of the withdrawal's name has failed, at the reading after the body. It is tried once in this run."""
    s = Landing()
    _p, opened, gone = _both(monkeypatch, s)
    s.hold = 1
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1", lambda: ["calendar"])
    late, s.lands, s.dead = gone(1), "body", ("withdrawal", LIST2)
    s.tried.clear()
    with pytest.raises(RuntimeError, match="^every job of this name has failed$"):
        R.record(s, late, "2")
    assert s.tried.count("withdrawal") == R.SEAL_TRIES and "seal" not in s.tried and _taken(s) == []


@pytest.mark.parametrize("fails", [None, "withdrawal_proof", "open"])
@pytest.mark.parametrize("first", [MAIN, LIST2])
def test_a15_a_proof_that_shows_while_a_withdrawal_is_written_brings_its_own_purchase(monkeypatch, first, fails):
    """One list is proved, and the proof of the other ends while the first one's withdrawal is written: the reading after that row shows it. The first one's proof then goes in,
    or cannot be written, or takes the last minute; the other one's purchase is taken back all the same while the window is open."""
    other = LIST2 if first == MAIN else MAIN

    class Late(Stuck):
        hides = False

        def add(self, r, job_id):
            if fails == "open" and r["row_kind"] == "withdrawal_proof" and r["kind"].endswith(first):
                self.now = R.window_of(DAY_)[1]
            return super().add(r, job_id)

        def rows(self, day):
            got = super().rows(day)
            hide = self.hides and "withdrawal" not in self.kinds()
            return [r for r in got[0] if not (hide and r["row_kind"] == "proof" and r["kind"].endswith(other))], got[1], got[2]
    s = Late()
    pair, opened, _gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.hides = _all_gone(monkeypatch, s, pair), True
    if fails == "withdrawal_proof":
        s.dead = (fails, first)
        with pytest.raises(RuntimeError, match="^every job of this name has failed$"):
            R.record(s, late, "2")
        assert _taken(s) == [(other, {MAIN: "QQA.US", LIST2: "QQB.US"}[other])]
        return
    R.record(s, late, "2")
    assert set(source for source, _sym in _taken(s)) == ({first, other} if fails is None else {first})      # that proof is of a reading before the open; nothing is begun after it


@pytest.mark.parametrize("closes", [True, False])
def test_a15_the_last_check_begins_nothing_at_the_open(monkeypatch, closes):
    """The other list's proof shows first in the reading that checks what was written. At the open its purchase is not begun; a moment earlier it is taken back too."""
    class Late(Stuck):
        hides = False

        def rows(self, day):
            if self.hides and "withdrawal_proof" in self.kinds() and closes:
                self.now = R.window_of(DAY_)[1]
            got = super().rows(day)
            hide = self.hides and "withdrawal_proof" not in self.kinds()
            return [r for r in got[0] if not (hide and r["row_kind"] == "proof" and r["kind"].endswith(MAIN))], got[1], got[2]
    s = Late()
    pair, opened, _gone = _both(monkeypatch, s)
    R.record(s, opened, "1")
    late, s.hides = _all_gone(monkeypatch, s, pair), True
    R.record(s, late, "2")
    assert _taken(s) == ([(LIST2, "QQB.US")] if closes else [(MAIN, "QQA.US"), (LIST2, "QQB.US")]) and s.kinds().count("withdrawal") == (1 if closes else 2)


def test_a15_the_stop_of_a_grant_has_the_later_failure_behind_it(monkeypatch):
    class Lands(Stuck):
        def add(self, r, job_id):
            if self.pending and job_id == FIRST + "_1":
                self.land()
            return super().add(r, job_id)
    s = Lands(hold=1)
    _p, opened, gone = _both(monkeypatch, s)
    with pytest.raises(ConnectionError):
        R.record(s, opened, "1")
    s.stuck = ("withdrawal", MAIN)
    with pytest.raises(R.Pending, match="written by another job") as said_:
        R.record(s, gone(0), "2")
    assert isinstance(said_.value.__cause__, ConnectionError)


@pytest.mark.parametrize("closes", [True, False])
def test_a15_a_withdrawal_that_another_job_ended_is_not_proved_twice_and_the_grant_has_the_last_clock(monkeypatch, closes):
    """The withdrawal's proof of an earlier run ends as this run reads the row back. No second proof is written; and the main list is granted from a reading of its own
    after that, or, when that one is of the open, not at all."""
    class Other(Stuck):
        held = None

        def rows(self, day):
            if self.held and self.armed:
                self.armed -= 1
                if not self.armed:
                    r, job = self.held
                    self.held = None
                    self.names.pop(job)
                    assert super().add(r, job)
                    self.last = closes
            elif getattr(self, "last", False):
                self.now = R.window_of(DAY_)[1]
            return super().rows(day)

        def add(self, r, job_id):
            if r["row_kind"] == "withdrawal_proof" and self.held is None and not hasattr(self, "last"):
                self.held, self.names[job_id] = (r, job_id), "running"
                raise ConnectionError("the load is under way")
            return super().add(r, job_id)
    s = Other(now=S.T.NOW + dt.timedelta(minutes=80))
    _p, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    late, s.armed = gone(1), 0
    with pytest.raises(ConnectionError):
        R.record(s, late, "2")
    s.armed = 2                                                               # the first reading, and the one before its proof
    word = R.record(s, late, "3")
    assert _taken(s) == [(LIST2, "QQB.US")] and s.kinds().count("withdrawal_proof") == 1
    assert word == ("too late: nothing granted" if closes else "sealed") and (R.REHEARSAL + MAIN in R.sealed(s.data, DAY_)) is not closes


@pytest.mark.parametrize("of_record", [False, True])
@pytest.mark.parametrize("left", [7, 45])
def test_a16_what_a_reading_shows_as_done_is_not_read_for_again(monkeypatch, of_record, left):
    """Two main purchases and one of the second list have to be withdrawn seven seconds before the open. The first one's proof fails again in this run, the second one's
    arrives on the third reading. It costs no reading more, so the third purchase's withdrawal is still in time; the first one's own failure is what stops the run."""
    class Store(Stuck):
        lost, reads, held, ticking, first = 0, 0, None, False, None

        def add(self, r, job_id):
            if self.lost and r["row_kind"] == "withdrawal_proof":
                self.lost, self.first = self.lost - 1, self.first or r["sha256"]
                if not self.lost:
                    self.held, self.names[job_id] = (r, job_id), "running"
                raise ConnectionError("lost reply")
            if self.ticking:
                if r["row_kind"] == "withdrawal_proof" and r["sha256"] == self.first:
                    raise ConnectionError("the retry failed")
                self.now += dt.timedelta(seconds=2)
            return super().add(r, job_id)

        def rows(self, day):
            if self.ticking:
                self.reads += 1
                self.now += dt.timedelta(seconds=1)
                if self.reads == 3:
                    r, job = self.held
                    self.names.pop(job)
                    assert super().add(r, job)
            return super().rows(day)

    def cls(doc):
        return dict(doc, **{"class": "of record", "rehearsal_because": []}) if of_record else doc
    t, s, opens = S.T, Store(), R.window_of(DAY_)[1]
    picks = [t.row(), t.row("QQB.US", Rank=2), t.row("QQF.US", Rank=901, labels=SECOND)]
    R.record(s, cls(t.receipt(t.run(picks))), "1")
    s.now = opens - dt.timedelta(minutes=1)
    monkeypatch.setattr(t, "NOW", s.now)
    prior = cls(t.gone([dict(x, Status="INVALIDATED") for x in picks[:2]] + picks[2:], at="2027-01-04T14:27:00Z"))
    s.lost = 2
    with pytest.raises(ConnectionError, match="lost reply"):
        R.record(s, prior, "2")
    s.now = opens - dt.timedelta(seconds=left)
    monkeypatch.setattr(t, "NOW", s.now)
    gone = [dict(x, Status="INVALIDATED") for x in picks]
    a, b = prior["evidence"]["publication"], t.gone(gone, at="2027-01-04T14:29:00Z")["evidence"]["publication"]
    b["looks"].insert(1, a["looks"][-1])
    b["transitions"] = a["transitions"] + b["transitions"][-1:]
    late = cls(t.receipt(t.run(gone, pub=t.pp.cells(b))))
    s.ticking = True
    with pytest.raises(ConnectionError, match="the retry failed"):
        R.record(s, late, "3")
    assert set(_taken(s, of_record)) == {(MAIN, "QQB.US"), (LIST2, "QQF.US")}


class Elsewhere(Landing):
    """Landing, and the proof of a withdrawal that the run "other" writes ends as somebody reads the store for the second time after it."""
    delay = 0

    def add(self, r, job_id):
        if r["row_kind"] == "withdrawal_proof" and r["run_id"] == "other" and not self.delay:
            self.pending.append((r, job_id))
            self.names[job_id], self.delay = "running", 2
            raise ConnectionError("lost reply")
        return super().add(r, job_id)

    def rows(self, day):
        if self.delay == 1:
            self.land()
        self.delay = max(0, self.delay - 1)
        return super().rows(day)


@pytest.mark.parametrize("ends", ["sealed", "a seal under way", "too late"])
def test_a16_what_another_run_withdrew_is_no_word_of_this_one(monkeypatch, capsys, ends):
    """Another run's withdrawal makes the last look at the calendar old, as one of this run's does; the run's word and its message say nothing of it, because it is not
    this run's work."""
    s = Elsewhere(now=S.T.NOW + dt.timedelta(minutes=80))
    _p, opened, gone = _both(monkeypatch, s)
    R.record(s, opened, "1", lambda: ["calendar"])
    late, calls = gone(1), []

    def other():
        with pytest.raises(ConnectionError, match="lost reply"):
            R.record(s, late, "other")

    def still():
        calls.append(s.now)
        if len(calls) == 2 and ends == "sealed":
            other()
        return []
    capsys.readouterr()
    if ends == "sealed":
        assert R.record(s, opened, "2", still) == "sealed" and len(calls) == 3
    elif ends == "too late":
        other()
        real = s.rows

        def rows(day):
            out = real(day)
            if "withdrawal_proof" in s.kinds():                               # and that reading is of the open
                s.now = R.window_of(DAY_)[1]
            return out
        s.rows = rows
        s.delay = 2
        assert R.record(s, opened, "2", still) == "too late: nothing granted"
    else:
        add = s.add

        def busy(r, job_id):
            if r["row_kind"] == "seal" and r["kind"].endswith(MAIN) and r["run_id"] == "2":
                s.names[job_id] = "running"
                other()
                raise R.Pending("the load is under way")
            return add(r, job_id)
        s.add = busy
        with pytest.raises(R.Pending, match="under way"):
            R.record(s, opened, "2", still)
    assert _taken(s) == [(LIST2, "QQB.US")] and s.kinds().count("withdrawal_proof") == 1
    assert (R.REHEARSAL + MAIN in R.sealed(s.data, DAY_)) is (ends == "sealed")
    assert "withdrawn" not in capsys.readouterr().out


def test_a16_too_late_is_said_once_after_another_runs_withdrawal(monkeypatch):
    """Another run did the first withdrawal; the next one, that a later reading shows, is of the open. The word is the withdrawal's own, as if the other run had not been."""
    s = Landing(now=S.T.NOW + dt.timedelta(minutes=80))
    _p, opened, _gone = _both(monkeypatch, s)
    words = [R.ELSEWHERE, "too late: nothing withdrawn"]

    def withdraw(*_a):
        if len(words) == 1:
            s.now = R.window_of(DAY_)[1]
        return words.pop(0)
    monkeypatch.setattr(R, "withdraw", withdraw)
    assert R.record(s, opened, "1", lambda: []) == "too late: nothing withdrawn" and not words and not s.data
