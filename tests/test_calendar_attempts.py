"""run_calendar_sync 1.3.7, plan_publication 1.1.2, daily_plan 1.40.1 [FAILED-PUBLICATION]: a run of the calendar that asked the provider and
published nothing is seen. Invented symbols.

ChatGPT's ruling before the freeze: "At 4,357 previously unread names, the new run correctly exited 2 with zero writes. However, it had just
discovered a 12 November report while the preserved page still said 24 December. The subsequent cut issued BUY from the older evidence ...
A preserved page remains useful for recovery, but a known failed publication must prevent fresh economic authorization."
"""
import copy
import datetime as dt
import json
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
        assert "the mark of the calendar's last run is not there" in pp.technical(S.record(b)["cut"])["primary"] if cal is near else pp.technical(S.record(b)["cut"])["primary"]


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


def test_a5_only_the_main_list_waits_for_the_calendar():
    """PURE: what the receipt makes of calendar_now()."""
    rows = [{"Symbol": "QQA.US", "Kind": "PICK", "Status": "OPEN"}, {"Symbol": "QQB.US", "Kind": "PICK", "Status": "INVALIDATED"}, {"Symbol": "QQC.US", "Kind": "PICK", "Status": "EXECUTED"}]
    said = lambda fault="", **names: {"fault": fault, "names": {s + ".US": w for s, w in names.items()}}  # noqa: E731
    assert R.since_faults(None, rows) == R.since_faults(said(), rows) == R.since_faults(said(QQA="", QQB="near", QQC="near"), rows) == []
    assert "near" in R.since_faults(said(QQA="near"), rows)[0] and "left no record" in R.since_faults(said("left no record", QQA=""), rows)[0] and R.since_faults({}, rows)


def test_a5_a_pick_of_the_rebound_list_is_held_to_its_own_rule(bench):
    made = copy.deepcopy(S.record(bench)["cut"])
    head = made["original"]["header"]
    row = dict(zip(head, made["original"]["rows"][0]))
    made["original"]["rows"].append([dict(row, Symbol="FALA.US", Labels="SECOND SOURCE · rebound list").get(c, "") for c in head])
    assert [R.source_of(x["Labels"]) for x in pp.originals(made) if x["Kind"] == "PICK"] == ["primary", "rebound_list"]
    assert dp.calendar_since(made, bench.tabs["Calendar_Events"].values, *of_record(bench), S.utc("11:00"))["names"] == {"QQA.US": ""}


def test_a5_under_a_frozen_registry_the_later_run_is_the_registrys_own(tmp_path):
    """A calendar that other settings or other code made after the cut authorizes nothing either."""
    root, day1 = S.T.frozen_root(tmp_path), dt.date(2027, 1, 4)
    for change, day in (({}, "BUY"), ({"settings": {"TFB_CALENDAR_ENABLED": "0"}}, "technical"), ({"files": {}}, "technical")):
        since = {"fault": "", "names": {"QQA.US": ""}, "producer": dict(S.T.EVIDENCE["calendar"]["producer"], **change)}
        assert R.build(S.T.bound(cut=S.T.ofr()), day1, S.T.NOW, S.T.ENV, root, since=since)["sources"]["primary"]["day"] == day, change


def test_pins_and_ci():
    pins, ci, wf = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml", ".github/workflows/calendar_sync.yml"))
    assert '("run_calendar_sync", "%s", ' % sync.__version__ in pins and '("plan_publication", "%s", ' % pp.__version__ in pins and "tests/test_calendar_attempts.py" in ci
    assert wf.index("python scripts/run_calendar_sync.py $MODE") < wf.index("--producer calendar_sync; fi")      # the record is written after the run, and only when it ended well
