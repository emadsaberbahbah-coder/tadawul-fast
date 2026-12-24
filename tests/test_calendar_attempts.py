"""run_calendar_sync 1.3.7, plan_publication 1.1.2, daily_plan 1.40.1 [FAILED-PUBLICATION]: a run of the calendar that asked the provider and
published nothing is seen. Invented symbols.

ChatGPT's ruling before the freeze: "At 4,357 previously unread names, the new run correctly exited 2 with zero writes. However, it had just
discovered a 12 November report while the preserved page still said 24 December. The subsequent cut issued BUY from the older evidence ...
A preserved page remains useful for recovery, but a known failed publication must prevent fresh economic authorization."
"""
import copy
import datetime as dt
from pathlib import Path

import pytest

pytest.importorskip("httpx")

from scripts import plan_publication as pp  # noqa: E402
from scripts import run_calendar_sync as sync  # noqa: E402
from tests import test_calendar_request_outcomes as C  # noqa: E402
from tests import test_selection_evidence as S  # noqa: E402
from tests.test_calendar_request_outcomes import _calendar_day, _env  # noqa: E402,F401 - the environment and the clock of those tests
from tests.test_daily_plan import Sheet  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
RECORD_AT = "2026-11-09T12:17:00Z"                                            # the calendar's run on record in the plan's bench


def mark(at, run_id="8"):
    return [["Calendar run begun", at, run_id]]


# ----------------------------------------------------------------------------- A1: the mark
def test_a1_a_mark_is_read_as_it_was_written():
    at = dt.datetime(2026, 11, 9, 12, 16, 5, tzinfo=UTC)
    assert pp.read_attempt(pp.attempt_cells(at, 8)) == {"at": "2026-11-09T12:16:05Z", "run_id": "8"} and pp.read_attempt(pp.attempt_cells(at)) == {"at": "2026-11-09T12:16:05Z", "run_id": None}
    assert pp.read_attempt([]) is None and pp.read_attempt([["", None, ""]]) is None
    for torn in ([["Calendar run begun", "", "8"]], [["Calendar run begun", "2026-11-31T12:00:00Z", ""]], [["something else", "2026-11-09T12:16:05Z", ""]], [["", "", ""], ["x"]]):
        assert pp.read_attempt(torn)["at"] is None, torn                      # something began, and when is not known


def fault(begun, record_at=RECORD_AT):
    page = [["Symbol"], ["QQA.US"]]
    rec = pp.read_producer(pp.producer_record("calendar_sync", {}, ROOT, dt.datetime.strptime(record_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC), page,
                                              {"harvest": {"pages": {"Top_10_Investments": 1}, "reports": True}}), "calendar_sync")
    if begun != "none":
        rec["begun"] = begun
    return pp.harvest_fault(rec, pp.page_sha(page, "calendar_sync"), S.NOW, "Top_10_Investments")


@pytest.mark.parametrize("begun,held", [("none", False), (None, False), ({"at": "2026-11-09T12:16:00Z"}, False), ({"at": RECORD_AT}, False), ({"at": "2026-11-09T12:17:01Z"}, True),
                                        ({"at": "2026-11-10T06:00:00Z"}, True), ({"at": "2026-11-10T09:00:00Z"}, True), ({"at": None}, True), ({"at": "soon"}, True), ({}, True), ("x", True)])
def test_a1_a_mark_after_the_record_is_in_the_way(begun, held):
    assert ("asked the provider and left no record" in fault(begun)) is held and (held or fault(begun) == "")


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
    assert code == 0 and writes == 1 and seen and all(x and x[0] == "Calendar run begun" and x[2] == "8" and pp.when_utc(x[1]) for x in seen)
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


@pytest.mark.parametrize("begun", [None, mark("2026-11-09T12:16:00Z"), mark(RECORD_AT)])
def test_a3_a_run_that_published_is_no_matter(monkeypatch, begun):
    kinds, made, b = cut(monkeypatch, begun)
    assert kinds == {"QQA.US": "PICK", "QQB.US": "PICK"} and S.held(b) == {"primary": []} and made["evidence"]["calendar"]["complete"] is True


@pytest.mark.parametrize("begun", [mark("2026-11-09T12:18:00Z"), mark("2026-11-10T06:59:00Z"), mark(""), [["torn"]]])
def test_a3_a_run_that_asked_and_published_nothing_stops_the_day(monkeypatch, begun):
    """The reviewer's case: the page says 24 December, a later run read 12 November and could not publish. Nothing is bought on the older page."""
    kinds, made, b = cut(monkeypatch, begun)
    assert "PICK" not in kinds.values() and pp.technical(made)["primary"] and S.held(b)["primary"]
    assert "asked the provider and left no record" in made["evidence"]["calendar"]["complete_why"]
    kept = made["evidence"]["calendar"]["producer"]["begun"]
    assert kept == pp.read_attempt(begun) and pp.harvest_fault(made["evidence"]["calendar"]["producer"], made["evidence"]["calendar"]["page_sha256"], pp.when_utc(made["at"]), "Top_10_Investments")      # and the receipt measures it from the cut's own record


def test_a3_a_near_report_still_blocks_and_the_next_run_clears_it(monkeypatch):
    near = [S.CAL_TWO[0], ["QQA.US", "2026-11-12", 2, "", "", "2026-11-09 15:16", S.ANSWERED], S.CAL_TWO[2]]
    kinds, made, _b = cut(monkeypatch, mark("2026-11-09T12:18:00Z"), near)
    assert made["considered"]["primary"]["QQA.US"]["earn"] == "BLOCK" and kinds["QQA.US"] == "PIPELINE"


def test_a3_a_mark_that_could_not_be_read_shows_nothing(monkeypatch, capsys):
    class Shut(Sheet):
        def get(self, _range):
            raise RuntimeError("500")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    b = S.tabs(forecast=False, **{pp.ATTEMPT_TAB: Shut([])})
    assert S.run(b, monkeypatch=monkeypatch) == 0 and "PICK" not in S.kinds(b).values() and "was not read (RuntimeError)" in capsys.readouterr().out


# ----------------------------------------------------------------------------- A4: end to end
def test_a4_from_a_failed_run_to_the_plan_and_back(monkeypatch, tmp_path):
    """Three runs on one workbook. The first publishes and is recorded; the second reads a report of 12 November and fails at the page; the
    third publishes. The clock of the marks and the records is the machine's."""
    monkeypatch.setenv(pp.PROOF, str(tmp_path / "proof.json"))
    env = {"TFB_PLAN_PUBLICATION": "on", "TFB_CALENDAR_ENABLED": "1", pp.PROOF: str(tmp_path / "proof.json")}
    clock = [dt.datetime(2026, 11, 9, 12, 0, tzinfo=UTC)]
    real = pp.attempt_cells
    monkeypatch.setattr(pp, "attempt_cells", lambda _at, run_id=None: real(clock[0], run_id))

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


def test_pins_and_ci():
    pins, ci, wf = ((ROOT / f).read_text(encoding="utf-8") for f in ("scripts/verify_deployment.py", ".github/workflows/ci.yml", ".github/workflows/calendar_sync.yml"))
    assert '("run_calendar_sync", "%s", ' % sync.__version__ in pins and '("plan_publication", "%s", ' % pp.__version__ in pins and "tests/test_calendar_attempts.py" in ci
    assert wf.index("python scripts/run_calendar_sync.py $MODE") < wf.index("--producer calendar_sync; fi")      # the record is written after the run, and only when it ended well
