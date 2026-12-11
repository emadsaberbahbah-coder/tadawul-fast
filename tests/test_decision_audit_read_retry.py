"""A passing Sheets fault no longer ends the decision audit, and an audit that ended on a fatal says so in the log.

audit_decision_surface_freshness 1.3.3, audit_full_refresh_coverage 1.3.5, finalize_decision_publication 1.2.1
[AUDIT-FATAL] and release_decision_feed 1.4.4.

Release run 48302226056 (9 Dec 2026, 15:30 Riyadh), the first after a clean sync, met the per-minute read quota in
both audits at once. The coverage audit waited 65 s and passed; the decision audit had no wait and ended "live read
failed". The run was refused with audit exit codes [0, 3], blocker "decision_failed" and "fatal": null in the log.
Every sheet, symbol and value below is synthetic.
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts import audit_decision_surface_freshness as freshness  # noqa: E402
from scripts import audit_full_refresh_coverage as coverage  # noqa: E402
from scripts import finalize_decision_publication as fin  # noqa: E402
from scripts import release_decision_feed as release  # noqa: E402
from scripts import sheets_quota  # noqa: E402
from tests.test_decision_surface_freshness import (  # noqa: E402,F401  (approved_fixture: a pytest fixture)
    approved_fixture, approved_grids, source_columns_for,
)

QUOTA = ("<HttpError 429 when requesting https://sheets.googleapis.com/v4/spreadsheets/SYNTHETIC-ID/values/"
         "Market_Leaders%21A%3AA?alt=json returned \"Quota exceeded for quota metric 'Read requests' and limit 'Read "
         "requests per minute per user' of service 'sheets.googleapis.com' for consumer 'project_number:123456789012'\">")
SERVER = "APIError: [503]: The service is currently unavailable."
BUSY = "<HttpError 404 when requesting x returned \"Requested entity was not found.\">"
LIVE_QUOTA = "live read failed: HttpError: " + QUOTA
# the reasons of the live run, word for word
LIVE_REASONS = ["exit_code_nonzero", "audit_exit_codes", "blockers_present", "decision_not_executable",
                "decision_summary_not_zero", "cockpit_run_stamps_missing"]


class HttpError(Exception):
    """A stand-in with the Google API client's class name, which the fatal text carries."""


@pytest.fixture
def slept(monkeypatch):
    waits = []

    async def fake_sleep(seconds):
        waits.append(seconds)
    monkeypatch.setattr(coverage.asyncio, "sleep", fake_sleep)
    return waits


def flaky(faults, answer):
    """A reader that raises the given faults, one per call, then answers."""
    left, calls = list(faults), []

    def read(_sid, a1):
        calls.append(a1)
        if left:
            raise left.pop(0)
        return answer
    read.calls = calls
    return read


# ----------------------------------------------------------------------------- the decision audit's read
@pytest.mark.parametrize("fault, wait", [(HttpError(QUOTA), 65.0), (RuntimeError(SERVER), 15.0),
                                         (TimeoutError("The read operation timed out"), 30.0),
                                         (HttpError(BUSY), 30.0)])
def test_d1_a_passing_fault_is_waited_out_and_read_again(slept, capsys, fault, wait):
    read = flaky([fault], [["Symbol"], ["SYNTH.SR"]])
    assert asyncio.run(freshness._read_range(read, "sid", "Market_Leaders!A:A")) == [["Symbol"], ["SYNTH.SR"]]
    assert slept == [wait] and read.calls == ["Market_Leaders!A:A"] * 2
    err = capsys.readouterr().err
    assert "Sheets transient fault reading Market_Leaders!A:A: %s; waiting %d s, then try 1 of 2" % (
        type(fault).__name__, wait) in err
    assert "SYNTHETIC-ID" not in err and "123456789012" not in err             # the fault's type, never its message


def test_d1_at_most_twice_and_any_other_error_at_once(slept):
    twice = flaky([HttpError(QUOTA), HttpError(QUOTA)], [["ok"]])
    assert asyncio.run(freshness._read_range(twice, "sid", "_Status!A1:J100")) == [["ok"]]
    assert slept == [65.0, 65.0] and len(twice.calls) == 3
    slept[:] = []
    third = flaky([HttpError(QUOTA)] * 3, [["never read"]])
    with pytest.raises(HttpError):
        asyncio.run(freshness._read_range(third, "sid", "_Status!A1:J100"))
    assert slept == [65.0, 65.0] and len(third.calls) == 3
    slept[:] = []
    mixed = flaky([TimeoutError("timed out"), HttpError(BUSY)], [["ok"]])        # the busy workbook of 9 Dec 07:14
    assert asyncio.run(freshness._read_range(mixed, "sid", "Global_Markets!A:A")) == [["ok"]]
    assert slept == [30.0, 60.0]
    slept[:] = []
    for other in (RuntimeError("complete column GET unavailable"), ValueError("Unable to parse range"),
                  HttpError("<HttpError 403 when requesting x returned \"The caller does not have permission\">")):
        read = flaky([other], [["never read"]])
        with pytest.raises(type(other)):
            asyncio.run(freshness._read_range(read, "sid", "_Status!A1:J100"))
        assert slept == [] and len(read.calls) == 1
    with pytest.raises(TypeError):                                              # an answer that is not a grid
        asyncio.run(freshness._read_range(lambda *_: "not a list", "sid", "_Status!A1:J100"))
    assert slept == []


def test_d1_an_awaitable_reader_is_awaited_as_before(slept):
    async def answer():
        return [("a", "b"), "c"]
    assert asyncio.run(freshness._read_range(lambda *_: answer(), "sid", "X!A1:B2")) == [["a", "b"], ["c"]]
    assert slept == []


def live_book(symbols):
    """The synthetic workbook of the decision audit's own live test, stamped a few minutes ago."""
    grids, source_grids = approved_grids(symbols)
    now_riyadh = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=3)))
    source_stamp = (now_riyadh - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S")
    surface_stamp = (now_riyadh - timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
    for row in grids[0][1:]:
        row[1] = source_stamp
    for surface in grids[1:]:
        surface[1][1] = surface[1][1].replace("2026-07-31 20:05:00", surface_stamp).replace(
            "2026-07-31 20:10:00", surface_stamp)
    return {"_Status!A1:J100": grids[0], "Portfolio_Decision!A1:B3": grids[1], "Top_10_Investments!A1:B3": grids[2],
            **{f"{page}!A1:EZ20050": grid for page, grid in source_grids.items()},
            **{f"{page}!A:A": grid for page, grid in source_columns_for(source_grids).items()}}


def live_reader(book, faults):
    """Each range in `faults` raises its faults, one per read, before it answers."""
    left, calls = dict((a1, list(seq)) for a1, seq in faults.items()), []

    def read(_sid, a1):
        calls.append(a1)
        if left.get(a1):
            raise left[a1].pop(0)
        return book[a1]
    read.calls = calls
    return read


def test_d2_the_live_audit_passes_through_the_quota_minute(approved_fixture, monkeypatch, slept):
    scope, symbols = approved_fixture
    monkeypatch.setattr(freshness, "_load_approved_scope", lambda: scope)
    book = live_book(symbols)
    clean = asyncio.run(freshness.run_live("synthetic-sheet", reader=live_reader(book, {}), expected_source_run="90001"))
    assert clean.exit_code == 0 and clean.executable and slept == []
    # the run of 9 Dec: the quota answer on several reads of the same second
    hit = {"_Status!A1:J100": [HttpError(QUOTA)], "Market_Leaders!A:A": [HttpError(QUOTA), HttpError(QUOTA)],
           "Mutual_Funds!A1:EZ20050": [RuntimeError(SERVER)]}
    read = live_reader(book, hit)
    report = asyncio.run(freshness.run_live("synthetic-sheet", reader=read, expected_source_run="90001"))
    assert report.exit_code == 0 and report.executable and report.fatal == ""
    assert report.top10_run_riyadh and report.portfolio_run_riyadh and report.findings == []
    assert sorted(slept) == [15.0, 65.0, 65.0, 65.0]
    assert read.calls.count("Market_Leaders!A:A") == 3 and read.calls.count("_Status!A1:J100") == 2
    assert set(read.calls) == set(book)                                         # every range, and none twice in vain
    assert len(read.calls) == len(book) + 4


def test_d2_a_fault_that_does_not_pass_still_ends_the_audit_closed(approved_fixture, monkeypatch, slept):
    scope, symbols = approved_fixture
    monkeypatch.setattr(freshness, "_load_approved_scope", lambda: scope)
    book = live_book(symbols)
    read = live_reader(book, {"Top_10_Investments!A1:B3": [HttpError(QUOTA)] * 3})
    report = asyncio.run(freshness.run_live("synthetic-sheet", reader=read, expected_source_run="90001"))
    assert report.exit_code == 3 and not report.executable
    assert report.fatal.startswith("live read failed: HttpError: <HttpError 429")
    assert report.findings == [] and report.top10_run_riyadh is None and report.portfolio_run_riyadh is None
    assert slept == [65.0, 65.0] and read.calls.count("Top_10_Investments!A1:B3") == 3
    slept[:] = []
    read = live_reader(book, {"Commodities_FX!A:A": [RuntimeError("complete column GET unavailable")]})
    report = asyncio.run(freshness.run_live("synthetic-sheet", reader=read, expected_source_run="90001"))
    assert report.exit_code == 3 and "complete column GET unavailable" in report.fatal and slept == []


# ----------------------------------------------------------------------------- the coverage audit's read
def test_c1_the_coverage_audit_waits_on_the_same_faults(slept):
    grid = [["Symbol"], ["SYNTH.SR"]]
    read = flaky([TimeoutError("timed out"), HttpError(BUSY)], grid)             # new in 1.3.5
    assert asyncio.run(coverage.read(read, "sid", "Market_Leaders", 100)) == grid
    assert slept == [30.0, 60.0] and len(read.calls) == 3
    slept[:] = []
    read = flaky([HttpError(QUOTA), RuntimeError(SERVER)], grid)                 # as 1.3.3
    assert asyncio.run(coverage.read_symbol_column(read, "sid", "Market_Leaders")) == grid
    assert slept == [65.0, 30.0]
    slept[:] = []
    with pytest.raises(TimeoutError):                                           # a third time-out is raised
        asyncio.run(coverage.read(flaky([TimeoutError("timed out")] * 3, grid), "sid", "X", 100))
    assert slept == [30.0, 60.0]
    slept[:] = []
    with pytest.raises(RuntimeError):
        asyncio.run(coverage.read(flaky([RuntimeError("synthetic")], grid), "sid", "X", 100))
    assert slept == []
    # one function, one rule: the decision audit reads through the coverage audit's waited read
    assert freshness._read_with_retry is coverage._read_with_retry and coverage.READ_RETRIES == 2
    for fault in (HttpError(QUOTA), RuntimeError(SERVER), TimeoutError("timed out"), HttpError(BUSY),
                  RuntimeError("synthetic")):
        for attempt in (1, 2):
            assert coverage._transient_wait(fault, attempt) == sheets_quota.wait_for_read(fault, attempt)


# ----------------------------------------------------------------------------- the reason, in a public form
def test_f1_the_label_keeps_the_audits_words_and_the_faults_kind_never_its_message():
    label = fin.fatal_label
    assert label(LIVE_QUOTA) == "live read failed: HttpError (quota answer)"
    assert label("live read failed: APIError: " + SERVER) == "live read failed: APIError (passing server fault)"
    assert label("live read failed: HttpError: " + BUSY) == "live read failed: HttpError (busy workbook, entity not found)"
    assert label("live read failed: TimeoutError: The read operation timed out") == (
        "live read failed: TimeoutError (no answer in time)")
    assert label("live read failed: ReadTimeout: HTTPSConnectionPool(host='x', port=443): Read timed out.") == (
        "live read failed: ReadTimeout (no answer in time)")
    assert label("live read failed: ConnectTimeout: HTTPSConnectionPool(host='x', port=443): Max retries exceeded") == (
        "live read failed: ConnectTimeout (no answer in time)")                 # named by its type alone
    assert label("_Status header or rows could not be parsed") == "_Status header or rows could not be parsed"
    assert label("spreadsheet ID missing") == "spreadsheet ID missing"
    assert label("approved universe scope unavailable: FileNotFoundError: [Errno 2] No such file: '/x/y.json'") == (
        "approved universe scope unavailable: FileNotFoundError")
    assert label("ValueError: decision audit has no verified approved membership for Market_Leaders") == (
        "ValueError: decision audit has no verified approved membership for Market_Leaders")
    # a message that can carry a value, an identifier or a link is never printed
    assert label("live read failed: RuntimeError: paid 1,234.50 for 240 of SYNTH.SR") == "live read failed: RuntimeError"
    assert label("ValueError: could not convert string to float: '83.88'") == "ValueError: could not convert string to float"
    assert label("RuntimeError: 240 shares") == "RuntimeError" and label("KeyError: 'SYNTH.SR'") == "KeyError"
    assert label("RuntimeError: paid 240 for it") == "RuntimeError"             # a bare number is not a plain word
    assert label("ValueError: price 83.88 is stale") == "ValueError" and label("held 1,234 of it") == "fatal"
    assert label("ValueError: Top_10_Investments has no banner") == "ValueError: Top_10_Investments has no banner"
    assert label("TypeError: read_range for Top_10_Investments!A1:B3 did not return a list") == "TypeError"
    assert label("<HttpError 500 when requesting https://x/y>") == "fatal (passing server fault)"
    assert label("see https://example.invalid/a?b=c") == "fatal"
    assert label("") == "" and label(None) == ""
    for text in (LIVE_QUOTA, "live read failed: RuntimeError: paid 1,234.50 for 240 of SYNTH.SR"):
        out = label(text)
        assert "http" not in out and "SYNTHETIC-ID" not in out and "123456789012" not in out and "SYNTH.SR" not in out
        assert not any(ch.isdigit() for ch in out)


def verdict(decision=None, coverage_payload=None):
    """A finalize result with the given nested audit payloads."""
    return {"script_version": fin.SCRIPT_VERSION, "exit_code": 3, "audit_exit_codes": [0, 3],
            "blockers": ["decision_failed"], "blocker_published": False, "feed_promoted": False,
            "audits": {"coverage": coverage_payload if coverage_payload is not None else {"summary": {"exit_code": 0, "fatal": ""}},
                       "decision": decision if decision is not None else {"summary": {"exit_code": 0, "fatal": ""}, "findings": []}}}


def test_f2_each_audit_that_ended_on_a_fatal_is_named():
    own = {"executable": False, "findings": [], "summary": {"exit_code": 3, "fatal": LIVE_QUOTA}}
    assert fin.audit_fatals(verdict(own)) == ["decision: live read failed: HttpError (quota answer)"]
    around = {"fatal": "ValueError: decision audit has no accepted verdict", "exit_code": 3}     # raised around the audit
    assert fin.audit_fatals(verdict(around)) == ["decision: ValueError: decision audit has no accepted verdict"]
    both = verdict(own, {"fatal": "RuntimeError: " + SERVER, "exit_code": 3})
    assert fin.audit_fatals(both) == ["coverage: RuntimeError: APIError (passing server fault)",
                                      "decision: live read failed: HttpError (quota answer)"]
    cov = {"summary": {"exit_code": 3, "fatal": "schema_registry unavailable"}}
    assert fin.audit_fatals(verdict(None, cov)) == ["coverage: schema_registry unavailable"]
    assert fin.audit_fatals(verdict()) == []                                                     # no fatal, no line
    for odd in (None, {}, [], "x", {"audits": None}, {"audits": []}, {"audits": {"decision": "x", "coverage": 3}},
                {"audits": {"decision": {"summary": "x"}}}, {"audits": {"decision": {"summary": {"fatal": ""}}}}):
        assert fin.audit_fatals(odd) == []


def _reports():
    """A clean coverage report and the decision report the live read produced on 9 Dec."""
    now = datetime.now(timezone.utc)
    full = fin.coverage.Report(now.isoformat(), "***", "synthetic", [])
    decision = freshness.DecisionSurfaceReport(now.isoformat(), "synth...sheet")
    decision.fatal = LIVE_QUOTA
    return full, decision


def test_f3_the_verdict_of_9_dec_reproduced_and_named(monkeypatch, tmp_path, capsys):
    from tests.test_full_refresh_coverage import synthetic_approved_scope
    scope = synthetic_approved_scope(tmp_path)
    monkeypatch.setattr(fin, "load_scope", lambda: scope)
    full, decision = _reports()

    async def coverage_run(*a, **k):
        return full

    async def decision_run(*a, **k):
        return decision
    monkeypatch.setattr(fin.coverage, "run", coverage_run)
    monkeypatch.setattr(fin.freshness, "run_live", decision_run)
    result = asyncio.run(fin.run("synthetic-sheet", publish=False, run_id="90001"))
    # the coverage report here is an empty stub (it fails its own page check); the decision side is the live one
    assert result["audit_exit_codes"][1] == 3 and "decision_failed" in result["blockers"]
    payload = result["audits"]["decision"]
    assert payload["summary"]["fatal"].startswith("live read failed: HttpError") and payload["findings"] == []
    assert payload["executable"] is False and payload["top10_run_riyadh"] is None
    assert "decision: live read failed: HttpError (quota answer)" in fin.audit_fatals(result)
    live = dict(result, audit_exit_codes=[0, 3], blockers=["decision_failed"],
                audits=dict(result["audits"], coverage={"summary": {"exit_code": 0, "fatal": ""}}))
    ok, reasons = release.accepted(live, "90001")
    assert ok is False and reasons == LIVE_REASONS                               # the release run's reasons, word for word
    assert fin.audit_fatals(live) == ["decision: live read failed: HttpError (quota answer)"]


def _final_main(monkeypatch, tmp_path, result):
    async def fake(*a, **k):
        return result
    monkeypatch.setattr(fin, "run", fake)
    return fin.main(["--sheet-id", "sid", "--json-out", str(tmp_path / "final.json")])


def test_f4_the_final_log_names_the_fatal_and_a_clean_verdict_prints_nothing_new(monkeypatch, tmp_path, capsys):
    own = {"executable": False, "findings": [], "summary": {"exit_code": 3, "fatal": LIVE_QUOTA}}
    assert _final_main(monkeypatch, tmp_path, verdict(own)) == 3
    out = capsys.readouterr().out
    assert "[FINAL-DIAG] audit fatal: decision: live read failed: HttpError (quota answer)" in out
    assert "SYNTHETIC-ID" not in out and "123456789012" not in out and "https://" not in out
    assert "failing decision findings" not in out                               # a fatal has no finding
    last = json.loads(out.strip().splitlines()[-1])
    assert list(last) == ["script_version", "exit_code", "audit_exit_codes", "blockers", "blocker_published",
                          "feed_promoted", "fatal", "publication_error"] and last["fatal"] is None
    clean = dict(verdict(), exit_code=0, audit_exit_codes=[0, 0], blockers=[])
    assert _final_main(monkeypatch, tmp_path, clean) == 0
    assert "FINAL-DIAG" not in capsys.readouterr().out


# ----------------------------------------------------------------------------- the release run's log
RELEASE_KEYS = ["script_version", "mode", "exit_code", "outcome", "prior_class", "accepted", "released", "deferred",
                "expires", "audit_exit_codes", "blockers", "reasons", "blocker_published", "feed_promoted", "fatal",
                "publication_error"]


def _release_main(monkeypatch, tmp_path, result):
    async def fake(*a, **k):
        if isinstance(result, Exception):
            raise result
        return dict(result)
    monkeypatch.setattr(release, "run", fake)
    path = tmp_path / "release.json"
    code = release.main(["--sheet-id", "sid", "--source-run-id", "90001", "--json-out", str(path)])
    return code, json.loads(path.read_text(encoding="utf-8"))


def test_r1_the_release_log_names_the_audit_that_ended_on_a_fatal(monkeypatch, tmp_path, capsys):
    own = {"executable": False, "findings": [], "summary": {"exit_code": 3, "fatal": LIVE_QUOTA}}
    live = dict(verdict(own), script_version=release.SCRIPT_VERSION, mode="release", outcome="not_accepted",
                prior_class="eligible", accepted=False, released=False, deferred=False, reasons=list(LIVE_REASONS),
                fatal=None)
    code, written = _release_main(monkeypatch, tmp_path, live)
    out = capsys.readouterr().out.strip().splitlines()
    assert code == 3 and out[0] == "[RELEASE-DIAG] audit fatal: decision: live read failed: HttpError (quota answer)"
    assert written["audit_fatals"] == ["decision: live read failed: HttpError (quota answer)"]
    last = json.loads(out[-1])
    assert list(last) == RELEASE_KEYS and last["fatal"] is None and last["blockers"] == ["decision_failed"]
    assert "SYNTHETIC-ID" not in "\n".join(out) and "123456789012" not in "\n".join(out)   # the log; the artifact is as before
    assert written["audits"]["decision"]["summary"]["fatal"] == LIVE_QUOTA


def test_r2_a_result_with_no_audit_fatal_is_printed_and_written_as_before(monkeypatch, tmp_path, capsys):
    refused = {"script_version": release.SCRIPT_VERSION, "mode": "release", "exit_code": 3, "outcome": "refused",
               "prior_class": "refused", "accepted": False, "released": False, "deferred": False,
               "audit_exit_codes": None, "blockers": None, "reasons": ["newer_run"], "feed_promoted": False}
    code, written = _release_main(monkeypatch, tmp_path, refused)
    out = capsys.readouterr().out.strip().splitlines()
    assert code == 3 and len(out) == 1 and list(json.loads(out[0])) == RELEASE_KEYS
    assert written == refused and "audit_fatals" not in written
    accepted = dict(verdict(), exit_code=0, audit_exit_codes=[0, 0], blockers=[], mode="release", outcome="released",
                    accepted=True, released=True, reasons=[])
    code, written = _release_main(monkeypatch, tmp_path, accepted)
    assert code == 0 and "audit_fatals" not in written and "RELEASE-DIAG" not in capsys.readouterr().out
    code, written = _release_main(monkeypatch, tmp_path, RuntimeError("synthetic fault"))        # the script's own fatal
    out = capsys.readouterr().out
    assert code == 3 and written["outcome"] == "fatal" and "RELEASE-DIAG" not in out and "audit_fatals" not in written


# ----------------------------------------------------------------------------- versions, pins, lanes
def test_v1_versions_pins_and_lane():
    assert freshness.VERSION == "1.3.3" and coverage.VERSION == "1.3.6"          # 1.3.6, 1.2.2 (11 Dec): the public verdict; the reads are unchanged
    assert fin.SCRIPT_VERSION == "1.2.2" and release.SCRIPT_VERSION == "1.5.0" and sheets_quota.__version__ == "1.2.0"
    read = lambda p: (ROOT / p).read_text(encoding="utf-8")  # noqa: E731
    pins = read("scripts/verify_deployment.py")
    for pin in ('("audit_decision_surface_freshness", "1.3.3", ', '("audit_full_refresh_coverage", "1.3.6", ',
                '("finalize_decision_publication", "1.2.2", ', '("release_decision_feed", "1.5.0", '):
        assert pin in pins, pin
    assert "VERSION 1.3.3 (2026-12-09)" in (freshness.__doc__ or "") and "VERSION 1.3.5 (2026-12-09)" in (coverage.__doc__ or "")
    assert "VERSION 1.4.4 (2026-12-09)" in (release.__doc__ or "")
    ci = read(".github/workflows/ci.yml")
    assert "tests/test_decision_audit_read_retry.py" in ci
    assert "VERSION 1.1.154 (2026-12-09) -- THE DECISION AUDIT WAITS OUT A PASSING FAULT" in ci or (
        "(1.1.154, 2026-12-09: THE DECISION AUDIT WAITS OUT A PASSING FAULT)" in ci)
    src = read("scripts/audit_decision_surface_freshness.py")
    assert "await _read_with_retry(reader, spreadsheet_id, a1)" in src and "run_in_executor" not in src
