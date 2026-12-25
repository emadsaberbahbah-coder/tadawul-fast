"""News workflow repairs retain genuine incomplete-discovery failures."""
from __future__ import annotations

import argparse
import asyncio
import copy
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

if os.getenv("TFB_NEWS_HEALTH_SOURCE"):
    spec = importlib.util.spec_from_file_location("news_health_under_test", os.environ["TFB_NEWS_HEALTH_SOURCE"])
    archive = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = archive
    spec.loader.exec_module(archive)
else:
    from scripts import news_archive_collector as archive

NOW = datetime(2026, 10, 24, 6, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def offline_clock(monkeypatch):
    monkeypatch.setattr(archive, "_utc_now", lambda: NOW)
    monkeypatch.setattr(archive, "_riyadh_date", lambda: "2026-10-24")
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.delenv("NEWS_ARCHIVE_UNIVERSE", raising=False)


def test_bmv_ampersand_identity_is_preserved_exactly_without_aliasing():
    grid = [["Symbol", "Name"], ["PE&OLES.MX", "Industrias Peñoles, S.A.B. de C.V."]]
    before = copy.deepcopy(grid)
    diagnostics = {}
    pairs, header, complete = archive._identity_pairs(grid, diagnostics=diagnostics)
    assert pairs == [("PE&OLES.MX", "Industrias Peñoles, S.A.B. de C.V.")]
    assert header and complete and diagnostics["invalid_identity_rows"] == 0
    assert archive._unique_symbols([pairs[0][0]]) == ["PE&OLES.MX"]
    assert grid == before


@pytest.mark.parametrize("symbol", ["PE&OLES.US", "PE&&OLES.MX", "&PEOLES.MX", "PEOLES&.MX",
                                   "PE&OLES.MX;X", "PE&OLES.MX&X", "PE&OLES.MX?x=y"])
def test_ampersand_extension_does_not_accept_other_venues_or_query_delimiters(symbol):
    diagnostics = {}
    pairs, header, complete = archive._identity_pairs(
        [["Symbol", "Name"], [symbol, "Industrias Peñoles"]], diagnostics=diagnostics)
    assert pairs == [] and header and complete
    assert diagnostics["invalid_identity_rows"] == 1


def test_valid_ampersand_syntax_does_not_invent_a_missing_company_name():
    diagnostics = {}
    pairs, _, _ = archive._identity_pairs([["Symbol", "Name"], ["PE&OLES.MX", ""]], diagnostics=diagnostics)
    assert pairs == [] and diagnostics["invalid_identity_rows"] == 1
    assert diagnostics["unknown_identity_symbols"] == ["PE&OLES.MX"]


def report(*, source=True, identity=False, acquisition=True):
    return {"selection": {"mode": "adaptive", "selected_count": 1, "queried_count": 1,
                          "analysis_cap": 60, "rotation_count": 0,
                          "source_read_complete": source,
                          "discovery_identity_coverage_complete": identity,
                          "discovery_complete": source and identity,
                          "unknown_identity_symbols": ["PRIVATE_MEMBERSHIP.US"]},
            "selected_acquisition_complete": acquisition,
            "complete": source and identity and acquisition,
            "status_counts": {"OK": 1} if acquisition else {"UNKNOWN": 1}}


def test_accepted_archive_and_incomplete_identity_discovery_are_reported_separately(
        monkeypatch, tmp_path, capsys):
    summary = tmp_path / "step.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    evidence = tmp_path / "evidence.json"
    result = report()
    archive._finish_collection_report(SimpleNamespace(evidence_json=str(evidence)), result,
                                      "APPEND_ACCEPTED", attempted_rows=1, accepted_rows=1)
    assert result["selected_acquisition_complete"] and not result["complete"]
    assert result["failure_codes"] == ["identity_coverage_incomplete"]
    assert result["archive_write"]["accepted_rows"] == 1
    assert json.loads(evidence.read_text())["failure_codes"] == ["identity_coverage_incomplete"]
    rendered = summary.read_text()
    assert "| Selected acquisition | COMPLETE |" in rendered
    assert "| Selection / discovery checks | INCOMPLETE |" in rendered
    assert "APPEND_ACCEPTED" in rendered and "identity_coverage_incomplete" in rendered
    assert "PRIVATE_MEMBERSHIP" not in rendered + capsys.readouterr().out


def test_source_read_and_provider_acquisition_failures_have_distinct_safe_codes():
    assert archive._collection_failure_codes(report(source=False)) == [
        "identity_source_read_incomplete", "identity_coverage_incomplete"]
    assert archive._collection_failure_codes(report(identity=True, acquisition=False)) == [
        "selected_acquisition_incomplete"]
    assert archive._collection_failure_codes(report(identity=True)) == []


def test_summary_does_not_publish_arbitrary_error_text(monkeypatch, tmp_path):
    path = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(path))
    result = report(identity=True)
    result.update(complete=False, error_code="PRIVATE credential value")
    archive._finish_collection_report(SimpleNamespace(evidence_json=None), result, "WITHHELD")
    assert result["failure_codes"] == ["collection_error"]
    assert "PRIVATE" not in path.read_text()


def test_discovery_gap_retains_nonzero_exit_and_successfully_acquired_archive(
        monkeypatch, tmp_path):
    monkeypatch.setenv("NEWS_ARCHIVE_UNIVERSE", "PE&OLES.MX")
    context = {"identities": {"PE&OLES.MX": "Industrias Peñoles"}, "portfolio_membership": [],
               "research": [], "pool": [], "eligible": [], "sources": [],
               "complete": False, "source_read_complete": True, "identity_coverage_complete": False}
    written = []
    calls = []

    class Store:
        sheet_name = "News_Archive"
        def __init__(self, *_args, **_kwargs):
            pass
        def load_news_source_context(self):
            return context
        def is_available(self):
            return True
        def existing_keys_for_date(self, _date):
            return {row[1] for row in written}
        def append(self, rows):
            written.extend(rows)
            return True

    async def batch(items, **_kwargs):
        calls.append(copy.deepcopy(items))
        return SimpleNamespace(items=[{"symbol": item["symbol"], "articles_analyzed": 0,
                                       "collection_evidence": {"status": "EMPTY"}} for item in items], meta={})

    monkeypatch.setattr(archive, "NewsArchiveStore", Store)
    monkeypatch.setattr(archive, "_import_news_module", lambda: SimpleNamespace(batch_news_intelligence=batch))
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=None, adaptive=True, max_symbols=60, sheet_id="test",
                              dry_run=False, evidence_json=str(path))
    assert asyncio.run(archive.collect(args)) == 1
    first = json.loads(path.read_text())
    assert first["archive_write"]["status"] == "APPEND_ACCEPTED" and len(written) == 1
    assert first["failure_codes"] == ["identity_coverage_incomplete"]
    assert calls == [[{"symbol": "PE&OLES.MX", "company_name": "Industrias Peñoles"}]]
    context.update(complete=True, identity_coverage_complete=True)
    assert asyncio.run(archive.collect(args)) == 0
    second = json.loads(path.read_text())
    assert second["archive_write"]["status"] == "SKIPPED_EXISTING" and len(written) == 1
    assert second["failure_codes"] == []


def test_news_workflow_keeps_single_writer_and_preserves_evidence_on_failure():
    import yaml
    workflow = yaml.load((Path(__file__).parents[1] / ".github/workflows/news_archive.yml").read_text(),
                         Loader=yaml.BaseLoader)
    assert workflow["concurrency"] == {"group": "news-archive", "cancel-in-progress": "false"}
    step = next(s for s in workflow["jobs"]["collect"]["steps"] if s.get("name") == "Preserve news acquisition evidence")
    assert step["if"] == "always()" and step["uses"] == "actions/upload-artifact@v7"
    assert "continue-on-error" not in workflow["jobs"]["collect"]


# --- v1.3.3: identity-gap policy (ENV-gated; default fail keeps v1.3.2 exits) ---

def _gap_store_and_batch(monkeypatch, context, written):
    class Store:
        sheet_name = "News_Archive"
        def __init__(self, *_args, **_kwargs):
            pass
        def load_news_source_context(self):
            return context
        def is_available(self):
            return True
        def existing_keys_for_date(self, _date):
            return {row[1] for row in written}
        def append(self, rows):
            written.extend(rows)
            return True

    async def batch(items, **_kwargs):
        return SimpleNamespace(items=[{"symbol": item["symbol"], "articles_analyzed": 0,
                                       "collection_evidence": {"status": "EMPTY"}} for item in items], meta={})

    monkeypatch.setattr(archive, "NewsArchiveStore", Store)
    monkeypatch.setattr(archive, "_import_news_module", lambda: SimpleNamespace(batch_news_intelligence=batch))


def _gap_context():
    return {"identities": {"PE&OLES.MX": "Industrias Penoles"}, "portfolio_membership": [],
            "research": [], "pool": [], "eligible": [], "sources": [],
            "complete": False, "source_read_complete": True, "identity_coverage_complete": False}


@pytest.mark.parametrize("value", ["", "fail", "FAIL", "warning", "1", "true"])
def test_identity_gap_policy_defaults_to_fail_for_every_other_value(monkeypatch, value):
    if value:
        monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", value)
    else:
        monkeypatch.delenv("TFB_NEWS_IDENTITY_GAP_POLICY", raising=False)
    assert archive._identity_gap_policy() == "fail"
    assert archive._identity_gap_tolerated({"failure_codes": ["identity_coverage_incomplete"],
                                            "selected_acquisition_complete": True,
                                            "archive_write": {"status": "APPEND_ACCEPTED"},
                                            "selection": _ok_selection()}) is False


def test_identity_gap_policy_warn_turns_only_the_pure_gap_into_exit_zero(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    monkeypatch.setenv("NEWS_ARCHIVE_UNIVERSE", "PE&OLES.MX")
    written = []
    _gap_store_and_batch(monkeypatch, _gap_context(), written)
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=None, adaptive=True, max_symbols=60, sheet_id="test",
                              dry_run=False, evidence_json=str(path))
    assert asyncio.run(archive.collect(args)) == 0
    first = json.loads(path.read_text())
    assert first["archive_write"]["status"] == "APPEND_ACCEPTED" and len(written) == 1
    # evidence is unchanged in substance: the gap is still a failure code and complete stays false
    assert first["failure_codes"] == ["identity_coverage_incomplete"]
    assert first["complete"] is False and first["selected_acquisition_complete"] is True
    assert first["identity_gap_policy"] == "warn" and first["identity_gap_tolerated"] is True
    out = capsys.readouterr().out
    assert "::warning::" in out and "identity_coverage_incomplete" in out
    assert "PE&OLES" not in out.split("::warning::", 1)[1]
    # second run: nothing new to write, still exit 0 under warn
    assert asyncio.run(archive.collect(args)) == 0
    assert json.loads(path.read_text())["archive_write"]["status"] == "SKIPPED_EXISTING"


def _ok_selection(**over):
    selection = {"selected_count": 1, "missing_identity_symbols": [], "omitted_priority_count": 0,
                 "lifecycle_registry": {"status": "VALID", "map_sha256": "x"}, "lifecycle_exclusions": []}
    selection.update(over)
    return selection


def test_identity_gap_policy_warn_never_tolerates_other_failures(monkeypatch):
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    base = {"selected_acquisition_complete": True, "archive_write": {"status": "APPEND_ACCEPTED"},
            "selection": _ok_selection()}
    assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_coverage_incomplete"])) is True
    assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_discovery_incomplete"])) is True
    assert archive._identity_gap_tolerated(dict(base, failure_codes=[])) is False
    for extra in ("identity_source_read_incomplete", "selected_identity_missing", "priority_selection_capped",
                  "news_batch_failed", "collection_error", "news_response_unverified"):
        assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_coverage_incomplete", extra])) is False
    assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_coverage_incomplete"],
                                                selected_acquisition_complete=False)) is False
    for status in ("WITHHELD", "NOT_ATTEMPTED", "UNKNOWN", "UNVERIFIED"):
        assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_coverage_incomplete"],
                                                    archive_write={"status": status})) is False
    assert archive._identity_gap_tolerated(dict(base, failure_codes=["identity_coverage_incomplete"],
                                                archive_write={"status": "APPEND_ACCEPTED",
                                                               "error_code": "archive_append_outcome_unknown"})) is False


def test_identity_gap_policy_warn_still_fails_a_source_read_gap(monkeypatch, tmp_path):
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    monkeypatch.setenv("NEWS_ARCHIVE_UNIVERSE", "PE&OLES.MX")
    context = _gap_context()
    context["source_read_complete"] = False
    written = []
    _gap_store_and_batch(monkeypatch, context, written)
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=None, adaptive=True, max_symbols=60, sheet_id="test",
                              dry_run=False, evidence_json=str(path))
    assert asyncio.run(archive.collect(args)) == 1
    first = json.loads(path.read_text())
    assert first["failure_codes"] == ["identity_source_read_incomplete", "identity_coverage_incomplete"]
    assert first["identity_gap_tolerated"] is False and len(written) == 1


def test_news_workflow_arms_warn_policy_with_variable_override():
    import yaml
    workflow = yaml.load((Path(__file__).parents[1] / ".github/workflows/news_archive.yml").read_text(),
                         Loader=yaml.BaseLoader)
    step = next(s for s in workflow["jobs"]["collect"]["steps"] if s.get("name") == "Collect news archive")
    assert step["env"]["TFB_NEWS_IDENTITY_GAP_POLICY"] == "${{ vars.TFB_NEWS_IDENTITY_GAP_POLICY || 'warn' }}"


def test_identity_gap_policy_warn_never_tolerates_lifecycle_or_selection_failures(monkeypatch):
    """Codex P2 (PR #839): an unverified lifecycle exclusion, an invalid registry, an empty
    selection or a budget cut only surface as identity_discovery/coverage_incomplete."""
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    base = {"failure_codes": ["identity_discovery_incomplete"], "selected_acquisition_complete": True,
            "archive_write": {"status": "APPEND_ACCEPTED"}}
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection())) is True
    legacy = {"symbol": "ROG.SW", "status": "VERIFIED_LEGACY", "historical_name": "Roche"}
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(lifecycle_exclusions=[legacy]))) is True
    for status in ("UNKNOWN", "EXPIRED", "", None):
        bad = dict(legacy, status=status)
        assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(lifecycle_exclusions=[legacy, bad]))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(lifecycle_exclusions=["ROG.SW"]))) is False
    for status in ("UNKNOWN", "INVALID", None):
        assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(
            lifecycle_registry={"status": status, "map_sha256": None}))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(lifecycle_registry=None))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(selected_count=0))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(missing_identity_symbols=["X.US"]))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=_ok_selection(omitted_priority_count=1))) is False
    assert archive._identity_gap_tolerated(dict(base, selection=None)) is False
    assert archive._identity_gap_tolerated(dict(base)) is False


def test_identity_gap_policy_warn_still_fails_an_expired_lifecycle_exclusion_end_to_end(monkeypatch, tmp_path):
    """Codex's example: ROG.SW excluded at an expired review date + a successful ACTIVE.US fetch."""
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    monkeypatch.setenv("NEWS_ARCHIVE_UNIVERSE", "ROG.SW ACTIVE.US")
    expired = {"ROG.SW": {"symbol": "ROG.SW", "status": "UNKNOWN", "historical_name": "Roche Holding AG",
                          "reason": "review_expired"}}
    monkeypatch.setattr(archive, "load_news_lifecycle",
                        lambda now=None: (expired, {"status": "VALID", "map_sha256": "x"}), raising=False)
    import core.news_identity_lifecycle as lifecycle_module
    monkeypatch.setattr(lifecycle_module, "load_news_lifecycle",
                        lambda now=None: (expired, {"status": "VALID", "map_sha256": "x"}))
    context = {"identities": {"ACTIVE.US": "Active Corp"}, "portfolio_membership": [], "research": [],
               "pool": [], "eligible": [], "sources": [], "complete": True, "source_read_complete": True,
               "identity_coverage_complete": True, "lifecycle_exclusions": [expired["ROG.SW"]]}
    written = []
    _gap_store_and_batch(monkeypatch, context, written)
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=None, adaptive=True, max_symbols=60, sheet_id="test",
                              dry_run=False, evidence_json=str(path))
    assert asyncio.run(archive.collect(args)) == 1
    first = json.loads(path.read_text())
    assert first["archive_write"]["status"] == "APPEND_ACCEPTED" and len(written) == 1
    assert first["identity_gap_tolerated"] is False
    assert first["selection"]["lifecycle_exclusions"][0]["status"] == "UNKNOWN"


# --- v1.3.4: the run log says which identity source page was not complete, and why ---

def _src(page, status="OK", stable=True, recent=True, pub_status="OK", run="r1", **extra):
    pub = {} if pub_status is None else {"status": pub_status, "run": run, "published_utc": "2026-12-02T10:00:00+00:00"}
    return dict({"page": page, "status": status, "publication_stable": stable, "publication_recent": recent,
                 "publication": pub}, **extra)


def test_v134_source_page_reasons_name_the_page_and_the_check():
    assert tuple(int(x) for x in archive.SCRIPT_VERSION.split(".")) >= (1, 3, 4)
    ok = [_src("Global_Markets"), _src("Top_10_Investments")]
    assert archive._source_page_reasons({"source_read_complete": True, "sources": ok + [_src("X", status="INCOMPLETE")]}) == []
    assert archive._source_page_reasons({"sources": ok}) == []                       # not a news run's adaptive read
    bad = ok + [_src("Market_Leaders", stable=False), _src("Top_10_Investments", recent=False),
                _src("My_Portfolio", status="UNAVAILABLE", error_code="identity_source_read_failed"),
                _src("Mutual_Funds", status="INCOMPLETE", read_cap_reached=True),
                _src("Investable Symbol", pub_status="FAILED"), _src("Commodities_FX", run=""),
                _src("ETF_Board", pub_status=None)]
    assert archive._source_page_reasons({"source_read_complete": False, "sources": bad}) == [
        "[news_archive] identity source Market_Leaders: read=OK, publication stable=false, recent=true, status=OK",
        "[news_archive] identity source Top_10_Investments: read=OK, publication stable=true, recent=false, status=OK",
        "[news_archive] identity source My_Portfolio: read=UNAVAILABLE, publication stable=true, recent=true, status=OK, "
        "error=identity_source_read_failed",
        "[news_archive] identity source Mutual_Funds: read=INCOMPLETE, publication stable=true, recent=true, status=OK, "
        "cap=true",
        "[news_archive] identity source Investable Symbol: read=OK, publication stable=true, recent=true, status=FAILED",
        "[news_archive] identity source Commodities_FX: read=OK, publication stable=true, recent=true, status=OK, no run",
        "[news_archive] identity source ETF_Board: read=OK, publication stable=true, recent=true, status=missing"]
    # nothing names a page: one line says so
    assert archive._source_page_reasons({"source_read_complete": False, "sources": ok}) == [
        "[news_archive] identity source: the read was not complete and no page says why "
        "(the workbook or the publication record could not be read)"]
    assert len(archive._source_page_reasons({"source_read_complete": False, "sources": None})) == 1
    # only the page name and the check words reach the log: odd characters are dropped
    odd = archive._source_page_reasons({"source_read_complete": False,
                                        "sources": [_src("A<b>\n$1,000 AAPL", stable=False, pub_status="O K;")]})
    assert odd == ["[news_archive] identity source Ab1000 AAPL: read=OK, publication stable=false, recent=true, "
                   "status=OK"]


def test_v134_collect_prints_the_reasons_and_keeps_the_exit(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    monkeypatch.setenv("NEWS_ARCHIVE_UNIVERSE", "PE&OLES.MX")
    written = []
    context = dict(_gap_context(), source_read_complete=False,
                   sources=[_src("Global_Markets"), _src("Market_Leaders", stable=False)])
    _gap_store_and_batch(monkeypatch, context, written)
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=None, adaptive=True, max_symbols=60, sheet_id="test",
                              dry_run=False, evidence_json=str(path))
    rc = asyncio.run(archive.collect(args))
    out = capsys.readouterr().out
    assert "[news_archive] identity source Market_Leaders: read=OK, publication stable=false" in out
    assert "identity source Global_Markets" not in out
    evidence = json.loads(path.read_text())
    assert "identity_source_read_incomplete" in evidence["failure_codes"]
    assert rc == 1                                                         # the code still fails the run, as in 1.3.3


# --- v1.4.0: a rate-limited symbol is fetched again after a cool-down (TFB_NEWS_RECOVERY) ---

def _res(symbol, status):
    return {"symbol": symbol, "collection_evidence": {"status": status}}


class _RetryNews:
    """batch_news_intelligence stub: answers each round from a script of statuses."""

    def __init__(self, rounds):
        self.rounds = list(rounds)
        self.calls = []

    async def batch_news_intelligence(self, items, include_articles=False):
        self.calls.append([item["symbol"] for item in items])
        answer = self.rounds.pop(0) if self.rounds else {}
        return SimpleNamespace(items=[_res(item["symbol"], answer.get(item["symbol"], "ERROR"))
                                      for item in items if answer.get(item["symbol"]) != "MISSING"])


def _recover(monkeypatch, raw, rounds, *, delays="45,120", budget=600.0):
    monkeypatch.setenv("TFB_NEWS_RECOVERY_DELAYS", delays)
    news = _RetryNews(rounds)
    slept = []
    clock = {"t": 0.0}

    async def sleep(seconds):
        slept.append(seconds)
        clock["t"] += seconds

    items = [{"symbol": s} for s in ("AAA", "BBB", "CCC", "DDD")]
    evidence = asyncio.run(archive._recover_failed_symbols(
        news, items, raw, budget, sleep=sleep, clock=lambda: clock["t"]))
    return news, slept, evidence


def test_v140_recovery_is_off_by_default_and_on_only_when_set(monkeypatch):
    assert archive.SCRIPT_VERSION in ("1.4.1", "1.4.2", "1.4.3")   # 1.4.1 (5 Dec) changed only what the public log shows
    monkeypatch.delenv("TFB_NEWS_RECOVERY", raising=False)
    assert archive._recovery_enabled() is False
    for value, expected in (("on", True), ("1", True), ("off", False), ("observe", False)):
        monkeypatch.setenv("TFB_NEWS_RECOVERY", value)
        assert archive._recovery_enabled() is expected
    monkeypatch.delenv("TFB_NEWS_RECOVERY_DELAYS", raising=False)
    assert archive._recovery_delays() == [45, 120]
    monkeypatch.setenv("TFB_NEWS_RECOVERY_DELAYS", "5; x, 9999, 1, 2")
    assert archive._recovery_delays() == [5, 600, 1]


def test_v140_only_failed_symbols_are_refetched_and_only_a_success_replaces(monkeypatch):
    raw = [_res("AAA", "OK"), _res("BBB", "ERROR"), _res("CCC", "PARTIAL"), _res("DDD", "EMPTY")]
    news, slept, ev = _recover(monkeypatch, raw, [{"BBB": "OK", "CCC": "ERROR"}, {"CCC": "EMPTY"}])
    assert news.calls == [["BBB", "CCC"], ["CCC"]] and slept == [45, 120]
    assert [archive._collection_status(r) for r in raw] == ["OK", "OK", "EMPTY", "EMPTY"]
    assert ev == {"enabled": True, "rounds": 2, "attempted": 3, "recovered": 2,
                  "still_failing": 0, "stopped": None}


def test_v140_a_failed_retry_never_overwrites_and_still_failing_is_counted(monkeypatch):
    raw = [_res("AAA", "OK"), _res("BBB", "PARTIAL"), _res("CCC", "OK"), _res("DDD", "OK")]
    news, slept, ev = _recover(monkeypatch, raw, [{"BBB": "ERROR"}, {"BBB": "UNAVAILABLE"}])
    assert raw[1] == _res("BBB", "PARTIAL")
    assert ev["recovered"] == 0 and ev["still_failing"] == 1 and ev["rounds"] == 2


def test_v140_nothing_failed_means_no_wait_and_no_fetch(monkeypatch):
    raw = [_res(s, "OK") for s in ("AAA", "BBB", "CCC", "DDD")]
    news, slept, ev = _recover(monkeypatch, raw, [])
    assert news.calls == [] and slept == [] and ev["rounds"] == 0 and ev["still_failing"] == 0


def test_v140_a_missing_symbol_is_fetched_and_a_duplicate_is_left_for_validation(monkeypatch):
    raw = [_res("AAA", "OK"), _res("BBB", "ERROR"), _res("BBB", "ERROR"), _res("CCC", "OK")]
    news, slept, ev = _recover(monkeypatch, raw, [{"DDD": "OK"}])
    assert news.calls == [["DDD"]]                       # BBB answered twice: not touched
    assert len(raw) == 5 and raw[-1]["symbol"] == "DDD"
    results, validation = archive._validated_news_results(raw, [{"symbol": s} for s in ("AAA", "BBB", "CCC", "DDD")])
    assert validation["duplicate_symbol_count"] == 1 and {r["symbol"] for r in results} == {"AAA", "CCC", "DDD"}


def test_v140_recovery_stops_when_the_time_budget_is_short(monkeypatch):
    raw = [_res("AAA", "ERROR"), _res("BBB", "OK"), _res("CCC", "OK"), _res("DDD", "OK")]
    news, slept, ev = _recover(monkeypatch, raw, [{"AAA": "OK"}], budget=60.0)
    assert news.calls == [] and slept == [] and ev["stopped"] == "time_budget" and ev["still_failing"] == 1


def test_v140_collect_with_recovery_archives_the_recovered_symbol(monkeypatch, tmp_path):
    """End to end through collect(): a 429 on the first pass, OK after the cool-down."""
    monkeypatch.setenv("TFB_NEWS_RECOVERY", "on")
    monkeypatch.setenv("TFB_NEWS_RECOVERY_DELAYS", "0")
    calls = []

    async def batch(items, include_articles=False):
        calls.append([i["symbol"] for i in items])
        status = "ERROR" if len(calls) == 1 else "OK"
        return SimpleNamespace(items=[{"symbol": i["symbol"], "sentiment": 0.1, "confidence": 0.5,
                                       "news_boost": 0.0, "articles_analyzed": 1,
                                       "collection_evidence": {"status": status}} for i in items],
                               meta={"status": "error" if status == "ERROR" else "success", "errors": 0})

    monkeypatch.setattr(archive, "_import_news_module", lambda: SimpleNamespace(batch_news_intelligence=batch))
    path = tmp_path / "evidence.json"
    args = argparse.Namespace(universe=["AAA"], sheet_id="", dry_run=True, adaptive=False, max_symbols=60,
                              evidence_json=str(path), timeout_seconds=600, verbose=False)
    code = asyncio.run(archive.collect(args))
    report = json.loads(path.read_text())
    assert calls == [["AAA"], ["AAA"]]
    assert report["recovery"]["recovered"] == 1 and report["recovery"]["still_failing"] == 0
    assert report["status_counts"] == {"OK": 1} and code == 0


# --- v1.4.2: a main page that is honestly HELD is not a failed news run ---

def _held_report(*sources, codes=("identity_source_read_incomplete", "identity_coverage_incomplete"), **over):
    return dict({"failure_codes": list(codes), "selected_acquisition_complete": True,
                 "archive_write": {"status": "APPEND_ACCEPTED"}, "selection": _ok_selection(sources=list(sources))}, **over)


def _waiting(page="Top_10_Investments", status="HELD", deferral="sync_in_flight", **over):
    src = _src(page, pub_status=status, run="", **over)
    if deferral:
        src["publication"]["deferral"] = deferral
    return src


def test_v142_only_a_main_page_that_waits_for_the_sync_is_tolerated(monkeypatch):
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "warn")
    ok, held, top = _src("Global_Markets"), _waiting(), "Top_10_Investments"
    assert archive._identity_gap_tolerated(_held_report(ok, held)) is True
    bad = [(ok, _waiting(status="WITHHELD")), (ok, _waiting(deferral="")), (ok, _waiting(deferral="other")), (ok, _src(top, pub_status="FAILED")),
           (ok, _src(top, pub_status=None)), (ok, _src(top, run="")), (ok,), (), (ok, dict(held, publication_stable=False)),
           (ok, dict(held, publication_recent=False)), (ok, dict(held, status="INCOMPLETE")), (ok, dict(held, read_cap_reached=True)),
           (ok, dict(held, error_code="x")), (_waiting("Global_Markets"), _src(top)), (_src("Global_Markets", status="UNAVAILABLE"), held),
           (_src("Global_Markets", stable=False), held), (None, held)]
    for sources in bad:
        assert archive._identity_gap_tolerated(_held_report(*sources)) is False, sources
    assert archive._identity_gap_tolerated(_held_report(ok, held, codes=("identity_source_read_incomplete", "archive_init_failed"))) is False
    assert archive._identity_gap_tolerated(_held_report(ok, held, codes=("identity_source_read_incomplete", "selected_identity_missing"))) is False
    assert archive._identity_gap_tolerated(_held_report(ok, held, archive_write={"status": "WITHHELD"})) is False
    assert archive._identity_gap_tolerated(_held_report(ok, held, selected_acquisition_complete=False)) is False
    monkeypatch.setenv("TFB_NEWS_IDENTITY_GAP_POLICY", "fail")
    assert archive._identity_gap_tolerated(_held_report(ok, held)) is False
