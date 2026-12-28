"""Public-log privacy (5 Dec 2026): this repository is public, so every Actions run log and artifact is public.

The review of the latest run logs found portfolio symbols in three of them:
  * news_archive_collector 1.4.0 - httpx printed every Google News request URL (the query names the symbol) and
    the preview printed the first archived rows by symbol; the adaptive selection puts portfolio names first;
  * audit_full_refresh_coverage 1.3.3 - the printed and uploaded report carried the ledger's active_holdings list
    and the portfolio checks' symbol lists;
  * send_digest 2.1.2 - the ledger's inactive symbols, "holdings excluded from SELL/SWAP:", the issuer-swap note
    and the "email sent" subject named symbols; a dry run printed the whole e-mail.
Every fixture symbol below is invented (PFnn); none is a real position.
"""
from __future__ import annotations

import hashlib
import json
import logging
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import scripts.news_archive_collector as news  # noqa: E402
import scripts.audit_full_refresh_coverage as coverage  # noqa: E402
import scripts.send_digest as digest  # noqa: E402

PRIVATE = ("PF01.SR", "PF02.US", "PF03.US", "PF09.US", "PF10.US")


def _no_private(text: str) -> bool:
    return not any(sym in text for sym in PRIVATE) and "PF0" not in text and "PF1" not in text


# --------------------------------------------------------------------------- news_archive_collector 1.4.1
def test_news_version():
    assert news.SCRIPT_VERSION in ("1.4.1", "1.4.2", "1.4.3")


def test_news_http_loggers_stay_quiet_even_under_verbose():
    root = logging.getLogger()
    before = root.level
    try:
        root.setLevel(logging.DEBUG)          # what --verbose does
        news._quiet_http_loggers()            # ... and what main() now does right after it
        for name in news.QUIET_HTTP_LOGGERS:
            lg = logging.getLogger(name)
            assert not lg.isEnabledFor(logging.INFO), name
            assert lg.isEnabledFor(logging.WARNING), name
        assert set(news.QUIET_HTTP_LOGGERS) >= {"httpx", "httpcore"}
    finally:
        root.setLevel(before)


def test_news_quiet_at_import():
    # the module quiets them on import too, before any request can be made
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING


def test_news_preview_prints_counts_only():
    rows = [news._row_from_result({"symbol": sym, "sentiment": s, "emerging_topics": t}, "2026-12-05")
            for sym, s, t in (("PF01.SR", 0.2, ["earnings"]), ("PF02.US", 0.0, []), ("PF03.US", -0.1, ["merger"]))]
    line = news._preview_line(rows)
    assert _no_private(line)
    assert "3 row(s) ready, 2 with a non-zero sentiment, 2 with topics" in line


def test_news_main_no_longer_prints_rows_by_symbol():
    src = (ROOT / "scripts" / "news_archive_collector.py").read_text(encoding="utf-8")
    assert 'print(_preview_line(rows))' in src
    assert '"  %-9s sent=' not in src


def test_news_evidence_lists_symbols_alphabetically():
    report = news._collection_report(["PF09.US", "PF01.SR", "PF02.US"], [], "2026-12-05")
    assert [o["symbol"] for o in report["symbols"]] == ["PF01.SR", "PF02.US", "PF09.US"]
    assert report["requested"] == 3


# --------------------------------------------------------------------------- audit_full_refresh_coverage 1.3.4
def _report():
    page = coverage.Result("My_Portfolio", rows=3, unique=3)
    page.missing_portfolio = ["PF09.US"]
    page.extra_portfolio = ["PF10.US"]
    page.missing_qty = ["PF01.SR", "PF02.US"]
    page.missing_cost = []
    page.failures = ["active ledger symbols missing: PF09.US", "missing/non-positive quantity: PF01.SR, PF02.US",
                     "Last Updated column missing"]
    page.warnings = ["portfolio symbols not active in ledger: PF10.US"]
    page.finish()
    other = coverage.Result("Global_Markets", rows=10, unique=9, duplicates=["XYZ.US"])
    other.failures = ["duplicate symbols: XYZ.US"]
    other.finish()
    rep = coverage.Report("2026-12-05T20:00:00+00:00", "1Qa...wG04", "x", ["PF01.SR", "PF02.US", "PF03.US"])
    rep.pages = [page, other]
    return rep


def test_coverage_version():
    assert coverage.VERSION == "1.4.0"                # 1.3.6 (11 Dec): a holding that stands twice (tests/test_public_verdict_privacy.py)


def test_coverage_public_payload_has_no_holding_symbol():
    rep = _report()
    pub = coverage.public_payload(rep.payload())
    text = json.dumps(pub)
    assert _no_private(text)
    assert pub["active_holdings"] == {"count": 3, "sha256": hashlib.sha256("PF01.SR\nPF02.US\nPF03.US".encode()).hexdigest()}
    pf = pub["pages"][0]
    assert (pf["missing_portfolio"], pf["extra_portfolio"], pf["missing_qty"], pf["missing_cost"]) == (1, 1, 2, 0)
    assert pf["failures"] == ["active ledger symbols missing: 1 symbol(s), not printed (public log)",
                              "missing/non-positive quantity: 2 symbol(s), not printed (public log)",
                              "Last Updated column missing"]
    assert pf["warnings"] == ["portfolio symbols not active in ledger: 1 symbol(s), not printed (public log)"]
    gm = pub["pages"][1]
    assert gm["failures"] == ["duplicate symbols: XYZ.US"] and gm["duplicates"] == ["XYZ.US"]   # not a portfolio list
    assert pub["summary"] == rep.payload()["summary"] and pub["pages"][0]["status"] == "FAIL"


def test_coverage_payload_itself_is_unchanged_for_in_process_callers():
    rep = _report()
    pay = rep.payload()
    assert pay["active_holdings"] == ["PF01.SR", "PF02.US", "PF03.US"]
    assert pay["pages"][0]["missing_qty"] == ["PF01.SR", "PF02.US"]
    assert "PF09.US" in pay["pages"][0]["failures"][0]


def test_coverage_main_prints_and_writes_the_public_form(monkeypatch, tmp_path, capsys):
    rep = _report()

    async def fake_run(sid, limit=0, **kw):
        return rep
    monkeypatch.setattr(coverage, "run", fake_run)
    out = tmp_path / "full_refresh_coverage.json"
    code = coverage.main(["--sheet-id", "1QaOSNHqKlCaqlnaB45O4RlajWeMNe5cAE-r2HGwsG04", "--json-out", str(out)])
    printed = capsys.readouterr().out
    assert code == rep.code == 2
    assert _no_private(printed) and _no_private(out.read_text(encoding="utf-8"))
    assert "::error::My_Portfolio: FAIL" in printed and "1 symbol(s), not printed (public log)" in printed
    assert json.loads(out.read_text(encoding="utf-8"))["active_holdings"]["count"] == 3


# --------------------------------------------------------------------------- send_digest 2.1.3
def test_digest_version():
    assert digest.__version__ == "2.1.3"


def test_digest_ledger_line_prints_a_count_only(monkeypatch, capsys):
    monkeypatch.delenv("DIGEST_LEDGER_FILTER", raising=False)
    grid = [["Symbol", "Status"], ["PF01.SR", "Inactive"], ["PF02.US", "Closed"], ["PF03.US", "Active"]]
    got = digest._load_inactive_symbols(lambda sid, rng: grid, "sheet")
    printed = capsys.readouterr().out
    assert {"PF01.SR", "PF02.US"} <= got
    assert _no_private(printed) and "2 inactive symbol(s)" in printed


def test_digest_excluded_holdings_line_counts_by_reason(capsys):
    rows = [{"symbol": "PF01.SR", "qty": 5}, {"symbol": "PF02.US", "qty": 0}, {"symbol": "PF03.US", "qty": 3}]
    kept = digest._filter_holdings(rows, {"PF01.SR"})
    printed = capsys.readouterr().out
    assert [r["symbol"] for r in kept] == ["PF03.US"]
    assert _no_private(printed)
    assert "holdings excluded from SELL/SWAP: 2 (ledger-inactive 1, qty<=0 1)" in printed


def test_digest_issuer_swap_note_names_no_symbol(capsys):
    sell = {"symbol": "PF01.SR", "name": "Example Holdings Co", "score": 40.0}
    buy = {"symbol": "PF02.US", "name": "Example Holdings Co", "score": 60.0}
    assert digest._pick_best_swap(sell, buy) is None
    printed = capsys.readouterr().out
    assert _no_private(printed) and "swap suppressed: its two legs share one issuer" in printed


def test_digest_dry_run_withholds_the_preview_by_default(monkeypatch, capsys):
    monkeypatch.setenv("DIGEST_TO", "owner@example.com")
    monkeypatch.delenv("DIGEST_PREVIEW_STDOUT", raising=False)
    assert digest._send_email("TFB Digest — X — SELL PF01.SR", "SELL PF01.SR qty 10\nline 2", "<p>PF01.SR</p>", True) == 0
    printed = capsys.readouterr().out
    assert _no_private(printed) and "owner@example.com" not in printed
    assert "Preview withheld from the public log (2 text line(s), 1 recipient(s))" in printed


def test_digest_dry_run_preview_on_request(monkeypatch, capsys):
    monkeypatch.setenv("DIGEST_TO", "owner@example.com")
    monkeypatch.setenv("DIGEST_PREVIEW_STDOUT", "1")
    assert digest._send_email("TFB Digest — X — SELL PF01.SR", "SELL PF01.SR qty 10", "<p>x</p>", True) == 0
    printed = capsys.readouterr().out
    assert "Preview below" in printed and "SELL PF01.SR qty 10" in printed   # the explicit opt-in keeps v2.1.2


def test_digest_sent_line_has_no_subject():
    src = (ROOT / "scripts" / "send_digest.py").read_text(encoding="utf-8")
    assert '_log(f"email sent to {len(recips)} recipient(s)")' in src
    assert "recipient(s): {subject}" not in src


# --------------------------------------------------------------------------- 6 Dec 2026: two more public logs
# archive_symbol_deep 1.4.1 named failed calls by symbol; run_calendar_sync 1.3.2 let yfinance's own error
# line name a symbol and printed the calendar provider's rejected-code list. Fixture symbols stay invented.
def _symbol_deep():
    scripts_dir = str(ROOT / "scripts")
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import archive_symbol_deep  # noqa: PLC0415 - same-folder imports, as the workflow runs it
    return archive_symbol_deep


def test_symbol_deep_version_and_call_site():
    asd = _symbol_deep()
    assert asd.__version__ in ("1.4.1", "1.5.0", "1.5.1", "1.5.2", "1.5.3", "1.6.0")         # 1.5.0 [OUTCOME-ALL] and 1.5.1 [LIVE-CLOCK] keep the call site
    src = (ROOT / "scripts" / "archive_symbol_deep.py").read_text(encoding="utf-8")
    assert "{public_failures(failed)}" in src and "'; '.join(failed[:8])" not in src


def test_symbol_deep_public_failures_count_without_symbols():
    asd = _symbol_deep()
    failed = ["PF01.SR analyst (EODHD fundamentals: HTTP 404)", "PF01.SR news (EODHD news: HTTP 404)",
              "PF02.US analyst (EODHD fundamentals: HTTP 404)", "PF03.US news (timeout for PF03.US)",
              "PF09.US news (no answer for PF09)"]
    line = asd.public_failures(failed)
    assert line == ("2 x analyst (EODHD fundamentals: HTTP 404); 1 x news (EODHD news: HTTP 404); "
                    "1 x news (no answer for <symbol>); 1 x news (timeout for <symbol>)")
    assert _no_private(line)
    many = ["PF%02d.US news (error %d)" % (i, i) for i in range(20)]
    assert asd.public_failures(many).count(" x ") == 8 and _no_private(asd.public_failures(many))
    assert asd.public_failures([]) == ""


def _calendar_sync():
    import scripts.run_calendar_sync as cal  # noqa: PLC0415
    return cal


def test_calendar_sync_version():
    assert _calendar_sync().__version__ in ("1.3.2", "1.3.3", "1.3.4", "1.3.5", "1.3.6", "1.3.7")      # 1.3.3: a failed run says so on the rows it carries; the log is as it was


def test_calendar_sync_quiets_yfinance_and_filters_the_provider(monkeypatch):
    cal = _calendar_sync()
    yf_log = logging.getLogger("yfinance")
    provider_log = logging.getLogger("core.providers.calendar_provider")
    monkeypatch.setattr(yf_log, "level", logging.NOTSET)
    monkeypatch.setattr(provider_log, "filters", [])
    records = []

    class _Keep(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    keep = _Keep()
    yf_log.addHandler(keep)
    provider_log.addHandler(keep)
    try:
        cal._quiet_public_log()
        cal._quiet_public_log()                                   # idempotent: one filter
        assert yf_log.level == logging.CRITICAL
        assert sum(isinstance(f, cal._PublicLogFilter) for f in provider_log.filters) == 1
        yf_log.error("%s: No earnings dates found, symbol may be delisted", "PF01.SR")
        provider_log.warning("[calendar_provider v%s] %s: 404 batches split %d time(s), %d request(s); "
                             "EODHD rejected %d code(s)%s%s%s", "1.4.0", "earnings", 2, 5, 2,
                             ": PF01.SR, PF02.US", "; 1 code(s) dropped at the request cap 9",
                             "; sent as EODHD exchange codes: SR->SE x2")
        provider_log.error("[calendar_provider v%s] earnings batch failed (%d syms): %s", "1.4.0", 2,
                           "Client error for url 'https://h/api/calendar/earnings?from=1&symbols=PF01.SR,PF02.US&to=2'")
        provider_log.warning("[calendar_provider v%s] plain line", "1.4.0")
    finally:
        yf_log.removeHandler(keep)
        provider_log.removeHandler(keep)
    assert records == [
        "[calendar_provider v1.4.0] earnings: 404 batches split 2 time(s), 5 request(s); EODHD rejected 2 "
        "code(s) (codes not printed: public log); 1 code(s) dropped at the request cap 9; "
        "sent as EODHD exchange codes: SR->SE x2",
        "[calendar_provider v1.4.0] earnings batch failed (2 syms): Client error for url "
        "'https://h/api/calendar/earnings?from=1&symbols=<not printed>&to=2'",
        "[calendar_provider v1.4.0] plain line",
    ]
    assert all(_no_private(r) for r in records)


def test_calendar_sync_command_line_quiets_first():
    src = (ROOT / "scripts" / "run_calendar_sync.py").read_text(encoding="utf-8")
    block = src.split('if __name__ == "__main__":\n', 1)[1]
    assert block.lstrip().startswith("_quiet_public_log()")
    calls = [line for line in src.splitlines() if "_quiet_public_log()" in line and "def _quiet_public_log" not in line]
    assert len(calls) == 1                                 # main() stays a library call for the tests


# --------------------------------------------------------------------------- 11 Dec 2026: the brief is never uploaded
# daily_brief.yml uploaded daily_brief.html and daily_brief.pdf as the artifact daily-brief-<run> on every run, kept
# 14 days. The artifacts of a public repository are public, and the brief lists every holding with its quantity,
# average cost, value and return. The step is removed; the e-mail is the record.
def _workflow_steps():
    import yaml
    for path in sorted((ROOT / ".github" / "workflows").glob("*.yml")):
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        for job_name, job in (doc.get("jobs") or {}).items():
            for step in (job or {}).get("steps") or []:
                yield path.name, job_name, step


def _upload_paths(step):
    return [line.strip() for line in str((step.get("with") or {}).get("path", "")).splitlines() if line.strip()]


def test_the_owner_s_brief_and_digest_are_never_uploaded():
    uploads = [(name, job, step) for name, job, step in _workflow_steps()
               if "upload-artifact" in str(step.get("uses", ""))]
    assert len(uploads) >= 30                       # the scan sees the tree's upload steps
    for name, job, step in uploads:
        for path in _upload_paths(step):
            assert "brief" not in path.lower() and "digest" not in path.lower(), (name, job, path)
    # the three workflows that compose a message to the owner upload nothing at all
    mailers = {"daily_brief.yml", "weekly_brief.yml", "digest.yml"}
    assert mailers <= {p.name for p in (ROOT / ".github" / "workflows").glob("*.yml")}
    assert not [(name, job) for name, job, _step in uploads if name in mailers]


def test_the_daily_brief_is_rendered_outside_the_workspace():
    text = (ROOT / ".github" / "workflows" / "daily_brief.yml").read_text(encoding="utf-8")
    runs = [str(step.get("run", "")) for name, _job, step in _workflow_steps() if name == "daily_brief.yml"]
    render = [run for run in runs if "run_daily_brief.py" in run]
    assert len(render) == 1
    assert 'python scripts/run_daily_brief.py --out "$RUNNER_TEMP/daily_brief.html" $SEND_FLAG' in render[0]
    assert "--out daily_brief.html" not in text            # not into the workspace, where a later step could pick it up
    assert "PRIVACY (2026-12-11): THE BRIEF IS NEVER UPLOADED." in text
    # the script writes its PDF beside --out, so the PDF leaves the workspace with it
    src = (ROOT / "scripts" / "run_daily_brief.py").read_text(encoding="utf-8")
    assert 'pdf_path = (os.path.splitext(args.out)[0] or "daily_brief") + ".pdf"' in src


# --------------------------------------------------------------------------- 11 Dec 2026: the sweep of the uploaded files
# Three more places could name a holding in a public log or an uploaded file; none had done so in the runs read.
def _validator():
    import scripts.validate_dashboard as vd
    return vd


def test_validator_version_and_private_pages():
    vd = _validator()
    assert vd.SCRIPT_VERSION == "1.3.7"
    assert vd.PRIVATE_EXAMPLE_PAGES == frozenset({"My_Portfolio"})


def test_validator_json_carries_no_example_from_the_portfolio_page():
    vd = _validator()
    private = vd.CheckResult("My_Portfolio", "sanity.no_duplicate_symbols", "WARN", count=2,
                             examples=["PF01.SRx2", "PF02.USx2"], detail="duplicate symbols on page")
    market = vd.CheckResult("Market_Leaders", "sanity.open_present", "WARN", count=1, examples=["MK01.US"])
    clean = vd.CheckResult("My_Portfolio", "sanity.open_present", "PASS")
    out = private.to_dict()
    assert out["examples"] == [] and out["examples_withheld"] == 2 and out["count"] == 2
    assert out["status"] == "WARN" and out["detail"] == "duplicate symbols on page"
    assert _no_private(json.dumps(out))
    assert market.to_dict()["examples"] == ["MK01.US"] and "examples_withheld" not in market.to_dict()
    assert clean.to_dict()["examples"] == [] and "examples_withheld" not in clean.to_dict()
    assert private.examples == ["PF01.SRx2", "PF02.USx2"]          # the private audit tab still has them
    assert private.public_examples() == [] and market.public_examples(8) == ["MK01.US"]
    assert vd.CheckResult(" My_Portfolio ", "x", "FAIL", examples=["PF03.US"]).to_dict()["examples"] == []


def test_validator_printed_report_counts_the_portfolio_examples(capsys):
    vd = _validator()
    results = [
        vd.CheckResult("Market_Leaders", "sanity.open_present", "WARN", count=1, examples=["MK01.US"]),
        vd.CheckResult("My_Portfolio", "sanity.price_in_day_range", "WARN", count=7,      # 7 rows, 3 examples kept
                       examples=["PF01.SR", "PF02.US", "PF09.US"], detail="current price outside [day_low, day_high]"),
        vd.CheckResult("My_Portfolio", "gate.conflict_has_type", "FAIL", count=1, examples=["PF10.US"]),
    ]
    vd._print_report(results, {"registry_version": "r", "engine_version": "e", "reader": "read_range"})
    printed = capsys.readouterr().out
    assert _no_private(printed)
    assert "         e.g. MK01.US" in printed
    assert "         e.g. 3 example(s), not printed (public log)" in printed
    assert "         e.g. 1 example(s), not printed (public log)" in printed
    assert "WARN | sanity.price_in_day_range  (n=7)" in printed and "RESULT: 1 FAIL, 2 WARN, 0 PASS, 0 SKIP" in printed


def test_validator_audit_tab_keeps_the_examples():
    src = (ROOT / "scripts" / "validate_dashboard.py").read_text(encoding="utf-8")
    assert 'block.append([r.page, r.name, r.status, r.count, ", ".join(r.examples[:6])])' in src   # private workbook tab
    assert 'payload = {"meta": meta, "results": [r.to_dict() for r in results]}' in src            # the uploaded JSON


def test_acceptance_portfolio_checks_give_counts_only():
    import scripts.tfb_acceptance as acc
    assert acc.VERSION == "1.0.12"
    hdr = ["Action", "Symbol", "Name", "Sector", "Ccy", "Qty", "Avg Cost", "Price", "Price SAR", "Δ SAR", "Δ Shares"]
    bad = [["x"], hdr,
           ["TRIM", "PF01.US", "One", "Fin", "USD", "1", "1", "100.00", "390.00", "", ""],
           ["EXIT", "PF02.US", "Two", "Ind", "USD", "1", "1", "50.00", "195.00", "", ""]]
    good = [["x"], hdr, ["TRIM", "PF03.US", "Three", "Fin", "USD", "1", "1", "100.00", "375.00", "", "-1"]]
    for rows, verdict in ((bad, "FAIL"), (good, "PASS")):
        got = {c.cid: c for c in acc.check_decision_integrity(acc._MemSource({"Portfolio_Decision": rows}))}
        assert got["A2b"].verdict == verdict and got["A4"].verdict == verdict
        assert _no_private(got["A2b"].evidence) and _no_private(got["A4"].evidence)
    got = {c.cid: c for c in acc.check_decision_integrity(acc._MemSource({"Portfolio_Decision": bad}))}
    assert got["A2b"].evidence == "usd_rows=2 outside=2 (symbols not printed: public log)" and got["A2b"].measured == 2
    assert got["A4"].evidence == "sell_rows=2 blank_delta_shares=2 (symbols not printed: public log)" and got["A4"].measured == 2
    assert _no_private(acc.render(list(got.values()), "t"))


def test_thesis_exit_replay_refuses_on_a_public_runner(monkeypatch, capsys, tmp_path):
    import scripts.backtest_pf_thesis_exit as bt
    assert bt.VERSION == "1.0.1"
    assert bt.public_runner({"GITHUB_ACTIONS": "true"}) and bt.public_runner({"GITHUB_ACTIONS": " TRUE "})
    assert not bt.public_runner({}) and not bt.public_runner({"GITHUB_ACTIONS": "false"})
    monkeypatch.setenv("GITHUB_ACTIONS", "true")
    monkeypatch.setattr(bt, "LiveSource", lambda *a, **k: pytest.fail("the workbook was opened"))
    monkeypatch.setattr(bt, "ExportSource", lambda *a, **k: pytest.fail("the export was opened"))
    out_md, out_json = tmp_path / "r.md", tmp_path / "r.json"
    for argv in (["--live", "--sheet-id", "x"], ["--export-dir", str(tmp_path)]):
        assert bt.main(argv + ["--out-md", str(out_md), "--out-json", str(out_json)]) == 2
        assert capsys.readouterr().out.strip() == bt.PUBLIC_RUNNER_REFUSAL
        assert not out_md.exists() and not out_json.exists()
    assert bt.main(["--selftest"]) == 0                      # invented data: allowed anywhere
    assert "selftest: PASS" in capsys.readouterr().out


def test_thesis_exit_workflow_keeps_the_self_test_only():
    steps = [step for name, _job, step in _workflow_steps() if name == "thesis_exit_backtest.yml"]
    runs = " ".join(str(step.get("run", "")) for step in steps)
    assert "backtest_pf_thesis_exit.py --selftest" in runs
    assert "--live" not in runs and "GITHUB_STEP_SUMMARY" not in runs and "tee " not in runs
    assert not [step for step in steps if "upload-artifact" in str(step.get("uses", ""))]
    assert not [step for step in steps if step.get("env")]            # no credential reaches the job
    text = (ROOT / ".github" / "workflows" / "thesis_exit_backtest.yml").read_text(encoding="utf-8")
    assert "secrets." not in text and "PRIVACY (2026-12-11): THE REPLAY DOES NOT RUN HERE." in text
