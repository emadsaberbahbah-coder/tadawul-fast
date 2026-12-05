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
    assert news.SCRIPT_VERSION == "1.4.1"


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
    assert coverage.VERSION == "1.3.4"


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
