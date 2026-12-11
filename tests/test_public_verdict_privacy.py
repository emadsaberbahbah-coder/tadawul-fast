"""Public verdict privacy (11 Dec 2026): no file a sync uploads and no run summary names a holding.

This repository is public, so its Actions logs, run summaries and artifacts are public. The final verdict of
every sync (finalize_decision_publication) is written to final_decision_publication.json, which the workflow

  * uploads as the artifact final-decision-publication-<run> (kept 30 days),
  * renders into the run summary (scripts/render_audit_summary.py), and
  * the release run copies key by key into release_decision_feed.json, uploaded as well.

Up to 1.2.1 that verdict held the coverage audit's raw payload: "active_holdings" (every holding's symbol),
the portfolio page's symbol lists and failure lines that name the symbols. The audit's own printed and
uploaded report has been public-form since 1.3.4 (5 Dec); the verdict that embeds it was not.

  audit_full_refresh_coverage 1.3.6  the public form covers a holding that stands twice on the page, and a
                                     second pass over a public report changes nothing
  finalize_decision_publication 1.2.2 the verdict stores the coverage audit in its public form

Every symbol below is invented (PVnn). The auditors' report objects, the verdict, its main(), the summary
renderer and the release's acceptance are the production code.
"""
from __future__ import annotations

import copy
import hashlib
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import audit_full_refresh_coverage as coverage  # noqa: E402
from scripts import finalize_decision_publication as final  # noqa: E402
from scripts import release_decision_feed as release  # noqa: E402
from scripts import render_audit_summary as summary  # noqa: E402
from tests.test_final_decision_publication import (  # noqa: E402,F401 - the fixture applies to this module too
    approved_scope_fixture, install_reports, reports,
)

HELD = ["PV01.SR", "PV02.US", "PV03.US", "PV04.US"]
PRIVATE = HELD + ["PV09.US", "PV10.US"]
COUNTED = " symbol(s), not printed (public log)"


def clean(text) -> bool:
    text = text if isinstance(text, str) else json.dumps(text, default=str)
    return "PV0" not in text and "PV1" not in text


def portfolio_page(full):
    return next(page for page in full.pages if page.page == "My_Portfolio")


def with_holdings(*, failing: bool):
    """The auditors' own report objects, with a ledger of four holdings; `failing` adds the portfolio faults of
    10-11 Dec: one holding missing from the page, one standing twice, one without a quantity."""
    full, decision = reports()
    full.active_holdings = list(HELD)
    if failing:
        page = portfolio_page(full)
        page.missing_portfolio, page.duplicates = ["PV04.US"], ["PV02.US"]
        page.extra_portfolio, page.missing_qty = ["PV09.US", "PV10.US"], ["PV01.SR"]
        page.failures += ["duplicate symbols: PV02.US", "active ledger symbols missing: PV04.US",
                          "missing/non-positive quantity: PV01.SR"]
        page.warnings += ["portfolio symbols not active in ledger: PV09.US, PV10.US"]
        page.finish()
    return full, decision


def verdict(monkeypatch, *, failing: bool):
    import asyncio
    full, decision = with_holdings(failing=failing)
    install_reports(monkeypatch, full, decision)
    return asyncio.run(final.run("synthetic-sheet", publish=False, run_id="90001")), full, decision


# ------------------------------------------------------------- the coverage audit's public form, 1.3.6
def test_c1_a_holding_that_stands_twice_is_counted_not_named():
    full, _ = with_holdings(failing=True)
    market = next(page for page in full.pages if page.page == "Global_Markets")
    market.duplicates, market.failures = ["XYZ.US"], ["duplicate symbols: XYZ.US"]
    public = coverage.public_payload(full.payload())
    page = next(p for p in public["pages"] if p["page"] == "My_Portfolio")
    assert clean(public) and page["duplicates"] == 1
    assert page["failures"][-3:] == ["duplicate symbols: 1" + COUNTED, "active ledger symbols missing: 1" + COUNTED,
                                     "missing/non-positive quantity: 1" + COUNTED]
    assert page["warnings"][-1] == "portfolio symbols not active in ledger: 2" + COUNTED
    assert (page["missing_portfolio"], page["extra_portfolio"], page["missing_qty"], page["missing_cost"]) == (1, 2, 1, 0)
    # a market page's duplicates are not holdings: printed as before
    other = next(p for p in public["pages"] if p["page"] == "Global_Markets")
    assert other["duplicates"] == ["XYZ.US"] and other["failures"] == ["duplicate symbols: XYZ.US"]
    assert coverage.public_line("duplicate symbols: XYZ.US") == "duplicate symbols: XYZ.US"
    assert coverage.public_line("duplicate symbols: PV02.US, PV03.US", True) == "duplicate symbols: 2" + COUNTED
    assert coverage.PORTFOLIO_PAGE == "My_Portfolio" == next(r.page for r in coverage.rules() if r.portfolio)
    # the report the audit judges with is untouched
    raw = full.payload()
    assert raw["active_holdings"] == HELD and "PV02.US" in json.dumps(raw["pages"])


def test_c2_a_second_pass_over_a_public_report_changes_nothing():
    full, _ = with_holdings(failing=True)
    once = coverage.public_payload(full.payload())
    twice = coverage.public_payload(copy.deepcopy(once))
    assert twice == once and once["active_holdings"] == {
        "count": 4, "sha256": hashlib.sha256("\n".join(sorted(HELD)).encode("utf-8")).hexdigest()}
    line = "active ledger symbols missing: 3" + COUNTED
    assert coverage.public_line(line) == line and coverage.public_line(line, True) == line
    assert coverage.public_line("missing/non-positive cost: PV01.SR, PV02.US") == "missing/non-positive cost: 2" + COUNTED
    for odd in (None, 7, ["PV01.SR"], ""):
        assert coverage.public_line(odd, True) == odd
    # shapes it does not know are left alone, never raised on
    assert coverage.public_payload({"pages": [None, "x", {"page": "My_Portfolio", "duplicates": 2}]})["pages"][2]["duplicates"] == 2
    assert coverage.public_payload({"active_holdings": None})["active_holdings"]["count"] == 0


# ----------------------------------------------------------------------- the verdict, 1.2.2
@pytest.mark.parametrize("failing", [False, True])
def test_v1_the_verdict_names_no_holding(monkeypatch, failing):
    # failing=False is every sync: a clean verdict used to carry the whole holdings list all the same
    result, full, decision = verdict(monkeypatch, failing=failing)
    assert clean(result)
    held = result["audits"]["coverage"]["active_holdings"]
    assert held == {"count": 4, "sha256": hashlib.sha256("\n".join(sorted(HELD)).encode("utf-8")).hexdigest()}
    # the verdict itself is the one the raw report gives
    assert result["audit_exit_codes"] == [2 if failing else 0, 0]
    assert result["blockers"] == (["coverage_failed"] if failing else [])
    assert result["audits"]["coverage"]["summary"] == full.payload()["summary"]
    assert result["audits"]["decision"] == json.loads(json.dumps(decision.payload(), default=str))
    pages = {p["page"]: p for p in result["audits"]["coverage"]["pages"]}
    assert set(pages) == final.REQUIRED_PAGES
    raw_pages = {p["page"]: p for p in full.payload()["pages"]}
    for name, page in pages.items():                       # every field but the private ones is what the audit wrote
        for key, value in page.items():
            private = key in coverage.PRIVATE_SYMBOL_LISTS or (
                name == "My_Portfolio" and key in ("failures", "warnings", "duplicates"))
            if private:
                assert not isinstance(value, list) or all(str(x).endswith(COUNTED) or "PV" not in str(x) for x in value)
                continue
            assert value == json.loads(json.dumps(raw_pages[name][key], default=str)), (name, key)
        assert all(type(page[key]) is int for key in coverage.PRIVATE_SYMBOL_LISTS), name
    if failing:
        assert pages["My_Portfolio"]["status"] == "FAIL" and pages["My_Portfolio"]["duplicates"] == 1
        assert "active ledger symbols missing: 1" + COUNTED in pages["My_Portfolio"]["failures"]


def test_v2_the_uploaded_file_the_log_and_the_run_summary_name_no_holding(monkeypatch, tmp_path, capsys):
    full, decision = with_holdings(failing=True)
    install_reports(monkeypatch, full, decision)
    monkeypatch.setenv("GITHUB_RUN_ID", "90001")
    out = tmp_path / "final_decision_publication.json"
    code = final.main(["--sheet-id", "synthetic-sheet", "--json-out", str(out)])
    printed = capsys.readouterr()
    text = out.read_text(encoding="utf-8")
    assert code == 2 and clean(text) and clean(printed.out + printed.err)
    assert json.loads(text)["audits"]["coverage"]["active_holdings"]["count"] == 4
    # the run summary is rendered from that file: the failures are there, as counts
    page = summary.render(summary.load_reports(final_report=out))
    assert clean(page)
    for line in ("duplicate symbols: 1", "active ledger symbols missing: 1", "missing/non-positive quantity: 1"):
        assert "| COVERAGE_GATE | My_Portfolio | " + line + COUNTED in page, line
    assert "portfolio symbols not active in ledger: 2" + COUNTED in page


def test_v3_the_release_judges_the_public_verdict_as_it_judged_the_raw_one(monkeypatch):
    # The release copies the verdict key by key into its own uploaded result. Of the coverage payload its
    # acceptance reads the summary only, so the public form changes no release decision.
    public, _full, _decision = verdict(monkeypatch, failing=False)
    failing_public, _f, _d = verdict(monkeypatch, failing=True)
    with monkeypatch.context() as patch:
        patch.setattr(coverage, "public_payload", lambda payload: payload)         # 1.2.1: the raw payload
        raw, _full, _decision = verdict(patch, failing=False)
        failing_raw, _f, _d = verdict(patch, failing=True)
    assert not clean(raw) and not clean(failing_raw) and clean(public) and clean(failing_public)
    assert release.accepted(public, "90001") == release.accepted(raw, "90001")
    assert release.accepted(failing_public, "90001") == release.accepted(failing_raw, "90001")
    assert "coverage_summary_not_zero" not in release.accepted(public, "90001")[1]
    assert "coverage_summary_not_zero" in release.accepted(failing_public, "90001")[1]
    assert final.audit_fatals(failing_public) == [] and final.failing_codes(failing_public) == []
    src = (ROOT / "scripts" / "release_decision_feed.py").read_text(encoding="utf-8")
    assert 'elif key not in ("feed_promoted", "blocker_published"):\n            out[key] = item' in src


def test_v4_a_coverage_audit_that_ended_on_a_fatal_is_reported_as_before(monkeypatch):
    import asyncio
    _full, decision = with_holdings(failing=False)
    install_reports(monkeypatch, RuntimeError("synthetic reader fault"), decision)
    result = asyncio.run(final.run("synthetic-sheet", publish=False, run_id="90001"))
    assert result["audit_exit_codes"][0] == 3 and "coverage_unavailable" in result["blockers"]
    assert result["audits"]["coverage"] == {"fatal": "RuntimeError: synthetic reader fault", "exit_code": 3}


# ------------------------------------------------------------------------------- pins
def test_p1_versions_pins_and_lane():
    assert coverage.VERSION == "1.3.6" and final.SCRIPT_VERSION == "1.2.2"
    assert "VERSION 1.3.6 (2026-12-11)" in (coverage.__doc__ or "")
    pins = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("audit_full_refresh_coverage", "1.3.6", ' in pins and '("finalize_decision_publication", "1.2.2", ' in pins
    seam = (ROOT / "scripts" / "finalize_decision_publication.py").read_text(encoding="utf-8")
    assert 'if name == "coverage":' in seam and "payload = coverage.public_payload(payload)" in seam
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_public_verdict_privacy.py" in ci
    assert ("VERSION 1.1.159 (2026-12-11) -- NO UPLOADED VERDICT NAMES A HOLDING" in ci
            or "(1.1.159, 2026-12-11: NO UPLOADED VERDICT NAMES A HOLDING)" in ci)      # a later header keeps the line
    # the three public outlets of the verdict are the ones this file tests
    sync = (ROOT / ".github" / "workflows" / "daily_sync.yml").read_text(encoding="utf-8")
    assert "--json-out final_decision_publication.json" in sync
    assert "--final-report final_decision_publication.json >> \"$GITHUB_STEP_SUMMARY\"" in sync
    assert "name: final-decision-publication-${{ github.run_id }}" in sync


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
