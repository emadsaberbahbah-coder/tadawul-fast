"""release_decision_feed v1.5.0 (11 Dec 2026): a slot with nothing to release ends green, and the log says why a
release was not accepted.

WHY. Of the 61 release runs of 1 to 10 Dec, 11 ended red. Six were scheduled slots with nothing to do: three found
the key owned by a newer run (newer_run), three found the run's one release window already used
(release_window_consumed). The other five were dispatched runs the audits did not accept; the log gave the exit
codes and a blocker word, and the failing finding was nested in an artifact.

Offline fakes only (the harness of tests/test_release_decision_feed.py). Every symbol is invented (PFnn, MKnn).
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import release_decision_feed as R  # noqa: E402
from tests import test_release_decision_feed as T  # noqa: E402

NEWER = "NOT_ACTIONABLE(final_publication) | run=90002 | x"
CONSUMED = "NOT_ACTIONABLE(final_publication) | run=90001 | x | release_killed | release=777001"
OTHER_REFUSALS = {
    "NOT_ACTIONABLE(owner hold)": "owner_hold_no_run",
    "NOT_ACTIONABLE(final_publication) | run=local | x": "ambiguous_run",
    "NOT_ACTIONABLE(final_publication) | run=90000 | superseded_by_run=90001": "superseded_by_run",
    "ACTIONABLE | run=90001": "unrecognised_head",
}
OFF_WORDS = ("0", "false", " OFF ", "no")
ON_WORDS = (None, "", "1", "true", "on", "observe")


def scheduled(mp, value="unset"):
    mp.setenv("GITHUB_EVENT_NAME", "schedule")
    if value == "unset" or value is None:
        mp.delenv(R.STEP_ASIDE_ENV, raising=False)
    else:
        mp.setenv(R.STEP_ASIDE_ENV, value)


def untouched(ctx):
    """Nothing was written, audited or probed."""
    return (ctx.updates() == [] and ctx.captured == {"coverage": [], "decision": []}
            and ctx.probe_calls == [] and ctx.provenance_calls == [])


# --------------------------------------------------------------------------- the rule
def test_version_and_words():
    assert R.SCRIPT_VERSION in ("1.5.0", "1.5.1", "1.6.0", "1.6.1") and R.STEP_ASIDE_ENV == "TFB_RELEASE_STEP_ASIDE"
    assert R.STEP_ASIDE_OUTCOMES == {"newer_run": "stepped_aside", "release_window_consumed": "nothing_to_release"}
    assert set(R.STEP_ASIDE_WORDS) == set(R.STEP_ASIDE_OUTCOMES)
    assert "VERSION 1.5.0 (2026-12-11)" in (R.__doc__ or "") and "VERSION 1.4.4 (2026-12-09)" in (R.__doc__ or "")


@pytest.mark.parametrize("why,expected", [("newer_run", "stepped_aside"), ("release_window_consumed", "nothing_to_release")])
def test_the_two_refusals_are_neutral_on_a_scheduled_slot_only(why, expected):
    for word in ON_WORDS:
        env = {"GITHUB_EVENT_NAME": "schedule"}
        if word is not None:
            env[R.STEP_ASIDE_ENV] = word
        assert R.step_aside_outcome(why, env) == expected, word
    for word in OFF_WORDS:
        assert R.step_aside_outcome(why, {"GITHUB_EVENT_NAME": "schedule", R.STEP_ASIDE_ENV: word}) is None, word
    for event in ("workflow_dispatch", "workflow_run", "push", "", "Schedule", "scheduled"):
        assert R.step_aside_outcome(why, {"GITHUB_EVENT_NAME": event}) is None, event
    assert R.step_aside_outcome(why, {}) is None


def test_no_other_reason_is_ever_neutral():
    env = {"GITHUB_EVENT_NAME": "schedule"}
    for why in ("superseded_by_run", "executable_other_run", "foreign_executable", "unrecognised_head",
                "owner_hold_no_run", "ambiguous_run", "source_run_invalid", "release_killed", "", None, "NEWER_RUN"):
        assert R.step_aside_outcome(why, env) is None, why


def test_the_rule_reads_the_process_environment_by_default(monkeypatch):
    scheduled(monkeypatch)
    assert R.step_aside_outcome("newer_run") == "stepped_aside"
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_dispatch")
    assert R.step_aside_outcome("newer_run") is None


# --------------------------------------------------------------------------- the run
@pytest.mark.parametrize("feed,why,outcome", [(NEWER, "newer_run", "stepped_aside"),
                                               (CONSUMED, "release_window_consumed", "nothing_to_release")])
def test_a_scheduled_slot_with_nothing_to_release_ends_exit_0(monkeypatch, tmp_path, feed, why, outcome):
    ctx = T.setup(monkeypatch, tmp_path, feed=feed)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    scheduled(monkeypatch)
    result = ctx.release()
    assert result["exit_code"] == 0 and result["outcome"] == outcome
    assert result["prior_class"] == "refused" and result["reasons"] == [why] and result["stepped_aside"] is True
    assert result["released"] is False and result["accepted"] is False and result["feed_promoted"] is False
    assert result["value"] is None and result["downgrade"] is None
    assert untouched(ctx) and ctx.service.rows[3][12] == feed


@pytest.mark.parametrize("feed,why", [(NEWER, "newer_run"), (CONSUMED, "release_window_consumed")])
@pytest.mark.parametrize("event", ["workflow_dispatch", "workflow_run", None])
def test_a_dispatched_run_keeps_the_refusal(monkeypatch, tmp_path, feed, why, event):
    ctx = T.setup(monkeypatch, tmp_path, feed=feed)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    if event is None:
        monkeypatch.delenv("GITHUB_EVENT_NAME", raising=False)
    else:
        monkeypatch.setenv("GITHUB_EVENT_NAME", event)
    result = ctx.release()
    assert result["exit_code"] == 3 and result["outcome"] == "refused" and result["reasons"] == [why]
    assert "stepped_aside" not in result and untouched(ctx)


@pytest.mark.parametrize("feed,why", [(NEWER, "newer_run"), (CONSUMED, "release_window_consumed")])
@pytest.mark.parametrize("word", OFF_WORDS)
def test_the_switch_off_keeps_the_refusal_on_the_slot(monkeypatch, tmp_path, feed, why, word):
    ctx = T.setup(monkeypatch, tmp_path, feed=feed)
    scheduled(monkeypatch, word)
    result = ctx.release()
    assert result["exit_code"] == 3 and result["outcome"] == "refused" and result["reasons"] == [why]
    assert "stepped_aside" not in result and untouched(ctx)


@pytest.mark.parametrize("feed,why", sorted(OTHER_REFUSALS.items()))
def test_every_other_refusal_stays_red_on_the_slot(monkeypatch, tmp_path, feed, why):
    ctx = T.setup(monkeypatch, tmp_path, feed=feed)
    scheduled(monkeypatch)
    result = ctx.release()
    assert result["exit_code"] == 3 and result["outcome"] == "refused" and result["reasons"] == [why]
    assert "stepped_aside" not in result and untouched(ctx)


def test_a_release_on_the_slot_is_the_release_it_was(monkeypatch, tmp_path):
    ctx = T.setup(monkeypatch, tmp_path)
    monkeypatch.setenv("TFB_DECISION_RELEASE", "1")
    scheduled(monkeypatch)
    result = ctx.release()
    assert result["exit_code"] == 0 and result["outcome"] == "released" and result["released"] is True
    assert "stepped_aside" not in result and len(ctx.updates()) == 1


def test_sweep_and_kill_do_not_step_aside(monkeypatch, tmp_path):
    ctx = T.setup(monkeypatch, tmp_path, feed=NEWER)
    scheduled(monkeypatch)
    result = ctx.release(mode="sweep")
    assert result["outcome"] == "nothing_to_sweep" and "stepped_aside" not in result


# --------------------------------------------------------------------------- the log
def run_main(monkeypatch, tmp_path, result):
    async def fake(sheet_id, source, mode="release"):
        return dict(result)

    monkeypatch.setattr(R, "run", fake)
    out = tmp_path / "release.json"
    code = R.main(["--sheet-id", "s", "--source-run-id", "auto", "--json-out", str(out)])
    return code, json.loads(out.read_text(encoding="utf-8"))


BASE = {"script_version": "1.5.0", "mode": "release", "exit_code": 2, "outcome": "not_accepted", "prior_class": "eligible",
        "accepted": False, "released": False, "deferred": False, "expires": None, "audit_exit_codes": [0, 2],
        "blockers": ["decision_findings_present"], "reasons": [], "blocker_published": True, "feed_promoted": False}


def verdict(findings=(), pages=(), holdings=()):
    return dict(BASE, audits={
        "decision": {"summary": {"exit_code": 2 if findings else 0}, "findings": list(findings)},
        "coverage": {"summary": {"exit_code": 2 if pages else 0}, "active_holdings": list(holdings), "pages": list(pages)}})


def test_the_slot_notice_names_the_reason_in_words(monkeypatch, tmp_path, capsys):
    for why, words in sorted(R.STEP_ASIDE_WORDS.items()):
        result = dict(BASE, exit_code=0, outcome=R.STEP_ASIDE_OUTCOMES[why], prior_class="refused", reasons=[why],
                      stepped_aside=True, audit_exit_codes=None, blockers=None, blocker_published=False)
        code, saved = run_main(monkeypatch, tmp_path, result)
        printed = capsys.readouterr().out
        assert code == 0 and saved["stepped_aside"] is True and saved["outcome"] == R.STEP_ASIDE_OUTCOMES[why]
        assert ("::notice::[RELEASE v%s] no release this slot: %s (%s). Nothing was audited or written."
                % (R.SCRIPT_VERSION, words, why)) in printed
        assert "[RELEASE-DIAG]" not in printed


def test_the_log_names_the_failing_findings(monkeypatch, tmp_path, capsys):
    findings = [{"severity": "FAIL", "code": "T10_RUN_STAMP_MISSING", "surface": "Top_10_Investments"},
                {"severity": "WARN", "code": "SOFT", "surface": "x"},
                {"severity": "fail", "code": "PD_STALE", "surface": "Portfolio_Decision"}]
    code, saved = run_main(monkeypatch, tmp_path, verdict(findings=findings))
    printed = capsys.readouterr().out
    line = "[RELEASE-DIAG] failing decision findings: T10_RUN_STAMP_MISSING@Top_10_Investments, PD_STALE@Portfolio_Decision"
    assert code == 2 and line in printed and "coverage failures" not in printed
    assert saved["failing_findings"] == ["T10_RUN_STAMP_MISSING@Top_10_Investments", "PD_STALE@Portfolio_Decision"]
    assert "coverage_failures" not in saved and "stepped_aside" not in saved


def test_the_log_names_the_failed_pages_without_a_holding(monkeypatch, tmp_path, capsys):
    pages = [{"page": "Market_Leaders", "failures": ["rows 3 below floor 10", "fresh 40% below 90%"], "warnings": []},
             {"page": "Global_Markets", "failures": [], "warnings": ["slow"]},
             {"page": "My_Portfolio", "failures": ["active ledger symbols missing: PF01.SR, PF02.US",
                                                   "duplicate symbols: PF03.US"],
              "missing_portfolio": ["PF01.SR", "PF02.US"], "duplicates": ["PF03.US"], "warnings": []}]
    code, saved = run_main(monkeypatch, tmp_path, verdict(pages=pages, holdings=["PF01.SR", "PF02.US", "PF03.US"]))
    printed = capsys.readouterr().out
    expected = ["Market_Leaders: rows 3 below floor 10 (+1 more)",
                "My_Portfolio: active ledger symbols missing: 2 symbol(s), not printed (public log) (+1 more)"]
    assert code == 2 and "[RELEASE-DIAG] coverage failures: " + "; ".join(expected) in printed
    assert saved["coverage_failures"] == expected and "failing decision findings" not in printed
    assert "PF0" not in printed and "PF0" not in json.dumps(saved["coverage_failures"])


def test_coverage_failures_is_bounded_and_never_throws(monkeypatch):
    pages = [{"page": "P%02d" % i, "failures": ["x" * 400]} for i in range(9)]
    got = R.coverage_failures(verdict(pages=pages))
    assert len(got) == 7 and got[-1] == "and 3 more page(s)" and all(len(line) == len("P00: ") + 160 for line in got[:6])
    assert R.coverage_failures(verdict(pages=pages), limit=9)[-1].startswith("P08: ")
    for junk in (None, [], "x", {}, {"audits": None}, {"audits": {"coverage": []}}, {"audits": {"coverage": {}}},
                 {"audits": {"coverage": {"pages": [None, "x", {"page": "A"}, {"page": "B", "failures": []}]}}}):
        assert R.coverage_failures(junk) == [], junk
    monkeypatch.setattr(R.final.coverage, "public_payload", lambda payload: 1 / 0)
    assert R.coverage_failures(verdict(pages=pages)) == ["coverage report unreadable"]


def test_a_verdict_with_nothing_to_say_prints_what_1_4_4_printed(monkeypatch, tmp_path, capsys):
    result = dict(verdict(), exit_code=0, outcome="released", accepted=True, released=True, audit_exit_codes=[0, 0],
                  blockers=[], blocker_published=False)
    code, saved = run_main(monkeypatch, tmp_path, result)
    printed = capsys.readouterr().out.strip().splitlines()
    assert code == 0 and len(printed) == 1 and json.loads(printed[0])["outcome"] == "released"
    assert not {"failing_findings", "coverage_failures", "stepped_aside", "audit_fatals"} & set(saved)
    assert list(json.loads(printed[0])) == [
        "script_version", "mode", "exit_code", "outcome", "prior_class", "accepted", "released", "deferred", "expires",
        "audit_exit_codes", "blockers", "reasons", "blocker_published", "feed_promoted", "fatal", "publication_error"]


# --------------------------------------------------------------------------- pins and the workflow
def test_manifest_workflow_and_ci():
    manifest = (ROOT / "scripts" / "verify_deployment.py").read_text(encoding="utf-8")
    assert '("release_decision_feed", "%s", "gated audited decision-feed release (P0-1)")' % R.SCRIPT_VERSION in manifest
    text = (ROOT / ".github" / "workflows" / "release_decision_feed.yml").read_text(encoding="utf-8")
    line = "          TFB_RELEASE_STEP_ASIDE: ${{ vars.TFB_RELEASE_STEP_ASIDE || '1' }}\n"
    assert text.count(line) == 1
    step = text.split("      - name: Release or retract the decision feed", 1)[1].split("      - name: ", 1)[0]
    assert line in step and "EVENT_NAME: ${{ github.event_name }}" in step
    assert "# VERSION 1.5.0 (2026-12-11) -- A SLOT WITH NOTHING TO RELEASE ENDS GREEN" in text[:400]
    assert text.index("# VERSION 1.5.0 (2026-12-11)") < text.index("# VERSION 1.4.0 (2026-11-03) -- RENDER HOLD MAPPING")
    assert "tests/test_release_step_aside.py" in (ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
