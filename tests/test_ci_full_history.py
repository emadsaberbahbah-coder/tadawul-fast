"""tests/test_ci_full_history.py - the tests that read an older revision must be able to (ci.yml 1.1.123).

HARNESS_VERSION 1.0.0 (2026-12-03)

WHY (2026-12-03): some test files compare a script, a workflow or a log with a
pinned older revision of main (git show <sha>:<path>, git diff <sha> ...) and
skip when that revision is not in the clone. ci.yml checked out at the default
depth of 1, so every such case was skipped in every job, and seven of them had
been failing unseen - three calendar off-parity cases since 25 Nov, on a
version tag alone. An external review of 3 Dec 2026 found the three with a
full clone; a whole-suite run with the history found the other four.
ci.yml 1.1.123 checks out the whole history in the jobs that run those files.
This harness keeps that from drifting back.

Cases (offline, read-only; no network, no credentials):
  H1 the files that read an older revision are found by their own git call,
     and there are some (the guard has a subject)
  H2 every ci.yml job that runs one of them by name, or the whole tests
     directory, checks out with fetch-depth 0
  H3 golden negative: the same check on an in-memory copy of ci.yml without
     the depth reports each of those jobs, and a depth of 1 or 50 is reported
     as well
  H4 [in ci.yml's own jobs on GitHub Actions] the clone is not shallow: a
     depth lost in a way H2 cannot see still fails here, not in a skip
  H5 [needs the history] every revision those files pin resolves to a commit

Run:  python -m pytest -q tests/test_ci_full_history.py
"""
from __future__ import annotations

import copy
import os
import re
import subprocess
from pathlib import Path

import pytest
import yaml

HARNESS_VERSION = "1.0.0"
ROOT = Path(__file__).resolve().parents[1]
CI = ROOT / ".github" / "workflows" / "ci.yml"
TESTS = ROOT / "tests"
GIT_CALL = re.compile(r'\[\s*"git"\s*,')
PINNED = re.compile(r'^[A-Z0-9_]*(?:BASE|THEN)[A-Z0-9_]*\s*=\s*"([0-9a-f]{7,40})"', re.M)
WHOLE_DIR = re.compile(r"pytest\b[^\n]*\stests/?(?:\s|$)")


def history_readers():
    """Test files that run git themselves (this harness left out), by name."""
    out = []
    for path in sorted(TESTS.glob("test_*.py")):
        if path.name == Path(__file__).name:
            continue
        if GIT_CALL.search(path.read_text(encoding="utf-8", errors="replace")):
            out.append("tests/" + path.name)
    return out


def jobs_needing_history(doc, readers):
    """ci.yml jobs whose run steps name a history reader or run the whole tests directory."""
    need = []
    for name, job in (doc.get("jobs") or {}).items():
        text = "\n".join(str(step.get("run") or "") for step in (job.get("steps") or []))
        if WHOLE_DIR.search(text) or any(reader in text for reader in readers):
            need.append(name)
    return need


def depth_problems(doc, readers):
    """One line per job that needs the history and does not check all of it out."""
    problems = []
    for name in jobs_needing_history(doc, readers):
        steps = (doc["jobs"][name].get("steps") or [])
        checkouts = [s for s in steps if str(s.get("uses") or "").startswith("actions/checkout@")]
        if not checkouts:
            problems.append("%s: no checkout step" % name)
            continue
        for step in checkouts:
            depth = (step.get("with") or {}).get("fetch-depth")
            if str(depth) != "0":
                problems.append("%s: fetch-depth is %r, not 0" % (name, depth))
    return problems


def _git(*args):
    return subprocess.run(["git", "-C", str(ROOT)] + list(args), capture_output=True, text=True, timeout=60)


def _shallow():
    """True / False, or None when git cannot say (no repository, no git)."""
    try:
        out = _git("rev-parse", "--is-shallow-repository")
    except Exception:
        return None
    word = out.stdout.strip()
    return {"true": True, "false": False}.get(word) if out.returncode == 0 else None


def _doc():
    return yaml.safe_load(CI.read_text(encoding="utf-8"))


# ---------------------------------------------------------------- H1 -------
def test_h1_the_history_readers_are_found():
    readers = history_readers()
    assert len(readers) >= 15, readers
    for known in ("tests/test_calendar_last_report_a4.py", "tests/test_daily_sync_stamp_budget.py",
                  "tests/test_fw2_stale_pe.py", "tests/test_track_performance_v6530_archive_bar.py"):
        assert known in readers
    assert "tests/" + Path(__file__).name not in readers


# ---------------------------------------------------------------- H2 -------
def test_h2_every_job_that_runs_them_checks_out_the_whole_history():
    doc, readers = _doc(), history_readers()
    need = jobs_needing_history(doc, readers)
    assert set(need) == {"whole-suite", "lean-unit", "contract", "heavy"}, need
    assert depth_problems(doc, readers) == []


# ---------------------------------------------------------------- H3 -------
@pytest.mark.parametrize("depth", [None, 1, 50, "1"])
def test_h3_golden_negative_a_shallow_checkout_is_reported(depth):
    doc, readers = _doc(), history_readers()
    need = jobs_needing_history(doc, readers)
    seeded = copy.deepcopy(doc)
    for name in need:
        for step in seeded["jobs"][name]["steps"]:
            if str(step.get("uses") or "").startswith("actions/checkout@"):
                if depth is None:
                    step.pop("with", None)
                else:
                    step["with"] = {"fetch-depth": depth}
    problems = depth_problems(seeded, readers)
    assert len(problems) == len(need) == 4
    assert sorted(p.split(":")[0] for p in problems) == sorted(need)
    # a job that needs no history is never reported, with or without a depth
    assert not any(p.startswith(("compile", "framework-drift", "summary")) for p in problems)
    gone = copy.deepcopy(doc)
    gone["jobs"]["contract"]["steps"] = [s for s in gone["jobs"]["contract"]["steps"]
                                         if not str(s.get("uses") or "").startswith("actions/checkout@")]
    assert depth_problems(gone, readers) == ["contract: no checkout step"]


# ---------------------------------------------------------------- H4 -------
def test_h4_in_ci_the_clone_is_not_shallow():
    doc = _doc()
    need = jobs_needing_history(doc, history_readers())
    in_ci = (os.getenv("GITHUB_ACTIONS") == "true" and os.getenv("GITHUB_WORKFLOW") == doc.get("name")
             and os.getenv("GITHUB_JOB") in need)
    if not in_ci:
        pytest.skip("not one of ci.yml's history jobs on GitHub Actions")
    assert _shallow() is False, "this job must check out the whole history (fetch-depth: 0)"


# ---------------------------------------------------------------- H5 -------
def test_h5_every_pinned_revision_resolves():
    if _shallow() is not False:
        pytest.skip("the clone is shallow or git cannot say: the pinned revisions cannot be checked here")
    pins = {}
    for reader in history_readers():
        for sha in PINNED.findall((ROOT / reader).read_text(encoding="utf-8", errors="replace")):
            pins.setdefault(sha, reader)
    assert len(pins) >= 10, pins
    missing = [(sha, reader) for sha, reader in sorted(pins.items())
               if _git("cat-file", "-e", sha + "^{commit}").returncode != 0]
    assert missing == []
