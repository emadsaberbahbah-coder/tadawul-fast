"""release_decision_feed 1.5.1: a key-block read that got no answer waits as the audits do.

Run 48868573911 (11 Dec 2026 20:25 UTC) ended layout_fault on "TimeoutError: The
read operation timed out" after its single retry 5 s later also timed out. The
audits beside it wait sheets_quota.READ_WAITS (30 s, 60 s) for the same fault.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from scripts import release_decision_feed as R
from scripts import sheets_quota

TIMEOUT = TimeoutError("The read operation timed out")


def _quota() -> Exception:
    q = Exception("<HttpError 429 when requesting x returned \"Quota exceeded for quota metric 'Read requests'\">")
    q.resp = SimpleNamespace(status=429)
    return q


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv(R.READ_RETRY_ENV, raising=False)
    monkeypatch.delenv(R.TIMEOUT_WAIT_ENV, raising=False)


def test_version_and_schedule_match_the_audits():
    assert R.SCRIPT_VERSION == "1.5.1"
    assert R.TIMEOUT_RETRIES == 2 and sheets_quota.READ_WAITS == (30.0, 60.0)
    assert [R.read_retry_wait(TIMEOUT, n) for n in (1, 2, 3)] == [30.0, 60.0, 60.0]
    assert [R.may_retry_read(TIMEOUT, n) for n in (0, 1, 2)] == [True, True, False]


def test_a_longer_operator_wait_is_kept(monkeypatch):
    monkeypatch.setenv(R.READ_RETRY_ENV, "30")
    assert R.read_retry_wait(TIMEOUT, 1) == 30.0 and R.read_retry_wait(TIMEOUT, 2) == 60.0


def test_quota_and_other_faults_are_unchanged():
    q = _quota()
    assert [R.read_retry_wait(q, n) for n in (1, 2)] == [65.0, 65.0]
    assert [R.may_retry_read(q, n) for n in (0, 1, 2)] == [True, True, False]
    reset = ConnectionError("Connection reset by peer")
    assert R.read_retry_wait(reset, 1) == 5.0
    assert [R.may_retry_read(reset, n) for n in (0, 1)] == [True, False]
    five = Exception("HttpError 503")
    five.resp = SimpleNamespace(status=503)
    assert R.read_retry_wait(five, 1) == 5.0 and not R.may_retry_read(five, 1)
    for never in (ValueError("key block layout"), PermissionError("403 forbidden"), KeyError("x")):
        assert not R.may_retry_read(never, 0)


@pytest.mark.parametrize("off", ["0", "off", "false", "no", " OFF "])
def test_switch_off_restores_1_5_0(monkeypatch, off):
    monkeypatch.setenv(R.TIMEOUT_WAIT_ENV, off)
    assert R.read_retry_wait(TIMEOUT, 1) == 5.0 and R.read_retry_wait(TIMEOUT, 2) == 5.0
    assert [R.may_retry_read(TIMEOUT, n) for n in (0, 1)] == [True, False]
    assert R.read_retry_wait(_quota(), 1) == 65.0


def test_the_one_argument_call_still_works():
    assert R.read_retry_wait(TIMEOUT) == 30.0 and R.read_retry_wait(_quota()) == 65.0


def test_the_workflow_runs_this_file_in_the_lean_lane():
    from pathlib import Path
    ci = (Path(__file__).resolve().parents[1] / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "tests/test_release_read_timeout_wait.py" in ci
