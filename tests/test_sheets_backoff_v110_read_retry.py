"""sheets_backoff 1.1.0 [READ-RETRY]: a read is tried again when the workbook is busy.

Daily Plan run 47608022196 (6 Dec 2026 04:24 UTC) ended "cannot open workbook: APIError [409]": the workbook open (a
GET of the spreadsheet's metadata) met a passing conflict. A GET that meets a 409 or a passing 5xx is now sent again; a
write is still never repeated on anything but the quota answer. No network: HTTPClient.request is scripted.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

requests = pytest.importorskip("requests")
gspread = pytest.importorskip("gspread")
from gspread.exceptions import APIError  # noqa: E402
from gspread.http_client import HTTPClient  # noqa: E402

from scripts import sheets_backoff as sb  # noqa: E402
from tests.test_sheets_quota_client import Script, api_error  # noqa: E402

BUSY = "The operation was aborted."


class ByName(Script):
    """Script for calls that give every argument by name (no positional argument to stand for self)."""

    def __call__(self, *a, **k):
        return Script.__call__(self, None, *a, **k)


@pytest.fixture
def waits(monkeypatch):
    seen = []
    monkeypatch.setattr(sb, "_SLEEP", seen.append)
    monkeypatch.setattr(sb, "_RANDOM", lambda: 0.5)
    monkeypatch.delenv("TFB_SHEETS_READ_RETRY", raising=False)
    return seen


def client():
    cls = sb.quota_http_client()
    return cls.__new__(cls)


def test_r1_the_workbook_open_is_tried_again_after_a_conflict(monkeypatch, waits):
    fake = Script([api_error(409, BUSY), "book"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    assert client().request("get", "https://sheets.googleapis.com/v4/spreadsheets/x") == "book"
    assert fake.calls == 2 and waits == [20.0]                     # 15 s + 0.5 x 10 s


@pytest.mark.parametrize("code", [409, 500, 502, 503, 504])
def test_r2_every_passing_answer_on_a_read_three_more_tries_then_raised(monkeypatch, waits, code):
    fake = Script([api_error(code, "x")] * 4)
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request("GET", "u")
    assert fake.calls == 4 and waits == [20.0, 35.0, 65.0]


@pytest.mark.parametrize("method", ["post", "PUT", "patch", "delete"])
@pytest.mark.parametrize("code", [409, 500, 503])
def test_r3_a_write_is_never_repeated_on_a_conflict_or_a_server_fault(monkeypatch, waits, method, code):
    fake = Script([api_error(code, "x"), "never"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request(method, "u")
    assert fake.calls == 1 and waits == []


@pytest.mark.parametrize("code", [400, 401, 403, 404])
def test_r4_other_answers_on_a_read_are_raised_at_once(monkeypatch, waits, code):
    fake = Script([api_error(code, "something else")])
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request("get", "u")
    assert fake.calls == 1 and waits == []


def test_r5_the_method_given_by_name_and_mixed_answers(monkeypatch, waits):
    fake = ByName([api_error(409, BUSY), "ok"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    assert client().request(method="get", endpoint="u") == "ok" and fake.calls == 2
    # the quota keeps its own count and waits; a read conflict its own
    fake = Script([api_error(429), api_error(503, "x"), api_error(429), api_error(409, BUSY), "ok"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    del waits[:]
    assert client().request("get", "u") == "ok"
    assert fake.calls == 5 and waits == [75.0, 20.0, 75.0, 35.0]
    # a write keeps the 1.0.0 quota retry
    fake = Script([api_error(429), "written"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    del waits[:]
    assert client().request("post", "u") == "written" and waits == [75.0]


def test_r6_off_is_1_0_0(monkeypatch, waits):
    monkeypatch.setenv("TFB_SHEETS_READ_RETRY", "off")
    fake = Script([api_error(409, BUSY), "book"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request("get", "u")
    assert fake.calls == 1 and waits == []
    for word, on in (("", True), ("on", True), ("0", False), (" No ", False), ("false", False), ("OFF", False)):
        monkeypatch.setenv("TFB_SHEETS_READ_RETRY", word)
        assert sb.read_retry_on() is on, word


def test_r7_pure_helpers():
    assert sb.is_conflict(api_error(409, BUSY)) and sb.is_conflict(APIError(_resp(409)))
    assert sb.is_conflict(RuntimeError("<HttpError 409 when requesting x>"))
    e = RuntimeError("x")
    e.resp = type("R", (), {"status": 409})()
    assert sb.is_conflict(e)
    e = RuntimeError("busy")                                   # the code alone, with no 409 in the text
    e.response = type("R", (), {"status_code": 409})()
    assert sb.is_conflict(e)
    assert sb.is_conflict(RuntimeError('{"status": "ABORTED"}'))
    assert not sb.is_conflict(api_error(429)) and not sb.is_conflict(api_error(503, "x"))
    assert not sb.is_conflict(ValueError("row 409 is short"))
    assert sb.is_read(("get", "u"), {}) and sb.is_read((), {"method": " Get "})
    assert not sb.is_read(("post", "u"), {}) and not sb.is_read((), {}) and not sb.is_read((None,), {})
    assert sb.read_wait(api_error(409, BUSY), 3) is None and sb.read_wait(api_error(404, "x"), 0) is None
    assert sb.READ_WAITS == (15.0, 30.0, 60.0) and sb.READ_JITTER == 10.0
    assert sb.CLIENT_WAITS == (65.0, 65.0, 65.0) and sb.CLIENT_JITTER == 20.0       # the quota waits are unchanged


def _resp(code):
    r = requests.models.Response()
    r.status_code = code
    r._content = b'{"error": {"code": %d, "message": "x", "status": "ABORTED"}}' % code
    return r


def test_r8_version_manifest_and_ci():
    assert sb.__version__ == "1.1.0" and "VERSION 1.1.0 (2026-12-06)" in (sb.__doc__ or "")
    assert "TFB_SHEETS_READ_RETRY = on (default) | off (= 1.0.0)" in (sb.__doc__ or "")
    man = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("sheets_backoff", "1.1.0", "sheets backoff")' in man
    assert "tests/test_sheets_backoff_v110_read_retry.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


def test_r9_every_job_that_opens_the_workbook_gets_the_switch():
    """Codex P2 on #1195: the repository variable reaches the scripts only through the workflows' env."""
    import re

    yaml = pytest.importorskip("yaml")
    users = sorted(p.stem for p in (ROOT / "scripts").glob("*.py") if "_open_book" in p.read_text(encoding="utf-8"))
    seen = 0
    for wf in sorted((ROOT / ".github/workflows").glob("*.yml")):
        if wf.name == "ci.yml":
            continue
        raw = wf.read_text(encoding="utf-8")
        if not any(re.search(r"scripts[/.]%s(\.py)?\b" % re.escape(u), raw) for u in users):
            continue
        seen += 1
        env = yaml.safe_load(raw).get("env") or {}
        assert env.get("TFB_SHEETS_READ_RETRY") == "${{ vars.TFB_SHEETS_READ_RETRY || 'on' }}", wf.name
    assert seen >= 25
