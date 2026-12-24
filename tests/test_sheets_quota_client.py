"""sheets_backoff 1.0.0 + run_calendar_sync 1.3.1: every request of a page job waits out the Sheets per-minute quota
(full audit of 25 Nov 2026: five hourly page runs ended red on HTTP 429 in 36 hours, one of them on the workbook open,
which no job retried). No network: gspread's HTTPClient.request is replaced by a scripted fake."""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# The lean decision-layer suite installs neither requests nor gspread: skip there, run in the whole suite.
requests = pytest.importorskip("requests")
gspread = pytest.importorskip("gspread")
from gspread.exceptions import APIError  # noqa: E402
from gspread.http_client import HTTPClient  # noqa: E402

from scripts import run_calendar_sync as cal  # noqa: E402
from scripts import sheets_backoff as sq  # noqa: E402


def api_error(code, text="Quota exceeded for quota metric 'Read requests'"):
    r = requests.models.Response()
    r.status_code = code
    r._content = ('{"error": {"code": %d, "message": "%s", "status": "X"}}' % (code, text)).encode()
    return APIError(r)


class Script:
    def __init__(self, answers):
        self.answers, self.calls = list(answers), 0

    def __call__(self, _self, *a, **k):
        self.calls += 1
        ans = self.answers.pop(0)
        if isinstance(ans, BaseException):
            raise ans
        return ans


@pytest.fixture
def waits(monkeypatch):
    seen = []
    monkeypatch.setattr(sq, "_SLEEP", seen.append)
    monkeypatch.setattr(sq, "_RANDOM", lambda: 0.5)
    return seen


def client():
    cls = sq.quota_http_client()
    assert issubclass(cls, HTTPClient)
    return cls.__new__(cls)          # no session or auth is needed for request(): the parent is scripted


def test_q1_a_quota_answer_is_waited_out_and_tried_again(monkeypatch, waits):
    fake = Script([api_error(429), api_error(429), "ok"])
    monkeypatch.setattr(HTTPClient, "request", fake)
    assert client().request("get", "u") == "ok"
    assert fake.calls == 3 and waits == [75.0, 75.0]          # 65 s + 0.5 x 20 s, twice


def test_q2_at_most_three_more_tries_then_the_quota_answer_is_raised(monkeypatch, waits):
    fake = Script([api_error(429)] * 4)
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request("get", "u")
    assert fake.calls == 4 and len(waits) == 3


@pytest.mark.parametrize("code", [400, 403, 404, 500, 503])
def test_q3_every_other_answer_is_raised_at_once(monkeypatch, waits, code):
    fake = Script([api_error(code, "something else")])
    monkeypatch.setattr(HTTPClient, "request", fake)
    with pytest.raises(APIError):
        client().request("post", "u")
    assert fake.calls == 1 and waits == []                      # a write is never sent twice after a 5xx


def test_q4_the_wait_spreads_with_the_jitter(monkeypatch):
    seen = []
    monkeypatch.setattr(sq, "_SLEEP", seen.append)
    vals = iter([0.0, 1.0])
    monkeypatch.setattr(sq, "_RANDOM", lambda: next(vals))
    monkeypatch.setattr(HTTPClient, "request", Script([api_error(429), api_error(429), "ok"]))
    client().request("get", "u")
    assert seen == [65.0, 85.0]


@pytest.mark.parametrize("val,on", [("", True), ("on", True), ("off", False), ("0", False), (" No ", False),
                                    ("false", False)])
def test_q5_the_rollback_spellings(monkeypatch, val, on):
    monkeypatch.setenv("TFB_SHEETS_BACKOFF", val)
    assert sq.backoff_on() is on


def test_q6_the_shared_opener_passes_the_client(monkeypatch):
    got = {}

    class GC:
        def open_by_key(self, sid):
            return ("book", sid)

    def authorize(creds, **kw):
        got.update(kw, creds=creds)
        return GC()

    monkeypatch.setattr(gspread, "authorize", authorize)
    monkeypatch.setattr(cal, "_credentials", lambda: "CREDS")
    monkeypatch.setenv("DEFAULT_SPREADSHEET_ID", "sid123")
    monkeypatch.delenv("TFB_SHEETS_BACKOFF", raising=False)
    assert cal._open_book() == ("book", "sid123")
    assert got["creds"] == "CREDS" and issubclass(got["http_client"], HTTPClient)
    got.clear()
    monkeypatch.setenv("TFB_SHEETS_BACKOFF", "off")
    cal._open_book()
    assert "http_client" not in got                             # the 1.3.0 call exactly


def test_q7_versions_manifest_and_the_unchanged_pure_helper():
    from scripts import sheets_quota as pure
    assert sq.__version__ == "1.1.1" and cal.__version__ in ("1.3.2", "1.3.3", "1.3.4", "1.3.5", "1.3.6", "1.3.7") and pure.__version__ == "1.2.0"   # 1.1.0 [READ-RETRY]; pure 1.2.0 adds wait_for_read
    assert pure.WAITS == (65.0, 65.0) and pure.RETRIES == 2       # call() is unchanged
    assert sq.CLIENT_WAITS == (65.0, 65.0, 65.0) and sq.CLIENT_JITTER == 20.0
    man = (ROOT / "scripts/verify_deployment.py").read_text(encoding="utf-8")
    assert '("sheets_backoff", "1.1.1", "sheets backoff")' in man and '("run_calendar_sync", "%s", "calendar sync")' % cal.__version__ in man
    assert "tests/test_sheets_quota_client.py" in (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")


# ----------------------------------------------------------------------------- the two page jobs that opened the workbook themselves (25 Dec 2026)
class Sheet:
    title = "News_Archive"

    def __init__(self, client):
        self.client = client

    def worksheet(self, _name):
        self.client.request("get", "https://sheets.googleapis.com/v4/spreadsheets/sid123")
        return self

    def row_values(self, _n):
        from scripts import news_archive_collector as news
        self.client.request("get", "https://sheets.googleapis.com/v4/spreadsheets/sid123/values/x")
        return list(news.NewsArchiveStore.HEADERS)


def opened(monkeypatch, answers):
    """gspread's opener on scripted answers: (the scripted requests, the seconds waited, the keywords of each opener)."""
    fake, waits, kws = Script(answers), [], []

    def authorize(creds, **kw):
        kws.append(kw)
        client = kw.get("http_client", HTTPClient)
        client = client.__new__(client)
        return type("G", (), {"open_by_key": lambda self, sid: (client.request("get", "https://sheets.googleapis.com/v4/spreadsheets/" + sid), Sheet(client))[1]})()
    monkeypatch.setattr(HTTPClient, "request", fake)
    monkeypatch.setattr(gspread, "authorize", authorize)
    monkeypatch.setattr(sq, "_SLEEP", waits.append)
    monkeypatch.setattr(sq, "_RANDOM", lambda: 0.0)
    for name in ("TFB_SHEETS_BACKOFF", "TFB_SHEETS_READ_RETRY"):
        monkeypatch.delenv(name, raising=False)
    return fake, waits, kws


def news_store(monkeypatch):
    from scripts import news_archive_collector as news
    pauses = []
    monkeypatch.setattr(news.time, "sleep", pauses.append)
    monkeypatch.setattr(news.NewsArchiveStore, "_load_creds", lambda self: "CREDS")
    return news.NewsArchiveStore("sid123"), pauses


def test_q8_the_news_archive_waits_out_the_quota_at_the_open(monkeypatch):
    """Run 51654974948: HTTP 429 at the open, "archive_init_failed", and a slot of news that nobody can collect afterwards."""
    fake, waits, kws = opened(monkeypatch, [api_error(429), "book", api_error(429), "tab", "header"])
    store, _pauses = news_store(monkeypatch)
    assert store.init_error_code is None and store.ws is not None and waits == [65.0, 65.0] and fake.calls == 5 and issubclass(kws[0]["http_client"], HTTPClient)


@pytest.mark.parametrize("code,waited", [(429, [65.0, 65.0, 65.0]), (503, [15.0, 30.0, 60.0])])
def test_q8_what_the_client_waited_out_is_not_tried_five_times_more(monkeypatch, code, waited):
    fake, waits, _kws = opened(monkeypatch, ["book", "tab"] + [api_error(code) if code == 429 else api_error(code, "busy")] * 40)
    store, pauses = news_store(monkeypatch)
    assert store.init_error_code == "archive_header_read_failed" and waits == waited and fake.calls == 6 and pauses == []


def test_q8_another_answer_keeps_the_collectors_own_tries(monkeypatch):
    fake, waits, _kws = opened(monkeypatch, ["book", "tab"] + [ConnectionError("reset")] * 3 + ["header"])
    store, pauses = news_store(monkeypatch)
    assert store.init_error_code is None and waits == [] and len(pauses) == 3 and fake.calls == 6


def test_q8_switched_off_it_is_the_plain_client(monkeypatch):
    fake, waits, kws = opened(monkeypatch, [api_error(429)])
    monkeypatch.setenv("TFB_SHEETS_BACKOFF", "off")
    store, _pauses = news_store(monkeypatch)
    assert store.init_error_code == "archive_init_failed" and kws == [{}] and waits == [] and fake.calls == 1


@pytest.mark.parametrize("switch,calls", [("", 2), ("off", 1)])
def test_q9_the_shadow_board_waits_out_the_quota_at_the_open(monkeypatch, switch, calls):
    from google.oauth2 import service_account
    from scripts import run_shadow_board as board
    fake, waits, kws = opened(monkeypatch, [api_error(429), "book"])
    monkeypatch.setattr(service_account.Credentials, "from_service_account_file", lambda path, scopes=None: "CREDS")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/none.json")
    monkeypatch.setenv("TFB_SHEETS_BACKOFF", switch)
    if switch:
        with pytest.raises(APIError):
            board._open_sheet("sid123")
    else:
        assert board._open_sheet("sid123").title == "News_Archive" and waits == [65.0]
    assert fake.calls == calls and bool(kws[0]) is (not switch)


@pytest.mark.parametrize("which", ["news", "board"])
def test_q9_a_write_is_sent_again_on_a_true_429_alone(monkeypatch, which):
    """An append whose outcome nobody knows is not sent twice."""
    _fake, _waits, kws = opened(monkeypatch, ["book", "tab", "header"])
    if which == "news":
        news_store(monkeypatch)
    else:
        from google.oauth2 import service_account
        from scripts import run_shadow_board as board
        monkeypatch.setattr(service_account.Credentials, "from_service_account_file", lambda path, scopes=None: "CREDS")
        monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/none.json")
        board._open_sheet("sid123")
    client = kws[0]["http_client"].__new__(kws[0]["http_client"])
    for code, times in ((503, 1), (409, 1), (429, 4)):
        fake = Script([api_error(code, "Quota exceeded")] * 9)            # the words decide nothing: the status of the answer does
        monkeypatch.setattr(HTTPClient, "request", fake)
        with pytest.raises(APIError):
            client.request("post", "https://sheets.googleapis.com/v4/spreadsheets/sid123/values/x:append")
        assert fake.calls == times, code
