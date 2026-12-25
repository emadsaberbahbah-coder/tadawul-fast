"""news_archive_collector 1.4.3 and run_shadow_board 1.6.1 [OPEN-QUOTA-WAIT].

Opening the workbook waits out HTTP 429/5xx (20, 40, 65 s) and fails at once on
anything else; TFB_SHEETS_OPEN_RETRY=0 restores the single call.
"""
import pytest

from scripts import news_archive_collector as na
from scripts import run_shadow_board as sb


class _Resp:
    def __init__(self, code):
        self.status_code = code


class _ApiErr(Exception):
    def __init__(self, code):
        super().__init__(f"APIError [{code}]")
        self.response = _Resp(code)


class _GC:
    def __init__(self, answers):
        self.answers = list(answers)
        self.calls = 0

    def open_by_key(self, key):
        self.calls += 1
        a = self.answers.pop(0)
        if isinstance(a, BaseException):
            raise a
        return a


@pytest.mark.parametrize("fn", [na._open_by_key_waiting, sb._open_by_key_waiting])
def test_quota_answer_is_waited_out(fn, monkeypatch):
    monkeypatch.delenv("TFB_SHEETS_OPEN_RETRY", raising=False)
    slept = []
    gc = _GC([_ApiErr(429), _ApiErr(503), "BOOK"])
    assert fn(gc, "K", sleep=slept.append) == "BOOK"
    assert gc.calls == 3 and slept == [20.0, 40.0]


@pytest.mark.parametrize("fn", [na._open_by_key_waiting, sb._open_by_key_waiting])
def test_gives_up_after_three_waits(fn, monkeypatch):
    monkeypatch.delenv("TFB_SHEETS_OPEN_RETRY", raising=False)
    slept = []
    gc = _GC([_ApiErr(429)] * 4)
    with pytest.raises(_ApiErr):
        fn(gc, "K", sleep=slept.append)
    assert gc.calls == 4 and slept == [20.0, 40.0, 65.0]


@pytest.mark.parametrize("fn", [na._open_by_key_waiting, sb._open_by_key_waiting])
@pytest.mark.parametrize("err", [_ApiErr(403), _ApiErr(404), ValueError("bad creds")])
def test_other_errors_fail_at_once(fn, err, monkeypatch):
    monkeypatch.delenv("TFB_SHEETS_OPEN_RETRY", raising=False)
    slept = []
    gc = _GC([err, "BOOK"])
    with pytest.raises(type(err)):
        fn(gc, "K", sleep=slept.append)
    assert gc.calls == 1 and slept == []


@pytest.mark.parametrize("fn", [na._open_by_key_waiting, sb._open_by_key_waiting])
def test_switch_off_is_single_call(fn, monkeypatch):
    monkeypatch.setenv("TFB_SHEETS_OPEN_RETRY", "0")
    slept = []
    gc = _GC([_ApiErr(429), "BOOK"])
    with pytest.raises(_ApiErr):
        fn(gc, "K", sleep=slept.append)
    assert gc.calls == 1 and slept == []


def test_versions():
    assert na.SCRIPT_VERSION == "1.4.3"
    assert sb.SCRIPT_VERSION == "1.6.1"
