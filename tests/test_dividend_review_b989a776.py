import pytest
from tests.test_dividend_evidence import S, Sheet, dp, pp, sync, _calendar_day, _env  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn, plan, paying


@pytest.mark.parametrize("amount", [8.13, "$8.13", "8.13 USD"])
@pytest.mark.parametrize("date", [NEAR, ""])
def test_amount(monkeypatch, tmp_path, amount, date):
    old = turn(monkeypatch, tmp_path, {"QQB.US": [paying(NEAR, .05)]})
    read = sync.dividend_read

    def edited(book, *args):
        grid = book.tabs["Dividend_Events"].values
        grid[1][1:4] = [date, 3, amount]
        seen = dp.read_calendar([], grid, sync._run_day())["QQB.US"]
        assert seen["div_amount"] == 8.13 and seen["exdiv_days"] == 3
        return read(book, *args)

    monkeypatch.setattr(sync, "dividend_read", edited)
    now = turn(monkeypatch, tmp_path, {}, old)
    assert now is None or plan(monkeypatch, now) != "PICK"


@pytest.mark.parametrize("other", ["QQA.INDX", "EURUSD.FOREX", "QQA.C", "QQA.CC", "QQA.FUT", "QQA.IS"])
@pytest.mark.parametrize("own", [True, False])
def test_listing(monkeypatch, tmp_path, other, own):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    monkeypatch.setenv("TFB_PLAN_US_LISTING", "on")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    b = other.replace(".", "-") + ".US"
    by = {b: [paying(NEAR, .05, code=b if own else other)]}
    grid, tab, saved = turn(monkeypatch, tmp_path, by, names=("QQA.US", b))
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES[:2], S.src(b, "50", "60", "55", "Energy")])
    book = S.tabs(qual=[S.TWO[0], S.qrow(2, b, "Energy", 20.0, "")], forecast=False,
                  cal=grid, run_of=saved, Dividend_Events=Sheet(tab))
    assert S.run(book, monkeypatch=monkeypatch) == 0
    assert (S.kinds(book)[b] == "PICK") == own, S.held(book)


@pytest.mark.parametrize("suffix", ["L", "KL", "IS", "LS", "TO", "DE"])
@pytest.mark.parametrize("swap", [False, True])
def test_spelling(monkeypatch, tmp_path, suffix, swap):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    a = "QQA-B." + suffix
    b = "QQA.B." + suffix if swap else a
    ask = "QQA-B." + {"L": "LSE", "KL": "KLSE", "DE": "XETRA"}.get(suffix, suffix)
    old = turn(monkeypatch, tmp_path, {ask: [paying(NEAR, 8.13, code=ask)]}, names=(a,))
    word, known = pp.dividend_answer(pp.read_producer(old[2], "calendar_sync"), a)
    assert word == "answered" and known[0][0] == NEAR
    now = turn(monkeypatch, tmp_path, {}, old, names=(b,))
    if now is not None:
        word, known = pp.dividend_answer(pp.read_producer(now[2], "calendar_sync"), b)
        assert word != "answered" or NEAR in [r[0] for r in known], (a, b, word, known)
