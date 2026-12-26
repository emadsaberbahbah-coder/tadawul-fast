import pytest
from core.symbols.security import names_asked, request_code
from tests.test_dividend_evidence import S, Sheet, drow, pp, _calendar_day, _env  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn, plan, paying


@pytest.mark.parametrize("amount", [10, "1.00E+01", "1.00"])
@pytest.mark.parametrize("case", ["cut", "dated", "count"])
def test_amount(monkeypatch, tmp_path, amount, case):
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES[:2], S.src("QQB.US", "150", "180", "165", "Energy")])
    old = turn(monkeypatch, tmp_path, {"QQB.US": [paying(NEAR, 1.0)]})
    assert plan(monkeypatch, old) == "PICK"
    old[1][1][1:4] = ["" if case == "count" else NEAR, 3, amount]
    now = old if case == "cut" else turn(monkeypatch, tmp_path, {}, old)
    assert (now is not None and plan(monkeypatch, now) == "PICK") == (float(amount) == 1)


@pytest.mark.parametrize("ticker", ["QQA", "NG", "PL", "LINK", "QQA-C", "QQA-L"])
@pytest.mark.parametrize("prefix", ["NYSE:", "NASDAQ:", ""])
def test_venue(monkeypatch, tmp_path, ticker, prefix):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_US_LISTING", "on")
    name = ticker + ".US"
    names = (name, "QQB.US")
    old = turn(monkeypatch, tmp_path, {}, names=names)
    old[1].append(drow(prefix + ticker if prefix else name, NEAR))
    new = turn(monkeypatch, tmp_path, {}, old, names=names)
    if new is None:
        return
    grid, tab, saved = new

    def edit(rows):
        return [[name if x == "QQA.US" else x for x in row] for row in rows]

    monkeypatch.setattr(S, "SOURCES", edit(S.SOURCES))
    b = S.tabs(qual=edit(S.both(80, 60)), cal=grid, run_of=saved, Dividend_Events=Sheet(tab))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert S.kinds(b)[name] != "PICK", S.held(b)


@pytest.mark.parametrize("ticker", ["QQA", "LINK"])
@pytest.mark.parametrize("suffix", ["DE", "NS", "BO", "KS", "AX", "L", "TO", "US"])
def test_spelling(monkeypatch, tmp_path, ticker, suffix):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    a, b = ticker + "-B." + suffix, ticker + ".B." + suffix
    ask = request_code(a)
    assert names_asked(b, ask)
    old = turn(monkeypatch, tmp_path, {ask: [paying(NEAR, 8.13, code=ask)]}, names=(a,))
    word, known = pp.dividend_answer(pp.read_producer(old[2], "calendar_sync"), a)
    assert word == "answered" and known[0][0] == NEAR
    now = turn(monkeypatch, tmp_path, {}, old, names=(b,))
    if now is not None:
        word, known = pp.dividend_answer(pp.read_producer(now[2], "calendar_sync"), b)
        assert word != "answered" or NEAR in [r[0] for r in known], (a, b, word, known)
