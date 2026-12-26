import pytest
from tests.test_dividend_evidence import S, Sheet, dp, sync, _calendar_day, _env  # noqa: F401
from tests.test_dividend_review_5bdf9f08 import NEAR, turn, plan, paying


@pytest.mark.parametrize("header", ["Ex-Div", "ExDiv", "Ex-Div Date"])
@pytest.mark.parametrize("day,count", [("2026-11-08", "2"), ("2026-12-20", "2"), ("", "2"), ("", "0"), ("", 0)])
def test_count(monkeypatch, tmp_path, header, day, count):
    old = turn(monkeypatch, tmp_path, {})
    read = sync.dividend_read
    visible = header != "Ex-Div Date" or not day

    def edited(book, *args):
        grid = book.tabs["Dividend_Events"].values
        grid[0][1] = header
        grid.append(["QQB.US", day, count])
        seen = dp.read_calendar([], grid, sync._run_day())["QQB.US"]["exdiv_days"]
        assert (seen == float(count)) == visible
        return read(book, *args)

    monkeypatch.setattr(sync, "dividend_read", edited)
    now = turn(monkeypatch, tmp_path, {}, old)
    if visible:
        assert now is None or plan(monkeypatch, now) != "PICK"
    else:
        assert now is not None and plan(monkeypatch, now) == "PICK"


@pytest.mark.parametrize("ticker", ["AAPL", "NG", "PL", "LINK", "DJI"])
def test_bare(monkeypatch, tmp_path, ticker):
    monkeypatch.setenv("TFB_CALENDAR_SUFFIX_MAP", "on")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    monkeypatch.setenv("GITHUB_SHA", "c0ffee")
    share = ticker + ".US"
    names = ("QQA.US", share)
    old = turn(monkeypatch, tmp_path, {share: [paying(NEAR, 8.13, code=ticker)]}, names=names)
    grid, tab, saved = turn(monkeypatch, tmp_path, {}, old, names=names)
    monkeypatch.setattr(S, "SOURCES", [*S.SOURCES[:2], S.src(share, "50", "60", "55", "Energy")])
    b = S.tabs(qual=[S.TWO[0], S.qrow(2, share, "Energy", 20.0, "")], forecast=False,
               cal=grid, run_of=saved, Dividend_Events=Sheet(tab))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert S.kinds(b)[share] != "PICK", S.held(b)


@pytest.mark.parametrize("code", [
    "QQB.US", "QQB", "QQAB.US", "LSE:QQB", "TSX:QQB", "QQB.TADAWUL", "QQB.INDEX",
    "QQ_B.US", "QQ@B.US", "QQB.US?", "QQB.US.",
])
def test_code(monkeypatch, tmp_path, code):
    now = turn(monkeypatch, tmp_path, {"QQB.US": [paying(NEAR, .05, code=code)]})
    assert (plan(monkeypatch, now) == "PICK") == (code in ("QQB", "QQB.US"))
