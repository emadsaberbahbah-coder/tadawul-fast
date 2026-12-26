import pytest
from tests.test_calendar_attempts import DAY6, S, lot, prices, sealed, standing, step, table
from tests.test_calendar_attempts import _calendar_day, _env, bench  # noqa: F401


@pytest.mark.parametrize("at", ["11:55", "12:05", ""])
@pytest.mark.parametrize("before", [True, False])
def test_later(bench, monkeypatch, tmp_path, at, before):
    store = S.T.Store()
    if before:
        sealed(bench, monkeypatch, tmp_path, store)
        assert standing(store)
        assert step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    prices(bench, "50", at or "11:55")
    if not at:
        bench.tabs["Global_Markets"].values[1][S.HEAD.index("Last Updated (UTC)")] = ""
    bench.tabs["_Portfolio_CostBasis"] = table(lot(day=""))
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert standing(store) == before and S.ledger(bench, DAY6)[0]["Status"] == "CHECK"
    prices(bench, "50", "12:15")
    bench.tabs["_Portfolio_CostBasis"] = table()
    sealed(bench, monkeypatch, tmp_path, store, "12:20", "12:25")
    assert S.ledger(bench, DAY6)[0]["Status"] == ("INVALIDATED" if before else "OPEN")
    assert standing(store) != before


@pytest.mark.parametrize("sym,day", [
    ("QQA.US", ""), ("QQA.US", DAY6), ("QQA.US", "2026-11-101"),
    ("QQA.US", "2026-11-09 or 2026-11-10"), ("QQA", ""), ("QQA", DAY6),
    ("QQAB.US", ""), ("QQAB.US", DAY6),
])
@pytest.mark.parametrize("before", [True, False])
def test_lots(bench, monkeypatch, tmp_path, sym, day, before):
    store = S.T.Store()
    if before:
        sealed(bench, monkeypatch, tmp_path, store)
        assert standing(store)
    prices(bench, "40" if before else "50", "11:55")
    bench.tabs["_Portfolio_CostBasis"] = table(lot(sym, day=day))
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    status = S.ledger(bench, DAY6)[0]["Status"]
    if sym == "QQA.US" and day == DAY6:
        assert status == "EXECUTED" and standing(store) == before
    elif sym == "QQAB.US":
        assert standing(store) != before
    else:
        assert standing(store) == before
        assert status in ({"EXECUTED", "CHECK"} if day == DAY6 else {"CHECK"})
