import pytest
from tests.test_calendar_attempts import DAY6, LOTS, S, lot, prices, sealed, standing, table
from tests.test_calendar_attempts import _calendar_day, _env, bench, fills  # noqa: F401

OLD = "2026-11-09"


@pytest.mark.parametrize("day", ["", "unknown", "2026-11-31", DAY6, OLD])
@pytest.mark.parametrize("stage", ["first", "stop", "stop_no_money"])
def test_lot_day(fills, bench, monkeypatch, tmp_path, day, stage):
    store = None
    if stage != "first":
        _, store = sealed(bench, monkeypatch, tmp_path)
        assert standing(store)
        prices(bench, "40", "11:55")
    gone = "Realized G/L SAR" if stage == "stop_no_money" else None
    bench.tabs["_Portfolio_CostBasis"] = table(lot(day=day), gone=gone)
    _, store = sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    if stage == "first":
        assert standing(store) == (day == OLD)
        return
    assert standing(store) == (day != OLD)
    if day not in (DAY6, OLD):
        rec = S.record(bench)
        assert rec["looks"][-1].get("unsaid") == ["QQA.US"] and not rec.get("crossings")
        bench.tabs["_Portfolio_CostBasis"] = table(lot())
        sealed(bench, monkeypatch, tmp_path, store, "12:20", "12:25")
        assert standing(store) and S.ledger(bench, DAY6)[0]["Status"] == "EXECUTED"


@pytest.mark.parametrize("column,other", [("Symbol", "QQZ.US"), ("Status", "Inactive"), ("Buy Date", OLD)])
@pytest.mark.parametrize("first", [True, False])
def test_duplicate(fills, bench, monkeypatch, tmp_path, column, other, first):
    _, store = sealed(bench, monkeypatch, tmp_path)
    prices(bench, "40", "11:55")
    grid = table(lot(), twice=column)
    grid.values[1][-1 if first else LOTS.index(column)] = other
    bench.tabs["_Portfolio_CostBasis"] = grid
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert standing(store) and S.record(bench)["looks"][-1]["unsaid"] == ["QQA.US"]
    prices(bench, "40", "12:15")
    bench.tabs["_Portfolio_CostBasis"] = table()
    sealed(bench, monkeypatch, tmp_path, store, "12:20", "12:25")
    assert not standing(store), S.ledger(bench, DAY6)[0]["Status"]
