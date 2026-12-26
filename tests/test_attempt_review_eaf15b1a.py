"""Offline checks of first authority and withdrawal at eaf15b1a."""
import pytest
from scripts import decision_receipt as R, plan_publication as pp
from tests.test_calendar_attempts import S, Sheet, OTHER, mark, step, falls, sealed
from tests.test_calendar_attempts import bench, _env  # noqa: F401

DAY = "2026-11-10"


def active(store):
    rows = S.stored(store)
    doc = R.decision_of(rows, DAY, True)
    return bool(doc and doc["sources"]["primary"]["day"] == "BUY"
                and ("primary", "QQA.US") not in R.withdrawals_of(rows, DAY, True))


@pytest.mark.parametrize("failed", [False, True])
def test_between_seal_and_proof(bench, monkeypatch, tmp_path, failed):
    store = S.T.Store()
    real = store.add

    def add(row, job):
        ok = real(row, job)
        if row["row_kind"] == "seal" and failed:
            bench.tabs[pp.ATTEMPT_TAB] = Sheet(mark("2026-11-10T11:05:00Z", OTHER))
        return ok

    monkeypatch.setattr(store, "add", add)
    sealed(bench, monkeypatch, tmp_path, store)
    assert active(store) == (not failed)


@pytest.mark.parametrize("price,status,interrupt", [
    ("50", "OPEN", ""), ("55", "WAIT", ""), ("40", "INVALIDATED", ""),
    ("40", "INVALIDATED", "withdrawal"), ("40", "INVALIDATED", "withdrawal_proof"),
])
def test_retry(bench, monkeypatch, tmp_path, price, status, interrupt):
    store = S.T.Store()
    real = store.add

    def fail_at(kind):
        def add(row, job):
            if row["row_kind"] == kind:
                raise RuntimeError("503")
            return real(row, job)
        return add

    assert S.run(bench, now=S.utc("11:00"), monkeypatch=monkeypatch) == 0
    with monkeypatch.context() as m:
        m.setattr(store, "add", fail_at("proof"))
        assert S.receipt_step(bench, store, S.utc("11:05"), tmp_path) == 1
    assert store.kinds() == ["body", "seal"] and not active(store)
    bench.tabs["Global_Markets"] = falls(bench, price)
    assert S.run(bench, now=S.utc("12:00"), monkeypatch=monkeypatch) == 0
    assert S.ledger(bench, DAY)[0]["Status"] == status
    monkeypatch.setattr(store, "add", fail_at(interrupt))
    S.receipt_step(bench, store, S.utc("12:05"), tmp_path)
    assert active(store) == (status == "OPEN")


@pytest.mark.parametrize("damage", ["none", "div", "cal", "retention"])
@pytest.mark.parametrize("price", ["40", "50"])
def test_stop_and_earnings(bench, monkeypatch, tmp_path, damage, price):
    _, store = sealed(bench, monkeypatch, tmp_path)
    assert active(store)
    assert step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    bench.tabs["Global_Markets"] = falls(bench, price)
    if damage == "div":
        bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    if damage == "cal":
        bench.tabs["Calendar_Events"].values.append(["", "2026-12-24", 44, "", "", "", ""])
    if damage == "retention":
        monkeypatch.setattr(R, "retention_fault", lambda *a: "it could not be read")
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    move = S.record(bench)["transitions"][-1]
    assert move["to"] == "INVALIDATED" and move["price"] == float(price)
    assert active(store) == (damage != "none" and price == "50")


@pytest.mark.parametrize("name", ["QQA.US", "QQA", "QQAB.US", "QQB"])
def test_tab(bench, monkeypatch, tmp_path, name):
    head = list(pp.TABLES["Dividend_Events"])
    bench.tabs["Dividend_Events"] = Sheet([head, [name, "2026-11-12", 2, 8.0, "USD"]])
    day, _ = sealed(bench, monkeypatch, tmp_path)
    assert day == ("technical" if name in ("QQA", "QQA.US") else "BUY")
