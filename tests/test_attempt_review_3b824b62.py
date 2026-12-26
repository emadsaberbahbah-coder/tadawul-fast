import pytest
from tests.test_calendar_attempts import S, R, sealed, standing, prices
from tests.test_calendar_attempts import bench, _env  # noqa: F401


@pytest.mark.parametrize("damage", ["none", "cost", "prices"])
@pytest.mark.parametrize("price", ["40", "50"])
def test_cost_basis(bench, monkeypatch, tmp_path, damage, price):
    _, store = sealed(bench, monkeypatch, tmp_path)
    assert standing(store)
    prices(bench, price, "11:55", torn=damage == "prices")
    if damage == "cost":
        header = bench.tabs["_Portfolio_CostBasis"].values[0]
        header.remove("Realized G/L SAR")
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    last = S.record(bench)["looks"][-1]
    assert ("_Portfolio_CostBasis" in last["tables_fault"]) == (damage == "cost")
    if price == "40":
        assert S.ledger(bench, "2026-11-10")[0]["Status"] == "INVALIDATED"
    assert standing(store) == (price == "50" or damage == "prices"), last


@pytest.mark.parametrize("fork", ["same", "cut", "look", "transition"])
def test_pending_chain(fork):
    T, day, key = S.T, "2027-01-04", "rehearsal-primary"
    pub = T.record([T.row(), T.GONE[1]])
    if fork == "cut":
        pub["cut"]["at"] = "2027-01-04T08:20:01Z"
    if fork == "look":
        pub["looks"][0]["run_id"] = "other"
    if fork == "transition":
        pub["transitions"][0]["quote_at"] = "2027-01-04T12:38:59Z"
    first = T.receipt(T.run(pub=T.pp.cells(pub)))
    assert first["sources"]["primary"]["day"] == "BUY"
    store = T.Store(cut=(4, "after"))
    with pytest.raises(ConnectionError):
        R.record(store, first, "1")
    store.cut = None
    assert R.seal_of(store.data, key) and key not in R.sealed(store.data, day)
    R.record(store, T.receipt(), "2", lambda: [])
    approved = key in R.sealed(store.data, day)
    R.record(store, T.gone(), "3")
    assert approved == (fork == "same")
    assert not approved or ("primary", "QQA.US") in R.withdrawals_of(store.data, day, True)
