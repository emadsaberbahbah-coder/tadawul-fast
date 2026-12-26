import json
import pytest
from tests.test_calendar_attempts import S, R, Sheet, step, sealed, standing, falls
from tests.test_calendar_attempts import bench, _env  # noqa: F401


@pytest.mark.parametrize("failure", ["ok", "skip", "withdrawal", "withdrawal_proof"])
def test_missed(monkeypatch, tmp_path, bench, failure):
    _, store = sealed(bench, monkeypatch, tmp_path)
    assert standing(store)
    assert step(monkeypatch, tmp_path, "11:30", 2, dates="2026-11-12") == 0
    bench.tabs["Dividend_Events"] = Sheet([["Symbol", "Amount"]])
    bench.tabs["Global_Markets"] = falls(bench, "50")
    sealed(bench, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert standing(store)

    def quote(price, at):
        return Sheet([[c.replace("2026-11-10 11:55:00", "2026-11-10 "+at+":00") for c in row] for row in falls(bench, price).values])

    bench.tabs["Global_Markets"] = quote("40", "12:25")
    assert S.run(bench, now=S.utc("12:30"), monkeypatch=monkeypatch) == 0
    real = store.add

    def add(r, job):
        if r["row_kind"] == failure:
            raise RuntimeError("503")
        return real(r, job)

    if failure != "skip":
        with monkeypatch.context() as m:
            m.setattr(store, "add", add)
            S.receipt_step(bench, store, S.utc("12:35"), tmp_path)
    bench.tabs["Global_Markets"] = quote("50", "12:55")
    sealed(bench, monkeypatch, tmp_path, store, "13:00", "13:05")
    assert not standing(store)


@pytest.mark.parametrize("change", [{}, {"Status": "WAIT"}, {"Qty": 19}, {"Stop": 45.0}])
def test_delayed(monkeypatch, change):
    T, day, key = S.T, "2027-01-04", "rehearsal-primary"
    store = T.Store(cut=(4, "after"))
    with pytest.raises(ConnectionError):
        R.record(store, T.receipt(T.run([T.row()])), "1")
    store.cut = None
    pending = store.data.pop()
    assert pending["kind"] == key and pending["row_kind"] == "seal"
    add = store.add

    def arrives(row, job):
        if row["row_kind"] == "seal" and row["kind"] == key:
            store.data.append(pending)
        return add(row, job)

    monkeypatch.setattr(store, "add", arrives)
    later = T.receipt(T.run([dict(T.row(), **change)]))
    assert later["sources"]["primary"]["day"] in R.WHOLE_DAYS
    assert R.as_before(store.data + [pending], day, key, later) is (not change)
    R.record(store, later, "2", lambda: [])
    assert (key in R.sealed(store.data, day)) is (not change)


@pytest.mark.parametrize("row_at", [None, "2027-01-04T12:50:01Z"])
@pytest.mark.parametrize("price", [40.0, 46.0, 50.0])
def test_choice_b(row_at, price):
    T = S.T
    why = "withdrawn after the cut: the engine's call is now AVOID"
    rows = [dict(T.GONE[0], **{"Status Reason": why}), T.GONE[1]]
    pub = T.pp.read(T.later(rows))
    pub["transitions"][-1].update(why=why, row_at=row_at, price=price)
    pub["status"]["names"]["QQA.US"].update(row_at=row_at, price=price, quote_at="2027-01-04T12:45:00Z")
    then = T.receipt(T.run(rows, pub=T.pp.cells(pub)))
    assert R.withdrawn_since(T.receipt(), then, "primary", T.OPENS) == (["QQA.US"] if price <= 46 else []), then["sources"]["primary"]["faults"]


@pytest.mark.parametrize("omit", ["none", "body", "seal"])
def test_job_used_for_proof(monkeypatch, omit):
    store, key = S.T.Store(), "rehearsal-primary"
    rows, hidden = store.rows, set()
    seen = 0

    def still():
        nonlocal seen
        seen += 1
        return []

    def read(day):
        got, now, job = rows(day)
        if seen >= 2 and not hidden and omit != "none":
            hidden.add(job)
            got = [r for r in got if r["row_kind"] != omit]
        return got, now, job

    monkeypatch.setattr(store, "rows", read)
    try:
        R.record(store, S.T.receipt(), "1", still)
    except RuntimeError:
        assert hidden
    jobs = [json.loads(r["body"])["job"] for r in store.data
            if r["kind"] == key and r["row_kind"] == "proof"]
    assert not hidden.intersection(jobs)
    assert jobs or hidden
