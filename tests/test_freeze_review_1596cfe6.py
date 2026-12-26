import datetime as dt

import pytest

from tests import test_freeze_registry as Z
from tests import test_selection_arms_record as A
from tests.test_selection_arms_record import lake  # noqa: F401


@pytest.mark.parametrize("p_at,r_at", [("12:01", "12:02"), ("12:02", "12:01"), ("12:01", "12:01")])
@pytest.mark.parametrize("word", ["BUY", "WAIT", "EXECUTED", "NO BUY"])
@pytest.mark.parametrize("other", ["QQA-B.US", "QQAB.US"])
def test_same_authority(p_at, r_at, word, other):
    day = "2026-12-28"
    rows = []
    for src, symbol, action, at in [("primary", "QQA.B.US", word, p_at), ("rebound_list", other, "BUY", r_at)]:
        doc = Z.body_of(Z.rec(day))
        pick = dict(symbol=symbol, row=2, decision=action, original={"Kind": "PICK", "Qty": "10"})
        doc["sources"][src].update(day="BUY" if action == "BUY" else "NO BUY",
                                   bought=int(action == "BUY"), decisions=[pick])
        rows.extend(r for r in Z.store_of(doc, at=at, run_id=src).data
                    if r["row_kind"] == "body" or r["kind"] == "rehearsal-" + src)
    truth = Z.R.decision_of(rows, day, True)
    ok = other == "QQAB.US" or word == "NO BUY"
    assert (truth["kind"] == "economic") == ok
    got, why = Z.F.receipt_of(Z.asked(rows, day)[0])
    assert bool(got and Z.go([got])[0]) == ok, (truth["kind"], why)
    if got:
        assert got["days"] == {s: x["day"] for s, x in truth["sources"].items()}


@pytest.mark.parametrize("cut", [0, 2, 4])
def test_completed(lake, monkeypatch, capsys, cut):  # noqa: F811
    lake.now = A.CHRISTMAS
    lake.week.update(status="provisional", origin="replay", entry="2026-12-28",
                     captures=A.page("2026-12-27T02:21:52.547923Z", "2026-12-27T02:35:10Z"))
    lake.reading(price_date="2026-12-24", finished="2026-12-26T11:00:00Z")
    lake.reading("sa-20261226T131700Z-0a1b2c3d", "2026-12-26T13:20:00Z",
                 A.x.LIMITED, "2026-12-24", {"counts": {"listed": 3240, "read": 60},
                 "reason": "limited to 60 names"}, mode="weekly")
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000001")
    read, calls = A.x.Weeks.reading, []

    def reading(*args, **kw):
        calls.append(1)
        if len(calls) == cut:
            return None
        return read(*args, **kw)

    with monkeypatch.context() as m:
        m.setattr(A.x.Weeks, "reading", reading)
        if cut:
            with pytest.raises(A.x.Stop, match="second pass"):
                A.x.rehearse(A.shelf(True), A.REG, A.PROTO, lambda: lake.now)
        else:
            A.x.rehearse(A.shelf(True), A.REG, A.PROTO, lambda: lake.now)
    assert ("REHEARSAL PASSED with both readings" in capsys.readouterr().out) == (not cut)
    A.fixed(lake)
    lake.week.update(status="final")
    monkeypatch.setenv("GITHUB_RUN_ID", "51300000002")
    assert A.x.reconcile(A.shelf(True), A.REG, A.PROTO, lambda: dt.datetime(2026, 12, 29, 9, tzinfo=A.UTC)) == {"2026-12-24": "kept (the same)"}
    held, why = Z.F.arms_of(Z.arms_asked(lake.tables), Z.NOW)
    registry, errors = Z.go([Z.TWO[1]], held=held)
    assert bool(registry) == (not cut), (held, why, errors)
