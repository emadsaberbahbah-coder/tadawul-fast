import pytest
from tests.test_calendar_attempts import S, R, DAY6, LOTS, lot, sealed, table
from tests.test_calendar_attempts import _calendar_day, _env, fills  # noqa: F401


@pytest.mark.parametrize("code", ["QQA", "NG", "PL", "LINK", "DJI", "CC"])
@pytest.mark.parametrize("stage", ["cut", "first", "stop"])
def test_bare(fills, monkeypatch, tmp_path, code, stage):
    sym = code + ".US"
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_US_LISTING", "on")

    def change(grid):
        return [[sym if c == "QQA.US" else c for c in r] for r in grid]

    monkeypatch.setattr(S, "SOURCES", change(S.SOURCES))
    b = S.tabs(qual=change(S.both(80, 60)), cal=change(S.CAL_TWO))
    if stage == "cut":
        b.tabs["_Portfolio_CostBasis"] = table(lot(code))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    if stage == "cut":
        assert S.kinds(b)[sym] != "PICK"
        return
    assert S.kinds(b)[sym] == "PICK"
    store = S.T.Store()
    if stage == "stop":
        assert sealed(b, monkeypatch, tmp_path, store)[0] == "BUY"
        b.tabs["Global_Markets"].values[1][S.HEAD.index("Current Price")] = "40"
    b.tabs["Global_Markets"].values[1][S.HEAD.index("Last Updated (UTC)")] = "2026-11-10 11:55:00"
    b.tabs["_Portfolio_CostBasis"] = table(lot(code))
    word, _ = sealed(b, monkeypatch, tmp_path, store, "12:00", "12:05")
    assert (word == "BUY") == (stage == "stop")
    assert ("primary", sym) not in R.withdrawals_of(S.stored(store), DAY6, True)
    assert S.ledger(b, DAY6)[0]["Status"] == "CHECK"


@pytest.mark.parametrize("other", ["QQA.B.US", "QQAB.US"])
def test_two_picks(fills, monkeypatch, tmp_path, other):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_US_LISTING", "on")
    monkeypatch.setenv("TFB_PLAN_PICKS", "2")
    names = {"QQA.US": "QQA-B.US", "QQB.US": other}

    def renamed(rows):
        return [[names.get(c, c) for c in row] for row in rows]

    monkeypatch.setattr(S, "SOURCES", renamed(S.SOURCES))
    b = S.tabs(qual=renamed(S.both(80, 80)), cal=renamed(S.CAL_TWO))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    _, store = sealed(b, monkeypatch, tmp_path)
    doc = R.decision_of(S.stored(store), DAY6, True)
    n = doc["sources"]["primary"]["bought"] if doc else 0
    if other == "QQAB.US":
        assert n == 2
    else:
        assert n <= 1 and len(S.picks(b)) <= 1, (n, S.picks(b))


@pytest.mark.parametrize("name", ["QQA.US", "QQA", "QQAB.US"])
def test_cooldown(fills, monkeypatch, name):
    S.one_seat(monkeypatch)
    monkeypatch.setenv("TFB_PLAN_COOLDOWN_DAYS", "10")
    row = lot(name, "Inactive", "2026-10-01")
    row[LOTS.index("Sell Date")] = "2026-11-09"
    b = S.tabs(qual=S.both(80, 60), _Portfolio_CostBasis=table(row))
    assert S.run(b, monkeypatch=monkeypatch) == 0
    assert (S.kinds(b)["QQA.US"] == "PICK") == (name == "QQAB.US")
