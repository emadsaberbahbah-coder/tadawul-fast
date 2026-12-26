import pytest
from tests.test_paper_ledger import (
    BOUGHT, DAYS, GONE, L, NO_OPEN, PASSED, SOURCES, _cut, _follow,
)

A, B = "KD1.US", "KD2.US"
GAP = {**{i: {"adj_close": 99} for i in range(12)}, 26: None}


@pytest.mark.parametrize("n", [1, 9])
def test_future_orders_do_not_count_today(monkeypatch, capsys, n):
    names = ["KD%d.US" % i for i in range(1, n + 1)]
    plans = {25: PASSED(25, *names), 47: PASSED(47, *names)}
    plans.update({i: BOUGHT(i, s) for i, s in enumerate(names, 48)})
    bars = _cut(L.SPY, deep={})
    for s in names:
        bars += _cut(s, deep={25: NO_OPEN, 26: None}, research={25: NO_OPEN})
    split = _follow(monkeypatch, capsys, plans, bars, [47, 57])
    once = _follow(monkeypatch, capsys, plans, bars, [57])
    assert SOURCES(once) == SOURCES(split)


@pytest.mark.parametrize("target", [A, L.SPY])
@pytest.mark.parametrize("later", [False, True])
def test_no_choice_beyond_prices(monkeypatch, capsys, target, later):
    plans = {25: PASSED(25, A, B)}
    if later:
        plans[47] = PASSED(47, A)
    bars = _cut(B, deep=GONE(*range(46, 60)))
    bars += _cut(A, deep=GAP, research={}) if target == A else _cut(A, deep={})
    bars += _cut(L.SPY, deep=GONE(26), research={}) if target == L.SPY else _cut(L.SPY, deep={})
    got = _follow(monkeypatch, capsys, plans, bars, [48])
    assert max(r["session"] for r in got.ledger if r["event"] == "state") == DAYS[45].isoformat()
    assert target not in SOURCES(got), SOURCES(got)


@pytest.mark.parametrize("later", [False, True])
def test_index_binding_day(monkeypatch, capsys, later):
    plans = {25: PASSED(25, A), 27: PASSED(27, B)}
    if later:
        plans[47] = PASSED(47, A)
    bars = _cut(A, deep=GAP, research={}) + _cut(B, deep={})
    bars += _cut(L.SPY, deep=GONE(26), research={})
    split = _follow(monkeypatch, capsys, plans, bars, [25, 27, 28, 49])
    once = _follow(monkeypatch, capsys, plans, bars, [49])
    assert SOURCES(split)[L.SPY] == ("research", DAYS[27].isoformat())
    assert SOURCES(once) == SOURCES(split)
