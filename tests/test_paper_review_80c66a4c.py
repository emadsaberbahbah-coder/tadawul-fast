import pytest

from tests.test_paper_ledger import BOUGHT, DAYS, GONE, L, PASSED, SOURCES, _cut, _follow, _standing
from tests.test_paper_ledger import NO_OPEN, Tables, _on, _sealed, body

A, B = "KD1.US", "KD2.US"


@pytest.mark.parametrize("last", [24, 25, 26, 30, 32, 33])
@pytest.mark.parametrize("order", [BOUGHT, PASSED], ids=["buy", "pass"])
def test_later_stale_ticker(monkeypatch, capsys, last, order):
    plans = {25: BOUGHT(25, A), 33: order(33, B)}
    bars = _cut(A, deep={}) + _cut(L.SPY, deep={}) + _cut(B, deep=GONE(*range(last + 1, 60)))
    split = _follow(monkeypatch, capsys, plans, bars, [25, 32, 33])
    once = _follow(monkeypatch, capsys, plans, bars, [33])
    assert SOURCES(once) == SOURCES(split)
    for t in (split, once):
        end = max(r["session"] for r in t.ledger if r["event"] == "state")
        assert end == DAYS[max(32, last)].isoformat()
    assert _standing(once) == _standing(split)


@pytest.mark.parametrize("gap", ["price", "state", "none"])
@pytest.mark.parametrize("n", [1, 9])
def test_outside_window(monkeypatch, capsys, gap, n):
    names = ["KD%d.US" % i for i in range(1, n + 1)]
    plans = {25: BOUGHT(25, "KDO.US"), 47: PASSED(47, *names)}
    bars = _cut(L.SPY, deep={}) + _cut("KDO.US", deep=GONE(*range(46, 60)) if gap == "price" else {})
    for i, s in enumerate(names, 26):
        plans[i] = BOUGHT(i, s)
        bars += _cut(s, deep={i: NO_OPEN, i + 1: None}, research={i: NO_OPEN})
    t = Tables([x for k in sorted(plans) for x in _sealed(DAYS[k], plans[k])],
               [b for b in bars if b["date"] <= DAYS[48].isoformat()])
    if gap == "state":
        t.states = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS[:46]}}
    rc, said = _on(monkeypatch, capsys, t, 48)
    if gap == "none" and n == 9:
        assert rc == 1 and "not settled" in said, said
    else:
        assert rc == 0, said
        assert max(r["session"] for r in t.ledger if r["event"] == "state") == DAYS[48 if gap == "none" else 45].isoformat()


@pytest.mark.parametrize("cause", ["none", "second", "price"])
@pytest.mark.parametrize("last", [34, 35])
def test_state_wait(monkeypatch, capsys, cause, last):
    bars = _cut(L.SPY, deep={}) + _cut("KD1.US", deep={})
    t = Tables(_sealed(DAYS[25], BOUGHT(25, "KD1.US")),
               [b for b in bars if b["date"] <= DAYS[last].isoformat()])
    if cause == "price":
        t.bars = [b for b in t.bars if b["symbol"] == L.SPY or b["date"] <= DAYS[33].isoformat()]
    missing = [DAYS[25], DAYS[30]] if cause == "second" else [DAYS[25]]
    t.states = {"ok": True, "by_day": {d: {"state": "weak", "rising": False} for d in DAYS},
                "vix_days": [d for d in DAYS if d not in missing]}
    assert _on(monkeypatch, capsys, t, last)[0] == 0
    t.bars = [b for b in bars if b["date"] <= DAYS[last + 1].isoformat()]
    t.states = None
    assert _on(monkeypatch, capsys, t, last + 1)[0] == 0
    state, = [body(r)["state"] for r in t.ledger if r["event"] == "state" and r["session"] == DAYS[25].isoformat()]
    assert (state is None) == (last == 35)
