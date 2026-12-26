import pytest
from tests.test_paper_ledger import E, DAYS, BUY1, SEEN, CUT, L, receipt, SOURCES, _ledger, _on


@pytest.mark.parametrize("runs", [(25, 49), (49,)])
@pytest.mark.parametrize("low", [100, None])
def test_open_only_measures(monkeypatch, capsys, runs, low):
    s = "KD1.US"
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()), (DAYS[47], SEEN(s, DAYS[47], of="rebound")))
    t.ledger, t.bars = None, CUT(t, s, {"deep": DAYS[5:40], "research": DAYS[26:]})
    for bar in t.bars:
        if bar["symbol"] == s and bar["date"] == E.isoformat():
            bar.update(open=102, high=103, low=low)
    for k in runs:
        rc, said = _on(monkeypatch, capsys, t, k)
        assert rc == 0, said
    assert SOURCES(t)[s] == ("deep", E.isoformat()), (runs, said)
    assert any(r["symbol"] == s and r["event"] == "not_filled" and r["way"] == "fills at the open" for r in t.ledger)


@pytest.mark.parametrize("first,second", [("deep", "deep"), ("research", "research"), ("deep", "research"), ("research", "deep")])
def test_mixed(monkeypatch, capsys, first, second):
    symbols = ["KD1.US", "KD2.US"]
    wanted = dict(zip(symbols, (first, second)))

    def orders(d):
        return receipt(d, primary=[(s, "BUY", {"Rank": i+1}) for i, s in enumerate(symbols)])

    t, _, _ = _ledger(monkeypatch, capsys, (E, orders(E)), (DAYS[28], orders(DAYS[28])))
    old = [r for r in t.bars if r["symbol"] == L.SPY]
    t.ledger, t.bars = None, list(old)
    for s, good in wanted.items():
        bad = "deep" if good == "research" else "research"
        t.bars += [dict(r, symbol=s, source=good) for r in old if r["date"] >= DAYS[5].isoformat()]
        t.bars += [dict(r, symbol=s, source=bad, adj_close=99 if r["date"] < DAYS[12].isoformat() else 100) for r in old if r["date"] != DAYS[27].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 33)
    actual = {k: v[0] for k, v in SOURCES(t).items() if k != L.SPY}
    assert rc == 0 and actual == wanted, (actual, said)


def test_iterations(monkeypatch, capsys):
    def orders(d):
        return receipt(d, primary=[("KD1.US", "BUY"), ("KD2.US", "BUY", {"Rank": 2}),
                                    ("KD3.US", "NO BUY")], prices={} if d == E else {"KD3.US": 100})
    t, _, _ = _ledger(monkeypatch, capsys, (E, orders(E)), (DAYS[28], orders(DAYS[28])))
    old = [r for r in t.bars if r["symbol"] == L.SPY]
    t.ledger, t.bars = None, list(old)
    for s, good in [("KD1.US", "research"), ("KD2.US", "deep"), ("KD3.US", "research")]:
        t.bars += [dict(r, symbol=s, source=good) for r in old if s == "KD2.US" or r["date"] >= DAYS[5].isoformat()]
        if s != "KD2.US":
            t.bars += [dict(r, symbol=s, source="deep") for r in old if r["date"] != DAYS[12].isoformat()]
    rc, said = _on(monkeypatch, capsys, t, 33)
    assert rc == 0 and SOURCES(t).get("KD3.US") == ("research", DAYS[28].isoformat()), (SOURCES(t), said)
