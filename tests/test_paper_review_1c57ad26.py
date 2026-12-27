import pytest
from tests.test_paper_ledger import DAYS, L, Tables, _MARKS, _beyond, _cut, _on, _sealed


@pytest.mark.parametrize("cap", [256, 512])
def test_retry_on_absent_day(monkeypatch, capsys, cap):
    monkeypatch.setattr(L, "COMBINATIONS", cap)
    plans, bars = _beyond(9, last=59)
    t = Tables([], [], None)
    for step in [*range(25, 47), "first", *range(47, 59)]:
        k = 47 if step == "first" else step
        if k == 48:
            bars = [b for b in bars if b["symbol"] in (L.SPY, "KDO.US")]
            for i in range(1, 10):
                bars += _cut(f"KD{i}.US", deep={}, research={})
        gone = [48, 49] if k == 49 else [24] if step == "first" or 48 <= k < 58 else []
        away = {DAYS[i].isoformat() for i in gone}
        t.sealed = [r for d, x in plans.items() if d <= k for r in _sealed(DAYS[d], x)]
        t.bars = [b for b in bars if b["date"] <= DAYS[k].isoformat()
                  and not (b["symbol"] == "KDO.US" and b["date"] in away)
                  and not (step == "first" and b["symbol"] == "KD1.US")]
        rc, msg = _on(monkeypatch, capsys, t, k)
        assert rc == int(cap == 256 and step == 47), (step, msg)
        if cap == 256 and step == 47:
            n = len(t.ledger)
            assert _on(monkeypatch, capsys, t, k)[0] == 1 and len(t.ledger) == n
    first = 47 if cap == 256 else 48
    assert L.verify(t.ledger) == []
    assert _MARKS(t)[-1] == ("withdrawn", DAYS[first + 10].isoformat(), DAYS[first].isoformat())
