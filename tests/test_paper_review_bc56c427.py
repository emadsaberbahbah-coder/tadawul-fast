import pytest
from tests.test_paper_ledger import DAYS, L, Tables, _MARKS, _beyond, _cut, _interrupted_run, _on, _sealed


@pytest.mark.parametrize("cap", [256, 512])
@pytest.mark.parametrize("last_stop,loss", [(47, 47), (48, 48), (47, 48)])
def test_short_return_does_not_restart_wait(monkeypatch, capsys, cap, last_stop, loss):
    monkeypatch.setattr(L, "COMBINATIONS", cap)
    plans, bars = _beyond(9, last=59)
    t = Tables([], [], None)
    for k in range(25, loss + 11):
        if k in plans:
            t.sealed += _sealed(DAYS[k], plans[k])
        if k == last_stop + 1:
            bars = [b for b in bars if b["symbol"] in (L.SPY, "KDO.US")]
            for i in range(1, 10):
                bars += _cut(f"KD{i}.US", deep={}, research={})
        gone = [loss, k] if k == loss + 1 else [24] if loss <= k < loss + 10 else []
        away = {DAYS[i].isoformat() for i in gone}
        t.bars = [b for b in bars if b["date"] <= DAYS[k].isoformat()
                  and not (b["symbol"] == "KDO.US" and b["date"] in away)]
        rc, msg = _on(monkeypatch, capsys, t, k)
        assert rc == int(cap == 256 and 47 <= k <= last_stop), (k, msg)
    first = 47 if cap == 256 else loss
    since = DAYS[first].isoformat()
    marks = _MARKS(t)
    assert marks[0] == ("absent", since, since)
    assert marks[-1] == ("withdrawn", DAYS[first + 10].isoformat(), since), marks
    assert all(event == "absent" and start == since for event, _, start in marks[:-1])


def test_interrupted_checks_marks_before_append(monkeypatch, capsys):
    original = L.interrupted

    def damaged(written, day):
        marks = original(written, day)
        marks[0]["event"] = "answers"
        return marks

    monkeypatch.setattr(L, "interrupted", damaged)
    codes, t = _interrupted_run(monkeypatch, capsys, *_beyond(3), [(46, 4, ()), (48, 4, ())])
    assert codes == [0, 1]
    assert not any(r["row_kind"] == "evidence" for r in t.ledger)
    assert L.verify(t.ledger) == []
