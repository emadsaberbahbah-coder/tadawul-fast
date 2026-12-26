"""Offline checks of the ledger at 4892dde7."""
import pytest
from tests.test_paper_ledger import (
    E, DAYS, L, BUY1, _ledger, _on, _run, _sealed, body, _events, AT, Tables,
)


@pytest.mark.parametrize("back", [42, 43, 50])
def test_second_loss(monkeypatch, capsys, back):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = t.sealed
    for seen in (False, True, False):
        t.sealed = whole if seen else []
        assert _on(monkeypatch, capsys, t, 33)[0] == int(not seen)
    t.sealed = whole
    rc, said = _on(monkeypatch, capsys, t, back)
    assert rc == int(back > 42), said
    end = "withdrawn" if back > 42 else "answers"
    assert _events(t, "bound") == ["absent", "answers", "absent", end]


@pytest.mark.parametrize("explicit", [False, True])
def test_rehearsal_start(monkeypatch, capsys, explicit):
    t = Tables(_sealed(E, BUY1(cls="rehearsal")), [])
    opts = dict(TFB_PAPER_REHEARSAL_FROM=E.isoformat()) if explicit else {}
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on",
                    TFB_PAPER_LEDGER_FROM="2027-01-04", **opts)
    assert rc == 0 and any(r["event"] == "decision" for r in t.ledger or []), said


@pytest.mark.parametrize("gap", [False, True])
def test_spy_binding(monkeypatch, capsys, gap):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, t.ledger = t.bars, None
    t.bars = [r for r in full if r["symbol"] != L.SPY]
    assert _on(monkeypatch, capsys, t, 33)[0] == 0
    t.bars = [r for r in full if not (
        gap and r["symbol"] == "KD1.US" and r["date"] == DAYS[26].isoformat())]
    assert _on(monkeypatch, capsys, t, 34)[0] == 0
    measured = any(body(r).get("spy") is not None for r in t.ledger)
    bound = any(r["event"] == "source" and r["symbol"] == L.SPY for r in t.ledger)
    if gap:
        t.bars = [dict(r, source="research") if r["symbol"] == L.SPY else r for r in full]
        assert _on(monkeypatch, capsys, t, 35)[0] == 0
        assert any(body(r).get("spy") is not None for r in t.ledger), (measured, bound)
    assert measured == bound


@pytest.mark.parametrize("late", [True, False])
def test_late_spy_history(monkeypatch, capsys, late):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    if late:
        t.bars = [r for r in t.bars if r["symbol"] != L.SPY or r["date"] > E.isoformat()]
    t.sealed += _sealed(DAYS[47], BUY1(DAYS[47]))
    assert _on(monkeypatch, capsys, t, 49)[0] == 0
    rows = [body(r) for r in t.ledger if r["event"] == "after_1"
            and r["decision_session"] == DAYS[47].isoformat()]
    assert any(x.get("spy") is not None for x in rows), rows


@pytest.mark.parametrize("first_gap", [24, 25, 26])
def test_partial_recovery(monkeypatch, capsys, first_gap):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, t.ledger = t.bars, None
    for k, gaps in [(33, [first_gap, 28]), (34, [28])]:
        missing = {DAYS[i].isoformat() for i in gaps}
        t.bars = [r for r in full if r["symbol"] != "KD1.US" or r["date"] not in missing]
        assert _on(monkeypatch, capsys, t, k)[0] == 0
    key = ("portfolio", "of record", "primary", "primary")
    assert key not in L._marks(t.ledger)
    assert any(L.stream_of(r) == key and r["session"] == DAYS[27].isoformat()
               and r["event"] == "close" for r in t.ledger)
