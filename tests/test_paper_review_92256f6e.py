import pytest
from tests.test_paper_ledger import E, DAYS, L, BUY1, TRIAL, receipt, _ledger, _on, _run, _sealed, body, AT


@pytest.mark.parametrize("who,hole", [(L.SPY, False), ("KD1.US", False), ("KD1.US", True)])
@pytest.mark.parametrize("early", [True, False])
def test_first_measurable_decision(monkeypatch, capsys, who, hole, early):
    r = receipt(E, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 100} if hole else {})
    t, _, _ = _ledger(monkeypatch, capsys, (E, r))
    if hole:
        t.ledger = None
    else:
        assert not any(x["event"] == "source" for x in t.ledger)
    old = [x for x in t.bars if early and x["symbol"] == who and x["date"] <= DAYS[26].isoformat()]
    if hole:
        old = [x for x in old if x["date"] != DAYS[24].isoformat()]
    t.bars = [x for x in t.bars if x["symbol"] != who] + old + [
        dict(x, source="research") for x in t.bars if x["symbol"] == who and x["date"] > E.isoformat()]
    t.sealed += _sealed(DAYS[47], BUY1(DAYS[47]))
    rc, said = _on(monkeypatch, capsys, t, 49)
    assert rc == 0, said
    first = [(body(x)["source"], x["session"]) for x in t.ledger if x["event"] == "source" and x["symbol"] == who]
    after = {x["decision_session"]: body(x) for x in t.ledger if x["event"] == "after_1"}
    assert first == [("research", DAYS[47].isoformat())], (said, after)
    assert after[DAYS[47].isoformat()]["spy"] is not None


@pytest.mark.parametrize("moved", [26, 40])
def test_change_first(monkeypatch, capsys, moved):
    t, _, _ = _ledger(monkeypatch, capsys, (E, TRIAL()), TFB_PAPER_REHEARSAL_FROM=E.isoformat())
    rc, said = _run(monkeypatch, capsys, t, AT(33), TFB_PAPER_LEDGER_WRITE="on",
                    TFB_PAPER_REHEARSAL_FROM=DAYS[moved].isoformat())
    assert rc == 1 and "rehearsal: stopped: Unbound: the settings are not those" in said, said


@pytest.mark.parametrize("shape", ["empty", "unpriced", "too_large", "unfilled"])
def test_actual_first(monkeypatch, capsys, shape):
    r = {"empty": receipt(E), "unpriced": receipt(E, primary=[("KD1.US", "NO BUY")]),
         "too_large": receipt(E, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 5000}),
         "unfilled": receipt(E, primary=[("KD1.US", "NO BUY")], prices={"KD1.US": 50})}[shape]
    t, _, _ = _ledger(monkeypatch, capsys, (E, r), (DAYS[27], BUY1(DAYS[27])))
    first = [(x["symbol"], x["session"]) for x in t.ledger if x["event"] == "source"]
    assert [x["decision_session"] for x in t.ledger if x["event"] == "after_1"] == [DAYS[27].isoformat()]
    assert dict(first) == {"KD1.US": (E if shape == "unfilled" else DAYS[27]).isoformat(), L.SPY: DAYS[27].isoformat()}
