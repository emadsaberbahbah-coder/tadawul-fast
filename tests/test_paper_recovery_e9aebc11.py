import json

import pytest
from tests.test_paper_ledger import BOUGHT, DAYS, GONE, L, NO_OPEN, PASSED, Tables, _cut, _on, _sealed


@pytest.mark.parametrize("back", [66, 67])
@pytest.mark.parametrize("cap", [512, 256])
def test_first_absence(monkeypatch, capsys, cap, back):
    monkeypatch.setattr(L, "COMBINATIONS", cap)
    t = Tables([], [], None)
    plans = {25: BOUGHT(25, "KD1.US"), 28: BOUGHT(28, "KD2.US"), 48: PASSED(48, "KD2.US")}
    others = ["KD%d.US" % i for i in range(3, 12)]
    plans[57] = PASSED(57, *others)
    for n, s in enumerate(others, 37):
        plans[n] = BOUGHT(n, s)
    for k in range(25, back + 1):
        if k in plans:
            t.sealed += _sealed(DAYS[k], plans[k])
        bars = _cut(L.SPY, deep={}) + _cut("KD1.US", deep=GONE(24) if 57 <= k < back else {})
        if k >= 57:
            bars += _cut("KD2.US", deep=GONE(42, *range(56, 60)) if k == 57 else {}, research=GONE(*range(26)))
        for n, s in enumerate(others, 37):
            bars += _cut(s, deep={n: NO_OPEN, n + 1: None}, research={n: NO_OPEN}) if k <= 57 else _cut(s, deep={}, research={})
        t.bars = [r for r in bars if r["date"] <= DAYS[k].isoformat()]
        t.bars += [dict(r, date=DAYS[i].isoformat()) for r in bars if r["date"] == DAYS[59].isoformat() for i in range(60, k + 1)]
        rc, msg = _on(monkeypatch, capsys, t, k)
        assert rc == 0 or (k == 57 and "not settled" in msg), msg
    marks = [(r["event"], r["session"]) for r in t.ledger
             if r["row_kind"] == "evidence" and r["source"] == r["way"] == "primary"]
    # the review of bc56c427 allows more rows of the same absence, which ask for evidence through a later session; its first day and its end are as they were
    assert (marks[0], marks[-1]) == (("absent", DAYS[57].isoformat()), ("answers" if back == 66 else "withdrawn", DAYS[back].isoformat())) and {e for e, _ in marks[:-1]} == {"absent"}
    assert {json.loads(r["body"])["since"] for r in t.ledger if r["row_kind"] == "evidence" and r["source"] == r["way"] == "primary"} == {DAYS[57].isoformat()}
