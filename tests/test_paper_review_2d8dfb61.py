import pytest
from tests.test_paper_ledger import BUY1, BOUGHT, CUT, DAYS, E, END, GONE, L, NO_OPEN, PASSED
from tests.test_paper_ledger import SOURCES, _beyond, _cut, _ledger, _on, _sealed, _standing, _told


@pytest.mark.parametrize("start", [16, 15], ids=["aside", "closes"])
@pytest.mark.parametrize("reachable", [False, True])
def test_withdrawn_before_choice(monkeypatch, capsys, start, reachable):
    def run(cap, middle):
        monkeypatch.setattr(L, "COMBINATIONS", cap)
        t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
        full, t.bars = t.bars, CUT(t, "KD1.US", {"deep": DAYS[:24] + DAYS[25:]})
        assert _on(monkeypatch, capsys, t, 34)[0] == 0
        t.bars = full
        t.sealed += _sealed(DAYS[36], BOUGHT(36, "KD2.US"))
        others = ["KD%d.US" % i for i in range(3, 11 if reachable else 12)]
        for n, s in enumerate(others, 37):
            t.sealed += _sealed(DAYS[n], BOUGHT(n, s))
            t.bars += _cut(s, deep={n: NO_OPEN, n + 1: None}, research={n: NO_OPEN})
        if reachable:
            others.append("KD2.US")
            keep = {"deep": DAYS[start:56], "research": DAYS[:34] + DAYS[37:]}
        else:
            t.sealed += _sealed(DAYS[48], PASSED(48, "KD2.US"))
            keep = {"deep": DAYS[start:37] + DAYS[40:], "research": DAYS[26:56]}
        t.bars = CUT(t, "KD2.US", keep)
        if middle:
            assert _on(monkeypatch, capsys, t, 54)[0] == 0
        t.sealed += _sealed(DAYS[57], PASSED(57, *others))
        rc, msg = _on(monkeypatch, capsys, t, 58)
        return rc, msg, t

    rc, msg, free = run(512, False)
    assert rc == 0 and END(free) == DAYS[58 if reachable else 55].isoformat(), msg
    for middle in (True, False):
        rc, msg, got = run(256, middle)
        if reachable:
            assert rc == 1 and "not settled" in msg and DAYS[57].isoformat() in msg, msg
        else:
            assert rc == 0 and END(got) == END(free), msg
            assert SOURCES(got)["KD2.US"] == ("research", DAYS[48].isoformat())
            assert SOURCES(got) == SOURCES(free) and _standing(got) == _standing(free)


@pytest.mark.parametrize("live", [False, True])
def test_fallback_end(monkeypatch, capsys, live):
    research = GONE(5, 6, 7) if live else GONE(5, 6, 7, 35)
    plans, bars = _beyond(9, deep=GONE(25, 27, 35, *range(46, 60)), research=research)
    for d in (25, 35):
        plans[d] = PASSED(d, "KDO.US")
    rc, msg, free = _told(monkeypatch, capsys, plans, bars, [48], 512)
    assert rc == 0 and END(free) == DAYS[48 if live else 45].isoformat(), msg
    for runs in ([48], [36, 48]):
        rc, msg, got = _told(monkeypatch, capsys, plans, bars, runs, 256)
        if live:
            assert rc == 1 and "not settled" in msg and DAYS[47].isoformat() in msg
        else:
            assert rc == 0 and END(got) == END(free), msg
            assert "KDO.US" not in SOURCES(got)
            assert SOURCES(got) == SOURCES(free) and _standing(got) == _standing(free)
