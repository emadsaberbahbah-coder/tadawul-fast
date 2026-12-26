import pytest
from tests.test_paper_ledger import DAYS, END, GONE, L, PASSED, SOURCES, TWO, _beyond, _standing, _told


@pytest.mark.parametrize("case", ["portfolio", "later", "locked", "index", "live", "no_return"])
def test_reach_before_combinations(monkeypatch, capsys, case):
    tables = {"portfolio": dict(deep=GONE(*range(5), *range(46, 60))),
              "later": dict(deep=GONE(*range(14), *range(46, 60))),
              "locked": dict(TWO, research=GONE(5))}
    plans, bars = _beyond(9, **tables.get(case, {}))
    if case in ("later", "locked"):
        d = 36 if case == "later" else 35
        plans[d] = PASSED(d, "KDO.US")
    if case in ("index", "no_return"):
        start = 25 if case == "index" else 26
        bars = [b for b in bars if b["symbol"] != L.SPY or DAYS[start].isoformat() <= b["date"] <= DAYS[45].isoformat()]

    def run(days, cap):
        return _told(monkeypatch, capsys, plans, bars, days, cap)

    if case in ("live", "no_return"):
        for days in ([48], [36, 48]):
            rc, msg, _ = run(days, 256)
            assert rc == 1 and "not settled" in msg and DAYS[47].isoformat() in msg
        return
    rc, msg, split = run([36, 48], 256)
    assert rc == 0 and END(split) == DAYS[45].isoformat(), msg
    for cap in (512, 256):
        rc, msg, once = run([48], cap)
        assert rc == 0, msg
        assert END(once) == END(split)
        assert SOURCES(once) == SOURCES(split) and _standing(once) == _standing(split)
