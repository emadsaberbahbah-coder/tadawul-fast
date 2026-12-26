"""#1363 at 7293e9cf. Synthetic, offline. Run from the repository root with pytest."""
import pytest
from tests.test_paper_ledger import E, DAYS, L, BUY1, receipt, _ledger, _on, _sealed, body, _events

A, B = 'KD1.US', 'KD2.US'


def pipeline(d, s, price=100):
    return receipt(d, primary=[(s, 'NO BUY', {'Kind': 'PIPELINE'})], prices={s: price})


def run(mp, cap, t, k):
    rc, log = _on(mp, cap, t, k)
    assert rc == 0, log


@pytest.mark.parametrize('late', [False, True])
def test_second_appearance(monkeypatch, capsys, late):
    t, _, _ = _ledger(monkeypatch, capsys, (E, pipeline(E, A)))
    t.ledger = None
    if late:
        t.bars = [x for x in t.bars if x['symbol'] != A or x['date'] > E.isoformat()]
    run(monkeypatch, capsys, t, 33)
    t.sealed += _sealed(DAYS[47], BUY1(DAYS[47]))
    run(monkeypatch, capsys, t, 47)
    problems = L.verify(t.ledger)
    run(monkeypatch, capsys, t, 48)
    assert problems == []


@pytest.mark.parametrize('missing_high,opening', [(False, 100), (True, 90), (True, 100)])
def test_portfolio_needs_a_source(monkeypatch, capsys, missing_high, opening):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    if missing_high:
        t.bars = [dict(x, high=None, open=opening if x['date'] == E.isoformat() else x['open'])
                  if x['symbol'] == A and x['date'] <= E.isoformat() else x for x in t.bars]
    run(monkeypatch, capsys, t, 33)
    bought = [(r['event'], body(r).get('price')) for r in t.ledger
              if r['symbol'] == A and r['way'] == 'primary' and r['event'] in ('bought', 'stopped')]
    bound = [body(r) for r in t.ledger if r['symbol'] == A and r['event'] == 'source']
    assert not bought or bound, (bought, bound, L.verify(t.ledger))


@pytest.mark.parametrize('single', [False, True])
def test_spy_first_measurement(monkeypatch, capsys, single):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, t.ledger = t.bars, None
    t.bars = [x for x in full if x['symbol'] != L.SPY or (single and x['date'] == E.isoformat())]
    run(monkeypatch, capsys, t, 25)
    t.bars += [dict(x, source='research') for x in full if x['symbol'] == L.SPY]
    run(monkeypatch, capsys, t, 40)
    results = [body(r) for r in t.ledger if r['event'] == 'after_1']
    assert any(x.get('spy') is not None for x in results), results


@pytest.mark.parametrize('partial', [False, True])
def test_new_name_never_used_by_earlier_streams(monkeypatch, capsys, partial):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.sealed += _sealed(DAYS[34], pipeline(DAYS[34], B))
    t.bars = [x for x in t.bars if x['symbol'] != B or (partial and x['date'] == DAYS[28].isoformat())]
    run(monkeypatch, capsys, t, 34)
    away = [body(r)['stream'] for r in t.ledger if r['event'] == 'absent']
    assert not away, away


@pytest.mark.parametrize('restore', [False, True])
def test_withdrawn_equity(monkeypatch, capsys, restore):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    full = t.bars
    t.bars = [x for x in full if x['symbol'] != A or x['date'] <= DAYS[26].isoformat()]
    run(monkeypatch, capsys, t, 34)
    run(monkeypatch, capsys, t, 45)
    assert any(r['event'] == 'withdrawn' and r['way'] == 'primary' for r in t.ledger)
    t.sealed += _sealed(DAYS[46], pipeline(DAYS[46], B, 104))
    if restore:
        t.bars = full
    run(monkeypatch, capsys, t, 46)
    if restore:
        t.bars = [dict(x, open=80, low=80, adj_close=80, close=80)
                  if x['symbol'] == A and x['date'] == DAYS[26].isoformat() else x for x in full]
    run(monkeypatch, capsys, t, 47)
    orders = [(r['revision'], body(r)['ticket']) for r in t.ledger if r['event'] == 'filled' and r['symbol'] == B]
    assert not orders, orders
    assert any(r['event'] == 'not_measurable' and r['symbol'] == B for r in t.ledger)


@pytest.mark.parametrize('condition', ['ok', 'prices_late', 'state_gap', 'state_down', 'old_proof_away'])
def test_observed_decision_cannot_be_replaced(monkeypatch, capsys, condition):
    # Nov 18 has a proved KD2 BUY. On Nov 19 we see a different body for Nov 18.
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    old, bars, day = list(t.sealed), t.bars, DAYS[34]
    t.sealed = ([] if condition == 'old_proof_away' else old) + _sealed(day, receipt(day, primary=[('KD2.US', 'BUY')]))
    if condition == 'prices_late':
        t.bars = [r for r in bars if r['date'] < day.isoformat()]
    if condition == 'state_gap':
        t.states = {'ok': True, 'by_day': {d: {'state': 'weak', 'rising': False} for d in DAYS if d < day}}
    if condition == 'state_down':
        t.states = {'ok': False, 'why': 'fund unavailable'}
    rc, said = _on(monkeypatch, capsys, t, 34)
    first = [r for r in t.ledger if r['event'] == 'decision' and r['session'] == day.isoformat()]
    t.sealed = old + _sealed(day, receipt(day))
    t.states, t.bars = None, bars
    code, word = _on(monkeypatch, capsys, t, 35)
    assert first and code == 1 and 'contradicted' in _events(t, 'bound'), (rc, first, code, _events(t, 'bound'), said, word)


@pytest.mark.parametrize('kind', ['empty', 'conflict', 'has_another'])
def test_first_missing_or_conflict_is_bound(monkeypatch, capsys, kind):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    t.sealed = [] if kind == 'empty' else (_sealed(E, BUY1()) + _sealed(E, receipt(E))) if kind == 'conflict' else _sealed(DAYS[27], BUY1(DAYS[27]))
    rc, said = _on(monkeypatch, capsys, t, 33)
    first = [r['event'] for r in t.ledger or [] if r['session'] == E.isoformat() and r['class'] == 'of record']
    t.sealed = (_sealed(DAYS[27], BUY1(DAYS[27])) if kind == 'has_another' else []) + _sealed(E, BUY1())
    code, word = _on(monkeypatch, capsys, t, 34)
    assert ('missing' in first or 'conflict' in first) and code == 1 and 'contradicted' in _events(t, 'bound'), (first, code, _events(t, 'bound'), said, word)


@pytest.mark.parametrize('same_session', [False, True])
def test_proof_flicker(monkeypatch, capsys, same_session):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    whole = list(t.sealed)
    for i in range(4):
        t.sealed = whole if i % 2 else []
        rc, said = _on(monkeypatch, capsys, t, 34 if same_session else 34+i)
        assert rc == int(not i % 2), (i, said)
    assert not L.verify(t.ledger)
    assert _on(monkeypatch, capsys, t, 38)[0] == 0


def test_spy_unbound(monkeypatch, capsys):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    full, t.ledger = t.bars, None
    t.bars = [dict(x, high=None) if x['symbol'] == L.SPY else x for x in full]
    run(monkeypatch, capsys, t, 33)
    n = len(t.ledger)
    t.bars += [dict(x, source='research', close=105, adj_close=105, high=105) for x in full if x['symbol'] == L.SPY]
    run(monkeypatch, capsys, t, 34)
    seen = [(r['event'], r['symbol'], body(r).get('spy')) for r in t.ledger if r['event'] in ('source', 'after_1')]
    assert not any(r['event'] == 'after_1' and body(r).get('spy') is not None for r in t.ledger[:n]) or any(
        r['symbol'] == L.SPY and r['event'] == 'source' for r in t.ledger[:n]), seen
