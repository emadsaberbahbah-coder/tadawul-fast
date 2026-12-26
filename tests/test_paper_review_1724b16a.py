"""Offline regression cases for #1363 at 1724b16a.
Class isolation, loss of evidence, source selection, late prices and consistency of stored state.

Run with python -m pytest -q from the repository root, passing this file.
All symbols and data are synthetic. No live workbook, store or broker is used.
"""
from tests.test_paper_ledger import E, DAYS, L, dt, json, BUY1, receipt, _ledger, _run, _sealed, body


def at(k):
    return dt.datetime.combine(DAYS[k], dt.time(23, 50), tzinfo=dt.timezone.utc)


def writer(mp, cap, t, k=33):
    return _run(mp, cap, t, at(k), TFB_PAPER_LEDGER_WRITE='on')


def events(table, kind='bound'):
    return [(x['event'], x['session']) for x in table.ledger if x['row_kind'] == kind and x['event'] in {'answers', 'contradicted', 'withdrawn', 'absent'}]


def test_cross(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.sealed += _sealed(E, BUY1(cls='rehearsal')) + _sealed(E, receipt(E, primary=[('KD2.US', 'BUY')], cls='rehearsal'))
    rc, said = writer(monkeypatch, capsys, t)
    t.sealed = _sealed(E, BUY1())
    rc2, said2 = writer(monkeypatch, capsys, t)
    assert not any((x['event'] == 'contradicted' and x['class'] == 'of record' for x in t.ledger)), (rc, said, rc2, said2, events(t))


def test_partial(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.sealed = [x for x in t.sealed if not (json.loads(x['row_json'])['row_kind'] == 'proof' and json.loads(x['row_json'])['kind'] == 'primary')]
    rc, said = writer(monkeypatch, capsys, t)
    t.sealed = _sealed(E, BUY1())
    rc2, said2 = writer(monkeypatch, capsys, t, 34)
    assert rc2 == 0 and 'absent' in dict(events(t)) and ('answers' in dict(events(t))), (rc, said, rc2, said2, events(t))


def test_timeout(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.sealed = []
    for j in [33, 42]:
        rc, said = writer(monkeypatch, capsys, t, j)
    t.sealed = _sealed(E, BUY1())
    rc2, said2 = writer(monkeypatch, capsys, t, 44)
    assert rc2 == 1 and 'withdrawn' in dict(events(t)), (rc2, events(t))


def test_truncated(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.bars = [x for x in t.bars if x['symbol'] != 'KD1.US' or x['date'] <= DAYS[26].isoformat()]
    rc, said = writer(monkeypatch, capsys, t, 34)
    assert events(t, 'evidence'), (rc, events(t, 'evidence'), said)


def test_absence(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.bars = [x for x in t.bars if not (x['symbol'] == 'KD1.US' and x['date'] == DAYS[30].isoformat())]
    rc, said = writer(monkeypatch, capsys, t, 34)
    baseline = events(t, 'evidence')
    t.bars = [x for x in t.bars if x['symbol'] != 'KD1.US' or x['date'] <= DAYS[26].isoformat()]
    rc2, said2 = writer(monkeypatch, capsys, t, 35)
    assert any((e == 'absent' for e, _ in baseline)) and (not any((e == 'answers' for e, _ in events(t, 'evidence')))), (rc, rc2, events(t, 'evidence'), said2)


def test_zero(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    t.bars = [x if x['symbol'] != 'KD1.US' else dict(x, adj_close=None) for x in t.bars]
    rc, said = writer(monkeypatch, capsys, t)
    outcome = [(x['event'], x['body']) for x in t.ledger if x['symbol'] == 'KD1.US' and (x['event'] == 'source' or x['row_kind'] == 'name')]
    t.bars.extend([dict(x, source='research', adj_close=x['close']) for x in t.bars if x['symbol'] == 'KD1.US'])
    rc2, said2 = writer(monkeypatch, capsys, t, 34)
    assert any((x['event'] == 'filled' and x['symbol'] == 'KD1.US' for x in t.ledger)), (outcome, rc2, said2)


def test_seal(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    for x in t.ledger:
        if x['event'] == 'state' and x['session'] == DAYS[24].isoformat():
            x['body'] = json.dumps(dict(body(x), state={'state': 'calm', 'rising': False}))
    problems = L.verify(t.ledger)
    n = len(t.ledger)
    rc, said = writer(monkeypatch, capsys, t)
    assert problems and rc and (len(t.ledger) == n), (problems, rc, [(x['revision'], body(x)['ticket']) for x in t.ledger if x['event'] == 'filled'])


def test_future_only(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    whole = t.bars
    t.bars = [x for x in whole if x['symbol'] != 'KD1.US' or x['date'] > E.isoformat()]
    rc, said = writer(monkeypatch, capsys, t)
    outcome = [(x['event'], x['body']) for x in t.ledger if x['symbol'] == 'KD1.US' and (x['event'] == 'source' or x['row_kind'] == 'name')]
    t.bars.extend([dict(x, source='research') for x in whole if x['symbol'] == 'KD1.US'])
    rc2, said2 = writer(monkeypatch, capsys, t, 34)
    assert any((x['event'] == 'filled' and x['symbol'] == 'KD1.US' for x in t.ledger)), (outcome, rc2, said2)


def test_through(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    t.states = {'ok': True, 'by_day': {d: {'state': 'weak', 'rising': False} for d in DAYS if d <= DAYS[27]}}
    rc, said = writer(monkeypatch, capsys, t, 34)
    assert rc == 0 and max((x['session'] for x in t.ledger if x['row_kind'] in ('name', 'portfolio'))) == DAYS[27].isoformat(), said


def test_new_no_benchmark(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    whole = t.bars
    t.bars = []
    rc, said = writer(monkeypatch, capsys, t)
    t.bars = [x for x in whole if x['symbol'] == 'KD1.US']
    rc2, said2 = writer(monkeypatch, capsys, t, 34)
    assert any((x['event'] == 'filled' and x['symbol'] == 'KD1.US' for x in t.ledger)), (rc, rc2, [(x['event'], x['revision'], body(x)) for x in t.ledger if x['symbol'] == 'KD1.US' and x['row_kind'] != 'portfolio'])


def test_new_late_name_benchmark(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, receipt(E, primary=[('KD1.US', 'BUY'), ('KD2.US', 'NO BUY', {'Kind': 'PIPELINE'})], prices={'KD2.US': 100.0})))
    t.ledger = None
    whole = [x for x in t.bars if not (x['symbol'] == L.SPY and x['date'] == DAYS[30].isoformat())]
    t.bars = [x for x in whole if x['symbol'] != 'KD2.US']
    rc, said = writer(monkeypatch, capsys, t)
    t.bars = whole
    rc2, said2 = writer(monkeypatch, capsys, t, 34)
    outcome = [(x['event'], x['revision'], body(x).get('why')) for x in t.ledger if x['symbol'] == 'KD2.US']
    assert any((x['event'] == 'filled' and x['symbol'] == 'KD2.US' for x in t.ledger)), (rc, rc2, outcome, [(x['event'], body(x).get('net'), body(x).get('spy')) for x in t.ledger if x['symbol'] == 'KD1.US' and x['event'] == 'after_5'])


def test_technical_receipt_has_an_identity(monkeypatch, capsys):
    """Two different proved technical receipts for the same bound session."""
    def technical(reason):
        doc = receipt(E, kind="technical")
        doc["sources"]["primary"]["faults"] = [reason]
        parts = [json.loads(v["row_json"]) for v in _sealed(E, doc)]
        return [{"row_json": json.dumps(dict(p, kind="technical"))}
                for p in parts if p["row_kind"] == "body" or p["kind"] == "primary"]

    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    t.sealed = technical("cut not ready")
    assert writer(monkeypatch, capsys, t)[0] == 0
    assert any(r["event"] == "decision" for r in t.ledger)
    first_id = json.loads(t.sealed[0]["row_json"])["receipt_id"]
    t.sealed = technical("incomplete prices")
    assert json.loads(t.sealed[0]["row_json"])["receipt_id"] != first_id
    rc, said = writer(monkeypatch, capsys, t, 34)
    assert rc == 1 and "contradicted" in dict(events(t)), (rc, said)


def test_decision_when_prices_are_late(monkeypatch, capsys):
    """A known receipt must not disappear just because its price is pending."""
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    day = DAYS[34]
    before = list(t.sealed)
    t.sealed = before + _sealed(day, receipt(day, primary=[("KD2.US", "BUY")]))
    full = t.bars
    t.bars = [r for r in full if r["date"] < day.isoformat()]
    rc, said = writer(monkeypatch, capsys, t, 34)
    assert rc == 0, said
    t.bars = full
    t.sealed = before
    rc, said = writer(monkeypatch, capsys, t, 35)
    assert rc == 1 and "absent" in dict(events(t)), (rc, said, events(t))


def test_control_no_change(monkeypatch, capsys):
    t, now, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    before = list(t.ledger)
    assert writer(monkeypatch, capsys, t)[0] == 0
    assert t.ledger == before and L.verify(t.ledger) == []


def test_control_late_history_with_complete_benchmark(monkeypatch, capsys):
    t, _, _ = _ledger(monkeypatch, capsys, (E, BUY1()))
    t.ledger = None
    full = t.bars
    t.bars = [r for r in full if r["symbol"] != "KD1.US"]
    assert writer(monkeypatch, capsys, t)[0] == 0
    assert any(x["event"] == "not_measurable" for x in t.ledger)
    assert not any(x["event"] == "source" and x["symbol"] == "KD1.US" for x in t.ledger)
    t.bars = full
    assert writer(monkeypatch, capsys, t, 34)[0] == 0
    assert any(x["event"] == "filled" and x["revision"] == 1 for x in t.ledger)
