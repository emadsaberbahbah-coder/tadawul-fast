"""Offline regression cases for #1362 at 10c21c5a.
Dividend request membership, multiple dates, carried observations, currency and receipt consistency.

Run with python -m pytest -q from the repository root, passing this file.
All symbols and data are synthetic. No live workbook, store or broker is used.
"""
import scripts.run_calendar_sync as sync
import pytest
from tests.test_dividend_evidence import _calendar_day, _env, ran, paying, S, Sheet, cut, R, DAY, C  # noqa: F401
import datetime as dt


def end(monkeypatch, tmp_path, by, new_currency=None, yf=None, **kwargs):
    if yf:
        old = C.synced
        monkeypatch.setattr(C, 'synced', lambda *a, **kw: old(*a, yf=yf, **kw))
    with monkeypatch.context() as m:
        code, grid, tab, said, *_rest = ran(m, tmp_path, by, **kwargs)
    assert code == 0
    if new_currency:
        tab[1][4] = new_currency
    page = [S.CAL_HEAD] + [list(r) for r in grid[1:]]
    run_of = S.made(page, harvest={'at': '2026-11-09 15:16', 'pages': {'Top_10_Investments': 2}, 'symbols': 2, 'keys': 'ab' * 32, 'reports': True, 'dividends': said})
    with monkeypatch.context() as m:
        m.setenv('TFB_PLAN_PICKS', '2')
        m.setenv('GITHUB_SHA', 'c0ffee')
        b = S.tabs(forecast=False, cal=page, run_of=run_of, Dividend_Events=Sheet([list(r) for r in tab]))
        assert S.run(b, monkeypatch=m) == 0
        print('RESULT', by, said, S.kinds(b), S.held(b), S.record(b)['cut']['considered']['primary']['QQB.US']['dividend'], S.record(b)['cut']['sizing']['names']['QQB.US']['planned'])
        return S.kinds(b)


@pytest.mark.parametrize('first', [None, '2026-11-09', '2026-11-10', '2026-11-11'])
def test_multiple(monkeypatch, tmp_path, first):
    by = {'QQB.US': ([paying(first, 0.05)] if first else []) + [paying('2026-11-12', 8.0)]}
    assert end(monkeypatch, tmp_path, by)['QQB.US'] != 'PICK'


def test_full_currency(monkeypatch, tmp_path):
    assert end(monkeypatch, tmp_path, {'QQB.US': [paying('2026-11-10', 0.8)]}, new_currency='TWD')['QQB.US'] != 'PICK'


def prior_row(s, date):
    return [s, date, (dt.date.fromisoformat(date[:10]) - dt.date(2026, 11, 8)).days if '-' in date else 4, 8.13, 'USD', '', '', '', '2026-11-08 15:16', 'eodhd /div via calendar_provider v1.6.0']


@pytest.mark.parametrize('prior', [None, '2026-12-20'])
def test_yahoo_date(monkeypatch, tmp_path, prior):
    yf = C.YahooEach({'QQB': {'Ex-Dividend Date': dt.date(2026, 11, 12)}})
    assert end(monkeypatch, tmp_path, {}, prior=[prior_row('QQB.US', prior)] if prior else [], yf=yf)['QQB.US'] != 'PICK'


def test_yahoo_primary_far(monkeypatch, tmp_path):
    yf = C.YahooEach({'QQB': {'Ex-Dividend Date': dt.date(2026, 11, 12)}})
    assert end(monkeypatch, tmp_path, {'QQB.US': [paying('2026-12-20', 0.8)]}, yf=yf)['QQB.US'] != 'PICK'


@pytest.mark.parametrize('date', ['2026-11-12', '11/12/2026', '2026-11-12 00:00:00'])
def test_prior_format(monkeypatch, tmp_path, date):
    assert end(monkeypatch, tmp_path, {}, prior=[prior_row('QQB.US', date)])['QQB.US'] != 'PICK'


def test_receipt_only(monkeypatch):
    _, _, made, b = cut(monkeypatch)
    one = S.record(b)
    one['cut']['evidence']['calendar']['producer']['harvest']['dividends']['unread']['QQA.US'] = 'failed: timeout'
    faults = R.record_faults(one, b.tabs['_Daily_Plan'].values, DAY, S.NOW + dt.timedelta(minutes=1), {}, [], 'rehearsal', None)['primary']
    assert any(('dividend' in x for x in faults))


@pytest.mark.parametrize('name', ['QQB.US', 'QQB'])
def test_alias_transition(monkeypatch, tmp_path, name):
    with monkeypatch.context() as m:
        code, grid, tab, said, *_ = ran(m, tmp_path, {'QQB.US': [paying('2026-11-12', 8.13)]}, main=('QQA.US', name))
    assert code == 0
    saved = C.ran(grid, main=('QQA.US', name), dividends=said)
    old = C.synced
    monkeypatch.setattr(C, 'synced', lambda *a, **kw: old(*a, run_of=saved, **kw))
    assert end(monkeypatch, tmp_path, {}, calendar=grid, prior=tab[1:])['QQB.US'] != 'PICK'


@pytest.mark.parametrize('lane', ['off', 'on'])
def test_known_failure(monkeypatch, tmp_path, lane):
    with monkeypatch.context() as m:
        code, grid, tab, said, *_ = ran(m, tmp_path, {'QQB.US': [paying('2026-11-12', 8.13)]}, lane=lane)
    assert code == 0
    saved = C.ran(grid, dividends=said)
    old = C.synced
    monkeypatch.setattr(C, 'synced', lambda *a, **kw: old(*a, run_of=saved, **kw))
    assert end(monkeypatch, tmp_path, {'QQB.US': 503}, calendar=grid, prior=tab[1:], lane=lane)['QQA.US'] == 'PICK'


@pytest.mark.parametrize('amount', [8.13, 0.05])
def test_carry_changed(monkeypatch, tmp_path, amount):
    with monkeypatch.context() as m:
        code, grid, tab, said, *_ = ran(m, tmp_path, {'QQB.US': [paying('2026-11-12', 8.13)]})
    assert code == 0
    saved = C.ran(grid, dividends=said)
    old = C.synced
    monkeypatch.setattr(C, 'synced', lambda *a, **kw: old(*a, run_of=saved, **kw))
    tab[1][3] = amount
    assert end(monkeypatch, tmp_path, {}, calendar=grid, prior=tab[1:])['QQB.US'] != 'PICK'


def make_record(grid, symbol, stamp, at, said):
    harvest = sync.harvest_record([('Top_10_Investments', 1)], [symbol], stamp, True, grid[1:])
    harvest['harvest']['dividends'] = said
    return S.made(grid, at=at, **harvest)


@pytest.mark.parametrize('keep', [False, True])
def test_absent(monkeypatch, tmp_path, keep):
    with monkeypatch.context() as m:
        respond = C.earnings

        def first(payload, *a, **k):
            if keep:
                payload = dict(payload, earnings=[{'code': 'QQB.US', 'report_date': '2026-12-28'}])
            return respond(payload, *a, **k)
        m.setattr(C, 'earnings', first)
        code, grid, _, said, _b, asked, *_ = ran(m, tmp_path, {'QQB.US': 503}, main=('QQB.US',))
        assert code == 0 and said['unread']['QQB.US'] == 'failed: HTTP 503'
        grid = [[c.replace('2026-11-09 15:16', '2026-11-09 11:16') if isinstance(c, str) else c for c in row] for row in grid]
        saved = make_record(grid, 'QQB.US', '2026-11-09 11:16', '2026-11-09T08:17:00Z', said)
        print('FIRST', grid, said, asked)
    with monkeypatch.context() as m:
        old = C.synced
        m.setattr(C, 'synced', lambda *a, **kw: old(*a, run_of=saved, **kw))
        code, grid, tab, said, _b, asked, *_ = ran(m, tmp_path, {}, main=('QQA.US',), calendar=grid)
        assert code == 0 and asked == [('QQA.US', '2026-11-09')]
        saved = make_record(grid, 'QQA.US', '2026-11-09 15:16', '2026-11-09T12:17:00Z', said)
    with monkeypatch.context() as m:
        m.setenv('TFB_PLAN_PICKS', '2')
        m.setenv('GITHUB_SHA', 'c0ffee')
        b = S.tabs(forecast=False, cal=grid, run_of=saved, Dividend_Events=Sheet([list(r) for r in tab]))
        assert S.run(b, monkeypatch=m) == 0
        print('RESULT', asked, grid, said, S.kinds(b), S.held(b), S.record(b)['cut']['considered']['primary']['QQB.US'])
        assert S.kinds(b)['QQB.US'] != 'PICK'


@pytest.mark.parametrize('extra', [{'code': 'QQA.US'}, {'error': 'Rate limit exceeded'}, {'symbol': 'QQA.US', 'error': 'unauthorized'}])
def test_wrong_answer(monkeypatch, tmp_path, extra):
    assert end(monkeypatch, tmp_path, {'QQB.US': [paying('2026-12-20', 0.8, **extra)]})['QQB.US'] != 'PICK'
