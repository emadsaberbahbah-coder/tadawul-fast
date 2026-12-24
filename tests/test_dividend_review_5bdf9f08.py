"""Regression cases on 5bdf9f08, offline."""
import datetime as dt
import pytest
from tests.test_dividend_evidence import _calendar_day, _env, ran, paying, S, Sheet, cut, R, DAY, C, cp, sync, pp, drow  # noqa: F401

NAMES = ('QQA.US', 'QQB.US')
NEAR = '2026-11-12'


def turn(m, path, by, old=None, names=NAMES, lane='on', mode=None):
    with m.context() as f:
        kw = {}
        if old:
            grid, tab, saved = old
            orig = C.synced
            f.setattr(C, 'synced', lambda *a, **k: orig(*a, run_of=saved, **k))
            kw = dict(calendar=grid, prior=tab[1:])
        if mode == 'exception':
            def down(*a, **kw):
                raise RuntimeError('provider unavailable')
            f.setattr(cp, 'fetch_event_context_report_sync', down)
        if mode == 'no key':
            oldp = C.provider
            def disabled(patch, *a, **kw):
                oldp(patch, *a, **kw)
                patch.setattr(cp, 'is_enabled', lambda: False)
            f.setattr(C, 'provider', disabled)
        code, grid, tab, said, *_ = ran(f, path, by, lane=lane, main=names, **kw)
        if code == 2:
            return None
        assert code == 0
        return grid, tab, S.made(grid, **pp.proof_extra(str(path / 'proof.json')))


def plan(m, result):
    grid, tab, saved = result
    page = [S.CAL_HEAD] + [list(r) for r in grid[1:]]
    run_of = saved
    with m.context() as f:
        f.setenv('TFB_PLAN_PICKS', '2')
        f.setenv('GITHUB_SHA', 'c0ffee')
        b = S.tabs(forecast=False, cal=page, run_of=run_of, Dividend_Events=Sheet([list(r) for r in tab]))
        assert S.run(b, monkeypatch=f) == 0
        return S.kinds(b)['QQB.US']


@pytest.mark.parametrize('mode', ['503', 'exception', 'no key', 'capacity'])
def test_three_publications(monkeypatch, tmp_path, mode):
    old = turn(monkeypatch, tmp_path, {'QQB.US': [paying('2026-11-09', 0.05), paying(NEAR, 8.13)]})
    names = NAMES + tuple('SX%03d.US' % i for i in range(310)) if mode == 'capacity' else NAMES
    second = turn(monkeypatch, tmp_path, {s: 503 for s in names}, old, names=names, mode=mode)
    if second is None:
        return
    final = turn(monkeypatch, tmp_path, {}, second)
    assert plan(monkeypatch, final) != 'PICK'


@pytest.mark.parametrize('middle', ['same', 'missing', 'alternative'])
def test_intervening_absence(monkeypatch, tmp_path, middle):
    old = turn(monkeypatch, tmp_path, {})
    old[1].append(drow('QQB.US', NEAR))
    names = {'same': NAMES, 'missing': ('QQA.US',), 'alternative': ('QQA.US', 'QQB')}[middle]
    second = turn(monkeypatch, tmp_path, {}, old, names=names)
    if second is None:
        return
    final = turn(monkeypatch, tmp_path, {}, second)
    assert plan(monkeypatch, final) != 'PICK'


@pytest.mark.parametrize('answer', ['empty', 'clean', 'malformed', 'error'])
def test_same_day_replacement(monkeypatch, tmp_path, answer):
    old = turn(monkeypatch, tmp_path, {'QQB.US': [paying(NEAR, 0.05), paying(NEAR, 8.13)]})
    second = turn(monkeypatch, tmp_path, {'QQB.US': {'empty': [], 'clean': [paying(NEAR, 8.18)], 'malformed': [paying(NEAR, 0.05), paying('unreadable', 8.13)], 'error': [paying(NEAR, 0.05), paying(NEAR, 8.13, error='unknown')]}[answer]}, old)
    if second is None:
        return
    final = turn(monkeypatch, tmp_path, {}, second)
    assert plan(monkeypatch, final) != 'PICK'

@pytest.mark.parametrize('cause',['control','removed','unasked','changed'])
def test_verification_of_an_adverse_day(monkeypatch, cause):
    kinds, waits, made, b = cut(monkeypatch, ev={'QQA.US':[NEAR,8.13,'USD']},picks='1')
    one = S.record(b)
    assert kinds=={'QQA.US':'PIPELINE','QQB.US':'PICK'}
    amount=one['cut']['evidence']['calendar']['producer']['harvest']['dividends']
    if cause=='removed':
        del amount['known']['QQA.US']
    if cause=='unasked':
        amount['answered'].remove('QQA.US')
        del amount['known']['QQA.US']
    if cause=='changed':
        amount['known']['QQA.US'][0][1]=0.05
    faults=R.record_faults(one, b.tabs['_Daily_Plan'].values, DAY, S.NOW + dt.timedelta(minutes=1), {}, [], 'rehearsal',None)['primary']
    assert bool(faults)==(cause != 'control'), (kinds, waits, faults, made['considered']['primary']['QQA.US'])


@pytest.mark.parametrize('tax,price,total,first,second', [
    ('on','16.80',0.14,'2026-11-16','2026-11-17'),
    ('off','11.50',0.23,'2026-11-11','2026-11-12'),
])
@pytest.mark.parametrize('split',[False, True])
def test_decimal_threshold(monkeypatch,tax,price,total,first,second,split):
    monkeypatch.setattr(S, 'SOURCES', [S.HEAD, S.src('QQA.US',price,'25','20','Technology'), S.SOURCES[2]])
    monkeypatch.setenv('TFB_PLAN_DIV_TAX',tax)
    ds=[[first,0.02,'USD'],[second,round(total-0.02,2),'USD']] if split else [[first,total,'USD']]
    kinds,waits,made,b = cut(monkeypatch,ev={'QQA.US':ds[0]},paid={'QQA.US':ds})
    assert made['sizing']['names']['QQA.US']['price'] == float(price)
    assert kinds['QQA.US']=='PIPELINE' and 'ex-dividend' in waits['QQA.US'], (kinds,waits)
